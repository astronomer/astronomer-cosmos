# mypy: ignore-errors
# ignoring enum Mypy errors

from __future__ import annotations

import copy
import hashlib
import inspect
import os
import platform
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from warnings import warn

try:
    from airflow.sdk.exceptions import ParamValidationError
except ImportError:
    from airflow.exceptions import ParamValidationError

try:
    from airflow.sdk import DAG
except ImportError:
    from airflow.models.dag import DAG  # type: ignore[assignment]

try:
    # Airflow 3.0 onwards
    from airflow.sdk.definitions.param import Param
except ImportError:  # pragma: no cover
    from airflow.models.param import Param

try:
    # Airflow 3.1 onwards
    from airflow.sdk import TaskGroup
except ImportError:
    from airflow.utils.task_group import TaskGroup

from cosmos import cache, settings
from cosmos.airflow.graph import build_airflow_graph
from cosmos.config import AIConfig, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import (
    _AIRFLOW3_MAJOR_VERSION,
    AI_DIAGNOSIS_SUPPORTED_EXECUTION_MODES,
    AIRFLOW_VERSION,
    DbtResourceType,
    ExecutionMode,
    InvocationMode,
    LoadMode,
    SeedRenderingBehavior,
)
from cosmos.dbt.executable import get_system_dbt, is_dbt_installed_in_same_environment
from cosmos.dbt.graph import DbtGraph
from cosmos.dbt.project import has_non_empty_dependencies_file
from cosmos.dbt.selector import retrieve_by_label
from cosmos.exceptions import CosmosValueError

# TODO: Move _get_profile_config_attribute at common place
from cosmos.listeners.task_instance_listener import _get_profile_config_attribute
from cosmos.log import get_logger
from cosmos.telemetry import _compress_telemetry_metadata, should_emit
from cosmos.versioning import _create_folder_version_hash

logger = get_logger(__name__)


def _calculate_manifest_version_hash(manifest_path: Any) -> str:
    """Content checksum of a dbt manifest file."""
    with manifest_path.open("rb") as fp:
        return hashlib.md5(fp.read()).hexdigest()


def migrate_to_new_interface(
    execution_config: ExecutionConfig, project_config: ProjectConfig, render_config: RenderConfig
):
    # We copy the configuration so the change does not affect other DAGs or TaskGroups
    # that may reuse the same original configuration
    render_config = copy.deepcopy(render_config)
    execution_config = copy.deepcopy(execution_config)
    render_config.project_path = project_config.dbt_project_path
    execution_config.project_path = project_config.dbt_project_path
    return execution_config, render_config


def specific_kwargs(**kwargs: dict[str, Any]) -> dict[str, Any]:
    """
    Extract kwargs specific to the cosmos.converter.DbtToAirflowConverter class initialization method.

    :param kwargs: kwargs which can contain DbtToAirflowConverter and non DbtToAirflowConverter kwargs.
    """
    new_kwargs = {}
    specific_args_keys = inspect.getfullargspec(DbtToAirflowConverter.__init__).args
    for arg_key, arg_value in kwargs.items():
        if arg_key in specific_args_keys:
            new_kwargs[arg_key] = arg_value
    return new_kwargs


def airflow_kwargs(**kwargs: dict[str, Any]) -> dict[str, Any]:
    """
    Extract kwargs specific to the Airflow DAG or TaskGroup class initialization method.

    :param kwargs: kwargs which can contain Airflow DAG or TaskGroup and cosmos.converter.DbtToAirflowConverter kwargs.
    """
    new_kwargs = {}
    non_airflow_kwargs = specific_kwargs(**kwargs)
    for arg_key, arg_value in kwargs.items():
        if arg_key not in non_airflow_kwargs or arg_key == "dag":
            new_kwargs[arg_key] = arg_value
    return new_kwargs


def validate_arguments(
    render_config: RenderConfig,
    profile_config: ProfileConfig,
    task_args: dict[str, Any],
    execution_config: ExecutionConfig,
    project_config: ProjectConfig,
) -> None:
    """
    Validate that mutually exclusive selectors filters have not been given.
    Validate deprecated arguments.

    :param render_config: Render configuration
    :param profile_config: Profile configuration
    :param task_args: Arguments to be used to instantiate an Airflow Task
    :param execution_config: Execution configuration
    :param project_config: Project configuration
    """
    for field in ("tags", "paths"):
        select_items = retrieve_by_label(render_config.select, field)
        exclude_items = retrieve_by_label(render_config.exclude, field)
        intersection = {str(item) for item in set(select_items).intersection(exclude_items)}
        if intersection:
            raise CosmosValueError(f"Can't specify the same {field[:-1]} in `select` and `exclude`: " f"{intersection}")

    # if task_args has a schema, add it to the profile args and add a deprecated warning
    if "schema" in task_args:
        logger.warning("Specifying a schema in the `task_args` is deprecated. Please use the `profile_args` instead.")
        if profile_config.profile_mapping:
            profile_config.profile_mapping.profile_args["schema"] = task_args["schema"]

    # SeedRenderingBehavior.WHEN_SEED_CHANGES decides at task runtime whether to run `dbt seed`, which
    # requires Cosmos to run dbt directly on the Airflow worker with filesystem access to the seed files.
    if render_config.seed_rendering_behavior == SeedRenderingBehavior.WHEN_SEED_CHANGES and (
        execution_config.execution_mode
        not in (ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV, ExecutionMode.AIRFLOW_ASYNC)
    ):
        raise CosmosValueError(
            "SeedRenderingBehavior.WHEN_SEED_CHANGES is only supported with ExecutionMode.LOCAL, "
            "ExecutionMode.VIRTUALENV or ExecutionMode.AIRFLOW_ASYNC, which run dbt directly on the "
            f"Airflow worker. The configured execution_mode is {execution_config.execution_mode}. Use "
            "SeedRenderingBehavior.ALWAYS, or switch to a supported execution mode."
        )

    ai_config = task_args.get("ai_config")
    if (
        ai_config
        and ai_config.diagnose_on_failure
        and execution_config.execution_mode not in AI_DIAGNOSIS_SUPPORTED_EXECUTION_MODES
    ):
        supported = ", ".join(sorted(f"ExecutionMode.{mode.name}" for mode in AI_DIAGNOSIS_SUPPORTED_EXECUTION_MODES))
        raise CosmosValueError(
            f"AIConfig.diagnose_on_failure is only supported with {supported}, "
            f"but ExecutionConfig.execution_mode is ExecutionMode.{execution_config.execution_mode.name}. "
            "Set diagnose_on_failure=False or switch to a supported execution mode."
        )

    if execution_config.execution_mode in [ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV]:
        profile_config.validate_profiles_yml()
        has_non_empty_dependencies = execution_config.project_path and has_non_empty_dependencies_file(
            execution_config.project_path
        )
        if (
            has_non_empty_dependencies
            and (
                render_config.load_method == LoadMode.DBT_LS
                or (render_config.load_method == LoadMode.AUTOMATIC and not project_config.is_manifest_available())
            )
            # ExecutionConfig.install_dbt_deps intentionally overrides the parse-time value for execution only,
            # so the parse-time consistency check does not apply when it is set.
            and execution_config.install_dbt_deps is None
            and (render_config.dbt_deps != task_args.get("install_deps", True))
        ):
            err_msg = f"When using `LoadMode.DBT_LS` and `{execution_config.execution_mode}`, the value of `dbt_deps` in `RenderConfig` should be the same as the `operator_args['install_deps']` value."
            raise CosmosValueError(err_msg)


def validate_initial_user_config(
    execution_config: ExecutionConfig,
    profile_config: ProfileConfig | None,
    project_config: ProjectConfig,
    render_config: RenderConfig,
    operator_args: dict[str, Any],
    require_profile_config: bool = True,
):
    """
    Validates if the user set the fields as expected.

    :param execution_config: Configuration related to how to run dbt in Airflow tasks
    :param profile_config: Configuration related to dbt database configuration (profile)
    :param project_config: Configuration related to the overall dbt project
    :param render_config: Configuration related to how to convert the dbt workflow into an Airflow DAG
    :param operator_args: Arguments to pass to the underlying operators.
    :param require_profile_config: Whether execution_config.execution_mode requiring a profile_config (to build
        Airflow tasks) is enforced here. Callers that only load the dbt graph and never build Airflow tasks,
        e.g. :func:`load_dbt_graph`, should pass False -- DbtGraph.load() enforces its own profile_config
        requirement when render_config.load_method needs one.
    """
    if (
        require_profile_config
        and profile_config is None
        and execution_config.execution_mode in (ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV)
    ):
        raise CosmosValueError(f"The profile_config is mandatory when using {execution_config.execution_mode}")

    # Since we now support both project_config.dbt_project_path, render_config.project_path and execution_config.project_path
    # We need to ensure that only one interface is being used.
    if project_config.dbt_project_path and (render_config.project_path or execution_config.project_path):
        raise CosmosValueError(
            "ProjectConfig.dbt_project_path is mutually exclusive with RenderConfig.dbt_project_path and ExecutionConfig.dbt_project_path."
            + "If using RenderConfig.dbt_project_path or ExecutionConfig.dbt_project_path, ProjectConfig.dbt_project_path should be None"
        )

    # Cosmos 2.0 will remove the ability to pass in operator_args with 'env' in place of ProjectConfig.env_vars.
    if "env" in operator_args:
        warn(
            "operator_args with 'env' is deprecated since Cosmos 1.3 and will be removed in Cosmos 2.0. Use ProjectConfig.env_vars instead.",
            DeprecationWarning,
        )
        if project_config.env_vars:
            raise CosmosValueError(
                "ProjectConfig.env_vars and operator_args with 'env' are mutually exclusive and only one can be used."
            )
    if "install_deps" in operator_args:
        warn(
            "The operator argument `install_deps` is deprecated since Cosmos 1.9 and will be removed in Cosmos 2.0. Use `ProjectConfig.install_dbt_deps` instead.",
            DeprecationWarning,
        )

    # Cosmos 2.0 will remove the ability to pass RenderConfig.env_vars in place of ProjectConfig.env_vars, check that both are not set.
    if project_config.env_vars and render_config.env_vars:
        raise CosmosValueError(
            "Both ProjectConfig.env_vars and RenderConfig.env_vars were provided. RenderConfig.env_vars is deprecated since Cosmos 1.3, "
            "please use ProjectConfig.env_vars instead."
        )

    if render_config is not None and render_config.invocation_mode == InvocationMode.DBT_RUNNER:
        if not is_dbt_installed_in_same_environment():
            raise CosmosValueError(
                "RenderConfig.invocation_mode is set to InvocationMode.DBT_RUNNER, but dbt is not installed in the same environment as Airflow. Use InvocationMode.SUBPROCESS instead."
            )
        if render_config.dbt_executable_path and render_config.dbt_executable_path != get_system_dbt():
            raise CosmosValueError(
                "RenderConfig.dbt_executable_path is set, but it is not the same as the system dbt executable path. Do not set render_config.dbt_executable_path when using InvocationMode.DBT_RUNNER."
            )


def validate_changed_config_paths(
    execution_config: ExecutionConfig | None, project_config: ProjectConfig, render_config: RenderConfig | None
):
    """
    Validates if all the necessary fields required by Cosmos to render the DAG are set.

    :param execution_config: Configuration related to how to run dbt in Airflow tasks
    :param project_config: Configuration related to the overall dbt project
    :param render_config: Configuration related to how to convert the dbt workflow into an Airflow DAG
    """
    # At this point, execution_config.project_path should always be non-null
    if not execution_config.project_path:
        raise CosmosValueError(
            "ExecutionConfig.dbt_project_path is required for the execution of dbt tasks in all execution modes."
        )

    # We now have a guaranteed execution_config.project_path, but still need to process render_config.project_path
    # We require render_config.project_path when we dont have a manifest
    if not project_config.manifest_path and not render_config.project_path:
        raise CosmosValueError(
            "RenderConfig.dbt_project_path is required for rendering an airflow DAG from a DBT Graph if no manifest is provided."
        )


def override_configuration(
    project_config: ProjectConfig, render_config: RenderConfig, execution_config: ExecutionConfig, operator_args: dict
) -> None:
    """
    There are a few scenarios where a configuration should override another one.
    This function changes, in place, render_config, execution_config and operator_args depending on other configurations.
    """
    if project_config.dbt_project_path:
        render_config.project_path = project_config.dbt_project_path
        execution_config.project_path = project_config.dbt_project_path

    if render_config.dbt_deps is None:
        render_config.dbt_deps = project_config.install_dbt_deps

    if execution_config.dbt_executable_path:
        operator_args["dbt_executable_path"] = execution_config.dbt_executable_path

    if execution_config.invocation_mode:
        operator_args["invocation_mode"] = execution_config.invocation_mode

    if execution_config.execution_mode in (ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV, ExecutionMode.WATCHER):
        # ExecutionConfig.install_dbt_deps overrides ProjectConfig.install_dbt_deps and the deprecated
        # operator_args value for execution only; otherwise fall back to those existing values.
        if execution_config.install_dbt_deps is not None:
            operator_args["install_deps"] = execution_config.install_dbt_deps
        elif "install_deps" not in operator_args:
            operator_args["install_deps"] = project_config.install_dbt_deps
        if "copy_dbt_packages" not in operator_args:
            operator_args["copy_dbt_packages"] = project_config.copy_dbt_packages


def _validate_and_override_config(
    project_config: ProjectConfig,
    render_config: RenderConfig,
    execution_config: ExecutionConfig,
    profile_config: ProfileConfig | None,
    operator_args: dict[str, Any],
    require_profile_config: bool = True,
) -> None:
    """
    Validates project_config/render_config/execution_config, then applies override_configuration. Shared by
    load_dbt_graph and DbtToAirflowConverter.__init__ so their validation cannot drift apart. Mutates
    render_config/execution_config/operator_args in place, same as override_configuration itself -- callers
    that must not mutate their own copies (e.g. load_dbt_graph) pass in copies.

    :param require_profile_config: See :func:`validate_initial_user_config`.
    """
    project_config.validate_project()
    validate_initial_user_config(
        execution_config,
        profile_config,
        project_config,
        render_config,
        operator_args,
        require_profile_config=require_profile_config,
    )
    override_configuration(project_config, render_config, execution_config, operator_args)
    validate_changed_config_paths(execution_config, project_config, render_config)


def _construct_and_load_dbt_graph(
    project_config: ProjectConfig,
    render_config: RenderConfig,
    execution_config: ExecutionConfig,
    profile_config: ProfileConfig | None,
    dbt_vars: dict[str, str] | None = None,
    cache_dir: Path | None = None,
    cache_identifier: str | None = None,
    airflow_metadata: dict[str, str] | None = None,
) -> DbtGraph:
    """
    Constructs and loads a DbtGraph from already-validated/overridden config. Shared by load_dbt_graph and
    DbtToAirflowConverter.__init__ so the two cannot drift apart.
    """
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=profile_config,
        cache_dir=cache_dir,
        cache_identifier=cache_identifier or "",
        dbt_vars=dbt_vars,
        airflow_metadata=airflow_metadata,
    )
    dbt_graph.load(method=render_config.load_method, execution_mode=execution_config.execution_mode)
    return dbt_graph


def load_dbt_graph(
    project_config: ProjectConfig,
    render_config: RenderConfig | None = None,
    execution_config: ExecutionConfig | None = None,
    profile_config: ProfileConfig | None = None,
    dbt_vars: dict[str, str] | None = None,
    cache_dir: Path | None = None,
    cache_identifier: str = "",
) -> DbtGraph:
    """
    Load and filter a dbt project's node graph the same way :class:`DbtToAirflowConverter` does internally --
    including the same config validation -- without building any Airflow tasks. Useful for callers that render
    a dbt project to something other than an Airflow DAG/TaskGroup -- they still get Cosmos's own project
    parsing, dbt selector handling, and (optionally, via ``cache_dir``/``cache_identifier``) its dbt ls caching,
    instead of having to reimplement it.

    :param project_config: The dbt project configuration
    :param render_config: Configuration related to how to filter/select the dbt project's nodes
    :param execution_config: Only consulted here to resolve ``ExecutionConfig.dbt_project_path``/
        ``install_dbt_deps`` overrides via :func:`override_configuration`; no dbt task is executed
    :param profile_config: Optional dbt profile configuration, only required when ``render_config.load_method``
        resolves to ``LoadMode.DBT_LS``
    :param dbt_vars: dbt ``--vars`` to pass through to the loader; falls back to ``project_config.dbt_vars``
    :param cache_dir: Enables Cosmos's dbt ls cache when set, same as ``DbtToAirflowConverter``'s ``cache_dir``
    :param cache_identifier: Required alongside ``cache_dir`` to enable caching
    """
    render_config = copy.deepcopy(render_config) if render_config is not None else RenderConfig()
    execution_config = copy.deepcopy(execution_config) if execution_config is not None else ExecutionConfig()

    _validate_and_override_config(
        project_config, render_config, execution_config, profile_config, operator_args={}, require_profile_config=False
    )
    return _construct_and_load_dbt_graph(
        project_config,
        render_config,
        execution_config,
        profile_config,
        dbt_vars=dbt_vars or project_config.dbt_vars,
        cache_dir=cache_dir,
        cache_identifier=cache_identifier,
    )


class DbtToAirflowConverter:
    """
    Logic common to build an Airflow DbtDag and DbtTaskGroup from a DBT project.

    :param dag: Airflow DAG to be populated
    :param task_group (optional): Airflow Task Group to be populated
    :param project_config: The dbt project configuration
    :param execution_config: The dbt execution configuration
    :param render_config: The dbt render configuration
    :param operator_args: Parameters to pass to the underlying operators, can include KubernetesPodOperator
        or DockerOperator parameters
    :param on_warning_callback: A callback function called on warnings with additional Context variables "test_names"
        and "test_results" of type `List`. Each index in "test_names" corresponds to the same index in "test_results".
    :param ai_config: Optional AI-assisted features, such as the diagnosis of failed dbt tasks. It is only supported
        with ``ExecutionMode.LOCAL`` and ``ExecutionMode.VIRTUALENV``. See :ref:`ai-config`.
    """

    def __init__(
        self,
        project_config: ProjectConfig,
        profile_config: ProfileConfig | None = None,
        execution_config: ExecutionConfig | None = None,
        render_config: RenderConfig | None = None,
        dag: DAG | None = None,
        task_group: TaskGroup | None = None,
        operator_args: dict[str, Any] | None = None,
        on_warning_callback: Callable[..., Any] | None = None,
        ai_config: AIConfig | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        logger.info("::group::Cosmos DAG parsing logs")

        # We copy the configuration so the changes introduced in this method, such as override_configuration,
        # do not affect other DAGs or TaskGroups that may reuse the same original configuration
        execution_config = copy.deepcopy(execution_config) if execution_config is not None else ExecutionConfig()
        render_config = copy.deepcopy(render_config) if render_config is not None else RenderConfig()
        operator_args = copy.copy(operator_args) if operator_args is not None else {}

        _validate_and_override_config(project_config, render_config, execution_config, profile_config, operator_args)

        if execution_config.execution_mode != ExecutionMode.VIRTUALENV and execution_config.virtualenv_dir is not None:
            logger.warning("`ExecutionConfig.virtualenv_dir` is only supported when \
                ExecutionConfig.execution_mode is set to ExecutionMode.VIRTUALENV.")

        cache_dir = None
        cache_identifier = None

        if settings.enable_cache:
            cache_identifier = cache._create_cache_identifier(dag, task_group)
            cache_dir = cache._obtain_cache_dir_path(cache_identifier=cache_identifier)
            # Surface the resolved cache dir so a silent env var override of the config block
            # (see #2857) is visible in the parse logs
            logger.info("Cosmos cache dir resolved to %s", cache_dir)

        # Store the initial load method before it gets resolved by dbt_graph.load()
        initial_load_method = render_config.load_method

        previous_time = time.perf_counter()
        self.dbt_graph = _construct_and_load_dbt_graph(
            project_config,
            render_config,
            execution_config,
            profile_config,
            dbt_vars=project_config.dbt_vars,
            cache_dir=cache_dir,
            cache_identifier=cache_identifier,
            airflow_metadata=cache._get_airflow_metadata(dag, task_group),
        )

        self._add_dbt_project_hash_to_dag_docs(dag)
        self._store_cosmos_telemetry_metadata_on_dag(
            dag, render_config, project_config, profile_config, initial_load_method
        )

        current_time = time.perf_counter()
        elapsed_time = current_time - previous_time
        logger.info(
            "Cosmos performance (%s) - [%s|%s]: It took %.3gs to parse the dbt project for DAG using %s",
            cache_identifier,
            platform.node(),
            os.getpid(),
            elapsed_time,
            self.dbt_graph.load_method,
        )
        previous_time = current_time

        env_vars = operator_args.get("env") or project_config.env_vars
        dbt_vars = operator_args.get("vars") or project_config.dbt_vars
        task_args = {
            **operator_args,
            "project_dir": execution_config.project_path,
            "partial_parse": project_config.partial_parse,
            "profile_config": profile_config,
            "emit_datasets": operator_args.get("emit_datasets", render_config.emit_datasets),
            "env": env_vars,
            "vars": dbt_vars,
            "cache_dir": cache_dir,
            "manifest_filepath": project_config.manifest_path,
        }
        if ai_config is not None:
            if "ai_config" in operator_args:
                raise CosmosValueError(
                    "ai_config was set both as an argument and in operator_args. Set it only as an argument."
                )
            # Only set when configured: execution modes that do not use it don't accept the argument.
            task_args["ai_config"] = ai_config

        validate_arguments(
            execution_config=execution_config,
            profile_config=profile_config,
            render_config=render_config,
            task_args=task_args,
            project_config=project_config,
        )

        if execution_config.execution_mode not in AI_DIAGNOSIS_SUPPORTED_EXECUTION_MODES:
            # Validation above already rejected an enabled diagnosis. These operators don't take the argument at all.
            task_args.pop("ai_config", None)

        if execution_config.execution_mode == ExecutionMode.VIRTUALENV and execution_config.virtualenv_dir is not None:
            task_args["virtualenv_dir"] = execution_config.virtualenv_dir

        self.tasks_map = build_airflow_graph(
            nodes=self.dbt_graph.filtered_nodes,
            dag=dag or (task_group and task_group.dag),
            task_group=task_group,
            execution_mode=execution_config.execution_mode,
            task_args=task_args,
            test_indirect_selection=execution_config.test_indirect_selection,
            dbt_project_name=render_config.project_name or project_config.project_name,
            on_warning_callback=on_warning_callback,
            render_config=render_config,
            async_py_requirements=execution_config.async_py_requirements,
            execution_config=execution_config,
            tests_per_model=self.dbt_graph.tests_per_model,
        )

        current_time = time.perf_counter()
        elapsed_time = current_time - previous_time
        logger.info(
            "Cosmos performance (%s) - [%s|%s]: It took %.3gs to build the Airflow DAG.",
            cache_identifier,
            platform.node(),
            os.getpid(),
            elapsed_time,
        )
        logger.info("::endgroup::Cosmos DAG parsing logs")

    def _add_dbt_project_hash_to_dag_docs(self, dag: DAG | None) -> None:
        """
        Add dbt project content hash to DAG documentation for Airflow 3 dag versioning support.

        This enables Airflow 3's automatic DAG versioning to detect when dbt project
        files change, ensuring proper DAG version updates. On Airflow 2.x this is a no-op.

        :param dag: The Airflow DAG to add versioning information to. If None, no action is taken.
        """
        if dag is None:
            return
        if AIRFLOW_VERSION.major < _AIRFLOW3_MAJOR_VERSION:
            return
        if not settings.enable_dag_versioning:
            return

        try:
            dbt_project_hash = _create_folder_version_hash(self.dbt_graph.project_path)

            manifest_path = self.dbt_graph.project.manifest_path
            if self.dbt_graph.load_method == LoadMode.DBT_MANIFEST and manifest_path is not None:
                # target/ is pruned from the folder walk above, so fold in the manifest's own checksum.
                try:
                    manifest_checksum = _calculate_manifest_version_hash(manifest_path)
                    dbt_project_hash = hashlib.md5(f"{dbt_project_hash}\0{manifest_checksum}".encode()).hexdigest()
                except Exception as e:
                    logger.warning("Failed to fold dbt manifest checksum into the DAG version hash: %s", e)

            hash_suffix = f"\n\n**dbt project hash:** `{dbt_project_hash}`"

            if dag.doc_md:
                dag.doc_md += hash_suffix
            else:
                dag.doc_md = f"**dbt project hash:** `{dbt_project_hash}`"

            logger.debug("Appended dbt project hash %s to DAG %s documentation", dbt_project_hash, dag.dag_id)
        except Exception as e:
            logger.warning("Failed to append dbt project hash to DAG documentation: %s", e)

    def _store_cosmos_telemetry_metadata_on_dag(  # noqa: C901
        self,
        dag: DAG | None,
        render_config: RenderConfig,
        project_config: ProjectConfig,
        profile_config: ProfileConfig,
        initial_load_method: LoadMode,
    ) -> None:
        """
        Store Cosmos configuration metadata on the DAG for telemetry purposes.

        This metadata is used by the DAG run listener to emit telemetry metrics
        about how Cosmos is configured and used.

        :param dag: The Airflow DAG to store metadata on. If None, no action is taken.
        :param render_config: The render configuration
        :param project_config: The project configuration
        :param profile_config: The profile configuration
        :param initial_load_method: The load method specified by the user (before automatic resolution)
        """
        if dag is None or not should_emit():
            return

        metadata: dict[str, Any] = {"used_automatic_load_mode": initial_load_method == LoadMode.AUTOMATIC}

        if render_config is not None:
            metadata["invocation_mode"] = str(render_config.invocation_mode.value)
            metadata["install_deps"] = (
                bool(render_config.dbt_deps) if render_config.dbt_deps is not None else project_config.install_dbt_deps
            )
            metadata["uses_node_converter"] = render_config.node_converters is not None
            metadata["test_behavior"] = str(render_config.test_behavior.value)
            metadata["source_behavior"] = str(render_config.source_rendering_behavior.value)

        if self.dbt_graph is not None:
            metadata["actual_load_mode"] = str(self.dbt_graph.load_method.value)
            metadata["total_dbt_models"] = sum(
                1 for node in self.dbt_graph.nodes.values() if node.resource_type == DbtResourceType.MODEL
            )
            metadata["selected_dbt_models"] = sum(
                1 for node in self.dbt_graph.filtered_nodes.values() if node.resource_type == DbtResourceType.MODEL
            )
        if profile_config is not None:
            profile_strategy, profile_mapping_class, database = _get_profile_config_attribute(profile_config)
            metadata.update(
                {
                    "profile_strategy": profile_strategy,
                    "profile_mapping_class": profile_mapping_class,
                    "database": database,
                }
            )

        # Store metadata in dag.params which is preserved during serialization
        # Using a key that's unlikely to conflict with user params
        compressed_metadata = _compress_telemetry_metadata(metadata)
        stored_metadata = False
        try:
            dag.params["__cosmos_telemetry_metadata__"] = Param(
                default=compressed_metadata, description="Cosmos telemetry metadata. Do not edit."
            )
            stored_metadata = True
        except ParamValidationError as e:
            logger.warning("Failed to store compressed Cosmos telemetry metadata in DAG %s params: %s", dag.dag_id, e)

        if stored_metadata:
            logger.debug(
                "Stored compressed Cosmos telemetry metadata in DAG %s params (original size: %s bytes, compressed: %s bytes)",
                dag.dag_id,
                len(str(metadata)),
                len(compressed_metadata),
            )
