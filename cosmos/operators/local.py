from __future__ import annotations

import base64
import inspect
import json
import mimetypes
import os
import tempfile
import time
import warnings
import zlib
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Sequence
from copy import deepcopy
from dataclasses import replace
from functools import cached_property
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlparse

import jinja2
from airflow.exceptions import AirflowException, AirflowTaskTimeout
from airflow.models.taskinstance import TaskInstance
from packaging.version import InvalidVersion, Version

from cosmos.airflow.compatibility import AirflowSkipException
from cosmos.io import _construct_dest_file_path

if TYPE_CHECKING:  # pragma: no cover
    from cosmos.ai.diagnostics import DiagnosisHandle

    try:
        from airflow.sdk.definitions.context import Context
    except ImportError:
        from airflow.utils.context import Context  # type: ignore[attr-defined]

from attrs import define

try:
    from airflow.sdk import ObjectStoragePath
except ImportError:
    from airflow.io.path import ObjectStoragePath

from cosmos import cache, settings
from cosmos._openlineage import merge_datasets, merge_test_run_facets
from cosmos._utils.importer import load_method_from_module
from cosmos.cache import (
    _copy_cached_package_lockfile_to_project,
    _get_latest_cached_package_lockfile,
    get_cache_seed_checksum,
    is_cache_package_lockfile_enabled,
    store_cache_seed_checksum,
)
from cosmos.constants import (
    _AIRFLOW3_MAJOR_VERSION,
    AIRFLOW_VERSION,
    DBT_DEPENDENCIES_FILE_NAMES,
    FILE_SCHEME_AIRFLOW_DEFAULT_CONN_ID_MAP,
    InvocationMode,
)
from cosmos.dataset import (
    construct_dataset_uri,
    get_asset_event_extras_from_run_results,
    get_dataset_alias_name,
    make_dataset_uri_builder,
)
from cosmos.dbt.project import (
    copy_dbt_packages,
    copy_manifest_file_if_exists,
    environ,
    get_partial_parse_path,
    has_non_empty_dependencies_file,
    remove_dags_folder_from_pythonpath,
)
from cosmos.exceptions import CosmosDbtRunError, CosmosValueError
from cosmos.settings import (
    remote_target_path,
    remote_target_path_conn_id,
)

try:
    from airflow.sdk.bases.operator import BaseOperator  # Airflow 3
except ImportError:
    from airflow.models import BaseOperator  # Airflow 2

try:  # Airflow 3
    from airflow.sdk.definitions.asset import Asset
except (ModuleNotFoundError, ImportError):  # Airflow 2
    from airflow.datasets import Dataset as Asset  # type: ignore[no-redef]


if TYPE_CHECKING:  # pragma: no cover
    from dbt.cli.main import dbtRunner, dbtRunnerResult

    try:  # pragma: no cover
        from openlineage.client.event_v2 import RunEvent  # pragma: no cover
    except ImportError:  # pragma: no cover
        from openlineage.client.run import RunEvent  # pragma: no cover


from sqlalchemy.orm import Session

import cosmos.dbt.runner as dbt_runner
from cosmos.config import AIConfig, ProfileConfig
from cosmos.constants import (
    OPENLINEAGE_PRODUCER,
)
from cosmos.dbt.parser.output import (
    extract_dbt_failure_details,
    extract_freshness_warn_msg,
    extract_log_issues,
    parse_number_of_warnings_subprocess,
)
from cosmos.dbt.project import create_symlinks
from cosmos.hooks.subprocess import (
    FullOutputSubprocessHook,
    FullOutputSubprocessResult,
)
from cosmos.log import get_logger
from cosmos.operators.base import (
    AbstractDbtBase,
    DbtBuildMixin,
    DbtCloneMixin,
    DbtCompileMixin,
    DbtLSMixin,
    DbtRunMixin,
    DbtRunOperationMixin,
    DbtSeedMixin,
    DbtSemanticMetricViewMixin,
    DbtSnapshotMixin,
    DbtSourceMixin,
    DbtTestMixin,
    _sanitize_xcom_key,
    resolve_templated_bool,
)
from cosmos.profiles.base import is_jinja_template

logger = get_logger(__name__)


def render_templated_conn_id(operator: BaseOperator, profile_config: ProfileConfig, context: Context) -> ProfileConfig:
    profile_mapping = profile_config.profile_mapping
    if profile_mapping is None or not is_jinja_template(profile_mapping.conn_id):
        return profile_config
    # Always render to a string: render_template_as_native_obj would turn IDs such as "1e3" into numbers.
    dag = operator.get_dag()
    jinja_env = dag.get_template_env(force_sandboxed=True) if dag else operator.get_template_env()
    rendered_conn_id = jinja_env.from_string(profile_mapping.conn_id).render(context).strip()
    if not rendered_conn_id:
        raise CosmosValueError(
            f"conn_id {profile_mapping.conn_id!r} rendered to an empty string in task {operator.task_id!r}. "
            "Check that every variable in the template is defined."
        )
    rendered_profile_mapping = deepcopy(profile_mapping)
    rendered_profile_mapping.conn_id = rendered_conn_id
    return replace(profile_config, profile_mapping=rendered_profile_mapping)


def _read_target_sources_json(project_root: Path) -> dict[str, Any] | None:
    """Parse ``target/sources.json`` under ``project_root`` if the file exists."""
    path = project_root / "target" / "sources.json"
    if not path.is_file():
        return None
    try:
        result: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        return result
    except json.JSONDecodeError:
        logger.warning("Could not parse JSON from %s", path)
        return None


# TODO: Move all the OpenLineage-related code of this module into ``cosmos._openlineage``, in a separate PR.

# The following is related to the ability of Airflow to emit OpenLineage events
# This will decide if the method `get_openlineage_facets_on_complete` will be called by the Airflow OpenLineage listener or not
try:
    from airflow.providers.openlineage.extractors.base import OperatorLineage
except (ImportError, ModuleNotFoundError):
    try:
        from openlineage.airflow.extractors.base import OperatorLineage
    except (ImportError, ModuleNotFoundError):
        logger.warning("To enable emitting Openlineage events, install apache-airflow-providers-openlineage.")
        logger.debug(
            "Further details on lack of Openlineage Airflow provider:",
            stack_info=True,
        )

        @define
        class OperatorLineage:  # type: ignore[no-redef]
            inputs: list[str] = list()
            outputs: list[str] = list()
            run_facets: dict[str, str] = dict()
            job_facets: dict[str, str] = dict()


class AbstractDbtLocalBase(AbstractDbtBase):
    """
    Executes a dbt core cli command locally.

    :param profile_args: Arguments to pass to the profile. See
        :py:class:`cosmos.providers.dbt.core.profiles.BaseProfileMapping`.
    :param profile_config: ProfileConfig Object
    :param install_deps (deprecated): If true, install dependencies before running the command
    :param copy_dbt_packages: If true, copy pre-existing `dbt_packages` (before running dbt deps)
    :param callback: A callback function, or list of functions, called after a dbt run with a path to the dbt
        project directory. Each callback may also be given as a string import path (for example
        "cosmos.io.upload_to_aws_s3"), which is resolved at runtime. This makes it possible to set a callback
        per dbt node through meta.cosmos.operator_kwargs, where a function object cannot be expressed.
    :param manifest_filepath: The path to the user-defined Manifest file. It's "" by default.
    :param target_name: A name to use for the dbt target. If not provided, and no target is found
        in your project's dbt_project.yml, "cosmos_target" is used.
    :param should_store_compiled_sql: If true, store the compiled SQL in the compiled_sql rendered template.
    :param append_env: If True(default), inherits the environment variables
        from current process and then environment variable passed by the user will either update the existing
        inherited environment variables or the new variables gets appended to it.
        If False, only uses the environment variables passed in env params
        and does not inherit the current process environment.
    """

    template_fields: Sequence[str] = AbstractDbtBase.template_fields + ("compiled_sql", "freshness", "install_deps")  # type: ignore[operator]
    template_fields_renderers = {
        "compiled_sql": "sql",
        "freshness": "json",
    }
    # These template fields are populated by Cosmos at runtime; values supplied
    # via ``operator_args`` (or directly to the operator) would be silently
    # overwritten, so reject them at instantiation instead.
    _OUTPUT_ONLY_TEMPLATE_FIELDS: tuple[str, ...] = ("compiled_sql", "freshness")
    _process_log_line_callable: Callable[[str, Any], None] | None = None
    # The project directory of the dbt run whose assets are being emitted. ``register_dataset`` reads the asset event
    # metadata from it, so ``register_dataset`` and ``_handle_datasets`` keep their signatures for subclasses.
    _dbt_run_project_dir: Path | None = None

    @classmethod
    def _reject_output_only_template_fields(cls, kwargs: dict[str, Any]) -> None:
        forbidden = [f for f in cls._OUTPUT_ONLY_TEMPLATE_FIELDS if f in kwargs]
        if forbidden:
            names = ", ".join(repr(f) for f in forbidden)
            raise CosmosValueError(
                f"{names} {'is' if len(forbidden) == 1 else 'are'} output-only "
                "template field(s) populated by Cosmos at runtime; "
                "remove them from operator_args."
            )

    def __init__(
        self,
        task_id: str,
        profile_config: ProfileConfig,
        invocation_mode: InvocationMode | None = None,
        install_deps: bool | str = True,
        copy_dbt_packages: bool = settings.default_copy_dbt_packages,
        manifest_filepath: str = "",
        callback: str | Callable[..., Any] | list[str | Callable[..., Any]] | None = None,
        callback_args: dict[str, Any] | None = None,
        should_store_compiled_sql: bool = True,
        should_upload_compiled_sql: bool = False,
        append_env: bool = True,
        dbt_runner_callbacks: list[Callable] | None = None,  # type: ignore[type-arg]
        ai_config: AIConfig | None = None,
        **kwargs: Any,
    ) -> None:
        self.task_id = task_id
        self.profile_config = profile_config
        self.ai_config = ai_config
        # Set while an AI diagnosis runs, so ``on_kill`` can cancel it.
        self._ai_diagnosis_handle: DiagnosisHandle | None = None
        self.callback = callback
        self.callback_args = callback_args or {}
        self.compiled_sql = ""
        self.freshness = ""
        self._sources_json: dict[str, Any] | None = None
        self.should_store_compiled_sql = should_store_compiled_sql
        self.should_upload_compiled_sql = should_upload_compiled_sql
        self.openlineage_events_completes: list[RunEvent] = []
        self.invocation_mode = invocation_mode
        self._dbt_runner: dbtRunner | None = None
        self._dbt_runner_callbacks = dbt_runner_callbacks

        super().__init__(task_id=task_id, **kwargs)

        # For local execution mode, we're consistent with the LoadMode.DBT_LS command in forwarding the environment
        # variables to the subprocess by default. Although this behavior is designed for ExecuteMode.LOCAL and
        # ExecuteMode.VIRTUALENV, it is not desired for the other execution modes to forward the environment variables
        # as it can break existing DAGs.
        self.append_env = append_env

        # Preserve the raw value (including Jinja templated strings) so Airflow can render the template
        # field at execution time; the effective boolean is resolved by ``self._should_install_deps()``.
        # Skip the filesystem probe when deps are explicitly disabled to avoid extra per-task I/O at parse time.
        self._has_dependencies_file = install_deps is not False and has_non_empty_dependencies_file(
            Path(self.project_dir)
        )
        self.install_deps = install_deps if self._has_dependencies_file else False
        self.copy_dbt_packages = copy_dbt_packages

        self.manifest_filepath = manifest_filepath

    def _should_install_deps(self) -> bool:
        """Resolve the effective ``install_deps`` flag, normalizing a rendered template string to a bool."""
        if not self._has_dependencies_file:
            return False
        return resolve_templated_bool(self.install_deps)

    @cached_property
    def subprocess_hook(self) -> FullOutputSubprocessHook:
        """Returns hook for running the bash command."""
        return FullOutputSubprocessHook()

    @property
    def invoke_dbt(self) -> Callable[..., FullOutputSubprocessResult | dbtRunnerResult]:
        if self.invocation_mode == InvocationMode.SUBPROCESS:
            return self.run_subprocess
        elif self.invocation_mode == InvocationMode.DBT_RUNNER:
            return self.run_dbt_runner
        else:
            raise ValueError(f"Invalid invocation mode: {self.invocation_mode}")

    @property
    def handle_exception(self) -> Callable[..., None]:
        if self.invocation_mode == InvocationMode.SUBPROCESS:
            return self.handle_exception_subprocess
        elif self.invocation_mode == InvocationMode.DBT_RUNNER:
            return self.handle_exception_dbt_runner
        else:
            raise ValueError(f"Invalid invocation mode: {self.invocation_mode}")

    def _discover_invocation_mode(self) -> None:
        """Discovers the invocation mode based on the availability of dbtRunner for import. If dbtRunner is available, it will
        be used since it is faster than subprocess. If dbtRunner is not available, it will fall back to subprocess.
        This method is called at runtime to work in the environment where the operator is running.
        """
        if dbt_runner.is_available():
            self.invocation_mode = InvocationMode.DBT_RUNNER
            self.log.info("dbtRunner is available. Using dbtRunner for invoking dbt.")
        else:
            self.invocation_mode = InvocationMode.SUBPROCESS
            self.log.info("Could not import dbtRunner. Falling back to subprocess for invoking dbt.")

    def handle_exception_subprocess(self, result: FullOutputSubprocessResult) -> None:
        if self.skip_exit_code is not None and result.exit_code == self.skip_exit_code:
            raise AirflowSkipException(f"dbt command returned exit code {self.skip_exit_code}. Skipping.")
        elif result.exit_code != 0:
            self.log.error("\n".join(result.full_output))
            message = f"dbt command failed. The command returned a non-zero exit code {result.exit_code}."
            failure_details = extract_dbt_failure_details(result.full_output)
            if failure_details:
                message += " Details:\n" + "\n".join(failure_details)
            raise AirflowException(message)

    def handle_exception_dbt_runner(self, result: dbtRunnerResult) -> None:
        """dbtRunnerResult has an attribute `success` that is False if the command failed."""
        return dbt_runner.handle_exception_if_needed(result)

    def store_compiled_sql(self, tmp_project_dir: str, context: Context) -> None:
        """
        Takes the compiled SQL files from the dbt run and stores them in the compiled_sql rendered template.
        Gets called after every dbt run.
        """
        if not self.should_store_compiled_sql:
            return

        # Build a list of chunks and join once at the end. The previous implementation accumulated with `+=`,
        # which is O(n^2) in the total compiled output and was the largest per-task allocation for wide projects.
        parts: list[str] = []
        for folder_path, _, file_paths in os.walk(os.path.join(tmp_project_dir, "target")):
            for file_path in file_paths:
                if not file_path.endswith(".sql"):
                    continue

                compiled_sql_path = Path(os.path.join(folder_path, file_path))
                compiled_sql = compiled_sql_path.read_text(encoding="utf-8").strip()
                relative_path = str(compiled_sql_path.relative_to(tmp_project_dir))
                parts.append(f"-- {relative_path}\n{compiled_sql}")

        # Trailing .strip() preserves the previous behavior: if a compiled .sql file is empty,
        # its chunk ends with a trailing newline, which would otherwise leak to the last entry.
        self.compiled_sql = "\n\n".join(parts).strip()

    @staticmethod
    def _configure_remote_target_path() -> tuple[Path | ObjectStoragePath, str] | tuple[None, None]:
        """Configure the remote target path if it is provided."""
        if not remote_target_path:
            return None, None

        _configured_target_path = None

        target_path_str = str(remote_target_path)

        remote_conn_id = remote_target_path_conn_id
        if not remote_conn_id:
            target_path_schema = urlparse(target_path_str).scheme
            remote_conn_id = FILE_SCHEME_AIRFLOW_DEFAULT_CONN_ID_MAP.get(target_path_schema, None)
        if remote_conn_id is None:
            logger.info(
                "Remote target connection not set. Please, configure [cosmos][remote_target_path_conn_id] or set the environment variable AIRFLOW__COSMOS__REMOTE_TARGET_PATH_CONN_ID"
            )
            return None, None

        _configured_target_path = ObjectStoragePath(target_path_str, conn_id=remote_conn_id)

        if not _configured_target_path.exists():
            _configured_target_path.mkdir(parents=True, exist_ok=True)

        return _configured_target_path, remote_conn_id

    def _upload_sql_files(self, tmp_project_dir: str, resource_type: str) -> None:
        start_time = time.time()

        dest_target_dir, dest_conn_id = self._configure_remote_target_path()

        if not dest_target_dir:
            raise CosmosValueError("You're trying to upload SQL files, but the remote target path is not configured. ")

        dag_task_group_identifier = self.extra_context["dbt_dag_task_group_identifier"]
        run_id = self.extra_context["run_id"]

        source_run_dir = Path(tmp_project_dir) / f"target/{resource_type}"
        files = [str(file) for file in source_run_dir.rglob("*") if file.is_file()]
        for file_path in files:
            rel_path = os.path.relpath(file_path, source_run_dir)
            dest_file_path = _construct_dest_file_path(
                dest_target_dir, rel_path, dag_task_group_identifier, run_id, resource_type
            )
            dest_object_storage_path = ObjectStoragePath(dest_file_path, conn_id=dest_conn_id)
            dest_object_storage_path.parent.mkdir(parents=True, exist_ok=True)
            ObjectStoragePath(file_path).copy(dest_object_storage_path)
            self.log.debug("Copied %s to %s", file_path, dest_object_storage_path)

        elapsed_time = time.time() - start_time
        self.log.info("SQL files upload completed in %.2f seconds.", elapsed_time)

    def _upload_sql_files_xcom(self, context: Context, tmp_project_dir: str, resource_type: str) -> None:
        start_time = time.time()
        source_run_dir = Path(tmp_project_dir) / f"target/{resource_type}"
        files = [str(file) for file in source_run_dir.rglob("*") if file.is_file()]
        for file_path in files:
            sql_model_path = os.path.relpath(file_path, source_run_dir).lstrip("/")
            with open(file_path, encoding="utf-8") as f:
                sql_query = f.read()
            compressed_sql = zlib.compress(sql_query.encode("utf-8"))
            compressed_b64_sql = base64.b64encode(compressed_sql).decode("utf-8")
            context["ti"].xcom_push(key=_sanitize_xcom_key(sql_model_path), value=compressed_b64_sql)
            self.log.debug("SQL files %s uploaded to xcom.", sql_model_path)

        elapsed_time = time.time() - start_time
        self.log.info("SQL files upload to xcom completed in %.2f seconds.", elapsed_time)

    def _delete_sql_files(self) -> None:
        """Deletes the entire run-specific directory from the remote target."""
        dest_target_dir, dest_conn_id = self._configure_remote_target_path()
        if not dest_target_dir or not dest_conn_id:
            self.log.warning("Remote target path or connection ID not configured. Skipping deletion.")
            return

        dag_task_group_identifier = self.extra_context["dbt_dag_task_group_identifier"]
        run_id = self.extra_context["run_id"]
        run_dir_path_str = f"{str(dest_target_dir).rstrip('/')}/{dag_task_group_identifier}/{run_id}"
        run_dir_path = ObjectStoragePath(run_dir_path_str, conn_id=dest_conn_id)

        if run_dir_path.exists():
            run_dir_path.rmdir(recursive=True)
            self.log.info("Deleted remote run directory: %s", run_dir_path_str)
        else:
            self.log.debug("Remote run directory does not exist, skipping deletion: %s", run_dir_path_str)

    def store_freshness_json(self, tmp_project_dir: str, context: Context) -> None:
        """
        Takes the compiled sources.json file from the dbt source freshness and stores it in the freshness rendered template.
        Gets called after every dbt run / source freshness.
        """
        if not self.should_store_compiled_sql:
            return

        sources_json_path = Path(os.path.join(tmp_project_dir, "target", "sources.json"))
        if sources_json_path.exists():
            sources_json_content = sources_json_path.read_text(encoding="utf-8").strip()
            sources_data = json.loads(sources_json_content)
            formatted_sources_json = json.dumps(sources_data, indent=4)
            self.freshness = formatted_sources_json
        else:
            self.freshness = ""

    def _override_rtif(self, context: Context) -> None:
        if not self.should_store_compiled_sql:
            return

        if AIRFLOW_VERSION.major == _AIRFLOW3_MAJOR_VERSION:
            self.overwrite_rtif_after_execution = True
            return

        # Block to override the RTIFs in Airflow 2.x
        from airflow.utils.session import NEW_SESSION, provide_session

        @provide_session
        def _override_rtif_airflow_2_x(session: Session = NEW_SESSION) -> None:
            # need to refresh the rendered task field record in the db because Airflow only does this
            # before executing the task, not after
            from airflow.models.renderedtifields import RenderedTaskInstanceFields

            ti = context["ti"]

            if isinstance(
                ti, TaskInstance
            ):  # verifies ti is a TaskInstance in order to access and use the "task" field
                if TYPE_CHECKING:
                    assert ti.task is not None
                ti.task.template_fields = self.template_fields
                rtif = RenderedTaskInstanceFields(ti, render_templates=False)
                # delete the old records
                session.query(RenderedTaskInstanceFields).filter(
                    RenderedTaskInstanceFields.dag_id == self.dag_id,  # type: ignore[attr-defined]
                    RenderedTaskInstanceFields.task_id == self.task_id,
                    RenderedTaskInstanceFields.run_id == ti.run_id,
                    RenderedTaskInstanceFields.map_index == ti.map_index,
                ).delete()
                session.add(rtif)
            else:
                self.log.info("Warning: ti is of type TaskInstancePydantic. Cannot update template_fields.")

        _override_rtif_airflow_2_x()

    def run_subprocess(
        self, command: list[str], env: dict[str, str], cwd: str, **kwargs: Any
    ) -> FullOutputSubprocessResult:
        self.log.info("Trying to run the command:\n %s\nFrom %s", command, cwd)
        # Keep the Airflow DAGs folder off the dbt subprocess's PYTHONPATH so dbt's dbt_* plugin
        # discovery does not import (and crash on) DAG files. See https://github.com/astronomer/astronomer-cosmos/issues/1673
        env = remove_dags_folder_from_pythonpath(env)
        subprocess_result: FullOutputSubprocessResult = self.subprocess_hook.run_command(
            command=command,
            env=env,
            cwd=cwd,
            output_encoding=self.output_encoding,
            process_log_line=self._process_log_line_callable,
            **kwargs,
        )
        return subprocess_result

    def run_dbt_runner(self, command: list[str], env: dict[str, str], cwd: str, **kwargs: Any) -> dbtRunnerResult:
        """Invokes the dbt command programmatically."""
        if not dbt_runner.is_available():
            raise CosmosDbtRunError(
                "Could not import dbt core. Ensure that dbt-core is installed and available in the environment where the operator is running."
            )

        return dbt_runner.run_command(command, env, cwd, callbacks=self._dbt_runner_callbacks, **kwargs)

    def _cache_package_lockfile(self, tmp_project_dir: Path) -> None:
        project_dir = Path(self.project_dir)
        if is_cache_package_lockfile_enabled(project_dir):
            latest_package_lockfile = _get_latest_cached_package_lockfile(project_dir)
            if latest_package_lockfile:
                _copy_cached_package_lockfile_to_project(latest_package_lockfile, tmp_project_dir)

    def _read_run_sql_from_target_dir(self, tmp_project_dir: str, sql_context: dict[str, Any]) -> str:
        package_name = sql_context.get("package_name") or Path(self.project_dir).name
        sql_relative_path = sql_context["dbt_node_config"]["file_path"].split(package_name)[-1].lstrip("/")
        run_sql_path = Path(tmp_project_dir) / "target/run" / Path(package_name).name / sql_relative_path

        with run_sql_path.open("r") as sql_file:
            sql_content: str = sql_file.read()
        return sql_content

    def _clone_project(self, tmp_dir_path: Path) -> None:
        self.log.info(
            "Cloning project to writable temp directory %s from %s",
            tmp_dir_path,
            self.project_dir,
        )
        should_not_create_dbt_deps_symbolic_link = self._should_install_deps() or self.copy_dbt_packages
        create_symlinks(
            Path(self.project_dir), tmp_dir_path, ignore_dbt_packages=should_not_create_dbt_deps_symbolic_link
        )
        if self.copy_dbt_packages:
            self.log.info("Copying dbt packages to temporary folder.")
            copy_dbt_packages(Path(self.project_dir), tmp_dir_path)
            self.log.info("Completed copying dbt packages to temporary folder.")

        copy_manifest_file_if_exists(self.manifest_filepath, Path(tmp_dir_path))

    def _handle_partial_parse(self, tmp_dir_path: Path) -> None:
        if self.cache_dir is None:
            return
        latest_partial_parse = cache._get_latest_partial_parse(Path(self.project_dir), self.cache_dir)
        self.log.info("Partial parse is enabled and the latest partial parse file is %s", latest_partial_parse)
        if latest_partial_parse is not None:
            cache._copy_partial_parse_to_project(latest_partial_parse, tmp_dir_path)

    def _generate_dbt_flags(self, tmp_project_dir: str, profile_path: Path) -> list[str]:
        dbt_flags = [
            "--project-dir",
            str(tmp_project_dir),
            "--profiles-dir",
            str(profile_path.parent),
            "--profile",
            self.profile_config.profile_name,
            "--target",
            self.profile_config.target_name,
        ]
        # dbt 2 has no static parser: it rejects the flag with a "no longer supported" warning on every command, which
        # ``--warn-error`` turns into a failure.
        if self.invocation_mode == InvocationMode.DBT_RUNNER and not dbt_runner.is_dbt_v2():
            # PR #1484 introduced the use of dbtRunner during DAG parsing. As a result, invoking dbtRunner again
            # during task execution can lead to task hangs—especially on Airflow 2.x. Investigation revealed that
            # the issue stems from how dbtRunner handles static parsing. Cosmos copies the dbt project to temporary
            # directories, and the use of different temp paths between parsing and execution appears to interfere
            # with dbt's static parsing behavior. As a workaround, passing the --no-static-parser flag avoids these
            # hangs and ensures reliable task execution.
            dbt_flags.append("--no-static-parser")
        return dbt_flags

    def _install_dependencies(
        self, tmp_dir_path: Path, flags: list[str], env: dict[str, str | bytes | os.PathLike[Any]]
    ) -> None:
        deps_command = [self.dbt_executable_path, "deps"] + flags

        for filename in DBT_DEPENDENCIES_FILE_NAMES:
            filepath = tmp_dir_path / filename
            if filepath.is_file():
                self.log.debug("Checking for the %s dependencies file.", str(filename))
                self.log.debug("Contents of the <%s> dependencies file:\n %s", str(filepath), str(filepath.read_text()))

        result = self.invoke_dbt(command=deps_command, env=env, cwd=tmp_dir_path)
        self._handle_dbt_deps_result(result)

    def _handle_dbt_deps_result(self, result: FullOutputSubprocessResult | dbtRunnerResult) -> None:
        """Fail on any ``dbt deps`` error, ignoring ``skip_exit_code``, so dbt never runs with outdated packages."""
        if isinstance(result, FullOutputSubprocessResult):
            if result.exit_code == 0:
                return
            self.log.error("\n".join(result.full_output))
            message = f"dbt deps failed with exit code {result.exit_code}, so the dbt command was not run."
            failure_details = extract_dbt_failure_details(result.full_output)
            if failure_details:
                message += " Details:\n" + "\n".join(failure_details)
            raise AirflowException(message)
        if not result.success:
            cause = f": {result.exception}" if result.exception else "."
            raise CosmosDbtRunError(f"dbt deps failed, so the dbt command was not run{cause}")

    @staticmethod
    def _mock_dbt_adapter(async_context: dict[str, Any] | None) -> None:
        if not async_context:
            raise CosmosValueError("`async_context` is necessary for running the model asynchronously")
        if "profile_type" not in async_context:
            raise CosmosValueError("`profile_type` needs to be specified in `async_context` when running as async")
        profile_type = async_context["profile_type"]
        module_path = f"cosmos.operators._asynchronous.{profile_type}"
        method_name = f"_mock_{profile_type}_adapter"
        mock_adapter_callable = load_method_from_module(module_path, method_name)
        mock_adapter_callable()

    def _handle_datasets(self, context: Context) -> None:
        inlets = self.get_datasets("inputs")
        outlets = self.get_datasets("outputs")
        self.log.info("Inlets: %s", inlets)
        self.log.info("Outlets: %s", outlets)
        self.register_dataset(inlets, outlets, context)
        # A watcher consumer that builds its node itself emits from here first; it must not add these assets again.
        self._emitted_outlet_uris = {outlet.uri for outlet in outlets}

        if settings.enable_uri_xcom and (uris := [outlet.uri for outlet in outlets]):
            context["ti"].xcom_push(key="uri", value=uris)
            self.log.info("Pushed outlet URI(s) to XCom: %s", uris)

    def _update_partial_parse_cache(self, tmp_dir_path: Path) -> None:
        if self.cache_dir is None:
            return
        partial_parse_file = get_partial_parse_path(tmp_dir_path)
        if partial_parse_file.exists():
            cache._update_partial_parse_cache(partial_parse_file, self.cache_dir)

    def _push_run_results_to_xcom(self, tmp_project_dir: str, context: Context) -> None:
        run_results_path = Path(tmp_project_dir) / "target" / "run_results.json"
        if not run_results_path.is_file():
            raise AirflowException(f"run_results.json not found at {run_results_path}")

        try:
            with run_results_path.open() as fp:
                raw = json.load(fp)
        except json.JSONDecodeError as exc:
            raise AirflowException("Invalid JSON in run_results.json") from exc
        self.log.debug("Loaded run results from %s", run_results_path)

        compressed = base64.b64encode(zlib.compress(json.dumps(raw).encode())).decode()
        context["ti"].xcom_push(key="run_results", value=compressed)

        self.log.info("Pushed run results to XCom")

    def _handle_post_execution(
        self, tmp_project_dir: str, context: Context, push_run_results_to_xcom: bool = False
    ) -> None:
        self.store_freshness_json(tmp_project_dir, context)
        self.store_compiled_sql(tmp_project_dir, context)
        self._override_rtif(context)

        if self.should_upload_compiled_sql:
            self._upload_sql_files(tmp_project_dir, "compiled")

        if push_run_results_to_xcom:
            self._push_run_results_to_xcom(tmp_project_dir, context)

        if self.callback:
            self.callback_args.update({"context": context})
            callbacks = self.callback if isinstance(self.callback, list) else [self.callback]
            for callback_fn in callbacks:
                self._resolve_callback(callback_fn)(tmp_project_dir, **self.callback_args)

    @staticmethod
    def _resolve_callback(callback: str | Callable[..., Any]) -> Callable[..., Any]:
        """Resolve a callback given as a string import path into a callable. Callables are returned as-is."""
        if not isinstance(callback, str):
            return callback
        if "." not in callback:
            raise CosmosValueError(
                f"Invalid callback import path {callback!r}. Use a full import path, "
                f"for example 'cosmos.io.upload_to_aws_s3'."
            )
        module_path, method_name = callback.rsplit(".", 1)
        resolved = load_method_from_module(module_path, method_name)
        if not callable(resolved):
            raise CosmosValueError(f"Callback {callback!r} did not resolve to a callable.")
        return resolved

    def _handle_async_execution(self, tmp_project_dir: str, context: Context, async_context: dict[str, Any]) -> None:
        if settings.enable_setup_async_task:
            if settings.upload_sql_to_xcom:
                self._upload_sql_files_xcom(context, tmp_project_dir, "run")
            else:
                self._upload_sql_files(tmp_project_dir, "run")
        else:
            sql = self._read_run_sql_from_target_dir(tmp_project_dir, async_context)
            profile_type = async_context["profile_type"]
            module_path = f"cosmos.operators._asynchronous.{profile_type}"
            method_name = f"_configure_{profile_type}_async_op_args"
            async_op_configurator = load_method_from_module(module_path, method_name)
            async_op_configurator(self, sql=sql)
            async_context["async_operator"].execute(self, context)

    def _handle_exception_and_diagnose(self, result: Any, tmp_project_dir: str, context: Context) -> None:
        """
        Raise the dbt failure, if any, enriched with an AI diagnosis when ``AIConfig`` asks for it.

        This runs while the temporary project is still there, so the diagnosis can read the dbt artifacts. The
        original exception is re-raised, with the diagnosis added after its message, so its type, traceback and the
        failing node details come first, as the retry policies and callbacks expect.
        """
        try:
            self.handle_exception(result)
        except AirflowSkipException:
            raise
        except (AirflowException, CosmosDbtRunError) as exc:  # the subprocess and the dbt runner invocation modes
            ai_config = self.ai_config
            try:
                if ai_config and ai_config.diagnose_on_failure and self._is_last_attempt(context):
                    self._append_ai_diagnosis(ai_config, exc, result, tmp_project_dir)
            except AirflowTaskTimeout:
                # ``execution_timeout`` is a ``BaseException``. The task failed because of dbt, so callbacks should see
                # that and not a timeout of the diagnosis.
                self.log.warning("execution_timeout was reached during the AI diagnosis; raising the dbt error.")
            except Exception:
                # Deliberately broad. The diagnosis handles the failures it expects, so this is a bug in Cosmos, a
                # version of the provider it doesn't support, or an error of the model SDK that has no common base
                # class, such as the ``DefaultCredentialsError`` of Google or the ``NoCredentialsError`` of boto. Log it
                # loudly, but never let it replace the dbt failure.
                self.log.error(
                    "AI diagnosis failed unexpectedly (see the error below: a bug, an unsupported provider version "
                    "or a credentials error of the model SDK); falling back to the standard error message.",
                    exc_info=True,
                )
            finally:
                self._ai_diagnosis_handle = None
            raise

    def _is_last_attempt(self, context: Context) -> bool:
        """Diagnose only on the final attempt: every attempt would pay for an LLM call, and retries may fix it."""
        task_instance = context.get("ti")
        try_number = getattr(task_instance, "try_number", None)
        max_tries = getattr(task_instance, "max_tries", None)
        if not (isinstance(try_number, int) and isinstance(max_tries, int)):
            return True
        # Same rule Airflow uses to decide whether a failed task is retried.
        if try_number <= max_tries:
            self.log.info(
                "Skipping AI diagnosis: attempt %s of %s, the task will be retried.", try_number, max_tries + 1
            )
            return False
        return True

    def _append_ai_diagnosis(self, ai_config: AIConfig, exc: Exception, result: Any, tmp_project_dir: str) -> None:
        """Add the AI diagnosis to the message of ``exc``."""
        try:
            # Imported only here: ``cosmos.ai`` needs pydantic, which Airflow 2 and Cosmos themselves don't require.
            from cosmos.ai.context import build_failure_context
            from cosmos.ai.diagnostics import DiagnosisHandle, diagnose_dbt_failure, redact
        except ImportError:
            self.log.warning(
                "AI diagnosis requires pydantic and apache-airflow-providers-common-ai>=1.0.0; skipping. "
                "Install them with: pip install 'astronomer-cosmos[ai]'",
                exc_info=True,
            )
            return

        output = "\n".join(getattr(result, "full_output", [])) or str(exc)
        self._ai_diagnosis_handle = DiagnosisHandle()
        diagnosis = diagnose_dbt_failure(
            ai_config=ai_config,
            profile_config=self.profile_config,
            failure_context=build_failure_context(
                tmp_project_dir, output, ai_config, lambda text: redact(text, ai_config)
            ),
            handle=self._ai_diagnosis_handle,
        )
        if diagnosis and exc.args and isinstance(exc.args[0], str):
            exc.args = (f"{exc.args[0]}\n\n{diagnosis}", *exc.args[1:])

    def run_command(  # noqa: C901
        self,
        cmd: list[str],
        env: dict[str, str | bytes | os.PathLike[Any]],
        context: Context,
        run_as_async: bool = False,
        async_context: dict[str, Any] | None = None,
        push_run_results_to_xcom: bool = False,
    ) -> FullOutputSubprocessResult | dbtRunnerResult | str:
        """
        Copies the dbt project to a temporary directory and runs the command.
        """
        if not self.invocation_mode:
            self._discover_invocation_mode()

        if self.extra_context.get("run_id") is None:
            self.extra_context["run_id"] = context["run_id"]

        with tempfile.TemporaryDirectory() as tmp_project_dir:
            tmp_dir_path = Path(tmp_project_dir)
            env = {k: str(v) for k, v in env.items()}

            with environ(env):
                self._clone_project(tmp_dir_path)

            if self.partial_parse:
                self._handle_partial_parse(tmp_dir_path)

            with self.profile_config.ensure_profile() as profile_values:
                profile_path, env_vars = profile_values
                env.update(env_vars)
                self.log.debug("Using environment variables keys: %s", env.keys())

                flags = self._generate_dbt_flags(tmp_project_dir, profile_path)

                self._cache_package_lockfile(tmp_dir_path)
                if self._should_install_deps():
                    self._install_dependencies(
                        tmp_dir_path, flags + self._process_global_flag("--vars", self.vars), env
                    )

                if run_as_async and not settings.enable_setup_async_task:
                    self._mock_dbt_adapter(async_context)

                full_cmd = cmd + flags
                result = self.invoke_dbt(
                    command=full_cmd,
                    env=env,
                    cwd=tmp_project_dir,
                    context=context,
                )
                if context.get("_check_source_freshness"):
                    self._sources_json = _read_target_sources_json(tmp_dir_path)
                    self.handle_exception(result)
                    return result
                processor_available = self.calculate_openlineage_events_completes(env, tmp_dir_path, full_cmd)
                if processor_available and AIRFLOW_VERSION.major < _AIRFLOW3_MAJOR_VERSION:
                    # Airflow 3 does not support associating 'openlineage_events_completes' with task_instance,
                    # in that case we're storing as self.openlineage_events_completes
                    context["task_instance"].openlineage_events_completes = self.openlineage_events_completes  # type: ignore[attr-defined]

                if resolve_templated_bool(self.emit_datasets):
                    self._dbt_run_project_dir = tmp_dir_path
                    try:
                        self._handle_datasets(context)
                    finally:
                        self._dbt_run_project_dir = None

                if self.partial_parse:
                    self._update_partial_parse_cache(tmp_dir_path)

                self._handle_post_execution(tmp_project_dir, context, push_run_results_to_xcom)
                self._handle_exception_and_diagnose(result, tmp_project_dir, context)

                if run_as_async and async_context:
                    self._handle_async_execution(tmp_project_dir, context, async_context)

                return result

    @staticmethod
    def _get_dbt_local_artifact_processor() -> Any:
        """
        Lazily import and return the ``DbtLocalArtifactProcessor`` class, or ``None`` when it is unavailable.

        The import is deferred (not done at module load) to avoid pulling the heavy OpenLineage client into the
        long-lived scheduler/dag-processor at DAG parse time; it only loads when a local dbt task actually emits
        lineage. ``ImportError`` (the superclass of ``ModuleNotFoundError``) is treated as "unavailable", which also
        covers a present-but-broken package whose import fails due to missing transitive dependencies.
        """
        try:
            from openlineage.common.provider.dbt.local import DbtLocalArtifactProcessor

            return DbtLocalArtifactProcessor
        except ImportError:  # pragma: no cover
            # Exercised only when ``openlineage-integration-common`` is absent/broken, which CI always installs.
            return None

    @staticmethod
    def _openlineage_requires_profiles_dir_in_run_results() -> bool:
        """
        Return whether the installed ``openlineage-integration-common`` requires ``args.profiles_dir`` in ``run_results.json``.

        1.43.0 and older read it without a fallback; 1.44.0 and later catch the ``KeyError`` and use the
        ``--profiles-dir`` lookup. An unknown version is treated as requiring it.
        """
        try:
            return Version(version("openlineage-integration-common")) < Version("1.44.0")
        except (PackageNotFoundError, InvalidVersion):
            return True

    @staticmethod
    def _openlineage_names_datasets_after_model_name() -> bool:
        """
        Return whether the installed ``openlineage-integration-common`` names model datasets after the dbt ``name``.

        1.37.0 and older use the ``name`` of models, seeds and snapshots, which leaves out the version suffix of
        versioned models and ignores custom aliases; 1.38.0 and later use the ``alias``, which is the relation dbt
        materializes. An unknown version is treated as using the ``name``.
        """
        try:
            return Version(version("openlineage-integration-common")) < Version("1.38.0")
        except (PackageNotFoundError, InvalidVersion):
            return True

    @staticmethod
    def _name_openlineage_datasets_after_alias(openlineage_processor: Any) -> None:
        """
        Make ``openlineage-integration-common`` 1.37.0 or older processor name model datasets after the dbt ``alias``.

        The processor names the dataset of a model, seed or snapshot with the ``name`` of its manifest node, so a
        versioned model ``stg_users`` materialized as ``stg_users_v1`` gets the dataset ``stg_users`` (#2525). The
        processor reads the manifest with ``get_dbt_metadata``; this wraps it on the instance so that each of these
        nodes has its ``alias`` as ``name``. Nodes are matched by ``unique_id``, so several versions of one model keep
        separate datasets. Sources have no alias and keep their ``name``. The manifest file is not changed.
        """
        get_dbt_metadata = openlineage_processor.get_dbt_metadata

        def get_dbt_metadata_with_aliases() -> Any:
            manifest, *other_metadata = get_dbt_metadata()
            nodes: dict[str, Any] = {}

            for unique_id, node in manifest.get("nodes", {}).items():
                if unique_id.startswith(("model.", "seed.", "snapshot.")) and node.get("alias"):
                    node = {**node, "name": node["alias"]}

                nodes[unique_id] = node

            return {**manifest, "nodes": nodes}, *other_metadata

        openlineage_processor.get_dbt_metadata = get_dbt_metadata_with_aliases

    @staticmethod
    def _add_missing_profiles_dir_to_run_results(run_results_path: Any, dbt_command_line: list[str] | None) -> None:
        """
        Add ``args.profiles_dir`` to ``run_results.json`` when dbt did not write it.

        dbt 2 (dbt-oss) leaves ``profiles_dir`` out of the run results ``args``. ``openlineage-integration-common``
        1.43.0 and older read it without a fallback, so the ``KeyError`` left the task with no inlets or outlets;
        1.44.0 and later use the same ``--profiles-dir`` lookup instead.

        Only called when dbt 2 is installed in the Airflow environment (``is_dbt_v2``) and the library needs it
        (``_openlineage_requires_profiles_dir_in_run_results``). ``is_dbt_v2`` does not inspect
        ``dbt_executable_path``: a dbt 2 executable next to a dbt 1.x environment is not covered, and the dbt Fusion
        binary used with a dbt 2 environment is. The directory is the one passed with ``--profiles-dir`` (the last
        occurrence, as dbt 1.x does) or ``DBT_PROFILES_DIR``; nothing is added when neither is set. The file is in the
        temporary project directory of the task.
        """
        if not isinstance(run_results_path, (str, os.PathLike)):
            return
        # The executable (and other items) can be a ``Path``, as in the watcher producer's command.
        command = [str(argument) for argument in dbt_command_line or []]
        profiles_dir = os.environ.get("DBT_PROFILES_DIR")
        for index, argument in enumerate(command):
            if argument == "--profiles-dir" and index + 1 < len(command):
                profiles_dir = command[index + 1]
            elif argument.startswith("--profiles-dir="):
                profiles_dir = argument.split("=", 1)[1]
        if not profiles_dir:
            return
        try:
            run_results = json.loads(Path(run_results_path).read_text())
            args = run_results.get("args")
            if not isinstance(args, dict) or "profiles_dir" in args:
                return
            args["profiles_dir"] = profiles_dir
            Path(run_results_path).write_text(json.dumps(run_results))
        except (OSError, ValueError):
            logger.debug("Unable to add profiles_dir to %s", run_results_path, exc_info=True)

    def calculate_openlineage_events_completes(
        self,
        env: dict[str, str | os.PathLike[Any] | bytes],
        project_dir: Path,
        dbt_command_line: list[str] | None = None,
    ) -> bool:
        """
        Use openlineage-integration-common to extract lineage events from the artifacts generated after running the dbt
        command. Relies on the following files:
        * profiles
        * {project_dir}/target/manifest.json
        * {project_dir}/target/run_results.json

        Stores the extracted RunEvents on ``self.openlineage_events_completes``. Returns ``True`` when the OpenLineage
        processor is available (parsing was attempted; individual parse failures are caught and logged), and ``False``
        without doing any work when ``openlineage-integration-common`` is unavailable.
        """
        self.openlineage_events_completes = []
        try:
            DbtLocalArtifactProcessor = self._get_dbt_local_artifact_processor()
            if DbtLocalArtifactProcessor is None:  # pragma: no cover
                # Reached only when ``openlineage-integration-common`` is unavailable, which CI always installs.
                self.log.debug("openlineage-integration-common is unavailable; skipping OpenLineage event parsing.")
                return False

            processor_kwargs: dict[str, Any] = dict(
                producer=OPENLINEAGE_PRODUCER,
                job_namespace=settings.LINEAGE_NAMESPACE,
                project_dir=project_dir,
                profile_name=self.profile_config.profile_name,
                target=self.profile_config.target_name,
            )
            sig = inspect.signature(DbtLocalArtifactProcessor.__init__)
            if "dbt_command_line" in sig.parameters and dbt_command_line is not None:
                processor_kwargs["dbt_command_line"] = dbt_command_line
            # DbtLocalArtifactProcessor reads environment variables only from ``os.environ``, so set them while parsing.
            with environ(env):
                openlineage_processor = DbtLocalArtifactProcessor(**processor_kwargs)
                # Do not raise exception if a command is unsupported, following the openlineage-dbt processor:
                # https://github.com/OpenLineage/OpenLineage/blob/bdcaf828ebc117e0e5ffc5fab44ff8886eb7836b/integration/common/openlineage/common/provider/dbt/processor.py#L141
                openlineage_processor.should_raise_on_unsupported_command = False
                # Name OL datasets after alias (if openlineage-integration-common < 1.38.0)
                if self._openlineage_names_datasets_after_model_name():
                    self._name_openlineage_datasets_after_alias(openlineage_processor)
                if dbt_runner.is_dbt_v2() and self._openlineage_requires_profiles_dir_in_run_results():
                    self._add_missing_profiles_dir_to_run_results(
                        getattr(openlineage_processor, "run_result_path", None), dbt_command_line
                    )
                events = openlineage_processor.parse()
            # Failed and skipped dbt tests are FAIL and ABORT events; older versions may lack these attributes.
            parsed_events = [
                *events.completes,
                *(getattr(events, "fails", None) or []),
                *(getattr(events, "aborts", None) or []),
            ]
        except (FileNotFoundError, NotImplementedError, ValueError, KeyError, jinja2.exceptions.UndefinedError):
            self.log.debug("Unable to parse OpenLineage events", exc_info=True)
        except Exception:
            # Lineage must never fail the task.
            self.log.warning("Unable to parse OpenLineage events", exc_info=True)
        else:
            self.openlineage_events_completes = parsed_events
        return True

    def get_datasets(self, source: Literal["inputs", "outputs"]) -> list[Asset]:
        """
        Use openlineage-integration-common to extract lineage events from the artifacts generated after running the dbt
        command. Relies on the following files:
        * profiles
        * {project_dir}/target/manifest.json
        * {project_dir}/target/run_results.json

        Return a list of Dataset URIs (strings).
        """
        uris = []

        # Build all URIs through one builder so the Airflow 3 URI migration warning is logged
        # once for this call instead of once per dataset (#2778).
        build_uri = make_dataset_uri_builder()
        for completed in self.openlineage_events_completes:
            for output in getattr(completed, source):
                uris.append(build_uri(output.namespace, output.name))
        self.log.debug("URIs to be converted to Asset: %s", uris)

        # Several dbt nodes can share a dataset, and the Assets carry only the URI: create each one once.
        assets = [Asset(uri) for uri in dict.fromkeys(uris)]

        return assets

    def _get_outlet_extras(self, project_dir: Path) -> dict[str, dict[str, Any]]:
        """Asset event ``extra`` of the outlets of this run, by URI, from the dbt ``run_results.json``.

        Like the OpenLineage parsing, this must never fail the task: on any error the assets are emitted without it.
        """
        try:
            node_config = self.extra_context.get("dbt_node_config") or {}
            materialization = (node_config.get("config") or {}).get("materialized")
            materializations = {node_config["unique_id"]: materialization} if materialization else None
            extras_by_relation = get_asset_event_extras_from_run_results(
                project_dir / "target" / "run_results.json", materializations
            )
            outlet_extras = {}
            for completed in self.openlineage_events_completes:
                for output in completed.outputs:
                    extra = extras_by_relation.get(output.name.lower())
                    if not extra:
                        self.log.debug(
                            "No successful dbt run result for %s; its asset event has no metadata.", output.name
                        )
                        continue
                    # Key by the URI Airflow keeps, e.g. ``duckdb:///`` becomes ``duckdb:/``.
                    uri = Asset(construct_dataset_uri(output.namespace, output.name, warn_uri_migration=False)).uri
                    outlet_extras[uri] = extra
        except Exception:
            self.log.warning(
                "Unable to read dbt metadata for the asset events; emitting them without it.", exc_info=True
            )
            return {}
        return outlet_extras

    def register_dataset(self, new_inlets: list[Asset], new_outlets: list[Asset], context: Context) -> None:
        """
        Register a list of datasets as outlets of the current task, when possible.

        Thin wrapper around ``cosmos.dataset.register_dataset_on_task`` so other
        execution modes (e.g. ``WATCHER_KUBERNETES``) can reuse the same logic
        without inheriting from this operator.
        """
        from cosmos.dataset import register_dataset_on_task

        project_dir = self._dbt_run_project_dir
        outlet_extras = (
            self._get_outlet_extras(project_dir) if project_dir and AIRFLOW_VERSION.major >= 3 and new_outlets else None
        )
        register_dataset_on_task(self, list(new_inlets), list(new_outlets), context, outlet_extras)

    def get_openlineage_facets_on_complete(self, task_instance: TaskInstance) -> OperatorLineage:
        """
        Collect the input, output, job and run facets for this operator.
        It relies on the calculate_openlineage_events_completes having being called before.

        This method is called by Openlineage even if `execute` fails, because `get_openlineage_facets_on_failure`
        is not implemented.
        """

        inputs = []
        outputs = []
        run_facets: dict[str, Any] = {}
        job_facets: dict[str, Any] = {}

        openlineage_events_completes = None
        if hasattr(self, "openlineage_events_completes"):
            openlineage_events_completes = self.openlineage_events_completes
        elif hasattr(task_instance, "openlineage_events_completes"):
            openlineage_events_completes = task_instance.openlineage_events_completes
        else:
            self.log.info("Unable to emit OpenLineage events due to lack of data.")

        if openlineage_events_completes is not None:
            events = openlineage_events_completes
            # Several dbt nodes can share a dataset: report it once.
            inputs = merge_datasets(input_ for event in events for input_ in event.inputs)
            outputs = merge_datasets(output for event in events for output in event.outputs)
            for event in events:
                # TODO: Per-node facets (e.g. ``sql``, ``dbt_node``) are overwritten when a task covers several dbt
                #  nodes; how to handle this is still open, especially in WATCHER mode.
                run_facets = {**run_facets, **event.run.facets}
                job_facets = {**job_facets, **event.job.facets}
            test_run_facets = [event.run.facets["test"] for event in events if "test" in event.run.facets]
            if len(test_run_facets) > 1:
                run_facets["test"] = merge_test_run_facets(test_run_facets)
        else:
            self.log.info("Unable to emit OpenLineage events due to lack of dependencies or data.")

        return OperatorLineage(
            inputs=inputs,
            outputs=outputs,
            run_facets=run_facets,
            job_facets=job_facets,
        )

    def build_and_run_cmd(
        self,
        context: Context,
        cmd_flags: list[str] | None = None,
        run_as_async: bool = False,
        async_context: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> FullOutputSubprocessResult | dbtRunnerResult:
        # If this is an async run and we're using the setup task, make sure to include the full_refresh flag if set
        if run_as_async and settings.enable_setup_async_task and getattr(self, "full_refresh", False):
            if cmd_flags is None:
                cmd_flags = []
            if "--full-refresh" not in cmd_flags:
                cmd_flags.append("--full-refresh")

        self.invoke_interceptors(context)
        dbt_cmd, env = self.build_cmd(context=context, cmd_flags=cmd_flags)
        dbt_cmd = dbt_cmd or []
        result = self.run_command(
            cmd=dbt_cmd,
            env=env,
            context=context,
            run_as_async=run_as_async,
            async_context=async_context,
            push_run_results_to_xcom=kwargs.get("push_run_results_to_xcom", False),
        )
        return result

    def _cancel_ai_diagnosis(self) -> None:
        """Cancel the AI diagnosis in flight, if any. Operators that override ``on_kill`` must call it."""
        if self._ai_diagnosis_handle is not None:
            self._ai_diagnosis_handle.cancel()

    def on_kill(self) -> None:
        self._cancel_ai_diagnosis()
        if self.invocation_mode == InvocationMode.SUBPROCESS:
            if self.cancel_query_on_kill:
                self.subprocess_hook.send_sigint()
            else:
                self.subprocess_hook.send_sigterm()


class DbtLocalBaseOperator(AbstractDbtLocalBase, BaseOperator):
    template_fields: Sequence[str] = AbstractDbtLocalBase.template_fields

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: C901
        # In PR #1474, we refactored cosmos.operators.base.AbstractDbtBase to remove its inheritance from BaseOperator
        # and eliminated the super().__init__() call. This change was made to resolve conflicts in parent class
        # initializations while adding support for ExecutionMode.AIRFLOW_ASYNC. Operators under this mode inherit
        # Airflow provider operators that enable deferrable SQL query execution. Since super().__init__() was removed
        # from AbstractDbtBase and different parent classes require distinct initialization arguments, we explicitly
        # initialize them (including the BaseOperator) here by segregating the required arguments for each parent class.
        # ``compiled_sql`` and ``freshness`` are template fields populated by
        # Cosmos at runtime, not constructor arguments. They are not part of any
        # __init__ signature, so the argspec-based segregation below silently
        # drops them. Reject them up front, before that split, so the misuse
        # fails fast with a clear message.
        self._reject_output_only_template_fields(kwargs)

        base_kwargs = {}
        operator_kwargs = {}
        operator_args = {*inspect.signature(BaseOperator.__init__).parameters.keys()}

        default_args = kwargs.get("default_args", {})

        for arg in operator_args:
            try:
                operator_kwargs[arg] = kwargs[arg]
            except KeyError:
                pass

        for arg in {
            *inspect.getfullargspec(AbstractDbtBase.__init__).args,
            *inspect.getfullargspec(AbstractDbtLocalBase.__init__).args,
        }:
            try:
                base_kwargs[arg] = kwargs[arg]
            except KeyError:
                try:
                    base_kwargs[arg] = default_args[arg]
                except KeyError:
                    pass

        AbstractDbtLocalBase.__init__(self, **base_kwargs)
        if AIRFLOW_VERSION.major < _AIRFLOW3_MAJOR_VERSION:
            if kwargs.get("emit_datasets", settings.emit_assets) and settings.enable_dataset_alias:
                from airflow.datasets import Dataset, DatasetAlias
                from airflow.models.dataset import DatasetAliasModel

                dag_id = kwargs.get("dag")
                task_group_id = kwargs.get("task_group")

                # issue-1591: Handle passed-in outlets when enable_dataset_alias is True
                outlets: list[DatasetAlias] = []

                for outlet in kwargs.get("outlets", []):
                    if isinstance(outlet, DatasetAlias):
                        outlets.append(outlet)  # Keep as-is

                    # Handle Datasets
                    elif isinstance(outlet, Dataset):
                        dataset_alias_name = outlet.uri
                        outlets.append(DatasetAlias(name=dataset_alias_name))

                    # Handle DatasetAliasModel, which is not JSON serializable in Airflow 2
                    elif isinstance(outlet, DatasetAliasModel):
                        dataset_alias_name = outlet.name
                        outlets.append(DatasetAlias(name=dataset_alias_name))

                    else:
                        self.log.warning(f"Unknown outlet type {outlet}")  # Otherwise, pass

                operator_kwargs["outlets"] = outlets + [
                    DatasetAlias(name=get_dataset_alias_name(dag_id, task_group_id, self.task_id))
                ]

        if "task_id" in operator_kwargs:
            operator_kwargs.pop("task_id")
        BaseOperator.__init__(self, task_id=self.task_id, **operator_kwargs)

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        # Mapped tasks render through this method, not through render_template_fields.
        super()._do_render_template_fields(parent, template_fields, context, jinja_env, seen_oids)
        if parent is self and self.profile_config is not None:
            self.profile_config = render_templated_conn_id(self, self.profile_config, context)


class DbtBuildLocalOperator(DbtBuildMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core build command.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields + DbtBuildMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, on_warning_callback: Callable[..., Any] | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.on_warning_callback = on_warning_callback
        self.extract_issues: Callable[..., tuple[list[str], list[str]]]

    def _handle_warnings(self, result: FullOutputSubprocessResult | dbtRunnerResult, context: Context) -> None:
        """
         Handles warnings by extracting log issues, creating additional context, and calling the
         on_warning_callback with the updated context.

        :param result: The result object from the build and run command.
        :param context: The original airflow context in which the build and run command was executed.
        """
        if self.invocation_mode == InvocationMode.SUBPROCESS:
            self.extract_issues = extract_freshness_warn_msg
        elif self.invocation_mode == InvocationMode.DBT_RUNNER:
            self.extract_issues = dbt_runner.extract_message_by_status

        test_names, test_results = self.extract_issues(result)

        warning_context = dict(context)
        warning_context["test_names"] = test_names
        warning_context["test_results"] = test_results

        self.on_warning_callback and self.on_warning_callback(warning_context)

    def execute(self, context: Context, **kwargs: Any) -> None:
        result = self.build_and_run_cmd(context=context, cmd_flags=self.add_cmd_flags(), **kwargs)
        if self.on_warning_callback:
            self._handle_warnings(result, context)


class DbtLSLocalOperator(DbtLSMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core ls command.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtSeedLocalOperator(DbtSeedMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core seed command.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields + DbtSeedMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)

    def execute(self, context: Context, **kwargs: Any) -> None:
        # When SeedRenderingBehavior.WHEN_SEED_CHANGES is active (flagged at render time in
        # create_task_metadata), skip running `dbt seed` if the seed's content is unchanged since the
        # last successful run. We delegate the actual run to the base execute() so extra_context
        # merging, debug-mode memory tracking and **kwargs forwarding are preserved. A `--full-refresh`
        # request always runs the seed, bypassing change detection.
        extra_context = self.extra_context or {}
        if not extra_context.get("should_run_if_seed_changed") or self._is_full_refresh():
            super().execute(context, **kwargs)
            return

        node_config = extra_context.get("dbt_node_config") or {}
        dag_task_group_identifier = extra_context.get("dbt_dag_task_group_identifier")
        unique_id = node_config.get("unique_id")
        current_seed_checksum = node_config.get("checksum")

        # Change detection needs the seed's current checksum and a scope (DAG/task-group + seed) to store it
        # under. When both are available, skip the run if the checksum matches the last successful run;
        # otherwise fall back to always running the seed (change detection is best-effort).
        if current_seed_checksum and dag_task_group_identifier and unique_id:
            last_run_seed_checksum = get_cache_seed_checksum(dag_task_group_identifier, unique_id)
            should_run = last_run_seed_checksum != current_seed_checksum
            if not should_run:
                # Return successfully (do NOT raise AirflowSkipException) so downstream models that depend
                # on the seed are not skip-propagated by the default trigger rule.
                self.log.info("Seed `%s` is unchanged since its last successful run; skipping `dbt seed`.", unique_id)
                return
            super().execute(context, **kwargs)
            store_cache_seed_checksum(dag_task_group_identifier, unique_id, current_seed_checksum)
            return

        super().execute(context, **kwargs)

    def _is_full_refresh(self) -> bool:
        """Return whether --full-refresh is requested, mirroring DbtSeedMixin.add_cmd_flags handling."""
        return resolve_templated_bool(self.full_refresh)


class DbtSnapshotLocalOperator(DbtSnapshotMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core snapshot command.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtSourceLocalOperator(DbtSourceMixin, DbtLocalBaseOperator):
    """
    Executes a dbt source freshness command.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields

    def __init__(self, *args: Any, on_warning_callback: Callable[..., Any] | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.on_warning_callback = on_warning_callback
        self.extract_issues: Callable[..., tuple[list[str], list[str]]]

    def _handle_warnings(self, result: FullOutputSubprocessResult | dbtRunnerResult, context: Context) -> None:
        """
         Handles warnings by extracting log issues, creating additional context, and calling the
         on_warning_callback with the updated context.

        :param result: The result object from the build and run command.
        :param context: The original airflow context in which the build and run command was executed.
        """
        if self.invocation_mode == InvocationMode.SUBPROCESS:
            self.extract_issues = extract_freshness_warn_msg
        elif self.invocation_mode == InvocationMode.DBT_RUNNER:
            self.extract_issues = dbt_runner.extract_message_by_status

        test_names, test_results = self.extract_issues(result)

        warning_context = dict(context)
        warning_context["test_names"] = test_names
        warning_context["test_results"] = test_results

        self.on_warning_callback and self.on_warning_callback(warning_context)

    def execute(self, context: Context, **kwargs: Any) -> None:
        result = self.build_and_run_cmd(context=context, cmd_flags=self.add_cmd_flags())
        if self.on_warning_callback:
            self._handle_warnings(result, context)


class DbtRunLocalOperator(DbtRunMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core run command.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields + DbtRunMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtSemanticMetricViewLocalOperator(DbtSemanticMetricViewMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core run command against an adapter-native semantic metric view.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields + DbtSemanticMetricViewMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtTestLocalOperator(DbtTestMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core test command.
    :param on_warning_callback: A callback function called on warnings with additional Context variables "test_names"
        and "test_results" of type `List`. Each index in "test_names" corresponds to the same index in "test_results".
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields

    def __init__(
        self,
        on_warning_callback: Callable[..., Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.on_warning_callback = on_warning_callback
        self.extract_issues: Callable[..., tuple[list[str], list[str]]]
        self.parse_number_of_warnings: Callable[..., int]

    def _handle_warnings(self, result: FullOutputSubprocessResult | dbtRunnerResult, context: Context) -> None:
        """
         Handles warnings by extracting log issues, creating additional context, and calling the
         on_warning_callback with the updated context.

        :param result: The result object from the build and run command.
        :param context: The original airflow context in which the build and run command was executed.
        """
        test_names, test_results = self.extract_issues(result)

        warning_context = dict(context)
        warning_context["test_names"] = test_names
        warning_context["test_results"] = test_results

        self.on_warning_callback and self.on_warning_callback(warning_context)

    def _set_test_result_parsing_methods(self) -> None:
        """Sets the extract_issues and parse_number_of_warnings methods based on the invocation mode."""
        if self.invocation_mode == InvocationMode.SUBPROCESS:
            self.extract_issues = lambda result: extract_log_issues(result.full_output)
            self.parse_number_of_warnings = parse_number_of_warnings_subprocess
        elif self.invocation_mode == InvocationMode.DBT_RUNNER:
            self.extract_issues = dbt_runner.extract_message_by_status
            self.parse_number_of_warnings = dbt_runner.parse_number_of_warnings

    def execute(self, context: Context, **kwargs: Any) -> None:
        result = self.build_and_run_cmd(context=context, cmd_flags=self.add_cmd_flags())
        self._set_test_result_parsing_methods()
        number_of_warnings = self.parse_number_of_warnings(result)
        if self.on_warning_callback and number_of_warnings > 0:
            self._handle_warnings(result, context)


class DbtRunOperationLocalOperator(DbtRunOperationMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core run-operation command.

    :param macro_name: name of macro to execute
    :param args: Supply arguments to the macro. This dictionary will be mapped to the keyword arguments defined in the
        selected macro.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields + DbtRunOperationMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


# What `dbt docs generate` of dbt-oss writes for the docs site, next to the files it also writes into target/ (compiled SQL,
# dbt's own state, ...) that are not part of the site.
_DBT_OSS_DOCS_FILES = ["index.html", "manifest.json"]
_DBT_OSS_DOCS_FOLDERS = ["assets", "info_schema"]


def _content_type(filename: str) -> str:
    return mimetypes.guess_type(filename)[0] or "application/octet-stream"


class DbtDocsLocalOperator(DbtLocalBaseOperator):
    """
    Executes `dbt docs generate` command.
    Use the `callback` parameter to specify a callback function to run after the command completes.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields

    ui_color = "#8194E0"
    required_files = ["index.html", "manifest.json", "catalog.json"]
    base_cmd = ["docs", "generate"]

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.check_static_flag()

    def check_static_flag(self) -> None:
        if self.dbt_cmd_flags:
            if "--static" in self.dbt_cmd_flags:
                # For the --static flag we only upload the generated static_index.html file
                self.required_files = ["static_index.html"]
        if self.dbt_cmd_global_flags:
            if "--no-write-json" in self.dbt_cmd_global_flags and "graph.gpickle" in self.required_files:
                self.required_files.remove("graph.gpickle")

    @staticmethod
    def _is_dbt_oss_docs_layout(target_dir: str) -> bool:
        """
        Whether ``target_dir`` holds the docs site written by dbt-oss rather than by dbt 1.

        dbt-oss writes no ``catalog.json``: ``index.html`` loads its ``assets/`` and the ``info_schema/`` parquet files.
        The layout is read from the files, not from the dbt version, because the dbt executable may not be the one
        installed next to Airflow.
        """
        target = Path(target_dir)
        return (target / "info_schema").is_dir() and not (target / "catalog.json").exists()

    def _files_to_upload(self, target_dir: str) -> list[str]:
        """
        Paths, relative to ``target_dir``, of the generated docs to upload.

        This is ``required_files`` for dbt 1. For dbt-oss it is the files of the site, which are in sub-folders.
        """
        if not self._is_dbt_oss_docs_layout(target_dir):
            return list(self.required_files)
        target = Path(target_dir)
        site_files = [
            path.relative_to(target).as_posix()
            for folder in _DBT_OSS_DOCS_FOLDERS
            for path in sorted((target / folder).rglob("*"))
            if path.is_file()
        ]
        return [*_DBT_OSS_DOCS_FILES, *site_files]


class DbtDocsCloudLocalOperator(DbtDocsLocalOperator, ABC):
    """
    Abstract class for operators that upload the generated documentation to cloud storage.
    """

    template_fields: Sequence[str] = DbtDocsLocalOperator.template_fields

    def __init__(
        self,
        connection_id: str,
        bucket_name: str,
        folder_dir: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Initializes the operator."""
        self.connection_id = connection_id
        self.bucket_name = bucket_name
        self.folder_dir = folder_dir

        super().__init__(**kwargs)

        # override the callback with our own
        self.callback = self.upload_to_cloud_storage

    @abstractmethod
    def upload_to_cloud_storage(self, project_dir: str, **kwargs: Any) -> None:
        """Abstract method to upload the generated documentation to cloud storage."""


class DbtDocsS3LocalOperator(DbtDocsCloudLocalOperator):
    """
    Executes `dbt docs generate` command and upload to S3 storage.

    :param connection_id: S3's Airflow connection ID
    :param bucket_name: S3's bucket name
    :param folder_dir: This can be used to specify under which directory the generated DBT documentation should be
        uploaded.
    """

    ui_color = "#FF9900"

    def __init__(
        self,
        *args: Any,
        aws_conn_id: str | None = None,
        **kwargs: Any,
    ) -> None:
        if aws_conn_id:
            warnings.warn(
                "Please, use `connection_id` instead of `aws_conn_id`. The argument `aws_conn_id` will be"
                " deprecated in Cosmos 2.0",
                DeprecationWarning,
            )
            kwargs["connection_id"] = aws_conn_id
        super().__init__(*args, **kwargs)

    def upload_to_cloud_storage(self, project_dir: str, **kwargs: Any) -> None:
        """Uploads the generated documentation to S3."""
        self.log.info(
            'Attempting to upload generated docs to S3 using S3Hook("%s")',
            self.connection_id,
        )

        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        target_dir = f"{project_dir}/target"

        # dbt 1 files are all uploaded as text/html. dbt-oss site files need their own type, or a browser will not run them.
        dbt_oss_layout = self._is_dbt_oss_docs_layout(target_dir)
        hooks: dict[str, S3Hook] = {}

        for filename in self._files_to_upload(target_dir):
            content_type = _content_type(filename) if dbt_oss_layout else "text/html"
            if content_type not in hooks:
                hooks[content_type] = S3Hook(self.connection_id, extra_args={"ContentType": content_type})
            hook = hooks[content_type]
            key = f"{self.folder_dir}/{filename}" if self.folder_dir else filename
            s3_path = f"s3://{self.bucket_name}/{key}"
            self.log.info("Uploading %s to %s", filename, s3_path)

            hook.load_file(
                filename=f"{target_dir}/{filename}",
                bucket_name=self.bucket_name,
                key=key,
                replace=True,
            )


class DbtDocsAzureStorageLocalOperator(DbtDocsCloudLocalOperator):
    """
    Executes `dbt docs generate` command and upload to Azure Blob Storage.

    :param connection_id: Azure Blob Storage's Airflow connection ID
    :param bucket_name: Azure Blob Storage's bucket name
    :param folder_dir: This can be used to specify under which directory the generated DBT documentation should be
        uploaded.
    """

    ui_color = "#007FFF"

    def __init__(
        self,
        *args: Any,
        azure_conn_id: str | None = None,
        container_name: str | None = None,
        **kwargs: Any,
    ) -> None:
        if azure_conn_id:
            warnings.warn(
                "Please, use `connection_id` instead of `azure_conn_id`. The argument `azure_conn_id` will"
                " be deprecated in Cosmos 2.0",
                DeprecationWarning,
            )
            kwargs["connection_id"] = azure_conn_id
        if container_name:
            warnings.warn(
                "Please, use `bucket_name` instead of `container_name`. The argument `container_name` will"
                " be deprecated in Cosmos 2.0",
                DeprecationWarning,
            )
            kwargs["bucket_name"] = container_name
        super().__init__(*args, **kwargs)

    def upload_to_cloud_storage(self, project_dir: str, **kwargs: Any) -> None:
        """Uploads the generated documentation to Azure Blob Storage."""
        self.log.info(
            'Attempting to upload generated docs to Azure Blob Storage using WasbHook(conn_id="%s")',
            self.connection_id,
        )

        from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

        target_dir = f"{project_dir}/target"

        hook = WasbHook(
            self.connection_id,
        )
        dbt_oss_layout = self._is_dbt_oss_docs_layout(target_dir)

        for filename in self._files_to_upload(target_dir):
            self.log.info(
                "Uploading %s to %s",
                filename,
                f"wasb://{self.bucket_name}/{filename}",
            )

            blob_name = f"{self.folder_dir}/{filename}" if self.folder_dir else filename

            upload_kwargs: dict[str, Any] = {}
            if dbt_oss_layout:
                from azure.storage.blob import ContentSettings

                upload_kwargs["content_settings"] = ContentSettings(content_type=_content_type(filename))

            hook.load_file(
                file_path=f"{target_dir}/{filename}",
                container_name=self.bucket_name,
                blob_name=blob_name,
                overwrite=True,
                **upload_kwargs,
            )


class DbtDocsGCSLocalOperator(DbtDocsCloudLocalOperator):
    """
    Executes `dbt docs generate` command and upload to GCS.

    :param connection_id: Google Cloud Storage's Airflow connection ID
    :param bucket_name: Google Cloud Storage's bucket name
    :param folder_dir: This can be used to specify under which directory the generated DBT documentation should be
        uploaded.
    """

    ui_color = "#4772d5"

    def upload_to_cloud_storage(self, project_dir: str, **kwargs: Any) -> None:
        """Uploads the generated documentation to Google Cloud Storage"""
        self.log.info(
            'Attempting to upload generated docs to Storage using GCSHook(conn_id="%s")',
            self.connection_id,
        )

        from airflow.providers.google.cloud.hooks.gcs import GCSHook

        target_dir = f"{project_dir}/target"
        hook = GCSHook(self.connection_id)
        dbt_oss_layout = self._is_dbt_oss_docs_layout(target_dir)

        for filename in self._files_to_upload(target_dir):
            blob_name = f"{self.folder_dir}/{filename}" if self.folder_dir else filename
            self.log.info("Uploading %s to %s", filename, f"gs://{self.bucket_name}/{blob_name}")
            # GCSHook.upload sends application/octet-stream when no mime_type is given, which stops a browser from
            # running the JavaScript of the dbt-oss site. The dbt 1 files keep the hook's default.
            upload_kwargs: dict[str, Any] = {"mime_type": _content_type(filename)} if dbt_oss_layout else {}
            hook.upload(
                filename=f"{target_dir}/{filename}",
                bucket_name=self.bucket_name,
                object_name=blob_name,
                **upload_kwargs,
            )


class DbtDepsLocalOperator(DbtLocalBaseOperator):
    """
    Executes a dbt core deps command.
    """

    ui_color = "#8194E0"

    def __init__(self, **kwargs: str) -> None:
        raise DeprecationWarning(
            "The DbtDepsOperator has been deprecated. Please use the `install_deps` flag in dbt_args instead."
        )


class DbtCompileLocalOperator(DbtCompileMixin, DbtLocalBaseOperator):
    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs["should_upload_compiled_sql"] = True
        super().__init__(*args, **kwargs)


class DbtCloneLocalOperator(DbtCloneMixin, DbtLocalBaseOperator):
    """
    Executes a dbt core clone command.
    """

    template_fields: Sequence[str] = DbtLocalBaseOperator.template_fields

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
