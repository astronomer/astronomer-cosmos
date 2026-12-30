from __future__ import annotations

import base64
import datetime
import functools
import itertools
import json
import os
import platform
import tempfile
import warnings
import zlib
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path
from subprocess import PIPE, Popen
from typing import TYPE_CHECKING, Any

from airflow.models import Variable

try:
    import orjson
except ImportError:  # pragma: no cover
    orjson = None

if TYPE_CHECKING:
    from cosmos.operators._watcher.aggregation import TestsPerModel

    try:
        # Airflow 3 onwards
        from airflow.sdk import ObjectStoragePath
    except ImportError:
        try:
            from airflow.io.path import ObjectStoragePath
        except ImportError:
            pass

import cosmos.dbt.runner as dbt_runner
from cosmos import cache, settings
from cosmos.cache import (
    _configure_remote_cache_dir,
    _copy_cached_package_lockfile_to_project,
    _get_latest_cached_package_lockfile,
    is_cache_package_lockfile_enabled,
)
from cosmos.config import ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import (
    DBT_EPHEMERAL_MATERIALIZATION,
    DBT_LOG_DIR_NAME,
    DBT_LOG_FILENAME,
    DBT_LOG_PATH_ENVVAR,
    DBT_SEMANTIC_METRIC_VIEW_MATERIALIZATIONS,
    DBT_TARGET_DIR_NAME,
    DBT_TARGET_PATH_ENVVAR,
    DbtResourceType,
    ExecutionMode,
    InvocationMode,
    LoadMode,
    SourceRenderingBehavior,
)
from cosmos.dbt.parser.project import LegacyDbtProject
from cosmos.dbt.project import (
    copy_dbt_packages,
    create_symlinks,
    environ,
    get_dbt_packages_subpath,
    get_partial_parse_path,
    has_non_empty_dependencies_file,
    remove_dags_folder_from_pythonpath,
)
from cosmos.dbt.selector import YamlSelectors, get_nodes_from_subset, select_node_ids, select_nodes
from cosmos.fs import _calculate_file_checksum
from cosmos.log import get_logger

logger = get_logger(__name__)


def _normalize_path(path: str | None) -> str:
    """
    Converts a potentially Windows path string into a Posix-friendly path.
    """
    if path is None:
        return ""
    else:
        return Path(path.replace("\\", "/")).as_posix()


def _configured_dirs(absolute_paths: list[Path], relative_paths: list[Path], project_path: Path | None) -> list[str]:
    """
    Returns the model/seed/snapshot directories to hand to LegacyDbtProject, relative to the project root.

    ProjectConfig only builds absolute paths when its own dbt_project_path is set. When the root comes
    from RenderConfig/ExecutionConfig instead, fall back to the relative paths the user configured, so
    they aren't silently replaced by LegacyDbtProject's defaults.
    """
    dirs = _relative_dirs(absolute_paths, project_path)
    if dirs is not None:
        return dirs
    return [p.as_posix() for p in relative_paths]


def _relative_dirs(paths: list[Path], project_path: Path | None) -> list[str] | None:
    """Returns each path's location relative to project_path, preserving nested subdirectories."""
    # None (not []) triggers LegacyDbtProject's own default; only do that when project_path is unset,
    # so an explicitly empty `paths` list isn't confused with "unspecified".
    if project_path is None:
        return None
    result = []
    for p in paths:
        try:
            result.append(p.relative_to(project_path).as_posix())
        except ValueError:
            # p falls outside project_path (e.g. an absolute models_relative_paths entry).
            result.append(p.stem)
    return result


class CosmosLoadDbtException(Exception):
    """
    Exception raised while trying to load a `dbt` project as a `DbtGraph` instance.
    """

    pass


@dataclass
class DbtNode:
    """
    Metadata related to a dbt node (e.g. model, seed, snapshot, source).
    """

    unique_id: str
    resource_type: DbtResourceType
    depends_on: list[str]
    path_base: Path
    original_file_path: Path
    package_name: str | None = None
    tags: list[str] = field(default_factory=lambda: [])
    config: dict[str, Any] = field(default_factory=lambda: {})
    has_freshness: bool = False
    has_test: bool = False
    has_non_detached_test: bool = False
    downstream: list[str] = field(default_factory=lambda: [])
    fqn: list[str] | None = None
    _bridged_task_parents: list[str] | None = field(default=None, init=False, repr=False, compare=False)

    @property
    def task_depends_on(self) -> list[str]:
        """Parents for Airflow task wiring, without changing dbt lineage."""
        return self.depends_on if self._bridged_task_parents is None else self._bridged_task_parents

    @property
    def file_path(self) -> Path:
        """Combined path to the node's file (path_base / original_file_path)."""
        return self.path_base / self.original_file_path

    @cached_property
    def checksum(self) -> str | None:
        """MD5 checksum of a seed's CSV content, used by ``SeedRenderingBehavior.WHEN_SEED_CHANGES``.

        Although ``manifest.json`` records a checksum per node, we always recompute it from the seed file
        here so the value is consistent regardless of whether the project was loaded via ``LoadMode.MANIFEST``
        or ``LoadMode.DBT_LS``. Returns ``None`` for non-seed nodes or when the file cannot be read.

        Cached because the value is derived from the seed file at parse time and is read again when building
        the task's ``extra_context``; the file is not expected to change within a single parse.
        """
        if self.resource_type != DbtResourceType.SEED:
            return None
        return _calculate_file_checksum(self.file_path)

    @property
    def has_ephemeral_materialization(self) -> bool:
        """Whether the node is materialized as ephemeral (inlined as a CTE, never written to the warehouse)."""
        return str(self.config.get("materialized") or "").lower() == DBT_EPHEMERAL_MATERIALIZATION

    @property
    def meta(self) -> dict[str, Any]:
        """
        Extract node-specific configuration declared in the model dbt YAML configuration.
        These will be used while instantiating Airflow tasks.
        """
        meta_cfg = self.config.get("meta") or {}
        value = meta_cfg.get("cosmos", {})
        if not isinstance(value, dict):
            raise CosmosLoadDbtException(
                f"Error parsing dbt node <{self.unique_id}>. Invalid type: 'cosmos' in meta must be a dict."
            )
        return value

    @property
    def operator_kwargs_to_override(self) -> dict[str, Any]:
        """
        Extract the configuration that will be used to override, at a node level, the keyword arguments passed to create
        the correspondent Airflow task (named `operator_args` at the `DbtDag` or `DbtTaskGroup` level).

        Examples: pool, pool_slots, queue, ...

        :returns: A dictionary containing the Airflow task argument keys and values.
        """
        operator_kwargs = self.meta.get("operator_kwargs", {})
        if not isinstance(operator_kwargs, dict):
            raise CosmosLoadDbtException(
                f"Error parsing dbt node <{self.unique_id}>. Invalid type: 'operator_kwargs' in meta.cosmos must be a dict."
            )
        return operator_kwargs

    @property
    def profile_config_to_override(self) -> dict[str, Any]:
        """
        Extract the configuration that will be used to override, at a node level, the profile configuration.

        Examples: `profile_name`, `target_name`, `profiles_yml_filepath`.

        :returns: A dictionary containing the profile configuration that should be overridden at a task-level.
        """
        operator_kwargs = self.meta.get("profile_config", {})
        if not isinstance(operator_kwargs, dict):
            raise CosmosLoadDbtException(
                f"Error parsing dbt node <{self.unique_id}>. Invalid type: 'profile_config' in meta.cosmos must be a dict."
            )
        return operator_kwargs

    @staticmethod
    def get_resource_name_from_unique_id(unique_id: str) -> str:
        """
        Return the ``resource_name`` segment of a dbt node ``unique_id``.

        Per the `dbt manifest spec
        <https://docs.getdbt.com/reference/artifacts/manifest-json#resource-details>`_,
        a node ``unique_id`` is ``<resource_type>.<package>.<resource_name>``.
        Both ``resource_type`` and ``package`` are constrained identifiers that
        cannot contain dots, so the first two dots are unambiguous separators
        and everything after the second dot is the full resource name.

        For versioned models, dbt appends a fourth segment:
        ``model.<package>.<resource_name>.<version>`` (see
        `node_args.py <https://github.com/dbt-labs/dbt-core/blob/main/core/dbt/contracts/graph/node_args.py#L26C3-L31>`_).
        Splitting with ``maxsplit=2`` preserves that suffix:
        ``model.pkg.my_model.v1`` -> ``my_model.v1``.

        :raises ValueError: if ``unique_id`` does not have the expected
            ``<resource_type>.<package>.<resource_name>`` shape, i.e. fewer
            than two dots or any empty segment (e.g. ``model..name``, ``..``,
            ``model.pkg.``). Malformed inputs are surfaced loudly rather than
            silently mis-parsed.
        """
        # ``maxsplit=2`` caps the result at 3 elements, so a well-formed
        # unique_id always yields exactly 3 non-empty parts (the versioned/source
        # suffixes stay attached to the third part).
        parts = unique_id.split(".", 2)
        if len(parts) != 3 or not all(parts):
            raise ValueError(
                f"Malformed dbt unique_id, expected '<resource_type>.<package>.<resource_name>': {unique_id!r}"
            )
        return parts[2]

    @property
    def resource_name(self) -> str:
        """
        Use this property to retrieve the resource name for command generation, for instance: ["dbt", "run", "--models", f"{resource_name}"].
        Delegates to :meth:`get_resource_name_from_unique_id`, which documents the dbt ``unique_id`` format
        (including the versioned-model variant ``model.<package>.<resource_name>.<version>``).
        """
        return self.get_resource_name_from_unique_id(self.unique_id)

    @property
    def name(self) -> str:
        """
        Use this property as the task name or task group name.
        Replace period (.) with underscore (_) due to versioned models.
        """
        return self.resource_name.replace(".", "_")

    @property
    def owner(self) -> str:
        config_dict = self.config or {}
        meta_cfg = config_dict.get("meta") or {}
        return str(meta_cfg.get("owner", ""))

    @property
    def context_dict(self) -> dict[str, Any]:
        """
        Returns a JSON-serializable dictionary containing a curated subset of
        DbtNode attributes, suitable for storing in Airflow's database.
        """
        return {
            "unique_id": self.unique_id,
            "resource_type": self.resource_type.value,  # convert enum to value
            "depends_on": self.depends_on,
            "file_path": str(self.file_path),  # convert path to string
            "original_file_path": str(self.original_file_path),  # convert original path to string
            "tags": self.tags,
            "config": self.config,
            "has_test": self.has_test,
            "has_non_detached_test": self.has_non_detached_test,
            "resource_name": self.resource_name,
            "name": self.name,
            "checksum": self.checksum,
        }


def is_freshness_effective(freshness: dict[str, Any] | None) -> bool:
    """Function to find if a source has null freshness. Scenarios where freshness
    looks like:
    "freshness": {
                "warn_after": {
                    "count": null,
                    "period": null
                },
                "error_after": {
                    "count": null,
                    "period": null
                },
                "filter": null
            }
    should be considered as null, this function ensures that."""
    if freshness is None:
        return False
    for _, value in freshness.items():
        if isinstance(value, dict):
            if any(subvalue is not None for subvalue in value.values()):
                return True
    return False


def _classify_resource_type(resource_type: DbtResourceType, config: dict[str, Any]) -> DbtResourceType:
    """Reclassify adapter-native semantic metric view materializations as DbtResourceType.SEMANTIC_METRIC_VIEW."""
    if not settings.enable_semantic_metric_view_reclassification:
        return resource_type
    materialization = str(config.get("materialized") or "").lower()
    if resource_type == DbtResourceType.MODEL and materialization in DBT_SEMANTIC_METRIC_VIEW_MATERIALIZATIONS:
        return DbtResourceType.SEMANTIC_METRIC_VIEW  # type: ignore[return-value]
    return resource_type


def run_command_with_subprocess(command: list[str], tmp_dir: Path, env_vars: dict[str, str]) -> str:
    """Run a command in a subprocess, returning the stdout."""
    # Keep the Airflow DAGs folder off the dbt subprocess's PYTHONPATH so dbt's dbt_* plugin
    # discovery does not import DAG files. See https://github.com/astronomer/astronomer-cosmos/issues/1673
    env_vars = remove_dags_folder_from_pythonpath(env_vars)
    process = Popen(
        command,
        stdout=PIPE,
        stderr=PIPE,
        cwd=tmp_dir,
        universal_newlines=True,
        env=env_vars,
    )
    stdout, stderr = process.communicate()
    returncode = process.returncode
    stdout = stdout or "<no stdout captured>"
    stderr = stderr or "<no stderr captured>"

    if 'Run "dbt deps" to install package dependencies' in stdout and command[1] == "ls":
        raise CosmosLoadDbtException(
            f"Unable to run dbt ls command due to missing dbt_packages. "
            f"Set RenderConfig.dbt_deps=True.\n"
            f"Exit code: {returncode}\nstderr: {stderr}\nstdout: {stdout}"
        )

    if returncode != 0 or "Error" in stdout.replace("WarnErrorOptions", ""):
        details = f"Exit code: {returncode}\nstderr: {stderr}\nstdout: {stdout}"
        raise CosmosLoadDbtException(f"Unable to run {command} due to the error:\n{details}")
    return stdout


def run_command_with_dbt_runner(command: list[str], tmp_dir: Path | None, env_vars: dict[str, str]) -> str:
    """Run a command with dbtRunner, returning the stdout."""
    response = dbt_runner.run_command(command=command, env=env_vars, cwd=str(tmp_dir))

    stderr = ""
    stdout = ""
    result_list = (
        [json.dumps(item.to_dict()) if hasattr(item, "to_dict") else item for item in response.result]
        if response.result
        else []
    )
    if response.result:
        stdout = "\n".join(result_list)

    if not response.success:
        if response.exception:
            stderr = str(response.exception)
            if 'Run "dbt deps" to install package dependencies' in stderr and command[1] == "ls":
                raise CosmosLoadDbtException(
                    "Unable to run dbt ls command due to missing dbt_packages. Set RenderConfig.dbt_deps=True."
                )
        elif response.result:
            node_names, node_results = dbt_runner.extract_message_by_status(
                response, ["error", "fail", "runtime error"]
            )
            stderr = "\n".join([f"{name}: {result}" for name, result in zip(node_names, node_results)])

    if stderr:
        details = f"stderr: {stderr}\nstdout: {stdout}"
        raise CosmosLoadDbtException(f"Unable to run {command} due to the error:\n{details}")

    return stdout


def run_command(
    command: list[str],
    tmp_dir: Path,
    env_vars: dict[str, str],
    invocation_mode: InvocationMode,
    log_dir: Path | None = None,
) -> str:
    """Run a command either with dbtRunner or Python subprocess, returning the stdout."""

    use_dbt_runner = invocation_mode == InvocationMode.DBT_RUNNER and dbt_runner.is_available()
    if use_dbt_runner and command[1] == "ls" and dbt_runner.is_dbt_v2():
        logger.info(
            "dbt 2 does not return JSON records for `dbt ls` through dbtRunner; "
            "running it with Python subprocess instead of InvocationMode.DBT_RUNNER."
        )
        use_dbt_runner = False
    runner = "dbt Runner" if use_dbt_runner else "Python subprocess"
    command = [str(arg) if arg is not None else "<None>" for arg in command]
    logger.info("Running command with %s: `%s`", runner, " ".join(command))
    logger.debug("Environment variable keys: %s", env_vars.keys())

    if use_dbt_runner:
        stdout = run_command_with_dbt_runner(command, tmp_dir, env_vars)
    else:
        stdout = run_command_with_subprocess(command, tmp_dir, env_vars)

    logger.debug("dbt ls output: %s", stdout)

    if log_dir is not None:
        log_filepath = log_dir / DBT_LOG_FILENAME
        logger.debug("dbt logs available in: %s", log_filepath)
        if log_filepath.exists():
            with open(log_filepath) as logfile:
                for line in logfile:
                    logger.debug(line.strip())

    return stdout


def parse_dbt_ls_output(project_path: Path | None, ls_stdout: str) -> dict[str, DbtNode]:
    """Parses the output of `dbt ls` into a dictionary of `DbtNode` instances."""
    nodes = {}
    for line in ls_stdout.split("\n"):
        try:
            node_dict = json.loads(line.strip())
        except json.decoder.JSONDecodeError:
            logger.debug("Skipped dbt ls line: %s", line)
        else:
            if project_path is None:
                continue
            base_path: Path = (
                project_path.parent / node_dict["package_name"] if node_dict.get("package_name") else project_path
            )

            # dbt-core defined the node path via "original_file_path", dbt fusion identifies it via "path"
            # External nodes (e.g., from dbt-loom) may not have a file path - skip them
            # dbt-loom injects upstream models with resource_type="model" and empty file path
            # Check for both None and empty string since dbt-loom may set either
            node_file_path = node_dict.get("original_file_path") or node_dict.get("path")
            resource_type = node_dict.get("resource_type")
            if not node_file_path and resource_type == "model" and node_dict.get("unique_id"):
                logger.debug(
                    "Skipping model `%s` because it has no file path (likely an external reference from dbt-loom or similar)",
                    node_dict.get("unique_id"),
                )
                continue

            try:
                node_config = node_dict.get("config") or {}
                node_resource_type = _classify_resource_type(DbtResourceType(node_dict["resource_type"]), node_config)
                node = DbtNode(
                    unique_id=node_dict["unique_id"],
                    package_name=node_dict.get("package_name"),
                    resource_type=node_resource_type,
                    depends_on=node_dict.get("depends_on", {}).get("nodes", []),
                    path_base=base_path,
                    original_file_path=Path(_normalize_path(node_file_path)),
                    tags=node_dict.get("tags") or [],
                    config=node_config,
                    has_freshness=(
                        is_freshness_effective(node_dict.get("freshness"))
                        if node_resource_type == DbtResourceType.SOURCE
                        else False
                    ),
                    fqn=node_dict.get("fqn"),
                )
            except (KeyError, TypeError):
                logger.info("Could not parse following the dbt ls line even though it was a valid JSON `%s`", line)
            else:
                nodes[node.unique_id] = node
                logger.debug("Parsed dbt resource `%s` of type `%s`", node.unique_id, node.resource_type)
    return nodes


def _build_dbt_node_from_manifest_resource(
    unique_id: str,
    node_dict: dict[str, Any],
    project_path: Path,
    packages_subpath: str,
    manifest_project_name: str | None,
) -> DbtNode | None:
    """
    Build a DbtNode from a manifest resource entry, or None if the node should be skipped
    (e.g. external nodes with no file path).
    """
    original_file_path = node_dict.get("original_file_path")
    if not original_file_path:
        logger.debug(
            "Skipping node `%s` because it has no file path (likely an external reference from dbt-loom or similar)",
            unique_id,
        )
        return None

    package_name = node_dict.get("package_name")
    is_root_project_node = manifest_project_name is None or (package_name == manifest_project_name)
    if package_name and not is_root_project_node:
        path_base = project_path / packages_subpath / package_name
    else:
        path_base = project_path

    resource_type = DbtResourceType(node_dict["resource_type"])
    config = node_dict.get("config") or {}
    return DbtNode(
        unique_id=unique_id,
        package_name=package_name,
        resource_type=_classify_resource_type(resource_type, config),
        depends_on=node_dict.get("depends_on", {}).get("nodes", []),
        path_base=path_base,
        original_file_path=Path(_normalize_path(original_file_path)),
        tags=node_dict.get("tags") or [],
        config=config,
        has_freshness=(
            is_freshness_effective(node_dict.get("freshness")) if resource_type == DbtResourceType.SOURCE else False
        ),
        fqn=node_dict.get("fqn"),
    )


def _find_nearest_selected_ancestors(
    graph: dict[str, DbtNode], selected_ids: set[str], start_ids: set[str]
) -> dict[str, set[str]]:
    """
    Map each node in ``start_ids`` to the closest ancestors reachable through unselected
    nodes that are in ``selected_ids``. Unselected test nodes are dead ends: ordering must
    not be routed through them.
    """
    resolved: dict[str, set[str]] = {}

    def resolve(start_id: str) -> set[str]:
        # Iterative post-order DFS so deep lineages do not hit the recursion limit
        stack: list[tuple[str, bool]] = [(start_id, False)]
        visiting: set[str] = set()
        while stack:
            node_id, expanded = stack.pop()
            if node_id in selected_ids:
                resolved[node_id] = {node_id}
                continue
            if node_id in resolved:
                continue
            node = graph.get(node_id)
            if node is None or node.resource_type == DbtResourceType.TEST:
                resolved[node_id] = set()
                continue
            if expanded:
                ancestors: set[str] = set()
                for parent_id in node.depends_on:
                    ancestors |= resolved.get(parent_id, set())
                resolved[node_id] = ancestors
                visiting.discard(node_id)
            elif node_id in visiting:
                # dbt rejects cyclic graphs, but guard so a malformed manifest cannot hang parsing
                resolved[node_id] = set()
            else:
                visiting.add(node_id)
                stack.append((node_id, True))
                stack.extend((parent_id, False) for parent_id in node.depends_on if parent_id not in resolved)
        return resolved.get(start_id, set())

    return {start_id: resolve(start_id) for start_id in start_ids}


class DbtGraph:
    """
    A dbt project graph (represented by `nodes` and `filtered_nodes`).
    Supports different ways of loading the `dbt` project into this representation.

    Different loading methods can result in different `nodes` and `filtered_nodes`.

    Example of how to use:

        dbt_graph = DbtGraph(
            project=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH),
            render_config=RenderConfig(exclude=["*orders*"], select=[]),
            dbt_cmd="/usr/local/bin/dbt"
        )
        dbt_graph.load(method=LoadMode.DBT_LS, execution_mode=ExecutionMode.LOCAL)
    """

    nodes: dict[str, DbtNode] = dict()
    filtered_nodes: dict[str, DbtNode] = dict()
    excluded_node_ids: set[str] = set()
    tests_per_model: TestsPerModel = dict()
    load_method: LoadMode = LoadMode.AUTOMATIC

    def __init__(
        self,
        project: ProjectConfig,
        render_config: RenderConfig = RenderConfig(),
        execution_config: ExecutionConfig = ExecutionConfig(),
        profile_config: ProfileConfig | None = None,
        cache_dir: Path | None = None,
        cache_identifier: str = "",
        dbt_vars: dict[str, str] | None = None,
        airflow_metadata: dict[str, str] | None = None,
        operator_args: dict[str, Any] | None = None,
    ):
        self.project = project
        self.render_config = render_config
        self.profile_config = profile_config
        self.execution_config = execution_config
        self.cache_dir = cache_dir
        self.airflow_metadata = airflow_metadata or {}
        if cache_identifier:
            self.cache_key = cache.create_cache_key(cache_identifier)
        else:
            self.cache_key = ""
        self.dbt_vars = dbt_vars or {}
        self.operator_args = operator_args or {}
        self.log_dir: Path | None = None
        # Full graph loaded via an extra unfiltered `dbt ls` when the selection left holes
        self.unfiltered_nodes: dict[str, DbtNode] | None = None
        self.should_install_dbt_deps = (
            self.render_config.dbt_deps if isinstance(self.render_config.dbt_deps, bool) else True
        )

    @cached_property
    def env_vars(self) -> dict[str, str]:
        """
        User-defined environment variables, relevant to running dbt ls.
        """
        return self.render_config.env_vars or self.project.env_vars or {}

    @cached_property
    def project_path(self) -> Path:
        """
        Return the user-defined path to their dbt project. Tries to retrieve the configuration from render_config and
        (legacy support) ExecutionConfig, where it was originally defined.
        """
        # we're considering the execution_config only due to backwards compatibility
        path = self.render_config.project_path or self.project.dbt_project_path or self.execution_config.project_path
        if not path:
            raise CosmosLoadDbtException(
                "Unable to load project via dbt ls without RenderConfig.dbt_project_path, ProjectConfig.dbt_project_path or ExecutionConfig.dbt_project_path"
            )
        return path.absolute()

    def _add_vars_arg(self, cmd_args: list[str]) -> None:
        """
        Change args list in-place so they include dbt vars, if they are set.
        """
        if self.dbt_vars:
            cmd_args.extend(["--vars", json.dumps(self.dbt_vars, sort_keys=True)])

    def _dbt_ls_args(self, include_selection: bool) -> list[str]:
        """Flags set while running dbt ls, optionally without the select/exclude filters."""
        ls_args = []
        if include_selection:
            if self.render_config.exclude:
                ls_args.extend(["--exclude", *self.render_config.exclude])

            if self.render_config.select:
                ls_args.extend(["--select", *self.render_config.select])
        else:
            # A `default: true` entry in selectors.yml applies whenever dbt ls runs
            # without selection criteria, silently narrowing this "unfiltered" call.
            # Select everything explicitly so the whole project graph comes back.
            ls_args.extend(["--select", "*"])

        self._add_vars_arg(ls_args)

        if include_selection and self.render_config.selector:
            ls_args.extend(["--selector", self.render_config.selector])

        if not self.project.partial_parse:
            ls_args.append("--no-partial-parse")

        return ls_args

    @cached_property
    def dbt_ls_args(self) -> list[str]:
        """
        Flags set while running dbt ls. This information is also used to define the dbt ls cache key.
        """
        return self._dbt_ls_args(include_selection=True)

    @cached_property
    def dbt_ls_cache_key_args(self) -> list[str]:
        """
        Values that are used to represent the dbt ls cache key. If any parts are changed, the dbt ls command will be
        executed and the new value will be stored.
        """
        # if dbt deps, we can consider the md5 of the packages or deps file
        cache_args = [*self.dbt_ls_output_args, *self.dbt_ls_args]
        # dbt ls output depends on the profile/target it runs against
        # (e.g. enabled: "{{ target.name == 'prod' }}"), and Cosmos passes
        # both as --profile/--target, so they belong in the key too.
        if self.profile_config is not None:
            cache_args.extend(
                [
                    "--profile",
                    self.profile_config.profile_name,
                    "--target",
                    self.profile_config.target_name,
                ]
            )
        env_vars = self.env_vars
        if env_vars:
            envvars_str = json.dumps(env_vars, sort_keys=True)
            cache_args.append(envvars_str)
        if self.render_config.airflow_vars_to_purge_dbt_ls_cache:
            for var_name in self.render_config.airflow_vars_to_purge_dbt_ls_cache:
                airflow_vars = [var_name, Variable.get(var_name, "")]
                cache_args.extend(airflow_vars)

        logger.debug("Value of `dbt_ls_cache_key_args` for <%s>: %s", self.cache_key, cache_args)
        return cache_args

    @cached_property
    def dbt_ls_output_args(self) -> list[str]:
        """
        Output flags set while running dbt ls. They define the keys of the dbt ls output, so this information is also
        used to define the dbt ls cache key.
        """
        # dbt fusion 2.0.0b26 `dbt ls --output json` returns, by default, less keys than dbt-core 1.10.
        # Default keys returned by dbt-core: ['name', 'resource_type', 'package_name', 'original_file_path', 'unique_id', 'alias', 'config', 'tags', 'depends_on']
        # Default keys returned by dbt fusion: ['name', 'package_name', 'path', 'resource_type', 'unique_id']
        # Users can force previous Cosmos behaviour by setting pre_dbt_fusion to True.
        specify_output_keys = (
            not settings.pre_dbt_fusion or self.render_config.source_rendering_behavior != SourceRenderingBehavior.NONE
        )

        if specify_output_keys:
            return [
                "--output",
                "json",
                "--output-keys",
                "name",
                "unique_id",
                "resource_type",
                "depends_on",
                "original_file_path",
                "tags",
                "config",
                "freshness",
                "fqn",
            ]
        return [
            "--output",
            "json",
        ]

    @cached_property
    def _yaml_selectors_airflow_vars(self) -> list[str]:
        """
        Cached Airflow variable values used for YAML selectors cache invalidation.
        These are expensive to retrieve and don't change during a single DAG parse.
        """
        cache_args = []
        if self.render_config.airflow_vars_to_purge_dbt_yaml_selectors_cache:
            for var_name in self.render_config.airflow_vars_to_purge_dbt_yaml_selectors_cache:
                airflow_vars = [var_name, Variable.get(var_name, "")]
                cache_args.extend(airflow_vars)
        return cache_args

    def get_dbt_yaml_selectors_cache_key_args(self, impl_version: str) -> list[str]:
        """
        Values that are used to represent the dbt yaml selectors cache key. If any parts are changed, the manifest selectors
        will be reparsed and the new value will be stored.
        """
        cache_args = [impl_version] + self._yaml_selectors_airflow_vars
        logger.debug("Value of `dbt_yaml_selectors_cache_key` for <%s>: %s", self.cache_key, cache_args)
        return cache_args

    def _log_concurrent_cache_write(self, cache_name: str) -> None:
        """Log a benign duplicate-key race when concurrently writing the cache Variable.

        When two schedulers or DAG processors parse the same DAG at once and neither finds an
        existing ``cosmos_cache__*`` Variable, both attempt the INSERT. The unique constraint on
        ``variable.key`` lets one win and makes the other raise an ``IntegrityError`` (Postgres
        ``UniqueViolation``). The value we wanted to write is already present, so the loser treats
        the duplicate-key error as a no-op and logs it at debug level rather than propagating it.
        """
        logger.debug(
            "Cosmos %s cache for Airflow Variable '%s' was concurrently written by another "
            "parser (duplicate key); treating as a no-op.",
            cache_name,
            self.cache_key,
        )

    def _save_cache_to_variable(self, cache_dict: dict[str, Any], cache_name: str) -> None:
        """Write cache_dict to an Airflow Variable, warning on AirflowRuntimeError.

        This failure can be expected in DAG parsing environments where the scheduler or
        DAG processor does not have direct access to a usable Airflow metadata database
        (for example, when the ``variable`` table is unavailable).
        """
        from sqlalchemy.exc import IntegrityError

        try:
            from airflow.sdk.exceptions import AirflowRuntimeError
        except ImportError:
            try:
                Variable.set(self.cache_key, cache_dict, serialize_json=True)
            except IntegrityError:
                self._log_concurrent_cache_write(cache_name)
            return

        is_yaml_cache = "yaml" in cache_name.lower()
        disable_cache_env_var = (
            "AIRFLOW__COSMOS__ENABLE_CACHE_DBT_YAML_SELECTORS"
            if is_yaml_cache
            else "AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS"
        )
        cache_specific_workaround = "" if is_yaml_cache else ", using LoadMode.DBT_MANIFEST"
        try:
            Variable.set(self.cache_key, cache_dict, serialize_json=True)
        except IntegrityError:
            self._log_concurrent_cache_write(cache_name)
        except AirflowRuntimeError as e:
            logger.warning(
                "Failed to save Cosmos %s cache to Airflow Variable '%s': %s. "
                "Consider setting AIRFLOW__COSMOS__REMOTE_CACHE_DIR to use object storage for caching%s, "
                "or disabling the cache via %s.",
                cache_name,
                self.cache_key,
                e,
                cache_specific_workaround,
                disable_cache_env_var,
            )

    def save_dbt_ls_cache(self, dbt_ls_output: str) -> None:
        """
        Store compressed dbt ls output into an Airflow Variable.

        Stores:
        {
            "version": "cache-version",
            "dbt_ls_compressed": "compressed dbt ls output",
            "last_modified": "Isoformat timestamp"
        }
        """
        # This compression reduces the dbt ls output to 10% of the original size
        compressed_data = zlib.compress(dbt_ls_output.encode("utf-8"))
        encoded_data = base64.b64encode(compressed_data)
        dbt_ls_compressed = encoded_data.decode("utf-8")
        cache_dict = {
            "version": cache._calculate_dbt_ls_cache_current_version(
                self.cache_key, self.project_path, self.dbt_ls_cache_key_args
            ),
            "dbt_ls_compressed": dbt_ls_compressed,
            "last_modified": datetime.datetime.now(datetime.UTC).isoformat(),
            **self.airflow_metadata,
        }
        remote_cache_dir = _configure_remote_cache_dir()
        if remote_cache_dir:
            remote_cache_key_path = remote_cache_dir / self.cache_key / "dbt_ls_cache.json"
            with remote_cache_key_path.open("w") as fp:
                json.dump(cache_dict, fp)
        else:
            self._save_cache_to_variable(cache_dict, "dbt ls")

    def save_dbt_ls_unfiltered_cache(self, dbt_ls_output: str) -> None:
        """Store the unfiltered dbt ls output next to the selection-keyed cache.

        Ordering across excluded nodes needs the full project graph, which costs one
        extra `dbt ls` on every cache-hit parse. The unfiltered output goes stale under
        the same conditions as the selection-keyed one, so it rides in the same cache
        dict under `dbt_ls_unfiltered_compressed` and shares its version. Without an
        existing selection cache there is no version to attach it to, so skip.
        """
        if not self.should_use_dbt_ls_cache():
            return
        compressed_data = zlib.compress(dbt_ls_output.encode("utf-8"))
        dbt_ls_unfiltered_compressed = base64.b64encode(compressed_data).decode("utf-8")
        remote_cache_dir = _configure_remote_cache_dir()
        if remote_cache_dir:
            remote_cache_key_path = remote_cache_dir / self.cache_key / "dbt_ls_cache.json"
            if not remote_cache_key_path.exists():
                return
            with remote_cache_key_path.open("r") as fp:
                cache_dict = json.load(fp)
            cache_dict["dbt_ls_unfiltered_compressed"] = dbt_ls_unfiltered_compressed
            with remote_cache_key_path.open("w") as fp:
                json.dump(cache_dict, fp)
        else:
            try:
                cache_dict = Variable.get(self.cache_key, deserialize_json=True)
            except Exception:  # noqa: BLE001 - any backend error means no usable cache entry
                return
            if not cache_dict:
                return
            cache_dict["dbt_ls_unfiltered_compressed"] = dbt_ls_unfiltered_compressed
            self._save_cache_to_variable(cache_dict, "dbt ls unfiltered")

    def _get_dbt_ls_remote_cache(self, remote_cache_dir: Path | ObjectStoragePath) -> dict[str, str]:
        """Loads the remote cache for dbt ls."""
        cache_dict: dict[str, str] = {}
        remote_cache_key_path = remote_cache_dir / self.cache_key / "dbt_ls_cache.json"
        if remote_cache_key_path.exists():
            with remote_cache_key_path.open("r") as fp:
                cache_dict = json.load(fp)
        return cache_dict

    def get_dbt_ls_cache(self) -> dict[str, str]:
        """
        Retrieve previously saved dbt ls cache from an Airflow Variable, decompressing the dbt ls output.

        Outputs:
        {
            "version": "cache-version",
            "dbt_ls": "uncompressed dbt ls output",
            "last_modified": "Isoformat timestamp"
        }
        """
        cache_dict: dict[str, str] = {}

        airflow_variable_exceptions: list[type[BaseException]] = [json.decoder.JSONDecodeError, KeyError]
        try:
            from airflow.sdk.exceptions import AirflowRuntimeError
        except ImportError:
            pass
        else:
            airflow_variable_exceptions.append(AirflowRuntimeError)

        try:
            remote_cache_dir = _configure_remote_cache_dir()
            cache_dict = (
                self._get_dbt_ls_remote_cache(remote_cache_dir)
                if remote_cache_dir
                else Variable.get(self.cache_key, deserialize_json=True)
            )
        except tuple(airflow_variable_exceptions):
            return cache_dict
        else:
            dbt_ls_compressed = cache_dict.pop("dbt_ls_compressed", None)
            if dbt_ls_compressed:
                encoded_data = base64.b64decode(dbt_ls_compressed.encode())
                cache_dict["dbt_ls"] = zlib.decompress(encoded_data).decode()
            else:
                # Missing 'dbt_ls_compressed' key indicates wrong cache type or corrupted cache
                # Return empty dict to trigger cache miss and force fresh dbt ls run
                cache_dict = {}

            dbt_ls_unfiltered_compressed = cache_dict.pop("dbt_ls_unfiltered_compressed", None)
            if dbt_ls_unfiltered_compressed and cache_dict:
                encoded_data = base64.b64decode(dbt_ls_unfiltered_compressed.encode())
                cache_dict["dbt_ls_unfiltered"] = zlib.decompress(encoded_data).decode()

        return cache_dict

    def load(
        self,
        method: LoadMode = LoadMode.AUTOMATIC,
        execution_mode: ExecutionMode = ExecutionMode.LOCAL,
    ) -> None:
        """
        Load a `dbt` project into a `DbtGraph`, setting `nodes` and `filtered_nodes` accordingly.

        :param method: How to load `nodes` from a `dbt` project (automatically, using custom parser, using dbt manifest
            or dbt ls)
        :param execution_mode: Where Cosmos should run each dbt task (e.g. ExecutionMode.KUBERNETES)

        Fundamentally, there are two different execution paths
        There is automatic, and manual.
        """
        self.excluded_node_ids = set()
        self.unfiltered_nodes = None
        load_method = {
            LoadMode.CUSTOM: self.load_via_custom_parser,
            LoadMode.DBT_LS: self.load_via_dbt_ls,
            LoadMode.DBT_LS_FILE: self.load_via_dbt_ls_file,
            LoadMode.DBT_LS_CACHE: self.load_via_dbt_ls_cache,
            LoadMode.DBT_MANIFEST: self.load_from_dbt_manifest,
        }

        if method == LoadMode.AUTOMATIC:
            if self.project.is_manifest_available():
                self.load_from_dbt_manifest()
            else:
                if self.profile_config and self.project_path:
                    try:
                        self.load_via_dbt_ls()
                    except FileNotFoundError:
                        self.load_via_custom_parser()
                else:
                    self.load_via_custom_parser()
        else:
            load_method[method]()

        self.bridge_filtered_dependencies()
        # Build dbt reverse dependencies from the original lineage.
        self.update_node_dependency()

        logger.info("Total nodes: %i", len(self.nodes))
        logger.info("Total filtered nodes: %i", len(self.filtered_nodes))

    def run_dbt_ls(
        self, dbt_cmd: str, project_path: Path, tmp_dir: Path, env_vars: dict[str, str], include_selection: bool = True
    ) -> dict[str, DbtNode]:
        """Runs dbt ls command and returns the parsed nodes.

        When ``include_selection`` is False the select/exclude filters are replaced by an
        explicit all-nodes selection, so the command returns every node in the project
        (a `default: true` selectors.yml entry would otherwise narrow it). Used to restore
        ordering across excluded nodes; the unfiltered output is cached under its own key
        alongside the selection-keyed dbt ls cache.
        """

        ls_command = [dbt_cmd, "ls", *self.dbt_ls_output_args]

        ls_args = self.dbt_ls_args if include_selection else self._dbt_ls_args(include_selection=False)
        ls_command.extend(self.local_flags)
        ls_command.extend(ls_args)

        stdout = run_command(ls_command, tmp_dir, env_vars, self.render_config.invocation_mode, self.log_dir)

        if include_selection and self.should_use_dbt_ls_cache():
            self.save_dbt_ls_cache(stdout)
        elif not include_selection:
            self.save_dbt_ls_unfiltered_cache(stdout)

        nodes = parse_dbt_ls_output(project_path, stdout)
        return nodes

    def load_via_dbt_ls(self) -> None:
        """Retrieve the dbt ls cache if enabled and available or run dbt ls"""
        if self.load_via_dbt_ls_cache():
            if self._has_unrendered_model_ancestors():
                # Cached selected nodes are still valid; fetch only their missing lineage.
                if self.profile_config:
                    if self.unfiltered_nodes is None:
                        # The cache predates unfiltered caching; backfill it with one
                        # live run (which also stores it for the next parse).
                        self._load_via_dbt_ls(reuse_selected_nodes=True)
                else:
                    logger.warning(
                        "Some selected nodes depend on excluded models, seeds or snapshots, but their "
                        "ordering cannot be restored from the dbt ls cache alone. Parsing may produce "
                        "incomplete task dependencies."
                    )
        else:
            self.load_via_dbt_ls_without_cache()

    @functools.lru_cache
    def should_use_dbt_ls_cache(self) -> bool:
        """Identify if Cosmos should use/store dbt ls cache or not."""
        return settings.enable_cache and settings.enable_cache_dbt_ls and bool(self.cache_key)

    @functools.lru_cache
    def should_use_yaml_selectors_cache(self) -> bool:
        """Identify if Cosmos should use/store YAML selectors cache or not."""
        return settings.enable_cache and settings.enable_cache_dbt_yaml_selectors and bool(self.cache_key)

    def load_via_dbt_ls_cache(self) -> bool:
        """(Try to) load dbt ls cache from an Airflow Variable"""
        logger.info("Trying to parse the dbt project using dbt ls cache %s...", self.cache_key)
        if self.should_use_dbt_ls_cache():
            project_path = self.project_path

            cache_dict = self.get_dbt_ls_cache()
            if not cache_dict:
                logger.info("Cosmos performance: Cache miss for %s", self.cache_key)
                return False

            cache_version = cache_dict.get("version")
            dbt_ls_cache = cache_dict.get("dbt_ls")

            current_version = cache._calculate_dbt_ls_cache_current_version(
                self.cache_key, project_path, self.dbt_ls_cache_key_args
            )

            if dbt_ls_cache and not cache.was_project_modified(cache_version, current_version):
                logger.info(
                    "Cosmos performance [%s|%s]: The cache size for %s is %s",
                    platform.node(),
                    os.getpid(),
                    self.cache_key,
                    len(dbt_ls_cache),
                )
                self.load_method = LoadMode.DBT_LS_CACHE

                nodes = parse_dbt_ls_output(project_path=project_path, ls_stdout=dbt_ls_cache)
                self.nodes = nodes
                self.filtered_nodes = nodes
                dbt_ls_unfiltered = cache_dict.get("dbt_ls_unfiltered")
                if dbt_ls_unfiltered:
                    self.unfiltered_nodes = parse_dbt_ls_output(project_path=project_path, ls_stdout=dbt_ls_unfiltered)
                logger.info("Cosmos performance: Cache hit for %s - %s", self.cache_key, current_version)
                return True
        logger.info("Cosmos performance: Cache miss for %s - skipped", self.cache_key)
        return False

    def should_use_partial_parse_cache(self) -> bool:
        """Identify if Cosmos should use/store dbt partial parse cache or not."""
        return settings.enable_cache_partial_parse and settings.enable_cache and bool(self.cache_dir)

    def run_dbt_deps(self, dbt_cmd: str, dbt_project_path: Path, env: dict[str, str]) -> None:
        """
        Given the dbt command path and the dbt project path, build and run the dbt deps command.
        """
        deps_command = [dbt_cmd, "deps"]
        deps_command.extend(self.local_flags)
        self._add_vars_arg(deps_command)
        run_command(deps_command, dbt_project_path, env, self.render_config.invocation_mode, self.log_dir)

    def _copy_or_create_symbolic_links(self, source_dir_path: Path, dest_dir_path: Path) -> None:
        """
        This method handles creating symbolic links and/or copying files from the original file to a destination folder.

        Create symbolic links related to:
        * overall dbt project

        Handle dbt deps related packages. This may involve:
        * creating a symbolic link
        * copying the dbt deps related files (dbt packages folder and symbolic link)
        * doing nothing

        All these cases may seem counter-intuitive, but they were necessary given the following
        * Running dbt deps can be an expensive operation, specially considering it may run every time a DAG is parsed
        (during scheduling and each time a task is executed). To not run it in a 50 dbt node DAG can save 3 minutes of
        processing in the DAG run.
        * Some users prefer to run `dbt deps` in the CI and "cache it" so Cosmos never runs `dbt deps`
        * Some users want to use the "cached" dbt deps - but they would also like Cosmos to refresh the dependencies,
        so they don't need to deploy Cosmos again.
        * From an operating system perspective, to copy files takes more time than to create symbolic links.

        Also, historically:
        * Cosmos creates symbolic links to files/folders that are not updated by users, since this is compatible with read-only
        dbt project paths and this is cheaper than copying those folders.

        The current settings make sense for Cosmos 1.x and allow users to set things in different ways, while being backwards
        compatible. We should review this for Cosmos 2.x.
        """

        should_not_create_dbt_deps_symbolic_link = self.should_install_dbt_deps or self.project.copy_dbt_packages

        # The value of ignore_dbt_packages tells the function `create_symlinks` that we should not create a symbolic
        # link for the `dbt_packages` folder. This can be desired in one or more of the two circumstances:
        # 1. If we want to freshly install dbt packages (install_dbt_deps = True)
        # 2. If we want to copy the dbt_packages folder instead of creating a symbolic link (copy_dbt_packages = True)
        #
        #  | Use case  | install_dbt_deps | copy_dbt_packages | create_symlinks.ignore_dbt_packages | what happens                 |
        #  | A         | False            | False             | False                               | should create symlink        |
        #  | B         | True             | False             | True                                | should run `dbt deps`        |
        #  | C         | False            | True              | True                                | should copy dbt deps files   |
        #  | D         | True             | True              | True                                | should copy & run `dbt deps` |
        #
        # Use cases description:
        # A. High performance and deps may become outdated: Users run `dbt deps` outside of Cosmos and give pre-generated dbt packages. Dependencies may become outdated.
        # B. Low performance and up-to-date deps: Cosmos always run `dbt deps` from scratch, every time the DAG is parsed (every time the DAG is parsed).
        # C. (Non-practical) Middle performance and deps may become outdated: Users manage `dbt deps` outside of Cosmos and give pre-generated dbt packages. Dependencies may become outdated. More expensive than A, similar behaviour.
        # D. Middle performance and up-to-date deps: Users run `dbt deps` outside of Cosmos and give pre-generated dbt packages. Cosmos runs dbt deps taking into account those user-generated files.

        with environ(self.env_vars):
            create_symlinks(
                source_dir_path, dest_dir_path, ignore_dbt_packages=should_not_create_dbt_deps_symbolic_link
            )

            if self.project.copy_dbt_packages:
                copy_dbt_packages(source_dir_path, dest_dir_path)

    def load_via_dbt_ls_without_cache(self) -> None:
        """
        This is the most accurate way of loading `dbt` projects and filtering them out, since it uses the `dbt` command
        line for both parsing and filtering the nodes.

        Updates in-place:
        * self.nodes
        * self.filtered_nodes
        """
        self.load_method = LoadMode.DBT_LS
        self._load_via_dbt_ls()

    def _load_via_dbt_ls(self, reuse_selected_nodes: bool = False) -> None:
        self.render_config.validate_dbt_command(fallback_cmd=self.execution_config.dbt_executable_path)
        dbt_cmd = self.render_config.dbt_executable_path
        dbt_cmd = dbt_cmd.as_posix() if isinstance(dbt_cmd, Path) else dbt_cmd

        logger.info("Trying to parse the dbt project in `%s` using dbt ls...", self.render_config.project_path)
        project_path = self.project_path
        if not self.profile_config:
            raise CosmosLoadDbtException("Unable to load project via dbt ls without a profile config.")

        with tempfile.TemporaryDirectory() as tmpdir:
            logger.debug("Content of the dbt project dir %s: `%s`", project_path, os.listdir(project_path))
            tmpdir_path = Path(tmpdir)

            self._copy_or_create_symbolic_links(project_path, tmpdir_path)

            latest_partial_parse = None
            if self.project.partial_parse:
                if self.should_use_partial_parse_cache() and self.cache_dir:
                    latest_partial_parse = cache._get_latest_partial_parse(project_path, self.cache_dir)
                else:
                    latest_partial_parse = get_partial_parse_path(project_path)

            if latest_partial_parse is not None and latest_partial_parse.exists():
                logger.info("Partial parse is enabled and the latest partial parse file is %s", latest_partial_parse)
                cache._copy_partial_parse_to_project(latest_partial_parse, tmpdir_path)

            with (
                self.profile_config.ensure_profile(
                    use_mock_values=self.render_config.enable_mock_profile
                ) as profile_values,
                environ(self.env_vars),
            ):
                profile_path, env_vars = profile_values
                env = os.environ.copy()
                env.update(env_vars)

                self.local_flags = [
                    "--project-dir",
                    str(tmpdir),
                    "--profiles-dir",
                    str(profile_path.parent),
                    "--profile",
                    self.profile_config.profile_name,
                    "--target",
                    self.profile_config.target_name,
                ]

                self.target_dir = Path(env.get(DBT_TARGET_PATH_ENVVAR) or tmpdir_path / DBT_TARGET_DIR_NAME)
                env[DBT_TARGET_PATH_ENVVAR] = str(self.target_dir)

                self.log_dir = Path(env.get(DBT_LOG_PATH_ENVVAR) or tmpdir_path / DBT_LOG_DIR_NAME)
                env[DBT_LOG_PATH_ENVVAR] = str(self.log_dir)

                if self.should_install_dbt_deps and has_non_empty_dependencies_file(self.project_path):
                    if is_cache_package_lockfile_enabled(project_path):
                        latest_package_lockfile = _get_latest_cached_package_lockfile(project_path)
                        if latest_package_lockfile:
                            _copy_cached_package_lockfile_to_project(latest_package_lockfile, tmpdir_path)
                    self.run_dbt_deps(dbt_cmd, tmpdir_path, env)

                self._load_dbt_ls_graph(dbt_cmd, tmpdir_path, env, reuse_selected_nodes)

            if self.should_use_partial_parse_cache():
                partial_parse_file = get_partial_parse_path(tmpdir_path)
                if partial_parse_file.exists() and self.cache_dir:
                    cache._update_partial_parse_cache(partial_parse_file, self.cache_dir)

    def _load_dbt_ls_graph(self, dbt_cmd: str, tmp_dir: Path, env: dict[str, str], reuse_selected_nodes: bool) -> None:
        if reuse_selected_nodes:
            self._load_unfiltered_nodes_via_dbt_ls(dbt_cmd, tmp_dir, env)
            return
        nodes = self.run_dbt_ls(dbt_cmd, self.project_path, tmp_dir, env)
        self.nodes = nodes
        self.filtered_nodes = nodes
        if self._has_unrendered_model_ancestors():
            self._load_unfiltered_nodes_via_dbt_ls(dbt_cmd, tmp_dir, env)

    def load_via_dbt_ls_file(self) -> None:
        """
        This is between dbt ls and full manifest. It allows to use the output (needs to be json output) of the dbt ls as a
        file stored in the image you run Cosmos on. The advantage is that you can use the parser from LoadMode.DBT_LS without
        actually running dbt ls every time. BUT you will need one dbt ls file for each separate group.

        This technically should increase performance and also removes the necessity to have your whole dbt project copied
        to the airflow image.
        """
        self.load_method = LoadMode.DBT_LS_FILE
        logger.info("Trying to parse the dbt project `%s` using a dbt ls output file...", self.project.project_name)

        if not self.render_config.is_dbt_ls_file_available():
            raise CosmosLoadDbtException(f"Unable to load dbt ls file using {self.render_config.dbt_ls_path}")

        project_path = self.render_config.project_path
        if not project_path:
            raise CosmosLoadDbtException("Unable to load dbt ls file without RenderConfig.project_path")
        with open(self.render_config.dbt_ls_path) as fp:  # type: ignore[arg-type]
            dbt_ls_output = fp.read()
            nodes = parse_dbt_ls_output(project_path=project_path, ls_stdout=dbt_ls_output)

        self.nodes = nodes
        self.filtered_nodes = nodes

    def load_via_custom_parser(self) -> None:
        """
        This is the least accurate way of loading `dbt` projects and filtering them out, since it uses custom Cosmos
        logic, which is usually a subset of what is available in `dbt`.

        Internally, it uses the legacy Cosmos DbtProject representation and converts it to the current
        nodes list representation.

        Updates in-place:
        * self.nodes
        * self.filtered_nodes
        """
        self.load_method = LoadMode.CUSTOM
        warnings.warn(
            "Using `load_method` = `LoadMode.CUSTOM` is deprecated in current version and will"
            " be removed in Cosmos 2.0",
            DeprecationWarning,
        )
        logger.info("Trying to parse the dbt project `%s` using a custom Cosmos method...", self.project.project_name)

        if self.render_config.selector:
            raise CosmosLoadDbtException(
                "RenderConfig.selector is not yet supported when loading dbt projects using the LoadMode.CUSTOM parser."
            )

        if not self.render_config.project_path or not self.execution_config.project_path:
            raise CosmosLoadDbtException(
                "Unable to load dbt project without RenderConfig.dbt_project_path and ExecutionConfig.dbt_project_path"
            )

        project = LegacyDbtProject(
            project_name=self.render_config.project_path.stem,
            dbt_root_path=self.render_config.project_path.parent.as_posix(),
            dbt_models_dir=_configured_dirs(
                self.project.models_paths, self.project.models_relative_paths, self.project.dbt_project_path
            ),
            dbt_seeds_dir=_configured_dirs(
                self.project.seeds_paths, self.project.seeds_relative_paths, self.project.dbt_project_path
            ),
            dbt_snapshots_dir=_configured_dirs(
                self.project.snapshots_paths, self.project.snapshots_relative_paths, self.project.dbt_project_path
            ),
            dbt_vars=self.dbt_vars,
        )
        nodes = {}
        models = itertools.chain(
            project.models.items(), project.snapshots.items(), project.seeds.items(), project.tests.items()
        )
        for model_name, model in models:
            config = {item.split(":")[0]: item.split(":")[-1] for item in model.config.config_selectors}
            tags = [selector for selector in model.config.config_selectors if selector.startswith("tags:")]
            node = DbtNode(
                unique_id=f"{model.type.value}.{self.project.project_name}.{model_name}",
                resource_type=_classify_resource_type(DbtResourceType(model.type.value), config),
                depends_on=list(model.config.upstream_models),
                path_base=self.execution_config.project_path,
                original_file_path=model.path.relative_to(self.render_config.project_path),
                tags=tags or [],
                config=config,
            )
            nodes[model_name] = node

        self.nodes = nodes
        self.filtered_nodes = select_nodes(
            project_dir=self.execution_config.project_path,
            nodes=nodes,
            select=self.render_config.select,
            exclude=self.render_config.exclude,
        )

    def _get_yaml_selectors_remote_cache(self, remote_cache_dir: Path | ObjectStoragePath) -> dict[str, Any]:
        """Loads the remote cache for the yaml selectors."""
        cache_dict: dict[str, Any] = {}
        remote_cache_key_path = remote_cache_dir / self.cache_key / "yaml_selectors_cache.json"
        if remote_cache_key_path.exists():
            with remote_cache_key_path.open("r") as fp:
                cache_dict = json.load(fp)
        return cache_dict

    def get_yaml_selectors_cache(self) -> dict[str, Any]:
        """
        Retrieve previously saved YAML selectors from an Airflow Variable, decompressing the selector data.

        Outputs:
        {
            "version": "cache-version",
            "yaml_selectors": YamlSelectors instance reconstructed from cached dictionaries,
            "last_modified": "Isoformat timestamp"
        }
        """
        cache_dict: dict[str, Any] = {}

        airflow_variable_exceptions: list[type[BaseException]] = [json.decoder.JSONDecodeError, KeyError]
        try:
            from airflow.sdk.exceptions import AirflowRuntimeError
        except ImportError:
            pass
        else:
            airflow_variable_exceptions.append(AirflowRuntimeError)

        try:
            remote_cache_dir = _configure_remote_cache_dir()
            cache_dict = (
                self._get_yaml_selectors_remote_cache(remote_cache_dir)
                if remote_cache_dir
                else Variable.get(self.cache_key, deserialize_json=True)
            )
        except tuple(airflow_variable_exceptions):
            return cache_dict
        else:
            raw_selectors_compressed = cache_dict.pop("raw_selectors_compressed", None)
            parsed_selectors_compressed = cache_dict.pop("parsed_selectors_compressed", None)

            if raw_selectors_compressed and parsed_selectors_compressed:
                encoded_raw = base64.b64decode(raw_selectors_compressed.encode())
                raw_selectors = json.loads(zlib.decompress(encoded_raw).decode())

                encoded_parsed = base64.b64decode(parsed_selectors_compressed.encode())
                parsed_selectors = json.loads(zlib.decompress(encoded_parsed).decode())

                cache_dict["yaml_selectors"] = YamlSelectors(raw_selectors, parsed_selectors)
            else:
                # Missing selector keys indicates wrong cache type or corrupted cache
                # Return empty dict to trigger cache miss and force fresh selector parsing
                cache_dict = {}
        return cache_dict

    def save_yaml_selectors_cache(self, yaml_selectors: YamlSelectors) -> None:
        """
        Store compressed and encoded YAML selectors into an Airflow Variable.

        Stores:
        {
            "version": "cache-version",
            "raw_selectors_compressed": "compressed raw selector definitions",
            "parsed_selectors_compressed": "compressed parsed selector definitions",
            "last_modified": "Isoformat timestamp"
        }
        """
        raw_selectors_json = json.dumps(yaml_selectors.raw, sort_keys=True)
        compressed_raw = zlib.compress(raw_selectors_json.encode("utf-8"))
        encoded_raw = base64.b64encode(compressed_raw)
        raw_selectors_compressed = encoded_raw.decode("utf-8")

        parsed_selectors_json = json.dumps(yaml_selectors.parsed, sort_keys=True)
        compressed_parsed = zlib.compress(parsed_selectors_json.encode("utf-8"))
        encoded_parsed = base64.b64encode(compressed_parsed)
        parsed_selectors_compressed = encoded_parsed.decode("utf-8")

        cache_dict = {
            "version": cache._calculate_yaml_selectors_cache_current_version(
                self.cache_key,
                self.project_path,
                yaml_selectors.raw,
                self.get_dbt_yaml_selectors_cache_key_args(yaml_selectors.impl_version),
            ),
            "raw_selectors_compressed": raw_selectors_compressed,
            "parsed_selectors_compressed": parsed_selectors_compressed,
            "last_modified": datetime.datetime.now(datetime.UTC).isoformat(),
            **self.airflow_metadata,
        }
        remote_cache_dir = _configure_remote_cache_dir()
        if remote_cache_dir:
            remote_cache_key_path = remote_cache_dir / self.cache_key / "yaml_selectors_cache.json"
            with remote_cache_key_path.open("w") as fp:
                json.dump(cache_dict, fp)
        else:
            self._save_cache_to_variable(cache_dict, "YAML selectors")

    def parse_yaml_selectors(self, selector_definitions: dict[str, Any]) -> YamlSelectors:
        """
        Parse the YAML selectors definitions into a YamlSelectors instance.

        Args:
            selector_definitions (dict[str, Any]): The selector definitions from the dbt manifest.

        Returns:
            YamlSelectors: A YamlSelectors instance
        """
        yaml_selectors = YamlSelectors.parse(
            selector_definitions, lax_parsing_enabled=settings.enable_lax_selector_parsing
        )

        if self.should_use_yaml_selectors_cache():
            self.save_yaml_selectors_cache(yaml_selectors)

        return yaml_selectors

    def load_parsed_selectors(self, selector_definitions: dict[str, Any]) -> YamlSelectors:
        """
        Load the YamlSelectors from cache if available, otherwise parse the YAML selectors definitions.

        Args:
            selector_definitions (dict[str, Any]): The selector definitions from the dbt manifest.

        Returns:
            YamlSelectors: A YamlSelectors instance
        """
        logger.info("Trying to parse the dbt yaml selectors using %s...", self.cache_key)

        if self.should_use_yaml_selectors_cache():
            cache_dict = self.get_yaml_selectors_cache()

            if not cache_dict:
                logger.info("Cosmos performance: Cache miss for %s", self.cache_key)

                return self.parse_yaml_selectors(selector_definitions)

            cache_version: str = cache_dict["version"]
            yaml_selectors: YamlSelectors = cache_dict["yaml_selectors"]

            current_version = cache._calculate_yaml_selectors_cache_current_version(
                self.cache_key,
                self.project_path,
                selector_definitions,
                self.get_dbt_yaml_selectors_cache_key_args(yaml_selectors.impl_version),
            )

            if cache_dict and not cache.were_yaml_selectors_modified(cache_version, current_version):
                logger.info(
                    "Cosmos performance [%s|%s]: The cache size for %s is %s",
                    platform.node(),
                    os.getpid(),
                    self.cache_key,
                    len(yaml_selectors.parsed),
                )
                logger.info("Cosmos performance: Cache hit for %s - %s", self.cache_key, current_version)

                return yaml_selectors

        logger.info("Cosmos performance: Cache miss for %s - skipped", self.cache_key)

        return self.parse_yaml_selectors(selector_definitions)

    def _load_nodes_from_manifest_data(self, manifest: dict[str, Any], project_path: Path) -> dict[str, DbtNode]:
        """Build a nodes dict from manifest resources (nodes, sources, exposures)."""
        resources = {**manifest.get("nodes", {}), **manifest.get("sources", {}), **manifest.get("exposures", {})}
        # env_vars may be an XComArg here, which is only resolved when the task runs
        render_env_vars = self.env_vars if isinstance(self.env_vars, dict) else {}
        with environ(render_env_vars):
            packages_subpath = get_dbt_packages_subpath(project_path)
        manifest_metadata = manifest.get("metadata")
        manifest_project_name = manifest_metadata.get("project_name") if isinstance(manifest_metadata, dict) else None
        nodes: dict[str, DbtNode] = {}
        for unique_id, node_dict in resources.items():
            node = _build_dbt_node_from_manifest_resource(
                unique_id, node_dict, project_path, packages_subpath, manifest_project_name
            )
            if node is not None:
                nodes[node.unique_id] = node
        return nodes

    def _apply_manifest_node_selection(self, nodes: dict[str, DbtNode], manifest: dict[str, Any]) -> None:
        """Set self.nodes and self.filtered_nodes using selector or render_config select/exclude."""
        project_dir = self.execution_config.project_path
        if self.render_config.selector:
            selector_definitions = manifest.get("selectors", {})
            if not selector_definitions:
                if TYPE_CHECKING:
                    assert self.project.manifest_path is not None  # pragma: no cover
                raise CosmosLoadDbtException(f"Selectors not found in manifest file `{self.project.manifest_path}`")

            yaml_selectors = self.load_parsed_selectors(selector_definitions)
            selections = yaml_selectors.get_parsed(self.render_config.selector)
            if not selections:
                error_message = f"Selector `{self.render_config.selector}` not found in parsed YAML selectors"
                if settings.enable_lax_selector_parsing:
                    error_message += ". Check logs - the selector may have parsing errors logged as warnings"
                raise CosmosLoadDbtException(error_message)

            select, exclude = selections["select"], selections["exclude"]
        else:
            select, exclude = self.render_config.select, self.render_config.exclude
        self.nodes = nodes
        if not select and not exclude:
            self.filtered_nodes = nodes
            self.excluded_node_ids = set()
            return
        selected_ids, self.excluded_node_ids = select_node_ids(project_dir, nodes, select or [], exclude or [])
        # update_node_dependency adds a test back next to every rendered parent, so it also needs the excluded tests
        # that select never reached (for example with ``select path:models``).
        self.filtered_nodes = get_nodes_from_subset(nodes, selected_ids - self.excluded_node_ids)

    def _load_manifest_from_file(self, manifest_path: Path | ObjectStoragePath) -> dict[str, Any]:
        """
        Load and parse a dbt manifest JSON file.

        Uses orjson for faster parsing if enabled and available, otherwise falls back to standard json.

        Args:
            manifest_path: Path to the manifest.json file

        Returns:
            Parsed manifest dictionary

        Raises:
            CosmosLoadDbtException: If the manifest file is empty, not valid JSON, the parsed manifest root is not a dictionary, or `orjson` is enabled but not installed.
        """

        if settings.enable_orjson_parser and orjson:
            open_mode = "rb"
            parse_function = orjson.loads
            decode_errors: tuple[type[BaseException], ...] = (orjson.JSONDecodeError,)
        elif settings.enable_orjson_parser:
            raise CosmosLoadDbtException("orjson is not installed. Install it with: pip install orjson")
        else:
            open_mode = "r"
            parse_function = json.loads
            decode_errors = (json.JSONDecodeError, UnicodeDecodeError)

        try:
            with manifest_path.open(open_mode) as fp:
                content = fp.read()
                if not content or content.isspace():
                    raise CosmosLoadDbtException(f"Failed to load dbt manifest at `{manifest_path}`: file is empty")
                manifest = parse_function(content)
        except decode_errors as e:
            raise CosmosLoadDbtException(
                f"Failed to load dbt manifest at `{manifest_path}`: file is not valid JSON ({e})"
            ) from e

        if manifest is None:
            return {}

        if not isinstance(manifest, dict):
            raise CosmosLoadDbtException(
                f"Invalid dbt manifest file `{manifest_path}`: expected top-level JSON object, got {type(manifest).__name__}"
            )

        return manifest

    def load_from_dbt_manifest(self) -> None:
        """
        This approach accurately loads `dbt` projects using the `manifest.json` dbt manifest artifact.

        However, since the Manifest does not represent filters, it relies on the Custom Cosmos implementation
        to filter out the nodes relevant to the user (based on self.exclude and self.select).

        Updates in-place:
        * self.nodes
        * self.filtered_nodes
        """
        self.load_method = LoadMode.DBT_MANIFEST
        logger.info("Trying to parse the dbt project `%s` using a dbt manifest...", self.project.project_name)

        if not self.project.is_manifest_available():
            raise CosmosLoadDbtException(f"Unable to load manifest using {self.project.manifest_path}")

        if not self.execution_config.project_path:
            raise CosmosLoadDbtException("Unable to load manifest without ExecutionConfig.dbt_project_path")

        if TYPE_CHECKING:
            assert self.project.manifest_path is not None  # pragma: no cover

        manifest = self._load_manifest_from_file(self.project.manifest_path)

        project_path = self.execution_config.project_path
        nodes = self._load_nodes_from_manifest_data(manifest, project_path)
        self._apply_manifest_node_selection(nodes, manifest)

    def _load_unfiltered_nodes_via_dbt_ls(self, dbt_cmd: str, tmp_dir: Path, env: dict[str, str]) -> None:
        # dbt ls already applied the selection, so excluded nodes and their parents are
        # invisible in `nodes`. Fetch the full graph once so the gaps can be bridged.
        logger.info(
            "Some selected nodes depend on excluded models, seeds or snapshots; "
            "running an extra unfiltered dbt ls to restore their ordering..."
        )
        self.unfiltered_nodes = self.run_dbt_ls(dbt_cmd, self.project_path, tmp_dir, env, include_selection=False)

    def _has_unrendered_model_ancestors(self) -> bool:
        """True when a rendered non-test node depends on an unrendered model, seed or snapshot.

        Sources are ignored on purpose: `dbt ls` never lists them, so their absence is
        expected rather than a selection gap.

        Bridging rewires a rendered node to a *rendered* ancestor of its unrendered
        parent, so it can only change something when at least two rendered non-test
        nodes exist. A single-node selection (e.g. `select=["orders"]`) has no candidate
        ancestor; skip the check there so it doesn't trigger a pointless extra `dbt ls`.
        """
        rendered = [node for node in self.filtered_nodes.values() if node.resource_type != DbtResourceType.TEST]
        if len(rendered) < 2:
            return False
        for node in rendered:
            for parent_id in node.depends_on:
                if parent_id not in self.filtered_nodes and parent_id.split(".", 1)[0] in ("model", "seed", "snapshot"):
                    return True
        return False

    def bridge_filtered_dependencies(self) -> None:
        """
        Rewire rendered nodes to their nearest rendered ancestors.

        When select/exclude removes a node that sits between two rendered nodes, the
        rendered subgraph loses the ordering between the two. For every rendered non-test
        node, use the closest rendered ancestors as task parents. Keep the original
        dbt lineage for consumers like the Watcher freshness callback. An unrendered
        parent with no rendered ancestor is also kept in the task dependencies, where
        it cannot create an Airflow edge. Tests always use their original parents.
        """
        graph = self.unfiltered_nodes or self.nodes
        selected_ids = set(self.filtered_nodes)
        for node in self.nodes.values():
            node._bridged_task_parents = None
        unrendered_parent_ids = {
            parent_id
            for node in self.filtered_nodes.values()
            if node.resource_type != DbtResourceType.TEST
            for parent_id in node.depends_on
            if parent_id not in selected_ids
        }
        if not unrendered_parent_ids:
            return

        nearest = _find_nearest_selected_ancestors(graph, selected_ids, unrendered_parent_ids)
        for node in self.filtered_nodes.values():
            if node.resource_type == DbtResourceType.TEST:
                continue
            bridged_depends_on: list[str] = []
            for parent_id in node.depends_on:
                if parent_id in selected_ids:
                    bridged_depends_on.append(parent_id)
                    continue
                ancestors = nearest.get(parent_id)
                if ancestors:
                    bridged_depends_on.extend(sorted(ancestors))
                else:
                    bridged_depends_on.append(parent_id)
            if bridged_depends_on != node.depends_on:
                node._bridged_task_parents = list(dict.fromkeys(bridged_depends_on))

    def update_node_dependency(self) -> None:
        """
        This will update the property `has_test` if node has `dbt` test and update the property
        `has_non_detached_test` if there's at least one non-detached `dbt` test.
        Also builds `tests_per_model`: a mapping of model unique_id to its associated test names.

        Updates in-place:
        * self.filtered_nodes
        * self.tests_per_model
        """
        tests_per_model: TestsPerModel = {}
        for _, node in list(self.nodes.items()):
            if node.resource_type == DbtResourceType.TEST:
                if node.unique_id in self.excluded_node_ids:
                    continue
                for node_id in node.depends_on:
                    if node_id in self.filtered_nodes:
                        self.filtered_nodes[node_id].has_test = True
                        self.filtered_nodes[node.unique_id] = node
                        if (
                            len(node.depends_on) == 1
                            or self.render_config.should_detach_multiple_parents_tests is False
                        ):
                            self.filtered_nodes[node_id].has_non_detached_test = True
                        tests_per_model.setdefault(node_id, []).append(node.unique_id)
            else:
                for parent_node_id in node.depends_on:
                    parent_node = self.nodes.get(parent_node_id)
                    if parent_node is not None:
                        parent_node.downstream.append(node.unique_id)
        self.tests_per_model = tests_per_model
