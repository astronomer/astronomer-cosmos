"""Module that contains all Cosmos config classes."""

from __future__ import annotations

import contextlib
import math
import shutil
import tempfile
import warnings
from collections.abc import Callable, Iterator
from dataclasses import InitVar, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

try:
    from airflow.sdk import ObjectStoragePath
except ImportError:
    from airflow.io.path import ObjectStoragePath

from cosmos import settings
from cosmos.cache import create_cache_profile, get_cached_profile, is_profile_cache_enabled
from cosmos.constants import (
    DEFAULT_PROFILES_FILE_NAME,
    FILE_SCHEME_AIRFLOW_DEFAULT_CONN_ID_MAP,
    DbtResourceType,
    ExecutionMode,
    FolderTaskGroupCycleBehavior,
    InvocationMode,
    LoadMode,
    SeedRenderingBehavior,
    SourceRenderingBehavior,
    TestBehavior,
    TestIndirectSelection,
)
from cosmos.dbt.executable import get_system_dbt
from cosmos.exceptions import CosmosValueError
from cosmos.log import get_logger

if TYPE_CHECKING:
    from pydantic import BaseModel

    from cosmos.profiles import BaseProfileMapping

logger = get_logger(__name__)

# Has no trailing period because ``dbt_project_path_bundle_hint``, which may follow it, starts with one.
MISSING_MANIFEST_HINT = (
    ". The dbt manifest must exist at this path wherever the DAG is parsed (dbt writes it to `target/manifest.json` "
    "by default). Run `dbt parse` or `dbt compile`, then deploy or upload the file to this path. If only some "
    "deployments include it, this error can appear and disappear between them"
)


class CosmosConfigException(Exception):
    """
    Exceptions related to user misconfiguration.
    """

    pass


@dataclass
class RenderConfig:
    """
    Class for setting general Cosmos config.

    :param emit_datasets: If enabled model nodes emit Airflow Datasets for downstream cross-DAG
    dependencies. Defaults to the ``[cosmos] emit_assets`` Airflow setting (``True`` unless configured)
    :param test_behavior: The behavior for running tests. Defaults to after each (model)
    :param load_method: The parsing method for loading the dbt model. Defaults to AUTOMATIC
    :param invocation_mode: If `LoadMode.DBT_LS` is used, define how dbt ls should be run: using dbtRunner (default) or Python subprocess.
    :param select: A list of dbt select arguments (e.g. 'config.materialized:incremental')
    :param exclude: A list of dbt exclude arguments (e.g. 'tag:nightly')
    :param selector: Name of a dbt YAML selector to use for parsing. Only supported when using ``load_method=LoadMode.DBT_LS`` or ``LoadMode.DBT_MANIFEST`` (since Cosmos 1.13).
    :param dbt_deps: (deprecated) Configure to run dbt deps when using dbt ls for dag parsing
    :param node_converters: a dictionary mapping a ``DbtResourceType`` into a callable. Users can control how to render dbt nodes in Airflow. Only supported when using ``load_method=LoadMode.DBT_MANIFEST`` or ``LoadMode.DBT_LS``.
    :param node_conversion_by_task_group: A boolean that allows users to do node conversion at the task group level instead of task level.  Defaults to True.
    :param dbt_executable_path: The path to the dbt executable for dag generation. Defaults to dbt if available on the path.
    :param env_vars: (Deprecated since Cosmos 1.3 use ProjectConfig.env_vars) A dictionary of environment variables for rendering. Only supported when using ``LoadMode.DBT_LS``.
    :param dbt_project_path: Configures the DBT project location accessible on the airflow controller for DAG rendering. Mutually Exclusive with ProjectConfig.dbt_project_path. Required when using ``load_method=LoadMode.DBT_LS`` or ``load_method=LoadMode.CUSTOM``.
    :param dbt_ls_path: Configures the location of an output of ``dbt ls``. Required when using ``load_method=LoadMode.DBT_LS_FILE``.
    :param enable_mock_profile: Allows to enable/disable mocking profile. Enabled by default. Mock profiles are useful for parsing Cosmos DAGs in the CI, but should be disabled to benefit from partial parsing (since Cosmos 1.4).
    :param group_nodes_by_folder: When enabled, groups nodes by folder structure, creating a ``TaskGroup`` per resource type and folder. Disabled by default.
    :param source_rendering_behavior: Determines how source nodes are rendered when using cosmos default source node rendering (ALL, NONE, WITH_TESTS_OR_FRESHNESS). Defaults to "NONE" (since Cosmos 1.6).
    :param source_pruning: Determines if source nodes without a corresponding downstream task should be removed or not. Default is False
    :param seed_rendering_behavior: Determines how seed nodes are rendered and run (ALWAYS, WHEN_SEED_CHANGES, RENDER_ONLY, NONE). Defaults to "ALWAYS", preserving the original Cosmos behaviour of always rendering and running seeds. WHEN_SEED_CHANGES is only supported for ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV and ExecutionMode.AIRFLOW_ASYNC, and is incompatible with TestBehavior.BUILD. Under ExecutionMode.WATCHER, only ALWAYS is meaningful: a single dbt build runs seeds regardless of this setting.
    :param airflow_vars_to_purge_dbt_ls_cache: Specify Airflow variables that will affect the LoadMode.DBT_LS cache.
    :param airflow_vars_to_purge_dbt_yaml_selectors_cache: Specify Airflow variables that will affect the parsed manifest YamlSelectors cache.
    :param normalize_task_id: A callable that takes a dbt node as input and returns the task ID. This allows users to assign a custom node ID separate from the display name.
    :param normalize_task_display_name: A callable that takes a dbt node as input and returns the task display name. This allows users to assign a custom task display name separate from the node ID.
    :param should_detach_multiple_parents_tests: A boolean that allows users to decide whether to run tests with multiple parent dependencies in separate tasks.
    :param enable_owner_inheritance: A boolean that allows users to enable the owner inheritance from dbt models to airflow tasks. Defaults to True.
    :param ephemeral_models_as_empty_operator: A boolean that controls how ephemeral models are rendered. Ephemeral models are inlined as CTEs into downstream models and never written to the warehouse, so running them via a dbt operator is effectively a no-op. When True (default), they are rendered as ``EmptyOperator`` tasks, which preserves the dependency chain that passes through them while avoiding wasted dbt invocations and decluttering the DAG. Set to False to render them as regular dbt run tasks.
    :param folder_task_group_cycle_behavior: Determines what happens when ``group_nodes_by_folder`` creates folder ``TaskGroup`` objects that depend on each other in a cycle (WARN, MERGE, RAISE). Defaults to WARN, which logs each cycle on Airflow 3.3.1 and later. MERGE moves the nodes of the cyclic folders, including their subfolders, into their closest shared parent folder, which changes their task ids. RAISE fails with a ``CosmosValueError``. MERGE and RAISE apply on every Airflow version.
    """

    emit_datasets: bool = settings.emit_assets
    test_behavior: TestBehavior = TestBehavior.AFTER_EACH
    load_method: LoadMode = LoadMode.AUTOMATIC
    invocation_mode: InvocationMode = InvocationMode.DBT_RUNNER
    select: list[str] = field(default_factory=list)
    exclude: list[str] = field(default_factory=list)
    selector: str | None = None
    dbt_deps: bool | None = None
    node_converters: dict[DbtResourceType, Callable[..., Any]] | None = None
    node_conversion_by_task_group: bool | None = True
    dbt_executable_path: str | Path = get_system_dbt()
    env_vars: dict[str, str] | None = None
    dbt_project_path: InitVar[str | Path | None] = None
    dbt_ls_path: Path | None = None
    project_path: Path | None = field(init=False)
    enable_mock_profile: bool = True
    group_nodes_by_folder: bool = False
    source_rendering_behavior: SourceRenderingBehavior = SourceRenderingBehavior.NONE
    source_pruning: bool = False
    seed_rendering_behavior: SeedRenderingBehavior = SeedRenderingBehavior.ALWAYS
    airflow_vars_to_purge_dbt_ls_cache: list[str] = field(default_factory=list)
    airflow_vars_to_purge_dbt_yaml_selectors_cache: list[str] = field(default_factory=list)
    normalize_task_id: Callable[..., Any] | None = None
    normalize_task_display_name: Callable[..., Any] | None = None
    should_detach_multiple_parents_tests: bool = False
    enable_owner_inheritance: bool | None = True
    ephemeral_models_as_empty_operator: bool = True
    folder_task_group_cycle_behavior: FolderTaskGroupCycleBehavior = FolderTaskGroupCycleBehavior.WARN

    def __post_init__(self, dbt_project_path: str | Path | None) -> None:
        try:
            self.folder_task_group_cycle_behavior = FolderTaskGroupCycleBehavior(self.folder_task_group_cycle_behavior)
        except ValueError as exc:
            raise CosmosValueError(
                f"Invalid folder_task_group_cycle_behavior {self.folder_task_group_cycle_behavior!r}. "
                f"Use a FolderTaskGroupCycleBehavior or one of {[behavior.value for behavior in FolderTaskGroupCycleBehavior]}."
            ) from exc
        if self.env_vars:
            warnings.warn(
                "RenderConfig.env_vars is deprecated since Cosmos 1.3 and will be removed in Cosmos 2.0. Use ProjectConfig.env_vars instead.",
                DeprecationWarning,
            )
        if self.dbt_deps is not None:
            warnings.warn(
                "RenderConfig.dbt_deps is deprecated since Cosmos 1.9 and will be removed in Cosmos 2.0. Use ProjectConfig.install_dbt_deps instead.",
                DeprecationWarning,
            )
        if self.source_rendering_behavior is None:
            warnings.warn(
                "Passing None for source_rendering_behavior is not supported. "
                "Use SourceRenderingBehavior.NONE to disable source rendering. "
                "Defaulting to SourceRenderingBehavior.NONE.",
                UserWarning,
            )
            self.source_rendering_behavior = SourceRenderingBehavior.NONE
        if (
            self.seed_rendering_behavior == SeedRenderingBehavior.WHEN_SEED_CHANGES
            and self.test_behavior == TestBehavior.BUILD
        ):
            raise CosmosValueError(
                "SeedRenderingBehavior.WHEN_SEED_CHANGES is incompatible with TestBehavior.BUILD: under "
                "TestBehavior.BUILD seeds run via `dbt build` as a single task and cannot be selectively "
                "skipped based on CSV changes. Use TestBehavior.AFTER_EACH/AFTER_ALL/NONE, or "
                "SeedRenderingBehavior.ALWAYS."
            )
        self.project_path = Path(dbt_project_path) if dbt_project_path else None
        # allows us to initiate this attribute from Path objects and str
        self.dbt_ls_path = Path(self.dbt_ls_path) if self.dbt_ls_path else None

    @property
    def project_name(self) -> str:
        if self.project_path:
            return Path(self.project_path).stem
        else:
            return ""

    def validate_dbt_command(self, fallback_cmd: str | Path = "") -> None:
        """
        When using LoadMode.DBT_LS, the dbt executable path is necessary for rendering.

        Validates that the original dbt command works, if not, attempt to use the fallback_dbt_cmd.
        If neither works, raise an exception.

        The fallback behaviour is necessary for Cosmos < 1.2.2 backwards compatibility.
        """
        if not shutil.which(self.dbt_executable_path):
            if isinstance(fallback_cmd, Path):
                fallback_cmd = fallback_cmd.as_posix()

            if fallback_cmd and shutil.which(fallback_cmd):
                self.dbt_executable_path = fallback_cmd
            else:
                raise CosmosConfigException(
                    "Unable to find the dbt executable, attempted: "
                    f"<{self.dbt_executable_path}>" + (f" and <{fallback_cmd}>." if fallback_cmd else ".")
                )

    def is_dbt_ls_file_available(self) -> bool:
        """
        Check if the `dbt ls` output is set and if the file exists.
        """
        if not self.dbt_ls_path:
            return False

        return self.dbt_ls_path.exists()


def _as_path_list(value: str | Path | list[str | Path]) -> list[str | Path]:
    """Normalizes a single path or a list of paths into a list of paths."""
    if isinstance(value, (str, Path)):
        return [value]
    return list(value)


def _resolve_deprecated_relative_path(
    plural_value: str | Path | list[str | Path] | None,
    singular_value: str | Path | None,
    default: str,
    singular_name: str,
    plural_name: str,
) -> str | Path | list[str | Path]:
    """Resolves a plural relative-path arg and its deprecated singular counterpart into one value.

    Raises if both are explicitly set, since it would otherwise be unclear (and was previously
    silently resolved by preferring the deprecated singular value) which one should win. Returns
    singular_value (with a DeprecationWarning) if only it is set, plural_value if only it is set,
    and `default` if neither is set.
    """
    if plural_value is not None and singular_value is not None:
        raise CosmosValueError(
            f"ProjectConfig.{plural_name} and the deprecated ProjectConfig.{singular_name} were both "
            f"set. Remove ProjectConfig.{singular_name} and use only ProjectConfig.{plural_name}."
        )
    if singular_value is not None:
        warnings.warn(
            f"ProjectConfig.{singular_name} is deprecated since Cosmos 1.16 and will be removed in "
            f"Cosmos 2.0. Use ProjectConfig.{plural_name} instead.",
            DeprecationWarning,
            # stacklevel=3: skip this frame and _resolve_deprecated_relative_path's caller
            # (ProjectConfig.__init__) to point at the user's own ProjectConfig(...) call site.
            stacklevel=3,
        )
        return singular_value
    if plural_value is not None:
        return plural_value
    return default


class ProjectConfig:
    """
    Class for setting project config.

    :param dbt_project_path: The path to the dbt project directory. Example: /path/to/dbt/project. Defaults to None
    :param install_dbt_deps: Run dbt deps during DAG parsing and task execution. Defaults to True. To control
        ``dbt deps`` per DAG run via an Airflow template (e.g. ``"{{ params.install_deps }}"``), set
        ``ExecutionConfig.install_dbt_deps`` instead, which overrides this value at task execution time only.
    :param copy_dbt_packages: Copy dbt_packages directory, if it exists, instead of creating a symbolic link. If not set, fetches the value from [cosmos]default_copy_dbt_packages (False by default).
    :param models_relative_path: Deprecated since Cosmos 1.16, use ``models_relative_paths`` instead. Will be removed in
        Cosmos 2.0.
    :param seeds_relative_path: Deprecated since Cosmos 1.16, use ``seeds_relative_paths`` instead. Will be removed in
        Cosmos 2.0.
    :param snapshots_relative_path: Deprecated since Cosmos 1.16, use ``snapshots_relative_paths`` instead. Will be
        removed in Cosmos 2.0.
    :param manifest_path: The absolute path to the dbt manifest file. Defaults to None
    :param manifest_conn_id: Name of the Airflow connection used to access the manifest file if it is not stored locally. Defaults to None
    :param project_name: Allows the user to define the project name.
    Required if dbt_project_path is not defined. Defaults to the folder name of dbt_project_path.
    :param env_vars: Dictionary of environment variables that are used for both rendering and execution. Rendering with
        env vars is only supported when using ``RenderConfig.LoadMode.DBT_LS`` load mode.
    :param dbt_vars: Dictionary of dbt variables for the project. This argument overrides variables defined in your dbt_project.yml
        file. The dictionary is dumped to a yaml string and passed to dbt commands as the --vars argument. Variables are only
        supported for rendering when using ``RenderConfig.LoadMode.DBT_LS`` and ``RenderConfig.LoadMode.CUSTOM`` load mode.
    :param partial_parse: If True, then attempt to use the ``partial_parse.msgpack`` if it exists. This is only used
        for the ``LoadMode.DBT_LS`` load mode, and for the ``ExecutionMode.LOCAL`` and ``ExecutionMode.VIRTUALENV``
        execution modes.
    :param models_relative_paths: The relative path(s) to the dbt models directories within the project. Accepts a single
        path or a list of paths. Keyword-only. Defaults to ``["models"]``
    :param seeds_relative_paths: The relative path(s) to the dbt seeds directories within the project. Accepts a single
        path or a list of paths. Keyword-only. Defaults to ``["seeds"]``
    :param snapshots_relative_paths: The relative path(s) to the dbt snapshots directories within the project. Accepts a
        single path or a list of paths. Keyword-only. Defaults to ``["snapshots"]``
    """

    dbt_project_path: Path | None = None
    install_dbt_deps: bool = True
    copy_dbt_packages: bool = settings.default_copy_dbt_packages
    manifest_path: Path | ObjectStoragePath | None = None
    models_paths: list[Path]
    seeds_paths: list[Path]
    snapshots_paths: list[Path]
    models_relative_paths: list[Path]
    seeds_relative_paths: list[Path]
    snapshots_relative_paths: list[Path]
    project_name: str

    def __init__(
        self,
        dbt_project_path: str | Path | None = None,
        install_dbt_deps: bool = True,
        copy_dbt_packages: bool = settings.default_copy_dbt_packages,
        models_relative_path: str | Path | None = None,
        seeds_relative_path: str | Path | None = None,
        snapshots_relative_path: str | Path | None = None,
        manifest_path: str | Path | None = None,
        manifest_conn_id: str | None = None,
        project_name: str | None = None,
        env_vars: dict[str, str] | None = None,
        dbt_vars: dict[str, str] | None = None,
        partial_parse: bool = True,
        *,
        models_relative_paths: str | Path | list[str | Path] | None = None,
        seeds_relative_paths: str | Path | list[str | Path] | None = None,
        snapshots_relative_paths: str | Path | list[str | Path] | None = None,
    ):
        models_relative_paths = _resolve_deprecated_relative_path(
            models_relative_paths, models_relative_path, "models", "models_relative_path", "models_relative_paths"
        )
        seeds_relative_paths = _resolve_deprecated_relative_path(
            seeds_relative_paths, seeds_relative_path, "seeds", "seeds_relative_path", "seeds_relative_paths"
        )
        snapshots_relative_paths = _resolve_deprecated_relative_path(
            snapshots_relative_paths,
            snapshots_relative_path,
            "snapshots",
            "snapshots_relative_path",
            "snapshots_relative_paths",
        )
        # Assigned here, not as a class-level default, so instances don't share one mutable list.
        # The relative paths are kept regardless of whether dbt_project_path is set on this config:
        # the project root may instead be supplied through RenderConfig/ExecutionConfig, and rendering
        # still needs to know which directories the user configured.
        self.models_relative_paths = [Path(p) for p in _as_path_list(models_relative_paths)]
        self.seeds_relative_paths = [Path(p) for p in _as_path_list(seeds_relative_paths)]
        self.snapshots_relative_paths = [Path(p) for p in _as_path_list(snapshots_relative_paths)]
        self.models_paths = []
        self.seeds_paths = []
        self.snapshots_paths = []
        # Since we allow dbt_project_path to be defined in ExecutionConfig and RenderConfig
        #   dbt_project_path may not always be defined here.
        # We do, however, still require that both manifest_path and project_name be defined, or neither be defined.
        if not dbt_project_path:
            if manifest_path and not project_name or project_name and not manifest_path:
                raise CosmosValueError(
                    "If ProjectConfig.dbt_project_path is not defined, ProjectConfig.manifest_path and ProjectConfig.project_name must be defined together, or both left undefined."
                )
        if project_name:
            self.project_name = project_name

        if dbt_project_path:
            self.dbt_project_path = Path(dbt_project_path)
            self.models_paths = [self.dbt_project_path / p for p in self.models_relative_paths]
            self.seeds_paths = [self.dbt_project_path / p for p in self.seeds_relative_paths]
            self.snapshots_paths = [self.dbt_project_path / p for p in self.snapshots_relative_paths]
            if not project_name:
                self.project_name = self.dbt_project_path.stem

        if manifest_path:
            manifest_path_str = str(manifest_path)
            if not manifest_conn_id:
                manifest_scheme = manifest_path_str.split("://")[0]
                # Use the default Airflow connection ID for the scheme if it is not provided.
                manifest_conn_id = FILE_SCHEME_AIRFLOW_DEFAULT_CONN_ID_MAP.get(manifest_scheme, lambda: None)()

            self.manifest_path = ObjectStoragePath(manifest_path_str, conn_id=manifest_conn_id)

        self.env_vars = env_vars
        self.dbt_vars = dbt_vars
        self.partial_parse = partial_parse
        self.install_dbt_deps = install_dbt_deps
        self.copy_dbt_packages = copy_dbt_packages

    @property
    def models_path(self) -> Path | None:
        """Deprecated since Cosmos 1.16, use ``models_paths`` instead. Will be removed in Cosmos 2.0."""
        warnings.warn(
            "ProjectConfig.models_path is deprecated since Cosmos 1.16 and will be removed in Cosmos 2.0. "
            "Use ProjectConfig.models_paths instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.models_paths[0] if self.models_paths else None

    @models_path.setter
    def models_path(self, value: Path | None) -> None:
        """Deprecated since Cosmos 1.16, use ``models_paths`` instead. Will be removed in Cosmos 2.0."""
        warnings.warn(
            "ProjectConfig.models_path is deprecated since Cosmos 1.16 and will be removed in Cosmos 2.0. "
            "Use ProjectConfig.models_paths instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        self.models_paths = [value] if value is not None else []

    @property
    def seeds_path(self) -> Path | None:
        """Deprecated since Cosmos 1.16, use ``seeds_paths`` instead. Will be removed in Cosmos 2.0."""
        warnings.warn(
            "ProjectConfig.seeds_path is deprecated since Cosmos 1.16 and will be removed in Cosmos 2.0. "
            "Use ProjectConfig.seeds_paths instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.seeds_paths[0] if self.seeds_paths else None

    @seeds_path.setter
    def seeds_path(self, value: Path | None) -> None:
        """Deprecated since Cosmos 1.16, use ``seeds_paths`` instead. Will be removed in Cosmos 2.0."""
        warnings.warn(
            "ProjectConfig.seeds_path is deprecated since Cosmos 1.16 and will be removed in Cosmos 2.0. "
            "Use ProjectConfig.seeds_paths instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        self.seeds_paths = [value] if value is not None else []

    @property
    def snapshots_path(self) -> Path | None:
        """Deprecated since Cosmos 1.16, use ``snapshots_paths`` instead. Will be removed in Cosmos 2.0."""
        warnings.warn(
            "ProjectConfig.snapshots_path is deprecated since Cosmos 1.16 and will be removed in Cosmos 2.0. "
            "Use ProjectConfig.snapshots_paths instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.snapshots_paths[0] if self.snapshots_paths else None

    @snapshots_path.setter
    def snapshots_path(self, value: Path | None) -> None:
        """Deprecated since Cosmos 1.16, use ``snapshots_paths`` instead. Will be removed in Cosmos 2.0."""
        warnings.warn(
            "ProjectConfig.snapshots_path is deprecated since Cosmos 1.16 and will be removed in Cosmos 2.0. "
            "Use ProjectConfig.snapshots_paths instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        self.snapshots_paths = [value] if value is not None else []

    def validate_project(self) -> None:
        """
        Validates necessary context is present for a project.
        There are 2 cases we need to account for
          1 - the entire dbt project
          2 - the dbt manifest
        Here, we can assume if the project path is provided, we have scenario 1.
        If the project path is not provided, we have a scenario 2
        """

        mandatory_paths: dict[str, Path | ObjectStoragePath | None] = {}
        # We validate the existence of paths added to the `mandatory_paths` map by calling the `exists()` method on each
        # one. If a `manifest_path` is provided, we cast it to an `airflow.io.path.ObjectStoragePath` instance during
        # `ProjectConfig` initialisation, and it includes the `exists()` method. For the remaining paths in the
        # `mandatory_paths` map, we cast them to `pathlib.Path` objects to ensure that the subsequent `exists()` call
        # while iterating on the `mandatory_paths` map works correctly for all paths, thereby validating the project.
        if self.dbt_project_path:
            project_yml_path = self.dbt_project_path / "dbt_project.yml"
            mandatory_paths["dbt_project.yml"] = Path(project_yml_path) if project_yml_path else None
            for i, models_path in enumerate(self.models_paths):
                mandatory_paths[f"models directory[{i}]"] = Path(models_path)
        if self.manifest_path:
            mandatory_paths["manifest"] = self.manifest_path

        # Imported lazily to avoid a circular import at module load: cosmos.dbt.project pulls in
        # cosmos.settings, and cosmos.config is imported very early (via the plugin/listeners) while
        # cosmos.settings is still initialising.
        from cosmos.dbt.project import dbt_project_path_bundle_hint

        for name, path in mandatory_paths.items():
            if path is None or not path.exists():
                manifest_hint = MISSING_MANIFEST_HINT if name == "manifest" else ""
                raise CosmosValueError(
                    f"Could not find {name} at {path}"
                    + manifest_hint
                    + dbt_project_path_bundle_hint(self.dbt_project_path)
                )

    def is_manifest_available(self) -> bool:
        """
        Check if the `dbt` project manifest is set and if the file exists.
        """
        return self.manifest_path.exists() if self.manifest_path else False


@dataclass
class ProfileConfig:
    """
    Class for setting profile config. Supports two modes of operation:
    1. Using a user-supplied profiles.yml file. If using this mode, set profiles_yml_filepath to the
    path to the file.
    2. Using cosmos to map Airflow connections to dbt profiles. If using this mode, set
    profile_mapping to a subclass of BaseProfileMapping.

    :param profile_name: The name of the dbt profile to use.
    :param target_name: The name of the dbt target to use.
    :param profiles_yml_filepath: The path to a profiles.yml file to use.
    :param profile_mapping: A mapping of Airflow connections to dbt profiles.
    """

    # should always be set to be explicit
    profile_name: str
    target_name: str

    # should be set if using a user-supplied profiles.yml
    profiles_yml_filepath: str | Path | None = None

    # should be set if using cosmos to map Airflow connections to dbt profiles
    profile_mapping: BaseProfileMapping | None = None

    def __post_init__(self) -> None:
        self.validate_profile()

    def validate_profile(self) -> None:
        """Validates that we have enough information to render a profile."""
        if not self.profiles_yml_filepath and not self.profile_mapping:
            raise CosmosValueError("Either profiles_yml_filepath or profile_mapping must be set to render a profile")
        if self.profiles_yml_filepath and self.profile_mapping:
            raise CosmosValueError(
                "Both profiles_yml_filepath and profile_mapping are defined and are mutually exclusive. Ensure only one of these is defined."
            )

    def validate_profiles_yml(self) -> None:
        """Validates a user-supplied profiles.yml is present"""
        if self.profiles_yml_filepath and not Path(self.profiles_yml_filepath).exists():
            raise CosmosValueError(f"The file {self.profiles_yml_filepath} does not exist.")

    def get_profile_type(self) -> str:
        from cosmos.profiles.base import BaseProfileMapping as _BaseProfileMapping

        if isinstance(self.profile_mapping, _BaseProfileMapping):
            return str(self.profile_mapping.dbt_profile_type)

        profile_path = self._get_profile_path()

        with open(profile_path) as file:
            profiles = yaml.safe_load(file)

            profile = profiles[self.profile_name]
            target_type = profile["outputs"][self.target_name]["type"]
            return str(target_type)

    def _get_profile_path(self, use_mock_values: bool = False) -> Path:
        """
        Handle the profile caching mechanism.

        Check if profile object version is exist then reuse it
        Otherwise, create profile yml for requested object and return the profile path
        """
        if self.profiles_yml_filepath:
            return Path(self.profiles_yml_filepath)

        assert self.profile_mapping  # To satisfy MyPy
        current_profile_version = self.profile_mapping.version(self.profile_name, self.target_name, use_mock_values)
        cached_profile_path = get_cached_profile(current_profile_version)
        if cached_profile_path:
            logger.info("Profile found in cache using profile: %s.", cached_profile_path)
            return cached_profile_path
        else:
            profile_contents = self.profile_mapping.get_profile_file_contents(
                profile_name=self.profile_name, target_name=self.target_name, use_mock_values=use_mock_values
            )
            profile_path = create_cache_profile(current_profile_version, profile_contents)
            logger.info("Profile not found in cache storing and using profile: %s.", profile_path)
            return profile_path

    @contextlib.contextmanager
    def ensure_profile(
        self, desired_profile_path: Path | None = None, use_mock_values: bool = False
    ) -> Iterator[tuple[Path, dict[str, str]]]:
        """Context manager to ensure that there is a profile. If not, create one."""
        if self.profiles_yml_filepath:
            logger.info("Using user-supplied profiles.yml at %s", self.profiles_yml_filepath)
            yield Path(self.profiles_yml_filepath), {}
        elif self.profile_mapping:
            if is_profile_cache_enabled():
                logger.info("Profile caching is enable.")
                cached_profile_path = self._get_profile_path(use_mock_values)
                env_vars = {} if use_mock_values else self.profile_mapping.env_vars
                yield cached_profile_path, env_vars
            else:
                profile_contents = self.profile_mapping.get_profile_file_contents(
                    profile_name=self.profile_name, target_name=self.target_name, use_mock_values=use_mock_values
                )
                env_vars = {} if use_mock_values else self.profile_mapping.env_vars

                if desired_profile_path:
                    logger.info(
                        "Writing profile to %s with the following contents:\n%s",
                        desired_profile_path,
                        profile_contents,
                    )
                    # write profile_contents to desired_profile_path using yaml library
                    desired_profile_path.write_text(profile_contents)
                    yield desired_profile_path, env_vars
                else:
                    with tempfile.TemporaryDirectory() as temp_dir:
                        temp_file = Path(temp_dir) / DEFAULT_PROFILES_FILE_NAME
                        logger.info(
                            "Creating temporary profiles.yml with use_mock_values=%s at %s with the following contents:\n%s",
                            use_mock_values,
                            temp_file,
                            profile_contents,
                        )
                        temp_file.write_text(profile_contents)
                        yield temp_file, env_vars


@dataclass
class ExecutionConfig:
    """
    Contains configuration about how to execute dbt.

    :param execution_mode: The execution mode for dbt. Defaults to local
    :param invocation_mode: The invocation mode for the dbt command. This is only configurable for ExecutionMode.LOCAL.
    :param test_indirect_selection: The mode to configure the test behavior when performing indirect selection.
    :param dbt_executable_path: The path to the dbt executable for runtime execution. Defaults to dbt if available on the path.
    :param dbt_project_path: Configures the DBT project location accessible at runtime for dag execution. This is the project path in a docker container for ExecutionMode.DOCKER or ExecutionMode.KUBERNETES. Mutually Exclusive with ProjectConfig.dbt_project_path
    :param install_dbt_deps: Whether to run ``dbt deps`` at task execution time. When set, overrides
        ``ProjectConfig.install_dbt_deps`` for execution only (it does not affect DAG parsing). Accepts a
        boolean or an Airflow Jinja-templated string (e.g. ``"{{ params.install_deps }}"``) that renders to a
        boolean or boolean-like string, so ``dbt deps`` can be controlled per DAG run. Defaults to None
        (fall back to ``ProjectConfig.install_dbt_deps``).
    :param virtualenv_dir: Directory path to locate the (cached) virtual env that
    should be used for execution when execution mode is set to `ExecutionMode.VIRTUALENV`
    :param async_py_requirements:  A list of Python packages to install when `ExecutionMode.AIRFLOW_ASYNC` is used. This parameter is required only if both `enable_setup_async_task` and `enable_teardown_async_task` are set to `True`.
    Example: `["dbt-postgres==1.8.0"]`
    :param setup_operator_args: A dictionary of producer operator parameters. These will override the values supplied in operator_args for producer operator.
        Pass ``freshness_callback`` here in `ExecutionMode.WATCHER` to override the default skip-propagation logic when ``source_rendering_behavior`` is not ``NONE``. **Experimental**.
        The callable receives ``(context, dag, task_group, nodes, sources_json)`` and must return a list of ``(unique_id, state)`` tuples.
    """

    execution_mode: ExecutionMode = ExecutionMode.LOCAL
    invocation_mode: InvocationMode | None = None
    test_indirect_selection: TestIndirectSelection = TestIndirectSelection.EAGER
    dbt_executable_path: str | Path = field(default_factory=get_system_dbt)

    install_dbt_deps: bool | str | None = None
    dbt_project_path: InitVar[str | Path | None] = None
    virtualenv_dir: str | Path | None = None

    project_path: Path | None = field(init=False)
    async_py_requirements: list[str] | None = None
    setup_operator_args: dict[str, Any] | None = None

    def __post_init__(self, dbt_project_path: str | Path | None) -> None:
        if self.invocation_mode and self.execution_mode not in (
            ExecutionMode.WATCHER,
            ExecutionMode.LOCAL,
            ExecutionMode.VIRTUALENV,
        ):
            raise CosmosValueError(
                "ExecutionConfig.invocation_mode is only configurable for ExecutionMode.WATCHER, ExecutionMode.LOCAL, and ExecutionMode.VIRTUALENV."
            )
        if self.execution_mode == ExecutionMode.VIRTUALENV:
            if self.invocation_mode == InvocationMode.DBT_RUNNER:
                raise CosmosValueError(
                    "InvocationMode.DBT_RUNNER has not been implemented for ExecutionMode.VIRTUALENV"
                )
            elif self.invocation_mode is None:
                logger.debug(
                    "Defaulting to InvocationMode.SUBPROCESS as it is the only supported invocation mode for ExecutionMode.VIRTUALENV"
                )
                self.invocation_mode = InvocationMode.SUBPROCESS
        self.project_path = Path(dbt_project_path) if dbt_project_path else None


@dataclass
class AIConfig:
    """
    Configuration for optional AI-assisted features in Cosmos. **Experimental**.

    It requires ``apache-airflow-providers-common-ai>=1.0.0``, which needs Python 3.11+ and Airflow 2.11+. Install it
    with the ``ai`` extra of Cosmos. See :ref:`ai-config`.

    :param llm_conn_id: Airflow connection ID for the LLM provider. It can be any ``pydanticai*`` connection type
        defined by apache-airflow-providers-common-ai: ``pydanticai``, ``pydanticai_azure``, ``pydanticai_bedrock``
        or ``pydanticai_vertex``.
    :param diagnose_on_failure: When True, diagnose a failed dbt task with an LLM call, on its final attempt, and
        append a structured root-cause summary to the exception message. Defaults to False.
    :param introspect_schema: When True, let the diagnosis agent list the tables related to the failed node and read
        their column definitions (never row data) to confirm hypotheses, e.g. whether a column exists. It needs
        ``ProfileConfig.profile_mapping`` with an SQL connection (one whose Airflow hook is a ``DbApiHook``) and
        ``apache-airflow-providers-common-ai[sql]``. Otherwise, it is skipped with a warning. Defaults to False.
    :param timeout_seconds: Time limit for the LLM run. When it is reached, the run is cancelled and the task fails
        with the standard exception, without a diagnosis. It starts after the connection is loaded, and it is only
        checked while Cosmos waits for the model, so a call that blocks its thread is cancelled when it returns.
        Defaults to 30.
    :param max_requests: Most requests that the agent can make to the model: the answer, and the schema checks before
        it. Defaults to 8.
    :param max_failed_nodes: Most failed dbt nodes of the task that are sent to the model. Defaults to 5.
    :param max_message_chars: Most characters of the error message of each failed node. A longer one keeps its head and
        its tail. Defaults to 4000.
    :param max_sql_chars: Most characters of the compiled SQL of each failed node. A longer one keeps its head and its
        tail. Defaults to 8000.
    :param max_output_chars: Most characters of the dbt output that are sent when dbt fails before it runs a node, such
        as on a compilation error. The end of the output is kept. Defaults to 8000.
    :param max_artifact_mb: The biggest dbt artifact (``run_results.json`` or ``manifest.json``) that is read, in MB. A
        bigger one is skipped, to protect the memory of the worker. Defaults to 50.
    :param diagnosis_output_type: Optional custom pydantic model class describing the structured output the
        diagnosis agent should produce. Defaults to Cosmos's built-in ``cosmos.ai.diagnostics.DbtFailureDiagnosis``
        (fields ``root_cause``, ``suggested_fix``, ``confidence``). Field descriptions on a custom model are used to
        guide the LLM, so prefer ``pydantic.Field(description=...)`` on each field.
    :param diagnosis_instructions: Optional custom system instructions for the diagnosis agent. Defaults to Cosmos's
        built-in prompt for ``DbtFailureDiagnosis`` (or a generic one if ``diagnosis_output_type`` is also set).
    :param redactor: Optional callable applied to the text sent to the LLM, after Airflow's secrets masker. Use it to
        hide what the masker cannot know, such as a secret that only exists as a dbt variable.
    """

    llm_conn_id: str
    diagnose_on_failure: bool = False
    introspect_schema: bool = False
    timeout_seconds: float = 30.0
    max_requests: int = 8
    max_failed_nodes: int = 5
    max_message_chars: int = 4000
    max_sql_chars: int = 8000
    max_output_chars: int = 8000
    max_artifact_mb: int = 50
    diagnosis_output_type: type[BaseModel] | None = None
    diagnosis_instructions: str | None = None
    redactor: Callable[[str], str] | None = None

    def __post_init__(self) -> None:
        if not self.llm_conn_id or not isinstance(self.llm_conn_id, str):
            raise CosmosValueError("AIConfig.llm_conn_id must be a non-empty Airflow connection ID.")
        timeout = self.timeout_seconds
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout < math.inf:
            raise CosmosValueError(f"AIConfig.timeout_seconds must be a finite number above 0, got {timeout!r}.")
        for name in (
            "max_requests",
            "max_failed_nodes",
            "max_message_chars",
            "max_sql_chars",
            "max_output_chars",
            "max_artifact_mb",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise CosmosValueError(f"AIConfig.{name} must be a whole number of at least 1, got {value!r}.")
        if self.diagnosis_output_type is not None:
            # Imported here: pydantic is not a dependency of Cosmos, nor of Airflow 2, and Cosmos must import without it.
            from pydantic import BaseModel

            if not (isinstance(self.diagnosis_output_type, type) and issubclass(self.diagnosis_output_type, BaseModel)):
                raise CosmosValueError(
                    "AIConfig.diagnosis_output_type must be a pydantic model class (a subclass of pydantic.BaseModel), "
                    f"got {self.diagnosis_output_type!r}."
                )
        if self.redactor is not None and not callable(self.redactor):
            raise CosmosValueError(f"AIConfig.redactor must be callable, got {self.redactor!r}.")
