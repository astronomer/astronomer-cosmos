from __future__ import annotations

from collections import OrderedDict, defaultdict
from collections.abc import Callable, Iterable
from copy import deepcopy
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

try:  # Airflow 3
    from airflow.sdk.bases.operator import BaseOperator
except ImportError:  # Airflow 2
    from airflow.models import BaseOperator

from airflow.models.base import ID_LEN as AIRFLOW_MAX_ID_LENGTH
from packaging.version import Version

try:
    from airflow.sdk import DAG
except ImportError:
    from airflow.models.dag import DAG  # type: ignore[assignment]

try:
    # Airflow 3.1 onwards
    from airflow.sdk import TaskGroup
except ImportError:
    from airflow.utils.task_group import TaskGroup

from cosmos import settings
from cosmos.airflow.compatibility import EMPTY_OPERATOR_CLASS_PATH
from cosmos.config import ExecutionConfig, RenderConfig
from cosmos.constants import (
    AIRFLOW_VERSION,
    DBT_SETUP_ASYNC_TASK_ID,
    DBT_TEARDOWN_ASYNC_TASK_ID,
    DEFAULT_DBT_RESOURCES,
    PRODUCER_WATCHER_DONE_TASK_ID,
    PRODUCER_WATCHER_TASK_ID,
    SUPPORTED_BUILD_RESOURCES,
    TESTABLE_DBT_RESOURCES,
    DbtResourceType,
    ExecutionMode,
    FolderTaskGroupCycleBehavior,
    SeedRenderingBehavior,
    SourceRenderingBehavior,
    TestBehavior,
    TestIndirectSelection,
)
from cosmos.core.airflow import get_airflow_task as create_airflow_task
from cosmos.core.graph.entities import Task as TaskMetadata
from cosmos.dbt.graph import DbtNode
from cosmos.exceptions import CosmosValueError
from cosmos.log import get_logger

if TYPE_CHECKING:
    from cosmos.operators._watcher.aggregation import TestsPerModel

logger = get_logger(__name__)

FOLDER_CYCLE_ISSUE_URL = "https://github.com/astronomer/astronomer-cosmos/issues/3082"
FOLDER_CYCLE_MESSAGE = (
    "The folder TaskGroups %s depend on each other in a cycle through these dbt dependencies: %s. "
    "The dbt graph is acyclic, but Airflow treats each TaskGroup as one unit: Airflow 3.4 warns about TaskGroups "
    "that depend on each other in a cycle, Airflow 3.5 is expected to reject the DAG at parse time, and Airflow "
    "3.3.1 and 3.3.2 can fail to render the Grid and Graph views. %s See %s."
)


MAX_LISTED_FOLDER_CYCLE_EDGES = 10


class _FolderEdge(NamedTuple):
    """A dependency between two nodes, with the folder TaskGroups each one sits in."""

    parent_folders: tuple[str, ...]
    child_folders: tuple[str, ...]
    parent_unit: str
    child_unit: str
    label: str


class _TaskPlacement(NamedTuple):
    """The id of a task or TaskGroup, with its folders before and after a merge, checked for id clashes."""

    label: str
    task_id: str | None
    folders: tuple[str, ...]
    merged_folders: tuple[str, ...]


class _TestTaskIds(NamedTuple):
    """The predicted ids of the detached test tasks, by node id, and of the AFTER_ALL test task."""

    detached: dict[str, str | None]
    after_all: str | None


def _convert_list_to_str(value: list[str] | str | None) -> str | None:
    """Convert a list of strings to a space-separated string for dbt CLI flags.

    RenderConfig stores select/exclude as list[str], but AbstractDbtBase operators
    expect them as str | None. This helper bridges the two interfaces without
    requiring a breaking change to AbstractDbtBase.
    """
    if isinstance(value, list):
        return " ".join(value) if value else None
    return value


def _snake_case_to_camelcase(value: str) -> str:
    """Convert snake_case to CamelCase

    Example: foo_bar_baz -> FooBarBaz

    :param value: Value to convert to CamelCase
    :return: Converted value
    """
    return "".join(x.capitalize() for x in value.lower().split("_"))


def calculate_operator_class(
    execution_mode: ExecutionMode,
    dbt_class: str,
) -> str:
    """
    Given an execution mode and dbt class, return the operator class path to use.

    :param execution_mode: Cosmos execution mode (e.g. local, virtualenv, docker, kubernetes)
    :param dbt_class: The dbt command being used (e.g. DbtSnapshot, DbtRun, DbtSeed)
    :returns: path string to the correspondent Cosmos Airflow operator
    (e.g. cosmos.operators.localDbtSnapshotLocalOperator)
    """
    return (
        f"cosmos.operators.{execution_mode.value}.{dbt_class}{_snake_case_to_camelcase(execution_mode.value)}Operator"
    )


def _is_source_used_by_filtered_nodes(source_node: DbtNode, filtered_nodes: dict[str, DbtNode]) -> bool:
    """
    Check if a source node is referenced by any of the filtered nodes.

    :param source_node: The source node to check
    :param filtered_nodes: Dictionary of filtered nodes
    :returns: True if the source is used by any filtered node, False otherwise
    """
    source_id = source_node.unique_id

    # Check if any filtered node depends on this source
    for node in filtered_nodes.values():
        if source_id in node.depends_on:
            return True

    return False


def calculate_leaves(tasks_ids: list[str], nodes: dict[str, DbtNode]) -> list[str]:
    """
    Return a list of unique_ids for nodes that are not parents (don't have dependencies on other tasks).

    :param tasks_ids: Node/task IDs which are materialized in the Airflow DAG
    :param nodes: Dictionary mapping dbt nodes (node.unique_id to node)
    :returns: List of unique_ids for the nodes that are graph leaves
    """
    parents = []
    leaves = []
    materialized_nodes = [node for node in nodes.values() if node.unique_id in tasks_ids]
    for node in materialized_nodes:
        parents.extend(node.depends_on)
    parents_ids = set(parents)
    for node in materialized_nodes:
        if node.unique_id not in parents_ids:
            leaves.append(node.unique_id)
    return leaves


def _split_exclude(value: list[str] | str | None) -> list[str]:
    """Normalize an ``exclude`` value (space-separated str, list, or None) to a list of items."""
    if isinstance(value, str):
        return value.split()
    if isinstance(value, list):
        return list(value)
    return []


def exclude_detached_tests_if_needed(
    node: DbtNode,
    task_args: dict[str, str],
    detached_from_parent: dict[str, list[DbtNode]] | None = None,
) -> None:
    """
    Add exclude statements if there are tests associated to the model that should be run detached from the model/tests.

    Change task_args in-place.
    """
    if detached_from_parent is None:
        detached_from_parent = {}
    exclude_items = _split_exclude(task_args.get("exclude"))
    tests_detached_from_this_node: list[DbtNode] = detached_from_parent.get(node.unique_id, [])
    for test_node in tests_detached_from_this_node:
        exclude_items.append(test_node.resource_name.split(".")[0])
    if exclude_items:
        task_args["exclude"] = _convert_list_to_str(exclude_items) or ""


def forward_render_exclude_to_test(task_args: dict[str, Any], render_config: RenderConfig | None) -> None:
    """
    Forward ``RenderConfig.exclude`` to a node command that runs tests, in-place — a per-model
    (AFTER_EACH / detached) test task, or the inline ``dbt build`` command under TestBehavior.BUILD.

    Exclusions are purely additive: the render-level excludes are unioned with any exclude already
    present in ``task_args`` (e.g. supplied via ``operator_args``), preserving both. ``select`` /
    ``selector`` are intentionally not forwarded here.
    See https://github.com/astronomer/astronomer-cosmos/issues/1763.
    """
    if render_config is None or not render_config.exclude:
        return
    existing_items = _split_exclude(task_args.get("exclude"))
    render_items = _split_exclude(render_config.exclude)
    merged = existing_items + [item for item in render_items if item not in existing_items]
    task_args["exclude"] = _convert_list_to_str(merged)


def _honor_on_warning_callback(task_args: dict[str, Any], on_warning_callback: Callable[..., Any] | None) -> None:
    """
    Resolve the effective ``on_warning_callback`` for a node command that supports it, in-place.

    The top-level ``DbtDag`` / ``DbtTaskGroup`` / ``DbtToAirflowConverter`` argument takes precedence. When it is
    unset (``None``), a callback the user passed through ``operator_args`` -- which reaches us already inside
    ``task_args`` -- is preserved instead of being silently dropped.

    The key is always set, so the operator is handed an explicit ``None`` when neither source supplies a callback.
    See https://github.com/astronomer/astronomer-cosmos/issues/2869.
    """
    if on_warning_callback is None:
        on_warning_callback = task_args.get("on_warning_callback")
    task_args["on_warning_callback"] = on_warning_callback


def _override_profile_if_needed(task_kwargs: dict[str, Any], profile_kwargs_override: dict[str, Any]) -> None:
    """
    Changes in-place the profile configuration if it needs to be overridden.
    """
    if profile_kwargs_override:
        modified_profile_config = deepcopy(task_kwargs["profile_config"])
        modified_profile_kwargs_override = deepcopy(profile_kwargs_override)
        profile_mapping_override = modified_profile_kwargs_override.pop("profile_mapping", {})
        for key, value in modified_profile_kwargs_override.items():
            setattr(modified_profile_config, key, value)
        if modified_profile_config.profile_mapping and profile_mapping_override:
            for key, value in profile_mapping_override.items():
                setattr(modified_profile_config.profile_mapping, key, value)
        task_kwargs["profile_config"] = modified_profile_config


_WATCHER_TO_FALLBACK_EXECUTION_MODE = {
    ExecutionMode.WATCHER: ExecutionMode.LOCAL,
    ExecutionMode.WATCHER_KUBERNETES: ExecutionMode.KUBERNETES,
    ExecutionMode.WATCHER_GCP_GKE: ExecutionMode.GCP_GKE,
}


def _calculate_test_operator_class(execution_mode: ExecutionMode, render_config: RenderConfig | None) -> str:
    """Resolve the operator class path for a dbt test task.

    For an ``AFTER_ALL`` test running under a ``WATCHER*`` execution mode, the test itself runs in the
    corresponding concrete mode (LOCAL / KUBERNETES / GCP_GKE); otherwise it uses ``execution_mode`` directly.
    """
    if (
        render_config is not None
        and render_config.test_behavior == TestBehavior.AFTER_ALL
        and execution_mode in _WATCHER_TO_FALLBACK_EXECUTION_MODE
    ):
        execution_mode = _WATCHER_TO_FALLBACK_EXECUTION_MODE[execution_mode]
    return calculate_operator_class(execution_mode=execution_mode, dbt_class="DbtTest")


def create_test_task_metadata(
    test_task_name: str,
    execution_mode: ExecutionMode,
    test_indirect_selection: TestIndirectSelection,
    task_args: dict[str, Any],
    on_warning_callback: Callable[..., Any] | None = None,
    node: DbtNode | None = None,
    render_config: RenderConfig | None = None,
    detached_from_parent: dict[str, list[DbtNode]] | None = None,
    enable_owner_inheritance: bool | None = None,
    test_operator_kwargs: dict[str, Any] | None = None,
) -> TaskMetadata:
    """
    Create the metadata that will be used to instantiate the Airflow Task that will be used to run the Dbt test node.

    :param test_task_name: Name of the Airflow task to be created
    :param execution_mode: The Cosmos execution mode we're aiming to run the dbt task at (e.g. local)
    :param task_args: Arguments to be used to instantiate an Airflow Task
    :param on_warning_callback: A callback function called on warnings with additional Context variables “test_names”
        and “test_results” of type List.
    :param node: If the test relates to a specific node, the node reference
    :param render_config: The RenderConfig for the dbt project. Its ``exclude`` is forwarded to the test task (for
        every test behavior); its ``select`` / ``selector`` are applied only to the TestBehavior.AFTER_ALL task.
    :param detached_from_parent: Dictionary that maps node ids and their children tests that should be run detached
    :param test_operator_kwargs: ``operator_kwargs`` declared by the dbt test nodes this task runs. They take
        precedence over the arguments inherited from ``node``, the resource being tested.
    :returns: The metadata necessary to instantiate the source dbt node as an Airflow task.
    """
    task_args = dict(task_args)
    _honor_on_warning_callback(task_args, on_warning_callback)
    # Test operators (DbtTest*) do not emit DatasetAlias
    task_args["emit_datasets"] = False
    extra_context = {}
    detached_from_parent = detached_from_parent or {}
    task_owner = ""

    if test_indirect_selection != TestIndirectSelection.EAGER:
        task_args["indirect_selection"] = test_indirect_selection.value
    if node is not None:
        if node.resource_type == DbtResourceType.SOURCE:
            task_args["select"] = f"source:{node.resource_name}"
        elif is_detached_test(node):
            task_args["select"] = node.resource_name.split(".")[0]
        else:  # tested with node.resource_type == DbtResourceType.SEED or DbtResourceType.SNAPSHOT
            task_args["select"] = node.resource_name

        forward_render_exclude_to_test(task_args, render_config)

        extra_context = {"dbt_node_config": node.context_dict}
        task_owner = node.owner
    elif render_config is not None:  # TestBehavior.AFTER_ALL
        task_args["select"] = _convert_list_to_str(render_config.select)
        task_args["selector"] = render_config.selector
        task_args["exclude"] = _convert_list_to_str(render_config.exclude)

    if node:
        exclude_detached_tests_if_needed(node, task_args, detached_from_parent)
        _override_profile_if_needed(task_args, node.profile_config_to_override)

    if not enable_owner_inheritance:
        task_owner = ""

    args_to_override: dict[str, Any] = {}
    if node:
        args_to_override = node.operator_kwargs_to_override

    operator_class = _calculate_test_operator_class(execution_mode, render_config)

    return TaskMetadata(
        id=test_task_name,
        owner=task_owner,
        operator_class=operator_class,
        arguments={**task_args, **args_to_override, **(test_operator_kwargs or {})},
        extra_context=extra_context,
    )


def _get_task_id_and_args(
    node: DbtNode,
    args: dict[str, Any],
    use_task_group: bool,
    execution_mode: ExecutionMode,
    normalize_task_id: Callable[..., Any] | None,
    normalize_task_display_name: Callable[..., Any] | None,
    resource_suffix: str,
    include_resource_type: bool = False,
) -> tuple[str, dict[str, Any]]:
    """
    Generate task ID and update args with display name if needed.
    """
    args_update = args
    task_name = f"{node.name}_{resource_suffix}"

    if include_resource_type:
        task_name = f"{node.name}_{node.resource_type.value}_{resource_suffix}"

    if use_task_group:
        task_id = resource_suffix

    elif normalize_task_id and not normalize_task_display_name:
        task_id = normalize_task_id(node)
        args_update["task_display_name"] = task_name
    elif not normalize_task_id and normalize_task_display_name:
        task_id = task_name
        args_update["task_display_name"] = normalize_task_display_name(node)
    elif normalize_task_id and normalize_task_display_name:
        task_id = normalize_task_id(node)
        args_update["task_display_name"] = normalize_task_display_name(node)
    else:
        task_id = task_name

    return task_id, args_update


def create_dbt_resource_to_class(test_behavior: TestBehavior) -> dict[str, str]:
    """
    Return the map from dbt node type to Cosmos class prefix that should be used
    to handle them.
    """

    if test_behavior == TestBehavior.BUILD:
        dbt_resource_to_class = {
            DbtResourceType.MODEL: "DbtBuild",
            DbtResourceType.SNAPSHOT: "DbtBuild",
            DbtResourceType.SEED: "DbtBuild",
            DbtResourceType.SEMANTIC_METRIC_VIEW: "DbtBuild",
            DbtResourceType.TEST: "DbtTest",
            DbtResourceType.SOURCE: "DbtSource",
        }
    else:
        dbt_resource_to_class = {
            DbtResourceType.MODEL: "DbtRun",
            DbtResourceType.SNAPSHOT: "DbtSnapshot",
            DbtResourceType.SEED: "DbtSeed",
            DbtResourceType.SEMANTIC_METRIC_VIEW: "DbtSemanticMetricView",
            DbtResourceType.TEST: "DbtTest",
            DbtResourceType.SOURCE: "DbtSource",
        }
    return dbt_resource_to_class


def create_task_metadata(  # noqa: C901
    node: DbtNode,
    execution_mode: ExecutionMode,
    args: dict[str, Any],
    dbt_dag_task_group_identifier: str,
    render_config: RenderConfig = RenderConfig(),
    use_task_group: bool = False,
    test_indirect_selection: TestIndirectSelection = TestIndirectSelection.EAGER,
    on_warning_callback: Callable[..., Any] | None = None,
    detached_from_parent: dict[str, list[DbtNode]] | None = None,
    filtered_nodes: dict[str, DbtNode] | None = None,
) -> TaskMetadata | None:
    """
    Create the metadata that will be used to instantiate the Airflow Task used to run the Dbt node.

    :param node: The dbt node which we desired to convert into an Airflow Task
    :param execution_mode: Where Cosmos should run each dbt task (e.g. ExecutionMode.LOCAL, ExecutionMode.KUBERNETES).
         Default is ExecutionMode.LOCAL.
    :param args: Arguments to be used to instantiate an Airflow Task
    :param dbt_dag_task_group_identifier: Identifier to refer to the DbtDAG or DbtTaskGroup in the DAG.
    :param use_task_group: It determines whether to use the name as a prefix for the task id or not.
        If it is False, then use the name as a prefix for the task id, otherwise do not.
    :param on_warning_callback: A callback function called on warnings with additional Context variables “test_names”
        and “test_results” of type List. This is param available for dbt test and dbt source freshness command.
    :param detached_from_parent: Dictionary that maps node ids and their children tests that should be run detached
    :returns: The metadata necessary to instantiate the source dbt node as an Airflow task.
    """
    dbt_resource_to_class = create_dbt_resource_to_class(render_config.test_behavior)

    # Make a copy to avoid issues with mutable arguments
    args = {**args}

    if DbtResourceType(node.resource_type) in DEFAULT_DBT_RESOURCES and node.resource_type in dbt_resource_to_class:
        extra_context: dict[str, Any] = {
            "dbt_node_config": node.context_dict,
            "dbt_dag_task_group_identifier": dbt_dag_task_group_identifier,
            "package_name": node.package_name,
        }
        resource_suffix_map = {
            TestBehavior.BUILD: "build",
            DbtResourceType.MODEL: "run",
            DbtResourceType.SEMANTIC_METRIC_VIEW: "semantic_metric_run",
        }
        resource_suffix = (
            resource_suffix_map.get(render_config.test_behavior)
            or resource_suffix_map.get(node.resource_type)
            or node.resource_type.value
        )
        # Since Cosmos 1.11, it selects models using --select, instead of --models. The reason for this is that
        # this flag was deprecated in dbt-core 1.10 (https://github.com/dbt-labs/dbt-core/issues/11561)
        # and dbt fusion (2.0.0-beta26) does not support it.
        # Users can still force Cosmos to use `--models` by setting the environment variable
        # `AIRFLOW__COSMOS__PRE_DBT_FUSION=1`.
        models_select_key = "models" if settings.pre_dbt_fusion else "select"

        # Apply seed rendering behavior before the TestBehavior.BUILD branch so it is honored
        # regardless of the test behavior (under BUILD, seeds would otherwise be rendered as DbtBuild tasks).
        if node.resource_type == DbtResourceType.SEED:
            if render_config.seed_rendering_behavior == SeedRenderingBehavior.NONE:
                # Do not render the seed in the DAG/TaskGroup at all.
                return None
            if render_config.seed_rendering_behavior == SeedRenderingBehavior.RENDER_ONLY:
                # Render the seed as a no-op placeholder so it stays visible in the DAG
                # topology/lineage, but never run `dbt seed`.
                task_id, args = _get_task_id_and_args(
                    node=node,
                    args=args,
                    use_task_group=use_task_group,
                    normalize_task_id=render_config.normalize_task_id,
                    normalize_task_display_name=render_config.normalize_task_display_name,
                    resource_suffix=node.resource_type.value,
                    execution_mode=execution_mode,
                )
                # EmptyOperator does not accept custom dbt parameters (e.g. profile_args); recreate the args.
                args = {"task_display_name": args["task_display_name"]} if "task_display_name" in args else {}
                return TaskMetadata(id=task_id, operator_class=EMPTY_OPERATOR_CLASS_PATH, arguments=args)
            if render_config.seed_rendering_behavior == SeedRenderingBehavior.WHEN_SEED_CHANGES:
                # Render the seed as usual, but flag the task so the operator skips running
                # `dbt seed` when the CSV content is unchanged since the last successful run.
                extra_context["should_run_if_seed_changed"] = True

        if node.has_ephemeral_materialization and render_config.ephemeral_models_as_empty_operator:
            # Ephemeral models are inlined as CTEs into downstream models and never written to the
            # warehouse, so running them via a dbt operator (whether `dbt run` or `dbt build`) is a
            # no-op. Render them as empty operators while keeping the node in the graph so the
            # dependency chain passing through it is preserved. This check sits before the
            # TestBehavior.BUILD branch so it is honored regardless of the test behavior.
            is_build = (
                render_config.test_behavior == TestBehavior.BUILD and node.resource_type in SUPPORTED_BUILD_RESOURCES
            )
            task_id, args = _get_task_id_and_args(
                node=node,
                args=args,
                use_task_group=use_task_group,
                normalize_task_id=render_config.normalize_task_id,
                normalize_task_display_name=render_config.normalize_task_display_name,
                resource_suffix=resource_suffix,
                include_resource_type=is_build,
                execution_mode=execution_mode,
            )
            # EmptyOperator does not accept custom dbt parameters (e.g. profile_args); keep only the display name.
            args = {"task_display_name": args["task_display_name"]} if "task_display_name" in args else {}
            return TaskMetadata(
                id=task_id,
                owner=node.owner if render_config.enable_owner_inheritance else "",
                operator_class=EMPTY_OPERATOR_CLASS_PATH,
                arguments=args,
            )

        if render_config.test_behavior == TestBehavior.BUILD and (
            node.resource_type in SUPPORTED_BUILD_RESOURCES
            or node.resource_type == DbtResourceType.SEMANTIC_METRIC_VIEW
        ):
            if node.fqn and len(node.fqn) > 0:
                args[models_select_key] = f"fqn:{'.'.join(node.fqn)}"
            else:
                args[models_select_key] = f"{node.resource_name}"
            if test_indirect_selection != TestIndirectSelection.EAGER:
                args["indirect_selection"] = test_indirect_selection.value
            _honor_on_warning_callback(args, on_warning_callback)
            # Under BUILD, tests run inline with ``dbt build`` (there is no separate per-model test task),
            # so forward the render-level exclude here too — otherwise an exclusion such as
            # exclude=["resource_type:unit_test"] would not be honored for BUILD. See #1763.
            forward_render_exclude_to_test(args, render_config)
            exclude_detached_tests_if_needed(node, args, detached_from_parent)
            task_id, args = _get_task_id_and_args(
                node=node,
                args=args,
                use_task_group=use_task_group,
                normalize_task_id=render_config.normalize_task_id,
                normalize_task_display_name=render_config.normalize_task_display_name,
                resource_suffix=resource_suffix,
                include_resource_type=True,
                execution_mode=execution_mode,
            )
        elif node.resource_type == DbtResourceType.SOURCE:
            args["select"] = f"source:{node.resource_name}"
            _honor_on_warning_callback(args, on_warning_callback)

            if (render_config.source_rendering_behavior == SourceRenderingBehavior.NONE) or (
                render_config.source_rendering_behavior == SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS
                and node.has_freshness is False
                and node.has_test is False
            ):
                return None

            if (
                render_config.source_pruning
                and filtered_nodes
                and not _is_source_used_by_filtered_nodes(node, filtered_nodes)
            ):
                return None
            task_id, args = _get_task_id_and_args(
                node=node,
                args=args,
                use_task_group=use_task_group,
                normalize_task_id=render_config.normalize_task_id,
                normalize_task_display_name=render_config.normalize_task_display_name,
                resource_suffix=r"source",
                execution_mode=execution_mode,
            )
            if node.has_freshness is False:
                # render sources without freshness as empty operators
                # empty operator does not accept custom parameters (e.g., profile_args). recreate the args.
                if "task_display_name" in args:
                    args = {"task_display_name": args["task_display_name"]}
                else:
                    args = {}
                return TaskMetadata(
                    id=task_id,
                    owner=node.owner if render_config.enable_owner_inheritance else "",
                    operator_class=EMPTY_OPERATOR_CLASS_PATH,
                    arguments=args,
                )
        else:  # DbtResourceType.MODEL, SEED, SNAPSHOT and SEMANTIC_METRIC_VIEW
            if node.fqn and len(node.fqn) > 0:
                args[models_select_key] = f"fqn:{'.'.join(node.fqn)}"
            else:
                args[models_select_key] = node.resource_name
            task_id, args = _get_task_id_and_args(
                node=node,
                args=args,
                use_task_group=use_task_group,
                normalize_task_id=render_config.normalize_task_id,
                normalize_task_display_name=render_config.normalize_task_display_name,
                resource_suffix=resource_suffix,
                execution_mode=execution_mode,
            )

        _override_profile_if_needed(args, node.profile_config_to_override)

        task_owner = node.owner

        if not render_config.enable_owner_inheritance:
            task_owner = ""

        task_metadata = TaskMetadata(
            id=task_id,
            owner=task_owner,
            operator_class=calculate_operator_class(
                execution_mode=execution_mode, dbt_class=dbt_resource_to_class[node.resource_type]
            ),
            arguments={**args, **node.operator_kwargs_to_override},
            extra_context=extra_context,
        )
        return task_metadata
    else:
        msg = (
            f"Unavailable conversion function for <{node.resource_type}> (node <{node.unique_id}>). "
            "Define a converter function using render_config.node_converters."
        )
        logger.warning(msg)
        return None


def is_detached_test(node: DbtNode) -> bool:
    """
    Identify if node should be rendered detached from the parent. Conditions that should be met:
    * is a test
    * has multiple parents
    """
    if node.resource_type == DbtResourceType.TEST and len(node.depends_on) > 1:
        return True
    return False


def generate_or_convert_task(
    task_meta: TaskMetadata,
    dag: DAG,
    task_group: TaskGroup | None,
    node: DbtNode,
    resource_type: DbtResourceType,
    task_args: dict[str, Any],
    render_config: RenderConfig,
    node_converters: dict[DbtResourceType, Callable[..., Any]],
    on_warning_callback: Callable[..., Any] | None,
    # Properties from ExecutionConfig:
    execution_mode: ExecutionMode,
    test_indirect_selection: TestIndirectSelection,
    # Other arguments relevant to instantiating the task:
    dbt_project_name: str | None = None,
    detached_from_parent: dict[str, list[DbtNode]] | None = None,
    **kwargs: Any,
) -> BaseOperator:
    """
    Checks if a node_converter was supplied for the given resource type:
      - If yes, attempts to convert the task using the given node_converter
      - If no, creates the task as expected with the supplied task_meta
    Returns the created task
    """
    task: BaseOperator

    conversion_function = node_converters.get(resource_type, None)
    if conversion_function is not None:
        task_id = task_meta.id
        logger.debug("Converting node <%s> task <%s> using <%s>", node.unique_id, task_id, conversion_function.__name__)
        # In Cosmos 2.0 we should review this implementation and use render_config or another simpler interface:
        task = conversion_function(
            dag=dag,
            task_group=task_group,
            dbt_project_name=dbt_project_name,
            execution_mode=execution_mode,
            task_args=task_args,
            test_behavior=render_config.test_behavior,
            source_pruning=render_config.source_pruning,
            source_rendering_behavior=render_config.source_rendering_behavior,
            normalize_task_id=render_config.normalize_task_id,
            normalize_task_display_name=render_config.normalize_task_display_name,
            enable_owner_inheritance=render_config.enable_owner_inheritance,
            test_indirect_selection=test_indirect_selection,
            on_warning_callback=on_warning_callback,
            node=node,
            task_id=task_id,
            detached_from_parent=detached_from_parent,
        )
        if task is not None:
            logger.debug("Conversion of node <%s> task <%s> was successful!", node.unique_id, task_id)
    else:
        task = create_airflow_task(task_meta, dag, task_group)
    return task


def _should_render_tests_in_task_group(node: DbtNode, render_config: RenderConfig) -> bool:
    """
    Decide if a node's non-detached tests should run in a dedicated test task, grouped with the node task.

    Under TestBehavior.AFTER_EACH, this applies to every testable resource. Under TestBehavior.BUILD, the
    tests of models, seeds and snapshots run as part of the node's own ``dbt build`` task, so they do not
    need a separate test task. Sources are the exception: Cosmos renders them as ``dbt source freshness``
    tasks, and the build tasks of models, seeds and snapshots select only their own node, so the tests
    defined on a source would never be selected by any task unless they get a test task of their own, as
    with AFTER_EACH.
    """
    if render_config.test_behavior == TestBehavior.AFTER_EACH:
        return True
    return render_config.test_behavior == TestBehavior.BUILD and node.resource_type == DbtResourceType.SOURCE


def _create_task_or_group_metadata(
    node: DbtNode,
    task_args: dict[str, Any],
    render_config: RenderConfig,
    node_converters: dict[DbtResourceType, Callable[..., Any]],
    execution_mode: ExecutionMode,
    test_indirect_selection: TestIndirectSelection,
    dbt_dag_task_group_identifier: str,
    on_warning_callback: Callable[..., Any] | None = None,
    detached_from_parent: dict[str, list[DbtNode]] | None = None,
    filtered_nodes: dict[str, DbtNode] | None = None,
) -> tuple[TaskMetadata | None, bool]:
    """Return the metadata of the node's task, and whether the task is rendered in a TaskGroup with its tests."""
    use_task_group = (
        node.resource_type in TESTABLE_DBT_RESOURCES
        and _should_render_tests_in_task_group(node, render_config)
        and node.has_non_detached_test is True
    )
    convert_entire_task_group = render_config.node_conversion_by_task_group and node.resource_type in node_converters

    task_meta = create_task_metadata(
        node=node,
        render_config=render_config,
        execution_mode=execution_mode,
        args=task_args,
        dbt_dag_task_group_identifier=dbt_dag_task_group_identifier,
        use_task_group=use_task_group,
        test_indirect_selection=test_indirect_selection,
        on_warning_callback=on_warning_callback,
        detached_from_parent=detached_from_parent,
        filtered_nodes=filtered_nodes,
    )

    # create_task_metadata() returns None for node types not in dbt_resource_to_class (e.g.dynamically-resolved types
    # like "exposure", "analysis", or user-defined types). When the user has supplied a node_converter for that type,
    # create a stub TaskMetadata so that generate_or_convert_task() can pass the node through to the converter.
    if task_meta is None and node.resource_type in node_converters:
        task_id, _ = _get_task_id_and_args(
            node=node,
            args={},
            use_task_group=False,
            normalize_task_id=render_config.normalize_task_id,
            normalize_task_display_name=render_config.normalize_task_display_name,
            resource_suffix=node.resource_type.value,
            execution_mode=execution_mode,
        )

        # Stub for task_meta, "" operator class
        task_meta = TaskMetadata(id=task_id, operator_class="", arguments={})

    return task_meta, use_task_group and not convert_entire_task_group


def generate_task_or_group(
    dag: DAG,
    task_group: TaskGroup | None,
    node: DbtNode,
    task_args: dict[str, Any],
    render_config: RenderConfig,
    node_converters: dict[DbtResourceType, Callable[..., Any]],
    # These two properties come from ExecutionConfig and affect rendering decisions:
    execution_mode: ExecutionMode,
    test_indirect_selection: TestIndirectSelection,
    # Other arguments relevant to instantiating that task or task group:
    dbt_project_name: str | None = None,
    on_warning_callback: Callable[..., Any] | None = None,
    detached_from_parent: dict[str, list[DbtNode]] | None = None,
    filtered_nodes: dict[str, DbtNode] | None = None,
    test_operator_kwargs: dict[str, dict[str, Any]] | None = None,
    **kwargs: Any,
) -> BaseOperator | TaskGroup | None:
    task_or_group: BaseOperator | TaskGroup | None = None
    detached_from_parent = detached_from_parent or {}
    task_meta, is_rendered_in_task_group = _create_task_or_group_metadata(
        node=node,
        task_args=task_args,
        render_config=render_config,
        node_converters=node_converters,
        execution_mode=execution_mode,
        test_indirect_selection=test_indirect_selection,
        dbt_dag_task_group_identifier=_get_dbt_dag_task_group_identifier(dag, task_group),
        on_warning_callback=on_warning_callback,
        detached_from_parent=detached_from_parent,
        filtered_nodes=filtered_nodes,
    )

    generate_or_convert_task_args = {
        "task_meta": task_meta,
        "dbt_project_name": dbt_project_name,
        "dag": dag,
        "task_group": task_group,
        "node": node,
        "resource_type": node.resource_type,
        "task_args": task_args,
        "render_config": render_config,
        "on_warning_callback": on_warning_callback,
        "detached_from_parent": detached_from_parent,
        "node_converters": node_converters,
        # Properties from ExecutionConfig:
        "execution_mode": execution_mode,
        "test_indirect_selection": test_indirect_selection,
    }

    # In most cases, we'll  map one DBT node to one Airflow task
    # The exception are the test nodes, since it would be too slow to run test tasks individually.
    # If test_behaviour=="after_each", each model task will be bundled with a test task, using TaskGroup
    if task_meta and not node.resource_type == DbtResourceType.TEST:
        if is_rendered_in_task_group:
            with TaskGroup(dag=dag, group_id=node.name, parent_group=task_group) as model_task_group:
                task = generate_or_convert_task(
                    **{  # type: ignore[arg-type]
                        **generate_or_convert_task_args,
                        "task_group": model_task_group,
                    },
                )
                test_meta = create_test_task_metadata(
                    "test",
                    execution_mode,
                    test_indirect_selection,
                    task_args=task_args,
                    node=node,
                    render_config=render_config,
                    on_warning_callback=on_warning_callback,
                    detached_from_parent=detached_from_parent,
                    enable_owner_inheritance=render_config.enable_owner_inheritance,
                    test_operator_kwargs=(test_operator_kwargs or {}).get(node.unique_id),
                )
                test_task_generate_or_convert_task_args = {
                    **generate_or_convert_task_args,
                    "task_group": model_task_group,
                    "task_meta": test_meta,
                    "resource_type": DbtResourceType.TEST,
                }
                test_task = generate_or_convert_task(**test_task_generate_or_convert_task_args)  # type: ignore[arg-type]
                task >> test_task
                task_or_group = model_task_group
        else:
            task_or_group = generate_or_convert_task(**generate_or_convert_task_args)  # type: ignore[arg-type]

    return task_or_group


def _get_dbt_dag_task_group_identifier(dag: DAG, task_group: TaskGroup | None) -> str:
    dag_id = dag.dag_id
    task_group_id = task_group.group_id if task_group else None
    identifiers_list = []
    if dag_id:
        identifiers_list.append(dag_id)
    if task_group_id:
        identifiers_list.append(task_group_id)
    dag_task_group_identifier = "__".join(identifiers_list)

    return dag_task_group_identifier


def _add_dbt_setup_async_task(
    dag: DAG,
    execution_mode: ExecutionMode,
    task_args: dict[str, Any],
    tasks_map: dict[str, Any],
    task_group: TaskGroup | None,
    render_config: RenderConfig | None = None,
    async_py_requirements: list[str] | None = None,
) -> None:
    if execution_mode != ExecutionMode.AIRFLOW_ASYNC:
        return

    if not async_py_requirements:
        raise CosmosValueError("ExecutionConfig.AIRFLOW_ASYNC needs async_py_requirements to be set")

    if render_config is not None:
        task_args["select"] = _convert_list_to_str(render_config.select)
        task_args["selector"] = render_config.selector
        task_args["exclude"] = _convert_list_to_str(render_config.exclude)
        task_args["py_requirements"] = async_py_requirements

    setup_task_metadata = TaskMetadata(
        id=DBT_SETUP_ASYNC_TASK_ID,
        operator_class="cosmos.operators._asynchronous.SetupAsyncOperator",
        arguments=task_args,
        extra_context={"dbt_dag_task_group_identifier": _get_dbt_dag_task_group_identifier(dag, task_group)},
    )
    setup_airflow_task = create_airflow_task(setup_task_metadata, dag, task_group=task_group)

    for node_id, task_or_taskgroup in tasks_map.items():
        node_tasks = (
            list(task_or_taskgroup.children.values())
            if isinstance(task_or_taskgroup, TaskGroup)
            else [task_or_taskgroup]
        )
        for task in node_tasks:
            task.producer_task_id = setup_airflow_task.task_id  # type: ignore[union-attr]
            if not task.upstream_list:
                setup_airflow_task >> task

    tasks_map[DBT_SETUP_ASYNC_TASK_ID] = setup_airflow_task


def _reject_cosmos_only_selectors(render_config: RenderConfig) -> None:
    """
    ``resource_type:semantic_metric_view`` is resolved by Cosmos, but the watcher producer forwards ``select`` and
    ``exclude`` to a single ``dbt build``, which rejects it. Fail when building the DAG instead of at run time.
    """
    cosmos_only_selector = f"resource_type:{DbtResourceType.SEMANTIC_METRIC_VIEW.value}"  # type: ignore[attr-defined]
    for argument, items in (("select", render_config.select), ("exclude", render_config.exclude)):
        if any(cosmos_only_selector in item for item in items):
            raise CosmosValueError(
                f"RenderConfig.{argument} uses '{cosmos_only_selector}', which dbt does not know and "
                "ExecutionMode.WATCHER passes to dbt. Use 'config.materialized:metric_view' and "
                "'config.materialized:semantic_view' instead."
            )


def _is_run_by_watcher_producer(node: DbtNode, execution_mode: ExecutionMode, render_config: RenderConfig) -> bool:
    if node.has_ephemeral_materialization:
        return False
    if node.resource_type == DbtResourceType.TEST:
        return render_config.test_behavior not in (TestBehavior.NONE, TestBehavior.AFTER_ALL)
    if node.resource_type == DbtResourceType.SOURCE:
        # Only the local producer checks freshness; the Kubernetes and GKE source tasks check it themselves.
        return (
            execution_mode == ExecutionMode.WATCHER
            and render_config.source_rendering_behavior != SourceRenderingBehavior.NONE
            and node.has_freshness
        )
    return True


def _has_profile_override(node: DbtNode) -> bool:
    # Read the raw meta: validation belongs to task creation, and a warning must not stop the DAG from rendering.
    meta = node.config.get("meta")
    cosmos_meta = meta.get("cosmos") if isinstance(meta, dict) else None
    return isinstance(cosmos_meta, dict) and bool(cosmos_meta.get("profile_config"))


def _is_own_profile_override_applied(node: DbtNode, render_config: RenderConfig) -> bool:
    # A test runs with the profile of the node it tests, unless it is detached into a task of its own.
    if node.resource_type != DbtResourceType.TEST:
        return True
    return should_create_detached_nodes(render_config) and is_detached_test(node)


_MAX_LISTED_PROFILE_OVERRIDES = 10


def _warn_about_profile_overrides_ignored_by_watcher_producer(
    nodes: dict[str, DbtNode], execution_mode: ExecutionMode, render_config: RenderConfig
) -> None:
    overridden_node_ids = [
        node_id
        for node_id, node in nodes.items()
        if _is_run_by_watcher_producer(node, execution_mode, render_config)
        and _is_own_profile_override_applied(node, render_config)
        and _has_profile_override(node)
    ]
    if overridden_node_ids:
        listed_node_ids = ", ".join(overridden_node_ids[:_MAX_LISTED_PROFILE_OVERRIDES])
        unlisted_count = len(overridden_node_ids) - _MAX_LISTED_PROFILE_OVERRIDES
        if unlisted_count > 0:
            listed_node_ids += f" and {unlisted_count} more"
        logger.warning(
            "ExecutionMode.%s runs these nodes in the producer, which ignores their meta.cosmos.profile_config: %s. "
            "See https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/airflow-worker/watcher-execution-mode.html"
            "#per-node-profile-overrides",
            execution_mode.name,
            listed_node_ids,
        )


def _add_watcher_producer_task(
    dag: DAG,
    task_args: dict[str, Any],
    tasks_map: dict[str, Any],
    task_group: TaskGroup | None,
    render_config: RenderConfig | None = None,
    execution_mode: ExecutionMode = ExecutionMode.WATCHER,
    tests_per_model: TestsPerModel | None = None,
) -> BaseOperator:
    """
    Create the producer task for the watcher execution mode and add it to the tasks_map.
    The producer task is the task that will be used to produce the events for the watcher execution mode.
    """
    producer_task_args = task_args.copy()
    # The producer never emits datasets itself (consumer tasks do), but it must still compute
    # per-model outlet URIs when consumers will emit. Carry that intent as an explicit flag so the
    # producer can decide whether to generate model URIs without overloading other signals.
    producer_task_args["_should_generate_model_uris"] = task_args.get("emit_datasets", settings.emit_assets)
    # Producer should not emit datasets — consumer tasks handle their own emission
    producer_task_args["emit_datasets"] = False
    if tests_per_model is not None:
        producer_task_args["tests_per_model"] = tests_per_model
    if render_config is not None and render_config.source_rendering_behavior != SourceRenderingBehavior.NONE:
        producer_task_args["_check_source_freshness"] = True

    if render_config is not None:
        _reject_cosmos_only_selectors(render_config)
        producer_task_args["select"] = _convert_list_to_str(render_config.select)
        producer_task_args["selector"] = render_config.selector
        producer_task_args["exclude"] = _convert_list_to_str(render_config.exclude)

        if render_config.test_behavior in [TestBehavior.NONE, TestBehavior.AFTER_ALL]:
            # Use --resource-type to exclude tests from the producer dbt build command.
            # This works both with and without selectors (--exclude is ignored by dbt when a selector is used).
            existing_flags = producer_task_args.get("dbt_cmd_flags") or []
            dbt_cmd_flags = list(existing_flags)
            for resource_type in SUPPORTED_BUILD_RESOURCES:
                dbt_cmd_flags.extend(["--resource-type", resource_type.value])  # type: ignore[attr-defined]
            producer_task_args["dbt_cmd_flags"] = dbt_cmd_flags

    class_name = calculate_operator_class(execution_mode, "DbtProducer")

    # First, we create the producer task
    producer_task_metadata = TaskMetadata(
        id=PRODUCER_WATCHER_TASK_ID,
        operator_class=class_name,
        arguments=producer_task_args,
    )
    producer_airflow_task = create_airflow_task(producer_task_metadata, dag, task_group=task_group)
    tasks_map[PRODUCER_WATCHER_TASK_ID] = producer_airflow_task

    # For DbtTaskGroup, add a gate task that absorbs the producer's skip state
    # so it does not propagate to tasks downstream of the group.
    # Not needed for DbtDag where producer >> consumers with trigger_rule="always" handles this.
    if task_group is not None:
        from cosmos.operators._watcher.base import create_producer_done_task

        producer_done_task = create_producer_done_task(
            dag=dag,
            task_group=task_group,
            task_id=PRODUCER_WATCHER_DONE_TASK_ID,
        )
        producer_airflow_task >> producer_done_task
        tasks_map[PRODUCER_WATCHER_DONE_TASK_ID] = producer_done_task

    return producer_airflow_task


def _add_watcher_dependencies(
    dag: DAG,
    producer_airflow_task: BaseOperator,
    task_args: dict[str, Any],
    tasks_map: dict[str, Any],
    nodes: dict[str, DbtNode] | None = None,
) -> None:
    """
    Iterate through the watcher consumer tasks and:
    - set the producer task ID in all of them
    - make the producer task to be the parent of the root dbt nodes, without blocking them from sensing XCom
    - if the producer task has depends_on_past=True, set wait_for_downstream=True in the producer and all its
        watcher tasks, and put them upstream of the producer_watcher_done task so the entire task group
        behaves as a single unit that needs to succeed for the next run to start.
    """
    producer_watcher_done_task = tasks_map.get(PRODUCER_WATCHER_DONE_TASK_ID)
    needs_wait_for_downstream = producer_watcher_done_task is not None and producer_airflow_task.depends_on_past
    if needs_wait_for_downstream:
        producer_airflow_task.wait_for_downstream = True

    for node_id, task_or_taskgroup in tasks_map.items():
        # We do not want to set a dependency between the producer task (or its gate) and itself
        if node_id in (PRODUCER_WATCHER_TASK_ID, PRODUCER_WATCHER_DONE_TASK_ID):
            continue

        node_tasks = (
            list(task_or_taskgroup.children.values())
            if isinstance(task_or_taskgroup, TaskGroup)
            else [task_or_taskgroup]
        )
        for task in node_tasks:
            if hasattr(task, "producer_task_id"):
                task.producer_task_id = producer_airflow_task.task_id
            if needs_wait_for_downstream:
                task.wait_for_downstream = True  # type: ignore[union-attr]

        if needs_wait_for_downstream and not task_or_taskgroup.downstream_task_ids:
            task_or_taskgroup >> producer_watcher_done_task

        # Make the producer task to be the parent of the root dbt nodes, without blocking them from sensing XCom
        # We only managed to do this in the case of DbtDag.
        # The way it is implemented is by setting the trigger_rule to "always" for the consumer tasks, and by having the producer task with a high priority_weight.

        if (
            "DbtDag" in dag.__class__.__name__
            and nodes
            and node_id in nodes
            and not set(nodes[node_id].depends_on).intersection(nodes)
        ):
            # Is this dbt node a root of the (subset of the) dbt project?
            # Note: this may happen in one scenarios:
            # - the dbt node not having any `depends_on` within the user-selected `nodes`
            producer_airflow_task >> task_or_taskgroup
            always_run_tasks = (
                [
                    task
                    for task in node_tasks
                    if not set(task.upstream_task_ids).intersection(task_or_taskgroup.children)
                ]
                if isinstance(task_or_taskgroup, TaskGroup)
                else [task_or_taskgroup]
            )

            for task in always_run_tasks:
                task.trigger_rule = task_args.get("trigger_rule", "always")  # type: ignore[union-attr]


def should_create_detached_nodes(render_config: RenderConfig) -> bool:
    """
    Decide if we should calculate / insert detached nodes into the graph.
    """
    return render_config.should_detach_multiple_parents_tests and render_config.test_behavior in (
        TestBehavior.BUILD,
        TestBehavior.AFTER_EACH,
    )


def identify_detached_nodes(
    nodes: dict[str, DbtNode],
    render_config: RenderConfig,
    detached_nodes: dict[str, DbtNode],
    detached_from_parent: dict[str, list[DbtNode]],
) -> None:
    """
    Given the nodes that represent a dbt project and the test_behavior, identify the detached test nodes
    (test nodes that have multiple dependencies and should run independently).

    Change in-place the dictionaries detached_nodes (detached node ID : node) and detached_from_parent (parent node ID that
    is upstream to this test and the test node).
    """
    if should_create_detached_nodes(render_config):
        for node_id, node in nodes.items():
            if is_detached_test(node):
                detached_nodes[node_id] = node
                for parent_id in node.depends_on:
                    detached_from_parent[parent_id].append(node)


def calculate_test_operator_kwargs(
    nodes: dict[str, DbtNode],
    detached_nodes: dict[str, DbtNode],
    render_config: RenderConfig | None = None,
) -> dict[str, dict[str, Any]]:
    """
    Map each tested node ID to the ``operator_kwargs`` declared by the test nodes that run alongside it
    (under TestBehavior.AFTER_EACH, or for source tests under TestBehavior.BUILD). Detached tests are
    skipped: they run in their own task, using their own kwargs. When ``render_config`` is given, only the
    parents whose tests get a task of their own (see ``_should_render_tests_in_task_group``) are collected,
    so the tests that run inside their parent's own ``dbt build`` task are left alone.

    Since a node's tests all run in a single Airflow task, when they declare the same kwarg with different values the
    last one wins.
    """
    test_operator_kwargs: dict[str, dict[str, Any]] = {}
    for node_id, node in nodes.items():
        if node.resource_type != DbtResourceType.TEST or node_id in detached_nodes:
            continue
        node_kwargs = node.operator_kwargs_to_override
        if not node_kwargs:
            continue
        for parent_id in node.depends_on:
            if render_config is not None:
                parent = nodes.get(parent_id)
                if parent is None or not _should_render_tests_in_task_group(parent, render_config):
                    continue
            parent_kwargs = test_operator_kwargs.setdefault(parent_id, {})
            for kwarg, value in node_kwargs.items():
                if kwarg in parent_kwargs and parent_kwargs[kwarg] != value:
                    logger.warning(
                        "Tests of <%s> declare conflicting values for the operator_kwarg <%s>. Using <%s>, from <%s>.",
                        parent_id,
                        kwarg,
                        value,
                        node_id,
                    )
                parent_kwargs[kwarg] = value
    return test_operator_kwargs


def create_task_groups_based_on_folder(
    dag: DAG,
    node: DbtNode,
    parent_task_group: TaskGroup | None,
    task_groups: dict[str, TaskGroup],
    use_hierarchical_naming: bool = False,
    folder_parts: tuple[str, ...] | None = None,
) -> TaskGroup | None:
    """
    Return the folder TaskGroup of the node, creating it under ``parent_task_group`` if needed.

    ``folder_parts`` overrides the folders from the file path, and an empty override returns ``parent_task_group``.
    Groups are cached by their cumulative path with ``use_hierarchical_naming``, otherwise by the bare folder name,
    which collapses same-named folders but keeps the task-group ids users may reference (see #2824 and #2862).
    """
    task_group = parent_task_group if folder_parts is not None else None
    # Use ``Path.parts`` (OS-agnostic) rather than ``str(path).split("/")`` so folder grouping also
    # works on Windows, where ``str(Path(...))`` uses backslash separators.
    resource_file_path_parts = folder_parts if folder_parts is not None else Path(node.original_file_path).parts[:-1]
    cumulative_path = ""
    for resource_file_path_part in resource_file_path_parts:
        cumulative_path = f"{cumulative_path}/{resource_file_path_part}" if cumulative_path else resource_file_path_part
        cache_key = cumulative_path if use_hierarchical_naming else resource_file_path_part
        if cache_key in task_groups:
            task_group = task_groups[cache_key]
        else:
            task_group = TaskGroup(dag=dag, group_id=resource_file_path_part, parent_group=parent_task_group)
            task_groups[cache_key] = task_group
        parent_task_group = task_group
    return task_group


_counter = 0


def calculate_detached_node_name(node: DbtNode) -> str:
    """
    Given a detached test node, calculate its name. It will either be:
     - the name of the test with a "_test" suffix, if this is smaller than 250
     - or detached_{an incremental number}_test
    """
    # Note: this implementation currently relies on the fact that Airflow creates a new process
    # to parse each DAG both in the scheduler and also in the worker nodes. We logged a ticket to improved this:
    # https://github.com/astronomer/astronomer-cosmos/issues/1469
    node_name = _get_detached_node_short_name(node)
    if node_name is None:
        global _counter
        node_name = f"detached_{_counter}_test"
        _counter += 1
    return node_name


def _get_detached_node_short_name(node: DbtNode) -> str | None:
    """Return the detached test's ``<name>_test`` id, or None when it is too long and a counter-based id is used."""
    node_name = f"{node.resource_name.split('.')[0]}_test"
    return node_name if len(node_name) < AIRFLOW_MAX_ID_LENGTH else None


def _add_teardown_task(
    dag: DAG,
    execution_mode: ExecutionMode,
    task_args: dict[str, Any],
    tasks_map: dict[str, Any],
    task_group: TaskGroup | None,
    render_config: RenderConfig | None = None,
    async_py_requirements: list[str] | None = None,
) -> None:
    if execution_mode != ExecutionMode.AIRFLOW_ASYNC:
        return

    if not async_py_requirements:
        raise CosmosValueError("ExecutionConfig.AIRFLOW_ASYNC needs async_py_requirements to be set")

    if render_config is not None:
        task_args["select"] = _convert_list_to_str(render_config.select)
        task_args["selector"] = render_config.selector
        task_args["exclude"] = _convert_list_to_str(render_config.exclude)
        task_args["py_requirements"] = async_py_requirements

    teardown_task_metadata = TaskMetadata(
        id=DBT_TEARDOWN_ASYNC_TASK_ID,
        operator_class="cosmos.operators._asynchronous.TeardownAsyncOperator",
        arguments=task_args,
        extra_context={"dbt_dag_task_group_identifier": _get_dbt_dag_task_group_identifier(dag, task_group)},
    )
    teardown_airflow_task = create_airflow_task(teardown_task_metadata, dag, task_group=task_group)

    for task_id, task in tasks_map.items():
        if len(task.downstream_list) == 0:
            task >> teardown_airflow_task

    tasks_map[DBT_TEARDOWN_ASYNC_TASK_ID] = teardown_airflow_task


def _add_test_tasks(
    nodes: dict[str, DbtNode],
    tasks_map: dict[str, TaskGroup | BaseOperator],
    detached_nodes: dict[str, DbtNode],
    task_or_group_args: dict[str, Any],
    parent_task_group: TaskGroup | None,
    dbt_project_name: str,
    execution_mode: ExecutionMode,
    test_indirect_selection: TestIndirectSelection,
    task_args: dict[str, Any],
    render_config: RenderConfig,
    on_warning_callback: Callable[..., Any] | None,
) -> None:
    """
    Add dbt test tasks to ``tasks_map`` according to ``render_config.test_behavior``.

    When the behavior is ``AFTER_ALL`` a single test task is run at the end of the
    DAG, downstream of every leaf task. When it is ``BUILD`` or ``AFTER_EACH`` a
    detached test task is created for each node identified as detached from its
    parent. Any other behavior adds no test tasks.
    """
    # If test_behaviour=="after_all", there will be one test task, run by the end of the DAG
    # The end of a DAG is defined by the DAG leaf tasks (tasks which do not have downstream tasks)
    if render_config.test_behavior == TestBehavior.AFTER_ALL:
        if not nodes:
            # No dbt nodes were rendered (e.g. an empty or fully-filtered
            # manifest). There are no models to test, no leaf tasks to attach a
            # test to, and ``task_or_group_args`` was never populated by the
            # per-node loop. Skip the aggregate test task instead of crashing
            # with an UnboundLocalError/TypeError. See #2813.
            return
        test_meta = create_test_task_metadata(
            f"{dbt_project_name}_test",
            execution_mode,
            test_indirect_selection,
            task_args=task_args,
            on_warning_callback=on_warning_callback,
            render_config=render_config,
            enable_owner_inheritance=render_config.enable_owner_inheritance,
        )
        test_task_args = {
            **task_or_group_args,
            "task_meta": test_meta,
            "resource_type": DbtResourceType.TEST,
        }
        # AFTER_ALL test is a single DAG-level task: place it at root so task_id stays e.g. "astro_shop_test"
        test_task_args["task_group"] = parent_task_group
        test_task = generate_or_convert_task(**test_task_args)
        leaves_ids = calculate_leaves(tasks_ids=list(tasks_map.keys()), nodes=nodes)
        for leaf_node_id in leaves_ids:
            tasks_map[leaf_node_id] >> test_task
        # Expose the AFTER_ALL test task in ``tasks_map`` so downstream
        # passes (notably ``_add_watcher_dependencies``) can apply their
        # propagation logic to it — see #2615.
        tasks_map[f"{dbt_project_name}_test"] = test_task
    elif render_config.test_behavior in (TestBehavior.BUILD, TestBehavior.AFTER_EACH):
        # Handle detached test nodes
        for node_id, node in detached_nodes.items():
            detached_node_name = calculate_detached_node_name(node)
            test_meta = create_test_task_metadata(
                detached_node_name,
                execution_mode,
                test_indirect_selection,
                task_args=task_args,
                on_warning_callback=on_warning_callback,
                render_config=render_config,
                node=node,
                enable_owner_inheritance=render_config.enable_owner_inheritance,
            )
            test_task_args = {
                **task_or_group_args,
                "task_meta": test_meta,
                "resource_type": node.resource_type,
            }
            test_task = generate_or_convert_task(**test_task_args)
            tasks_map[node_id] = test_task


def build_airflow_graph(
    nodes: dict[str, DbtNode],
    dag: DAG,  # Airflow-specific - parent DAG where to associate tasks and (optional) task groups
    execution_mode: ExecutionMode,  # Cosmos-specific - decide what which class to use
    task_args: dict[str, Any],  # Cosmos/DBT - used to instantiate tasks
    test_indirect_selection: TestIndirectSelection,  # Cosmos/DBT - used to set test indirect selection mode
    dbt_project_name: str,  # DBT / Cosmos - used to name test task if mode is after_all,
    render_config: RenderConfig,
    task_group: TaskGroup | None = None,
    on_warning_callback: Callable[..., Any] | None = None,  # argument specific to the DBT test command
    async_py_requirements: list[str] | None = None,
    execution_config: ExecutionConfig | None = None,
    tests_per_model: TestsPerModel | None = None,
) -> dict[str, TaskGroup | BaseOperator]:
    """
    Instantiate dbt `nodes` as Airflow tasks within the given `task_group` (optional) or `dag` (mandatory).

    The following arguments affect how each airflow task is instantiated:
    * `execution_mode`
    * `task_args`

    The parameter `test_behavior` influences how many and where test nodes will be added, while the argument
    `on_warning_callback` allows users to set a callback function to be called depending on the test result.
    If the `test_behavior` is None, no test nodes are added. Otherwise, if the `test_behaviour` is `after_all`,
    a single test task will be added after the Cosmos leave tasks, and it is named using `dbt_project_name`.
    Finally, if the `test_behaviour` is `after_each`, a test will be added after each model.

    :param nodes: Dictionary mapping dbt nodes (node.unique_id to node)
    :param dag: Airflow DAG instance
    :param execution_mode: Where Cosmos should run each dbt task (e.g. ExecutionMode.LOCAL, ExecutionMode.KUBERNETES).
        Default is ExecutionMode.LOCAL.
    :param task_args: Arguments to be used to instantiate an Airflow Task
    :param dbt_project_name: Name of the dbt pipeline of interest
    :param task_group: Airflow Task Group instance
    :param on_warning_callback: A callback function called on warnings with additional Context variables “test_names”
    and “test_results” of type List.
    :return: Dictionary mapping dbt nodes (node.unique_id to Airflow task)
    """
    group_nodes_by_folder = render_config.group_nodes_by_folder
    use_hierarchical_naming = settings.enable_hierarchical_naming_for_group_nodes_by_folder
    tasks_map: dict[str, TaskGroup | BaseOperator] = {}
    task_groups: dict[str, TaskGroup] = {}
    task_or_group: TaskGroup | BaseOperator | None
    task_or_group_args: dict[str, Any] = {}
    parent_task_group = task_group
    producer_task: BaseOperator | None = None

    # Identify test nodes that should be run detached from the associated dbt resource nodes because they
    # have multiple parents
    detached_nodes: dict[str, DbtNode] = OrderedDict()
    detached_from_parent: dict[str, list[DbtNode]] = defaultdict(list)
    identify_detached_nodes(nodes, render_config, detached_nodes, detached_from_parent)

    # Operator kwargs declared by the test nodes, so a test task rendered alongside its parent node
    # (TestBehavior.AFTER_EACH, or source tests under TestBehavior.BUILD) can override the arguments
    # it inherits from the resource being tested
    test_operator_kwargs = (
        calculate_test_operator_kwargs(nodes, detached_nodes, render_config)
        if render_config.test_behavior in (TestBehavior.AFTER_EACH, TestBehavior.BUILD)
        else {}
    )

    virtualenv_dir = None

    if execution_mode == ExecutionMode.AIRFLOW_ASYNC:
        # This property is only relevant for the setup task, not the other tasks:
        virtualenv_dir = task_args.pop("virtualenv_dir", None)
    elif execution_mode in (ExecutionMode.WATCHER, ExecutionMode.WATCHER_KUBERNETES, ExecutionMode.WATCHER_GCP_GKE):
        _warn_about_profile_overrides_ignored_by_watcher_producer(nodes, execution_mode, render_config)
        setup_operator_args = getattr(execution_config, "setup_operator_args", None) or {}
        # We are intentionally creating the producer task ahead of the consumer tasks
        # Airflow priority weight is not being respected in multiple versions of the library, including 3.1
        # To instantiate the producer before helps having it before on the DAG topological order and scheduling this task before the consumer tasks
        producer_task = _add_watcher_producer_task(
            dag=dag,
            task_args={**task_args, **setup_operator_args},
            tasks_map=tasks_map,
            task_group=task_group,
            render_config=render_config,
            execution_mode=execution_mode,
            tests_per_model=tests_per_model,
        )

    folder_parts_by_node_id = (
        _calculate_merged_folder_parts(
            nodes,
            partial(
                _get_rendered_task_or_group_ids,
                nodes,
                render_config,
                execution_mode,
                task_args,
                test_indirect_selection,
            ),
            _get_test_task_ids(detached_nodes, render_config, dbt_project_name),
            use_hierarchical_naming,
        )
        if group_nodes_by_folder
        and render_config.folder_task_group_cycle_behavior == FolderTaskGroupCycleBehavior.MERGE
        else {}
    )

    for node_id, node in nodes.items():
        task_group = (
            create_task_groups_based_on_folder(
                dag,
                node,
                parent_task_group,
                task_groups,
                use_hierarchical_naming,
                folder_parts_by_node_id.get(node_id),
            )
            if group_nodes_by_folder
            else task_group
        )
        task_or_group_args = {
            # Arguments to this method:
            "dag": dag,
            "task_group": task_group,
            "node": node,
            "task_args": task_args,
            "dbt_project_name": dbt_project_name,
            "render_config": render_config,
            # Properties from ExecutionConfig:
            "execution_mode": execution_mode,
            "test_indirect_selection": test_indirect_selection,
            # Argument to DbtDag or DbtTaskGroup:
            "on_warning_callback": on_warning_callback,
            # Calculated in this method:
            "detached_from_parent": detached_from_parent,
            "node_converters": render_config.node_converters or {},
            "test_operator_kwargs": test_operator_kwargs,
        }

        task_or_group = generate_task_or_group(**task_or_group_args, filtered_nodes=nodes)
        if task_or_group is not None:
            tasks_map[node_id] = task_or_group
        task_group = parent_task_group

    # Add dbt test tasks according to the configured test behavior
    _add_test_tasks(
        nodes=nodes,
        tasks_map=tasks_map,
        detached_nodes=detached_nodes,
        task_or_group_args=task_or_group_args,
        parent_task_group=parent_task_group,
        dbt_project_name=dbt_project_name,
        execution_mode=execution_mode,
        test_indirect_selection=test_indirect_selection,
        task_args=task_args,
        render_config=render_config,
        on_warning_callback=on_warning_callback,
    )

    create_airflow_task_dependencies(nodes, tasks_map)
    if group_nodes_by_folder and (
        render_config.folder_task_group_cycle_behavior != FolderTaskGroupCycleBehavior.WARN
        or AIRFLOW_VERSION >= Version("3.3.1")
    ):
        warn_or_raise_on_folder_task_group_cycles(nodes, tasks_map, render_config.folder_task_group_cycle_behavior)

    if producer_task:
        _add_watcher_dependencies(
            dag=dag,
            producer_airflow_task=producer_task,
            task_args=task_args,
            tasks_map=tasks_map,
            nodes=nodes,
        )

    if settings.enable_setup_async_task:
        _add_dbt_setup_async_task(
            dag,
            execution_mode,
            {**task_args, "virtualenv_dir": virtualenv_dir},
            tasks_map,
            task_group=task_group,
            render_config=render_config,
            async_py_requirements=async_py_requirements,
        )
    if settings.enable_teardown_async_task:
        _add_teardown_task(
            dag,
            execution_mode,
            task_args,
            tasks_map,
            task_group,
            render_config=render_config,
            async_py_requirements=async_py_requirements,
        )
    return tasks_map


def _folder_task_group_path(task_or_group: TaskGroup | BaseOperator) -> list[str]:
    group = task_or_group.parent_group if isinstance(task_or_group, TaskGroup) else task_or_group.task_group
    path: list[str] = []
    while group is not None and group.group_id is not None:
        path.append(group.group_id)
        group = group.parent_group
    return path[::-1]


def _task_or_group_id(task_or_group: TaskGroup | BaseOperator) -> str:
    return str(task_or_group.group_id) if isinstance(task_or_group, TaskGroup) else task_or_group.task_id


def _depth_first_finish_order(graph: dict[str, set[str]]) -> list[str]:
    finished: list[str] = []
    visited: set[str] = set()
    for start in sorted(graph):
        if start in visited:
            continue
        visited.add(start)
        work = [(start, iter(sorted(graph[start])))]
        while work:
            vertex, successors = work[-1]
            successor = next((unit for unit in successors if unit not in visited), None)
            if successor is None:
                work.pop()
                finished.append(vertex)
                continue
            visited.add(successor)
            work.append((successor, iter(sorted(graph.get(successor, ())))))
    return finished


def _cyclic_unit_sets(graph: dict[str, set[str]]) -> list[set[str]]:
    """Return the strongly connected components with more than one unit (Kosaraju, linear in the graph size)."""
    reversed_graph: dict[str, set[str]] = defaultdict(set)
    for unit, successors in graph.items():
        for successor in successors:
            reversed_graph[successor].add(unit)
    assigned: set[str] = set()
    cycles: list[set[str]] = []
    for start in reversed(_depth_first_finish_order(graph)):
        if start in assigned:
            continue
        component = {start}
        pending = [start]
        assigned.add(start)
        while pending:
            for predecessor in reversed_graph.get(pending.pop(), ()):
                if predecessor not in assigned:
                    assigned.add(predecessor)
                    component.add(predecessor)
                    pending.append(predecessor)
        if len(component) > 1:
            cycles.append(component)
    return cycles


def _format_edge_labels(labels: list[str]) -> str:
    listed = "; ".join(labels[:MAX_LISTED_FOLDER_CYCLE_EDGES])
    unlisted = len(labels) - MAX_LISTED_FOLDER_CYCLE_EDGES
    return f"{listed} (and {unlisted} more)" if unlisted > 0 else listed


def _find_folder_cycles(edges: list[_FolderEdge]) -> list[tuple[tuple[str, ...], set[str], list[str]]]:
    """
    Find the folder units that depend on each other in a cycle, as ``(scope, units, edge labels)`` tuples.

    Airflow orders the children of a TaskGroup as units, so each edge is lifted to the first level where both folder
    paths diverge: ``scope`` is the shared prefix, and a unit is the diverging folder, or the node when its folders end.
    """
    graphs: dict[tuple[str, ...], dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    lifted_edges: dict[tuple[str, ...], list[tuple[str, str, str]]] = defaultdict(list)
    for edge in edges:
        parent_folders, child_folders = edge.parent_folders, edge.child_folders
        depth = 0
        while depth < min(len(parent_folders), len(child_folders)) and parent_folders[depth] == child_folders[depth]:
            depth += 1
        scope = parent_folders[:depth]
        parent_unit = parent_folders[depth] if depth < len(parent_folders) else edge.parent_unit
        child_unit = child_folders[depth] if depth < len(child_folders) else edge.child_unit
        graphs[scope][parent_unit].add(child_unit)
        graphs[scope].setdefault(child_unit, set())
        lifted_edges[scope].append((parent_unit, child_unit, edge.label))

    found: list[tuple[tuple[str, ...], set[str], list[str]]] = []
    for scope, graph in graphs.items():
        cycles = _cyclic_unit_sets(graph)
        cycle_of_unit = {unit: index for index, members in enumerate(cycles) for unit in members}
        labels_by_cycle: dict[int, list[str]] = defaultdict(list)
        for parent_unit, child_unit, label in lifted_edges[scope]:
            cycle_index = cycle_of_unit.get(parent_unit)
            if cycle_index is not None and cycle_of_unit.get(child_unit) == cycle_index:
                labels_by_cycle[cycle_index].append(label)
        found.extend((scope, members, sorted(labels_by_cycle[index])) for index, members in enumerate(cycles))
    return found


def _get_rendered_task_or_group_ids(
    nodes: dict[str, DbtNode],
    render_config: RenderConfig,
    execution_mode: ExecutionMode,
    task_args: dict[str, Any],
    test_indirect_selection: TestIndirectSelection,
) -> dict[str, str | None]:
    """
    Map each node ``generate_task_or_group`` renders to the id of its task or TaskGroup inside its folder TaskGroup.

    A node converter is assumed to render the node, and maps to None because its ids are only known once it runs (so a
    converter that renders nothing can still cause a merge).
    """
    node_converters = render_config.node_converters or {}
    supported_types = create_dbt_resource_to_class(render_config.test_behavior)
    rendered_ids: dict[str, str | None] = {}
    for node_id, node in nodes.items():
        if node.resource_type == DbtResourceType.TEST:
            continue
        if node.resource_type in node_converters:
            rendered_ids[node_id] = None
            continue
        # Skipping unsupported types here keeps the "Unavailable conversion function" warning from being logged twice
        if node.resource_type not in supported_types:
            continue
        task_meta, is_rendered_in_task_group = _create_task_or_group_metadata(
            node=node,
            task_args=task_args,
            render_config=render_config,
            node_converters=node_converters,
            execution_mode=execution_mode,
            test_indirect_selection=test_indirect_selection,
            dbt_dag_task_group_identifier="",
            filtered_nodes=nodes,
        )
        if task_meta is not None:
            rendered_ids[node_id] = node.name if is_rendered_in_task_group else task_meta.id
    return rendered_ids


def _get_test_task_ids(
    detached_nodes: dict[str, DbtNode], render_config: RenderConfig, dbt_project_name: str
) -> _TestTaskIds:
    """Predict the ids of the test tasks ``_add_test_tasks`` creates, or None when a converter or counter picks one."""
    has_test_node_converter = DbtResourceType.TEST in (render_config.node_converters or {})
    return _TestTaskIds(
        detached={
            node_id: None if has_test_node_converter else _get_detached_node_short_name(node)
            for node_id, node in detached_nodes.items()
        },
        after_all=(
            f"{dbt_project_name}_test"
            if not has_test_node_converter and render_config.test_behavior == TestBehavior.AFTER_ALL
            else None
        ),
    )


def _calculate_merged_folder_parts(
    nodes: dict[str, DbtNode],
    get_rendered_ids: Callable[[], dict[str, str | None]],
    test_task_ids: _TestTaskIds,
    use_hierarchical_naming: bool,
) -> dict[str, tuple[str, ...]]:
    """
    Return the folders of every node once the folders that form a cycle are merged into their closest shared parent.

    Folders mirror ``create_task_groups_based_on_folder`` and ``_add_test_tasks``. One pass is enough: a merge cannot
    create a cycle that the merged folders were not already part of. Returns nothing without a cycle.
    """
    folders: dict[str, tuple[str, ...]] = {}
    group_folders: dict[str, tuple[str, ...]] = {}
    for node_id, node in nodes.items():
        folder_path: tuple[str, ...] = ()
        cumulative_path = ""
        for part in Path(node.original_file_path).parts[:-1]:
            cumulative_path = f"{cumulative_path}/{part}" if cumulative_path else part
            cache_key = cumulative_path if use_hierarchical_naming else part
            folder_path = group_folders.setdefault(cache_key, (*folder_path, part))
        folders[node_id] = folder_path

    # Detached tests sit in the folder TaskGroup of the last node
    last_node_id = next(reversed(nodes), None)

    def find_cycles(node_ids: Iterable[str]) -> list[tuple[tuple[str, ...], set[str], list[str]]]:
        parts_by_unit = {node_id: folders[node_id] for node_id in node_ids}
        if last_node_id is not None:
            parts_by_unit.update({test_id: folders[last_node_id] for test_id in test_task_ids.detached})
        return _find_folder_cycles(
            [
                _FolderEdge(parts_by_unit[parent], parts_by_unit[child], parent, child, f"{parent} -> {child}")
                for child in parts_by_unit
                for parent in nodes[child].depends_on
                if parent in parts_by_unit
            ]
        )

    # Leaving out unrendered nodes only removes edges, so without a cycle among all nodes the per-node task metadata
    # that tells which nodes render is not needed
    if not find_cycles(node_id for node_id, node in nodes.items() if node.resource_type != DbtResourceType.TEST):
        return {}
    rendered_ids = get_rendered_ids()
    cycles = find_cycles(rendered_ids)
    if not cycles:
        return {}
    units_by_scope: dict[tuple[str, ...], set[str]] = defaultdict(set)
    for scope, units, labels in cycles:
        logger.info(
            "Merging %s into <%s> because they depend on each other in a cycle through these dbt dependencies: %s.",
            ", ".join(sorted(units)),
            "/".join(scope) or "the root",
            _format_edge_labels(labels),
        )
        units_by_scope[scope] |= units
    merged_folders = {
        node_id: next(
            (
                node_folders[:depth]
                for depth in range(len(node_folders))
                if node_folders[depth] in units_by_scope.get(node_folders[:depth], ())
            ),
            node_folders,
        )
        for node_id, node_folders in folders.items()
    }
    # The AFTER_ALL test task comes first, so a clash names the merged node rather than the test task that stays put
    placements = [
        _TaskPlacement(f"the AFTER_ALL test task <{test_task_ids.after_all}>", test_task_ids.after_all, (), ()),
        *(
            _TaskPlacement(node_id, rendered_id, folders[node_id], merged_folders[node_id])
            for node_id, rendered_id in rendered_ids.items()
        ),
    ]
    if last_node_id is not None:
        placements.extend(
            _TaskPlacement(test_id, task_id, folders[last_node_id], merged_folders[last_node_id])
            for test_id, task_id in test_task_ids.detached.items()
        )
    _raise_for_merged_task_id_clashes(placements, merged_folders)
    # Every node with folders gets them, since walking a file path through the legacy group cache could recreate a
    # merged group. Nodes outside any folder keep their place.
    return {node_id: parts for node_id, parts in merged_folders.items() if folders[node_id]}


def _raise_for_merged_task_id_clashes(
    placements: list[_TaskPlacement], merged_folders: dict[str, tuple[str, ...]]
) -> None:
    """Raise if a merged task or TaskGroup would share its id with another task or TaskGroup in its new TaskGroup."""
    owner_by_id: dict[tuple[tuple[str, ...], str], str] = {}
    is_merged_by_label: dict[str, bool] = {}
    for node_folders in set(merged_folders.values()):
        for depth, part in enumerate(node_folders):
            owner_by_id[(node_folders[:depth], part)] = f"the folder TaskGroup <{'/'.join(node_folders[: depth + 1])}>"
    for placement in placements:
        if placement.task_id is None:
            continue
        is_merged_by_label[placement.label] = placement.merged_folders != placement.folders
        owner = owner_by_id.setdefault((placement.merged_folders, placement.task_id), placement.label)
        if owner != placement.label and (is_merged_by_label[placement.label] or is_merged_by_label.get(owner, False)):
            raise CosmosValueError(
                f"FolderTaskGroupCycleBehavior.MERGE would put {placement.label} in the TaskGroup "
                f"<{'/'.join(placement.merged_folders) or 'the root'}> next to {owner}, so their Airflow ids would "
                "clash. Rename one of them, or set RenderConfig.folder_task_group_cycle_behavior to "
                f"FolderTaskGroupCycleBehavior.WARN or FolderTaskGroupCycleBehavior.RAISE. See {FOLDER_CYCLE_ISSUE_URL}."
            )


def warn_or_raise_on_folder_task_group_cycles(
    nodes: dict[str, DbtNode],
    tasks_map: dict[str, TaskGroup | BaseOperator],
    behavior: FolderTaskGroupCycleBehavior = FolderTaskGroupCycleBehavior.WARN,
) -> None:
    """
    Warn about, or raise for, every set of folder TaskGroups that depend on each other in a cycle.

    With ``FolderTaskGroupCycleBehavior.MERGE`` the cyclic folders were merged beforehand, so a cycle left only warns.
    """
    edges = [
        _FolderEdge(
            tuple(_folder_task_group_path(tasks_map[parent_id])),
            tuple(_folder_task_group_path(tasks_map[node_id])),
            _task_or_group_id(tasks_map[parent_id]),
            _task_or_group_id(tasks_map[node_id]),
            f"{parent_id} -> {node_id}",
        )
        for node_id, node in nodes.items()
        if node_id in tasks_map
        for parent_id in node.depends_on
        if parent_id in tasks_map
    ]
    for _, units, labels in _find_folder_cycles(edges):
        if behavior == FolderTaskGroupCycleBehavior.MERGE:
            hint = "The folder merge did not resolve this cycle."
        else:
            hint = (
                "Move these models so the folder task groups no longer depend on each other in a cycle, set "
                "RenderConfig.folder_task_group_cycle_behavior to FolderTaskGroupCycleBehavior.MERGE, or disable "
                "RenderConfig.group_nodes_by_folder."
            )
        message_args = (", ".join(sorted(units)), _format_edge_labels(labels), hint, FOLDER_CYCLE_ISSUE_URL)
        if behavior == FolderTaskGroupCycleBehavior.RAISE:
            raise CosmosValueError(FOLDER_CYCLE_MESSAGE % message_args)
        logger.warning(FOLDER_CYCLE_MESSAGE, *message_args)


def create_airflow_task_dependencies(
    nodes: dict[str, DbtNode],
    tasks_map: dict[str, TaskGroup | BaseOperator],
) -> None:
    """
    Create the Airflow task dependencies between non-test nodes.
    :param nodes: Dictionary mapping dbt nodes (node.unique_id to node)
    :param tasks_map: Dictionary mapping dbt nodes (node.unique_id to Airflow task)
    """
    for node_id, node in nodes.items():
        for parent_node_id in node.depends_on:
            # depending on the node type, it will not have mapped 1:1 to tasks_map
            if (node_id in tasks_map) and (parent_node_id in tasks_map):
                tasks_map[parent_node_id] >> tasks_map[node_id]
