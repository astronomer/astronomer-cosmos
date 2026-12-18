import logging
import os
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest
from airflow.models import DAG
from packaging.version import Version

from cosmos.operators.watcher import DbtProducerWatcherOperator, DbtTestWatcherOperator

try:
    # Airflow 3.1 onwards
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.sdk import TaskGroup
    from airflow.sdk.definitions._internal.abstractoperator import DEFAULT_OWNER
except ImportError:
    from airflow.models.abstractoperator import DEFAULT_OWNER
    from airflow.operators.empty import EmptyOperator
    from airflow.utils.task_group import TaskGroup

from cosmos.airflow.compatibility import EMPTY_OPERATOR_CLASS_PATH
from cosmos.airflow.graph import (
    _add_teardown_task,
    _add_watcher_producer_task,
    _convert_list_to_str,
    _format_edge_labels,
    _get_rendered_task_or_group_ids,
    _honor_on_warning_callback,
    _snake_case_to_camelcase,
    _warn_about_profile_overrides_ignored_by_watcher_producer,
    build_airflow_graph,
    calculate_detached_node_name,
    calculate_leaves,
    calculate_operator_class,
    calculate_test_operator_kwargs,
    create_task_groups_based_on_folder,
    create_task_metadata,
    create_test_task_metadata,
    exclude_detached_tests_if_needed,
    generate_task_or_group,
)
from cosmos.config import ProfileConfig, RenderConfig
from cosmos.constants import (
    SUPPORTED_BUILD_RESOURCES,
    DbtResourceType,
    ExecutionMode,
    FolderTaskGroupCycleBehavior,
    SeedRenderingBehavior,
    SourceRenderingBehavior,
    TestBehavior,
    TestIndirectSelection,
)
from cosmos.converter import airflow_kwargs
from cosmos.dbt.graph import DbtNode
from cosmos.exceptions import CosmosValueError
from cosmos.operators.local import (
    DbtBuildLocalOperator,
    DbtRunLocalOperator,
    DbtSeedLocalOperator,
    DbtTestLocalOperator,
)
from cosmos.profiles import PostgresUserPasswordProfileMapping

SAMPLE_PROJ_PATH = Path("/home/user/path/dbt-proj/")
SOURCE_RENDERING_BEHAVIOR = SourceRenderingBehavior(os.getenv("SOURCE_RENDERING_BEHAVIOR", "none"))

parent_seed = DbtNode(
    unique_id=f"{DbtResourceType.SEED.value}.{SAMPLE_PROJ_PATH.stem}.seed_parent",
    resource_type=DbtResourceType.SEED,
    depends_on=[],
    path_base=Path("."),
    original_file_path=Path("."),
    config={
        "meta": {
            "cosmos": {
                "profile_config": {
                    "profile_name": "new_profile",
                    "profile_mapping": {"profile_args": {"schema": "different"}},
                }
            }
        }
    },
)
parent_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.parent",
    resource_type=DbtResourceType.MODEL,
    depends_on=[parent_seed.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen2/models/parent.sql"),
    tags=["has_child"],
    config={"materialized": "view", "meta": {"owner": "parent_node"}},
    has_test=True,
    has_non_detached_test=True,
)
test_parent_node = DbtNode(
    unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.test_parent",
    resource_type=DbtResourceType.TEST,
    depends_on=[parent_node.unique_id],
    path_base=Path("."),
    original_file_path=Path("."),
)
child_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.child",
    resource_type=DbtResourceType.MODEL,
    depends_on=[parent_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/child.sql"),
    tags=["nightly"],
    config={"materialized": "table", "meta": {"cosmos": {"operator_kwargs": {"queue": "custom_queue"}}}},
)

child2_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.child2.v2",
    resource_type=DbtResourceType.MODEL,
    depends_on=[parent_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/child2_v2.sql"),
    tags=["nightly"],
    config={"materialized": "table", "meta": {"cosmos": {"operator_kwargs": {"pool": "custom_pool"}}}},
)

sample_nodes_list = [parent_seed, parent_node, test_parent_node, child_node, child2_node]
sample_nodes = {node.unique_id: node for node in sample_nodes_list}


def test_calculate_datached_node_name_under_is_under_250():
    node = DbtNode(
        unique_id="model.my_dbt_project.a_very_short_name",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
    )
    assert calculate_detached_node_name(node) == "a_very_short_name_test"

    node = DbtNode(
        unique_id="model.my_dbt_project." + "this_is_a_very_long_name" * 20,  # 24 x 20 = 480 characters
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
    )
    assert calculate_detached_node_name(node) == "detached_0_test"

    node = DbtNode(
        unique_id="model.my_dbt_project." + "this_is_another_very_long_name" * 20,
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
    )
    assert calculate_detached_node_name(node) == "detached_1_test"


@pytest.fixture
def hierarchical_naming_disabled(monkeypatch):
    """Pin the global hierarchical-naming setting to False so the folder-grouping tests stay hermetic
    regardless of any AIRFLOW__COSMOS__ENABLE_HIERARCHICAL_NAMING_FOR_GROUP_NODES_BY_FOLDER set in the
    developer's environment. See https://github.com/astronomer/astronomer-cosmos/issues/1763."""
    monkeypatch.setattr("cosmos.settings.enable_hierarchical_naming_for_group_nodes_by_folder", False)


@pytest.mark.integration
def test_build_airflow_graph_with_after_each(hierarchical_naming_disabled):
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        build_airflow_graph(
            nodes=sample_nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            render_config=RenderConfig(
                group_nodes_by_folder=True,
                test_behavior=TestBehavior.AFTER_EACH,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            ),
            dbt_project_name="astro_shop",
        )
    topological_sort = [task.task_id for task in dag.topological_sort()]
    expected_sort = [
        "seed_parent_seed",
        "gen2.models.parent.run",
        "gen2.models.parent.test",
        "gen2.models.child_run",
        "gen2.models.child2_v2_run",
    ]

    assert topological_sort == expected_sort
    task_groups = dag.task_group_dict
    assert len(task_groups) == 4

    assert task_groups["gen2.models.parent"].upstream_task_ids == {"seed_parent_seed"}
    assert list(task_groups["gen2.models.parent"].children.keys()) == [
        "gen2.models.parent.run",
        "gen2.models.parent.test",
    ]

    assert len(dag.leaves) == 2
    assert dag.leaves[0].task_id == "gen2.models.child_run"
    assert dag.leaves[1].task_id == "gen2.models.child2_v2_run"

    task_seed_parent_seed = dag.tasks[0]
    task_parent_run = dag.tasks[1]

    assert task_seed_parent_seed.owner == DEFAULT_OWNER
    assert task_parent_run.owner == "parent_node"
    assert {*dag.owner.split(", ")} == {DEFAULT_OWNER, "parent_node"}


@pytest.mark.parametrize(
    "node_type,task_suffix",
    [(DbtResourceType.MODEL, "run"), (DbtResourceType.SEED, "seed"), (DbtResourceType.SNAPSHOT, "snapshot")],
)
def test_create_task_group_for_after_each_supported_nodes(node_type: DbtResourceType, task_suffix):
    """
    dbt test runs tests defined on models, sources, snapshots, and seeds.
    It expects that you have already created those resources through the appropriate commands.
    https://docs.getdbt.com/reference/commands/test
    """
    with DAG("test-task-group-after-each", start_date=datetime(2022, 1, 1)) as dag:
        node = DbtNode(
            unique_id=f"{node_type.value}.{SAMPLE_PROJ_PATH.stem}.dbt_node",
            resource_type=node_type,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent.sql"),
            tags=["has_child"],
            config={"materialized": "view"},
            depends_on=[],
            has_test=True,
            has_non_detached_test=True,
        )
    output = generate_task_or_group(
        dag=dag,
        task_group=None,
        node=node,
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={
            "project_dir": SAMPLE_PROJ_PATH,
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        },
        dbt_project_name="astro_shop",
        node_converters={},
        render_config=RenderConfig(
            test_behavior=TestBehavior.AFTER_EACH,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
        on_warning_callback=None,
    )
    assert isinstance(output, TaskGroup)
    assert list(output.children.keys()) == [f"dbt_node.{task_suffix}", "dbt_node.test"]


@pytest.mark.parametrize("test_behavior", [TestBehavior.AFTER_EACH, TestBehavior.BUILD])
def test_create_task_group_for_source_node(test_behavior):
    """
    Sources are rendered as ``dbt source freshness`` tasks, which do not run the tests defined on the
    source, and ``dbt build`` does not evaluate sources. So a source with non-detached tests should be
    rendered as a task group with a dedicated test task under TestBehavior.BUILD as well as under
    TestBehavior.AFTER_EACH.
    https://github.com/astronomer/astronomer-cosmos/issues/1683
    """
    with DAG("test-task-group-source", start_date=datetime(2022, 1, 1)) as dag:
        node = DbtNode(
            unique_id=f"{DbtResourceType.SOURCE.value}.{SAMPLE_PROJ_PATH.stem}.dbt_node",
            resource_type=DbtResourceType.SOURCE,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/sources.yml"),
            tags=[],
            config={},
            depends_on=[],
            has_freshness=True,
            has_test=True,
            has_non_detached_test=True,
        )
    output = generate_task_or_group(
        dag=dag,
        task_group=None,
        node=node,
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={
            "project_dir": SAMPLE_PROJ_PATH,
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        },
        dbt_project_name="astro_shop",
        node_converters={},
        render_config=RenderConfig(
            test_behavior=test_behavior,
            source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
        ),
        on_warning_callback=None,
    )
    assert isinstance(output, TaskGroup)
    assert list(output.children.keys()) == ["dbt_node.source", "dbt_node.test"]


def test_build_airflow_graph_renders_source_tests_with_build_test_behavior():
    """
    End-to-end check for https://github.com/astronomer/astronomer-cosmos/issues/1683: with
    SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS and TestBehavior.BUILD, the tests defined on a
    source must be rendered as a test task, not silently dropped.
    """
    source_node = DbtNode(
        unique_id="source.astro_shop.my_source",
        resource_type=DbtResourceType.SOURCE,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/sources.yml"),
        tags=[],
        config={},
        depends_on=[],
        has_freshness=True,
        has_test=True,
        has_non_detached_test=True,
    )
    test_node = DbtNode(
        unique_id="test.astro_shop.not_null_my_source_id",
        resource_type=DbtResourceType.TEST,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/sources.yml"),
        tags=[],
        config={"meta": {"cosmos": {"operator_kwargs": {"pool": "source_tests_pool"}}}},
        depends_on=[source_node.unique_id],
    )
    nodes = {node.unique_id: node for node in (source_node, test_node)}
    with DAG("test-source-tests-build", start_date=datetime(2022, 1, 1)) as dag:
        build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args={
                "project_dir": SAMPLE_PROJ_PATH,
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn",
                        profile_args={"schema": "public"},
                    ),
                ),
            },
            dbt_project_name="astro_shop",
            render_config=RenderConfig(
                test_behavior=TestBehavior.BUILD,
                source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
            ),
        )
    assert sorted(task.task_id for task in dag.tasks) == ["my_source.source", "my_source.test"]
    test_task = dag.get_task("my_source.test")
    assert test_task.__class__.__name__ == "DbtTestLocalOperator"
    assert test_task.pool == "source_tests_pool"


def test_calculate_test_operator_kwargs_only_collects_requested_parent_types():
    """
    Under TestBehavior.BUILD only source tests get a task of their own, so the kwargs declared by the tests of
    models, seeds and snapshots must be left alone: their tests run inside the parent's ``dbt build`` task.
    """
    model_node = DbtNode(
        unique_id="model.astro_shop.customers",
        resource_type=DbtResourceType.MODEL,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/customers.sql"),
        tags=[],
        config={},
        depends_on=[],
    )
    source_node = DbtNode(
        unique_id="source.astro_shop.my_source",
        resource_type=DbtResourceType.SOURCE,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/sources.yml"),
        tags=[],
        config={},
        depends_on=[],
    )
    model_test = DbtNode(
        unique_id="test.astro_shop.not_null_customers_id",
        resource_type=DbtResourceType.TEST,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/schema.yml"),
        tags=[],
        config={"meta": {"cosmos": {"operator_kwargs": {"retries": 3}}}},
        depends_on=[model_node.unique_id],
    )
    source_test = DbtNode(
        unique_id="test.astro_shop.not_null_my_source_id",
        resource_type=DbtResourceType.TEST,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/sources.yml"),
        tags=[],
        config={"meta": {"cosmos": {"operator_kwargs": {"pool": "source_tests_pool"}}}},
        depends_on=[source_node.unique_id],
    )
    nodes = {node.unique_id: node for node in (model_node, source_node, model_test, source_test)}

    assert calculate_test_operator_kwargs(nodes, {}, RenderConfig(test_behavior=TestBehavior.BUILD)) == {
        source_node.unique_id: {"pool": "source_tests_pool"}
    }
    assert calculate_test_operator_kwargs(nodes, {}, RenderConfig(test_behavior=TestBehavior.AFTER_EACH)) == {
        model_node.unique_id: {"retries": 3},
        source_node.unique_id: {"pool": "source_tests_pool"},
    }


def test_generate_task_or_group_with_dynamic_node_type_and_converter():
    """A node whose resource_type is not in dbt_resource_to_class should be rendered via a user-supplied converter."""

    def _convert_dynamic(dag: DAG, task_group: TaskGroup, node: DbtNode, task_id: str, **kwargs):
        return EmptyOperator(dag=dag, task_group=task_group, task_id=task_id)

    with DAG("test-dynamic-converter", start_date=datetime(2022, 1, 1)) as dag:
        node = DbtNode(
            unique_id="exposure.dbt-proj.my_exposure",
            resource_type=DbtResourceType("exposure"),
            depends_on=[],
            path_base=Path("."),
            original_file_path=Path("."),
        )

    output = generate_task_or_group(
        dag=dag,
        task_group=None,
        node=node,
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={
            "project_dir": SAMPLE_PROJ_PATH,
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        },
        dbt_project_name="astro_shop",
        node_converters={DbtResourceType("exposure"): _convert_dynamic},
        render_config=RenderConfig(
            test_behavior=TestBehavior.NONE,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
        on_warning_callback=None,
    )
    assert isinstance(output, EmptyOperator)


def test_generate_task_or_group_with_dynamic_node_type_no_converter_returns_none():
    """A node whose resource_type is not in dbt_resource_to_class and has no converter should be skipped."""
    with DAG("test-dynamic-no-converter", start_date=datetime(2022, 1, 1)) as dag:
        node = DbtNode(
            unique_id="exposure.dbt-proj.my_exposure",
            resource_type=DbtResourceType("exposure"),
            depends_on=[],
            path_base=Path("."),
            original_file_path=Path("."),
        )

    output = generate_task_or_group(
        dag=dag,
        task_group=None,
        node=node,
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={
            "project_dir": SAMPLE_PROJ_PATH,
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        },
        dbt_project_name="astro_shop",
        node_converters={},
        render_config=RenderConfig(
            test_behavior=TestBehavior.NONE,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
        on_warning_callback=None,
    )

    # No converter is supplied
    assert output is None


@pytest.mark.integration
def test_build_airflow_graph_hierarchical_naming_enabled(monkeypatch):
    """With the global setting enabled, folders that share a leaf name under different parents render
    as distinct task groups (``gen3.models`` instead of collapsing into ``gen2.models``) — the opt-in
    #2824 behaviour, wired through build_airflow_graph. See
    https://github.com/astronomer/astronomer-cosmos/issues/1763."""
    monkeypatch.setattr("cosmos.settings.enable_hierarchical_naming_for_group_nodes_by_folder", True)
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        build_airflow_graph(
            nodes=sample_nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            render_config=RenderConfig(
                group_nodes_by_folder=True,
                test_behavior=TestBehavior.AFTER_EACH,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            ),
            dbt_project_name="astro_shop",
        )
    task_groups = dag.task_group_dict
    # gen3/models becomes its own task group instead of collapsing into gen2.models
    assert "gen3.models" in task_groups
    assert len(task_groups) == 5
    leaf_ids = {leaf.task_id for leaf in dag.leaves}
    assert leaf_ids == {"gen3.models.child_run", "gen3.models.child2_v2_run"}


@pytest.mark.integration
def test_build_airflow_graph_with_after_all(hierarchical_naming_disabled):
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        render_config = RenderConfig(
            select=["tag:some"],
            group_nodes_by_folder=True,
            test_behavior=TestBehavior.AFTER_ALL,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        )
        build_airflow_graph(
            nodes=sample_nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            dbt_project_name="astro_shop",
            render_config=render_config,
        )
    topological_sort = [task.task_id for task in dag.topological_sort()]
    expected_sort = [
        "seed_parent_seed",
        "gen2.models.parent_run",
        "gen2.models.child_run",
        "gen2.models.child2_v2_run",
        "astro_shop_test",
    ]
    assert topological_sort == expected_sort

    task_groups = dag.task_group_dict
    assert len(task_groups) == 3

    assert len(dag.leaves) == 1
    assert dag.leaves[0].task_id == "astro_shop_test"
    assert dag.leaves[0].select == "tag:some"


def test_build_airflow_graph_with_after_all_and_empty_nodes():
    """Empty ``nodes`` + ``AFTER_ALL`` must not raise (see #2813).

    When the rendered manifest yields no nodes (e.g. an empty or fully-filtered
    manifest), the per-node loop never runs, so there is nothing to test and no
    per-node args to build the aggregate test task from. The graph should be
    built without an ``astro_shop_test`` task rather than crashing.
    """
    with DAG("test-empty-after-all", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        render_config = RenderConfig(
            test_behavior=TestBehavior.AFTER_ALL,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        )
        build_airflow_graph(
            nodes={},
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            dbt_project_name="astro_shop",
            render_config=render_config,
        )
    assert [task.task_id for task in dag.tasks] == []


@pytest.mark.integration
def test_build_airflow_graph_with_build(hierarchical_naming_disabled):
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        render_config = RenderConfig(
            group_nodes_by_folder=True,
            test_behavior=TestBehavior.BUILD,
        )
        build_airflow_graph(
            nodes=sample_nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            dbt_project_name="astro_shop",
            render_config=render_config,
        )
    topological_sort = [task.task_id for task in dag.topological_sort()]
    expected_sort = [
        "seed_parent_seed_build",
        "gen2.models.parent_model_build",
        "gen2.models.child_model_build",
        "gen2.models.child2_v2_model_build",
    ]
    assert topological_sort == expected_sort

    task_groups = dag.task_group_dict
    assert len(task_groups) == 3

    assert len(dag.leaves) == 2
    assert dag.leaves[0].task_id in ("gen2.models.child_model_build", "gen2.models.child2_v2_model_build")
    assert dag.leaves[1].task_id in ("gen2.models.child_model_build", "gen2.models.child2_v2_model_build")


@pytest.mark.integration
def test_build_airflow_graph_with_override_profile_config():
    nodes_subset = {parent_seed.unique_id: parent_seed, parent_node.unique_id: parent_node}

    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        build_airflow_graph(
            nodes=nodes_subset,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            dbt_project_name="astro_shop",
            render_config=RenderConfig(group_nodes_by_folder=True),
        )

    generated_seed_profile_config = dag.task_dict["seed_parent_seed"].profile_config
    assert generated_seed_profile_config.profile_name == "new_profile"  # overridden via config
    assert generated_seed_profile_config.profile_mapping.profile_args["schema"] == "different"  # overridden via config

    generated_parent_profile_config = dag.task_dict["gen2.models.parent.run"].profile_config
    assert generated_parent_profile_config.profile_name == "default"
    assert generated_parent_profile_config.profile_mapping.profile_args["schema"] == "public"


def _same_leaf_name_nodes() -> tuple[DbtNode, DbtNode]:
    staging_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.staging_aurora_orders",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/staging/aurora/orders.sql"),
    )
    marts_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.marts_aurora_orders",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/marts/aurora/orders.sql"),
    )
    return staging_node, marts_node


def test_create_task_groups_based_on_folder_distinguishes_same_leaf_name():
    """With ``use_hierarchical_naming=True``, folders sharing a leaf name under different parents
    (e.g. ``staging/aurora`` and ``marts/aurora``) must map to distinct TaskGroups instead of
    collapsing into the first one created."""
    staging_node, marts_node = _same_leaf_name_nodes()

    task_groups: dict = {}
    with DAG("test-folder-collision", start_date=datetime(2022, 1, 1)) as dag:
        staging_group = create_task_groups_based_on_folder(
            dag=dag, node=staging_node, parent_task_group=None, task_groups=task_groups, use_hierarchical_naming=True
        )
        marts_group = create_task_groups_based_on_folder(
            dag=dag, node=marts_node, parent_task_group=None, task_groups=task_groups, use_hierarchical_naming=True
        )

    assert staging_group is not None
    assert marts_group is not None
    assert staging_group is not marts_group
    assert staging_group.group_id == "models.staging.aurora"
    assert marts_group.group_id == "models.marts.aurora"
    # Groups are cached by cumulative path; the shared ``models`` ancestor is
    # reused, while the two ``aurora`` leaves stay distinct.
    assert set(task_groups) == {
        "models",
        "models/staging",
        "models/staging/aurora",
        "models/marts",
        "models/marts/aurora",
    }


def test_create_task_groups_based_on_folder_collapses_same_leaf_name_by_default():
    """Default (``use_hierarchical_naming=False``) preserves the legacy behaviour: folders sharing a
    leaf name are keyed by the bare folder name, so the second ``aurora`` reuses the first group.
    This keeps existing task-group ids stable (avoiding a breaking change) until the behaviour is
    flipped in a future major release."""
    staging_node, marts_node = _same_leaf_name_nodes()

    task_groups: dict = {}
    with DAG("test-folder-collision-legacy", start_date=datetime(2022, 1, 1)) as dag:
        staging_group = create_task_groups_based_on_folder(
            dag=dag, node=staging_node, parent_task_group=None, task_groups=task_groups
        )
        marts_group = create_task_groups_based_on_folder(
            dag=dag, node=marts_node, parent_task_group=None, task_groups=task_groups
        )

    # Both folders collapse onto the same cached ``aurora`` group (legacy behaviour).
    assert staging_group is marts_group
    assert set(task_groups) == {"models", "staging", "marts", "aurora"}


def test_calculate_operator_class():
    class_module_import_path = calculate_operator_class(execution_mode=ExecutionMode.KUBERNETES, dbt_class="DbtSeed")
    assert class_module_import_path == "cosmos.operators.kubernetes.DbtSeedKubernetesOperator"


def test_calculate_leaves():
    grandparent_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.grandparent",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    parent1_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.parent1",
        resource_type=DbtResourceType.MODEL,
        depends_on=[grandparent_node.unique_id],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    parent2_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.parent2",
        resource_type=DbtResourceType.MODEL,
        depends_on=[parent1_node.unique_id],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    child_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.child",
        resource_type=DbtResourceType.MODEL,
        depends_on=[parent1_node.unique_id, parent2_node.unique_id],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )

    nodes_list = [grandparent_node, parent1_node, parent2_node, child_node]
    nodes = {node.unique_id: node for node in nodes_list}

    leaves = calculate_leaves(nodes.keys(), nodes)
    assert leaves == [f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.child"]


@patch("cosmos.airflow.graph.logger.propagate", True)
def test_create_task_metadata_unsupported(caplog):
    child_node = DbtNode(
        unique_id=f"unsupported.{SAMPLE_PROJ_PATH.stem}.unsupported",
        resource_type="unsupported",
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    response = create_task_metadata(child_node, execution_mode="", args={}, dbt_dag_task_group_identifier="")
    assert response is None
    expected_msg = (
        "Unavailable conversion function for <unsupported> (node <unsupported.dbt-proj.unsupported>). "
        "Define a converter function using render_config.node_converters."
    )
    assert caplog.messages[0] == expected_msg


@pytest.mark.parametrize(
    "unique_id, resource_type, expected_id, expected_operator_class, expected_arguments, expected_extra_context",
    [
        (
            f"{DbtResourceType.MODEL.value}.my_folder.my_model",
            DbtResourceType.MODEL,
            "my_model_run",
            "cosmos.operators.local.DbtRunLocalOperator",
            {"select": "my_model"},
            {
                "dbt_dag_task_group_identifier": "",
                "dbt_node_config": {
                    "unique_id": "model.my_folder.my_model",
                    "resource_type": "model",
                    "depends_on": [],
                    "file_path": "base_path/original_file_path",
                    "original_file_path": "original_file_path",
                    "has_non_detached_test": False,
                    "tags": [],
                    "config": {},
                    "has_test": False,
                    "resource_name": "my_model",
                    "name": "my_model",
                    "checksum": None,
                },
                "package_name": None,
            },
        ),
        (
            f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
            DbtResourceType.SOURCE,
            "my_source_source",
            "cosmos.operators.local.DbtSourceLocalOperator",
            {"select": "source:my_source"},
            {
                "dbt_node_config": {
                    "unique_id": "source.my_folder.my_source",
                    "resource_type": "source",
                    "depends_on": [],
                    "file_path": "base_path/original_file_path",
                    "original_file_path": "original_file_path",
                    "tags": [],
                    "config": {},
                    "has_test": False,
                    "resource_name": "my_source",
                    "name": "my_source",
                }
            },
        ),
        (
            f"{DbtResourceType.SNAPSHOT.value}.my_folder.my_snapshot",
            DbtResourceType.SNAPSHOT,
            "my_snapshot_snapshot",
            "cosmos.operators.local.DbtSnapshotLocalOperator",
            {"select": "my_snapshot"},
            {
                "dbt_dag_task_group_identifier": "",
                "dbt_node_config": {
                    "unique_id": "snapshot.my_folder.my_snapshot",
                    "resource_type": "snapshot",
                    "depends_on": [],
                    "file_path": "base_path/original_file_path",
                    "original_file_path": "original_file_path",
                    "has_non_detached_test": False,
                    "tags": [],
                    "config": {},
                    "has_test": False,
                    "resource_name": "my_snapshot",
                    "name": "my_snapshot",
                    "checksum": None,
                },
                "package_name": None,
            },
        ),
    ],
)
def test_create_task_metadata_model(
    unique_id,
    resource_type,
    expected_id,
    expected_operator_class,
    expected_arguments,
    expected_extra_context,
    caplog,
):
    child_node = DbtNode(
        unique_id=unique_id,
        resource_type=resource_type,
        depends_on=[],
        path_base=Path("base_path"),
        original_file_path=Path("original_file_path"),
        tags=[],
        config={},
        has_freshness=True,
    )

    metadata = create_task_metadata(
        child_node, execution_mode=ExecutionMode.LOCAL, args={}, dbt_dag_task_group_identifier=""
    )
    if metadata:
        assert metadata.id == expected_id
        assert metadata.operator_class == expected_operator_class
        assert metadata.arguments == expected_arguments
        assert metadata.extra_context == expected_extra_context


def test_create_task_metadata_model_with_versions(caplog):
    child_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.my_model.v1",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_task_metadata(
        child_node, execution_mode=ExecutionMode.LOCAL, args={}, dbt_dag_task_group_identifier=""
    )
    assert metadata.id == "my_model_v1_run"
    assert metadata.operator_class == "cosmos.operators.local.DbtRunLocalOperator"
    assert metadata.arguments == {"select": "my_model.v1"}


def test_create_task_metadata_model_use_task_group(caplog):
    child_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.my_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_task_metadata(
        child_node, execution_mode=ExecutionMode.LOCAL, args={}, use_task_group=True, dbt_dag_task_group_identifier=""
    )
    assert metadata.id == "run"


def _ephemeral_node(owner=None):
    config = {"materialized": "ephemeral"}
    if owner is not None:
        config["meta"] = {"owner": owner}
    return DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.my_ephemeral",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config=config,
    )


def test_create_task_metadata_ephemeral_model_as_empty_operator_by_default():
    """Ephemeral models are rendered as EmptyOperator by default, keeping the task id of the run task."""
    metadata = create_task_metadata(
        _ephemeral_node(), execution_mode=ExecutionMode.LOCAL, args={}, dbt_dag_task_group_identifier=""
    )
    assert metadata.id == "my_ephemeral_run"
    assert metadata.operator_class == EMPTY_OPERATOR_CLASS_PATH
    assert metadata.arguments == {}


def test_create_task_metadata_ephemeral_model_disabled_renders_dbt_run():
    """With the flag disabled, ephemeral models render as regular dbt run tasks."""
    metadata = create_task_metadata(
        _ephemeral_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(ephemeral_models_as_empty_operator=False),
    )
    assert metadata.id == "my_ephemeral_run"
    assert metadata.operator_class == "cosmos.operators.local.DbtRunLocalOperator"
    assert metadata.arguments == {"select": "my_ephemeral"}


def test_create_task_metadata_ephemeral_model_as_empty_operator_in_build_mode():
    """Ephemeral models render as EmptyOperator even under TestBehavior.BUILD, where they would
    otherwise be rendered as dbt build tasks."""
    metadata = create_task_metadata(
        _ephemeral_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(test_behavior=TestBehavior.BUILD),
    )
    assert metadata.id == "my_ephemeral_model_build"
    assert metadata.operator_class == EMPTY_OPERATOR_CLASS_PATH
    assert metadata.arguments == {}


def test_create_task_metadata_ephemeral_model_disabled_renders_dbt_build_in_build_mode():
    """With the flag disabled under TestBehavior.BUILD, ephemeral models render as dbt build tasks."""
    metadata = create_task_metadata(
        _ephemeral_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(test_behavior=TestBehavior.BUILD, ephemeral_models_as_empty_operator=False),
    )
    assert metadata.id == "my_ephemeral_model_build"
    assert metadata.operator_class == "cosmos.operators.local.DbtBuildLocalOperator"


def _semantic_metric_view_node(materialization="metric_view"):
    return DbtNode(
        unique_id=f"{DbtResourceType.SEMANTIC_METRIC_VIEW.value}.my_folder.my_model",
        resource_type=DbtResourceType.SEMANTIC_METRIC_VIEW,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={"materialized": materialization},
    )


def test_create_task_metadata_semantic_metric_view_model_renders_with_semantic_metric_run_suffix():
    """Semantic metric view nodes (Databricks metric views, Snowflake semantic views) are rendered via a
    dedicated DbtSemantic operator (still just running `dbt run` underneath), with a
    `_semantic_metric_run` suffix distinguishing them from plain models. The reclassification tests in
    tests/dbt/test_graph.py already cover both the metric_view and semantic_view materializations;
    create_task_metadata itself doesn't branch on materialized, so a single case suffices here."""
    metadata = create_task_metadata(
        _semantic_metric_view_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
    )
    assert metadata.id == "my_model_semantic_metric_run"
    assert metadata.operator_class == "cosmos.operators.local.DbtSemanticMetricViewLocalOperator"
    assert metadata.arguments == {"select": "my_model"}


def test_create_task_metadata_semantic_metric_view_model_under_build_mode():
    """Under TestBehavior.BUILD, semantic metric view nodes get full BUILD treatment (like MODEL/SEED/SNAPSHOT),
    rendering as dbt build tasks rather than falling through to the generic model branch."""
    metadata = create_task_metadata(
        _semantic_metric_view_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(test_behavior=TestBehavior.BUILD),
    )
    assert metadata.id == "my_model_semantic_metric_view_build"
    assert metadata.operator_class == "cosmos.operators.local.DbtBuildLocalOperator"


def test_generate_task_or_group_semantic_metric_view_model_bundles_non_detached_test():
    """A semantic metric view node (metric view / semantic view) with a single-parent test must still get
    the AFTER_EACH TaskGroup bundling. Regression test: TESTABLE_DBT_RESOURCES previously omitted
    DbtResourceType.SEMANTIC_METRIC_VIEW, so `use_task_group` was always False for these nodes and the
    non-detached test was silently dropped from the DAG."""
    with DAG("test-semantic-metric-view-use-task-group", start_date=datetime(2022, 1, 1)) as dag:
        node = DbtNode(
            unique_id=f"{DbtResourceType.SEMANTIC_METRIC_VIEW.value}.my_folder.my_model",
            resource_type=DbtResourceType.SEMANTIC_METRIC_VIEW,
            depends_on=[],
            path_base=Path("."),
            original_file_path=Path("."),
            tags=[],
            config={"materialized": "metric_view"},
            has_test=True,
            has_non_detached_test=True,
        )
        task_or_group = generate_task_or_group(
            dag=dag,
            task_group=None,
            node=node,
            task_args={
                "project_dir": SAMPLE_PROJ_PATH,
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn",
                        profile_args={"schema": "public"},
                    ),
                ),
            },
            render_config=RenderConfig(test_behavior=TestBehavior.AFTER_EACH),
            node_converters={},
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
        )
        assert isinstance(task_or_group, TaskGroup)
        assert "my_model.semantic_metric_run" in task_or_group.children
        assert "my_model.test" in task_or_group.children


def test_create_task_metadata_build_mode_forwards_render_config_exclude():
    """Under TestBehavior.BUILD, tests run inline with `dbt build`, so RenderConfig.exclude must be
    forwarded to the build command — otherwise e.g. exclude=["resource_type:unit_test"] would not
    take effect for BUILD. See https://github.com/astronomer/astronomer-cosmos/issues/1763."""
    model_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_project.model_a",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("base_path"),
        original_file_path=Path("models/model_a.sql"),
        fqn=["my_project", "model_a"],
    )
    metadata = create_task_metadata(
        model_node,
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(test_behavior=TestBehavior.BUILD, exclude=["resource_type:unit_test"]),
    )
    assert metadata.operator_class == "cosmos.operators.local.DbtBuildLocalOperator"
    assert metadata.arguments["select"] == "fqn:my_project.model_a"
    assert metadata.arguments["exclude"] == "resource_type:unit_test"


def test_create_task_metadata_build_honors_on_warning_callback_from_task_args():
    """Under TestBehavior.BUILD there is no separate test task, so an ``on_warning_callback`` passed through
    ``operator_args`` must reach the build task instead of being dropped by the unset top-level argument.

    See https://github.com/astronomer/astronomer-cosmos/issues/2869.
    """
    operator_args_callback = MagicMock()
    model_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_project.model_a",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("base_path"),
        original_file_path=Path("models/model_a.sql"),
        fqn=["my_project", "model_a"],
    )
    metadata = create_task_metadata(
        model_node,
        execution_mode=ExecutionMode.LOCAL,
        args={"on_warning_callback": operator_args_callback},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(test_behavior=TestBehavior.BUILD),
    )
    assert metadata.operator_class == "cosmos.operators.local.DbtBuildLocalOperator"
    assert metadata.arguments["on_warning_callback"] is operator_args_callback


def test_create_task_metadata_ephemeral_empty_operator_inherits_owner():
    """The ephemeral EmptyOperator inherits the dbt model owner when owner inheritance is enabled (default)."""
    metadata = create_task_metadata(
        _ephemeral_node(owner="dbt-owner"),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
    )
    assert metadata.operator_class == EMPTY_OPERATOR_CLASS_PATH
    assert metadata.owner == "dbt-owner"


@pytest.mark.parametrize(
    "unique_id, resource_type, has_freshness, source_rendering_behavior, expected_id, expected_operator_class",
    [
        (
            f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
            DbtResourceType.SOURCE,
            True,
            SOURCE_RENDERING_BEHAVIOR,
            "my_source_source",
            "cosmos.operators.local.DbtSourceLocalOperator",
        ),
        (
            f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
            DbtResourceType.SOURCE,
            False,
            SOURCE_RENDERING_BEHAVIOR,
            "my_source_source",
            EMPTY_OPERATOR_CLASS_PATH,
        ),
        (
            f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
            DbtResourceType.SOURCE,
            True,
            SourceRenderingBehavior.NONE,
            None,
            None,
        ),
        (
            f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
            DbtResourceType.SOURCE,
            False,
            SourceRenderingBehavior.NONE,
            None,
            None,
        ),
    ],
)
def test_create_task_metadata_source_with_rendering_options(
    unique_id, resource_type, has_freshness, source_rendering_behavior, expected_id, expected_operator_class, caplog
):
    child_node = DbtNode(
        unique_id=unique_id,
        resource_type=resource_type,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
        has_freshness=has_freshness,
    )

    metadata = create_task_metadata(
        child_node,
        execution_mode=ExecutionMode.LOCAL,
        render_config=RenderConfig(
            source_rendering_behavior=source_rendering_behavior,
        ),
        args={},
        dbt_dag_task_group_identifier="",
    )
    if metadata:
        assert metadata.id == expected_id
        assert metadata.operator_class == expected_operator_class


@pytest.mark.parametrize(
    "has_freshness, has_test, expected_operator_class",
    [
        (True, False, "cosmos.operators.local.DbtSourceLocalOperator"),
        (True, True, "cosmos.operators.local.DbtSourceLocalOperator"),
        (False, True, EMPTY_OPERATOR_CLASS_PATH),
        (False, False, None),
    ],
)
def test_create_task_metadata_source_with_tests_or_freshness(has_freshness, has_test, expected_operator_class):
    """Sources with tests but no freshness are rendered as EmptyOperator under WITH_TESTS_OR_FRESHNESS."""
    source_node = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        has_freshness=has_freshness,
        has_test=has_test,
    )

    metadata = create_task_metadata(
        source_node,
        execution_mode=ExecutionMode.LOCAL,
        render_config=RenderConfig(source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS),
        args={},
        dbt_dag_task_group_identifier="",
    )

    if expected_operator_class is None:
        assert metadata is None
    else:
        assert metadata.id == "my_source_source"
        assert metadata.operator_class == expected_operator_class


@pytest.mark.parametrize(
    "source_rendering_behavior", [SourceRenderingBehavior.ALL, SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS]
)
@pytest.mark.parametrize("enable_owner_inheritance, expected_owner", [(True, "dbt-owner"), (False, "")])
def test_create_task_metadata_source_empty_operator_owner(
    source_rendering_behavior, enable_owner_inheritance, expected_owner
):
    """The source EmptyOperator inherits the dbt owner when owner inheritance is enabled (default)."""
    source_node = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        config={"meta": {"owner": "dbt-owner"}},
        has_freshness=False,
        has_test=True,
    )

    metadata = create_task_metadata(
        source_node,
        execution_mode=ExecutionMode.LOCAL,
        render_config=RenderConfig(
            source_rendering_behavior=source_rendering_behavior,
            enable_owner_inheritance=enable_owner_inheritance,
        ),
        args={},
        dbt_dag_task_group_identifier="",
    )

    assert metadata.operator_class == EMPTY_OPERATOR_CLASS_PATH
    assert metadata.owner == expected_owner


def test_create_task_metadata_source_honors_on_warning_callback_from_task_args():
    """``dbt source freshness`` tasks accept ``on_warning_callback``, so one passed through ``operator_args``
    must not be dropped by the unset top-level argument.

    See https://github.com/astronomer/astronomer-cosmos/issues/2869.
    """
    operator_args_callback = MagicMock()
    source_node = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.my_folder.my_source",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
        has_freshness=True,
    )
    metadata = create_task_metadata(
        source_node,
        execution_mode=ExecutionMode.LOCAL,
        args={"on_warning_callback": operator_args_callback},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(source_rendering_behavior=SourceRenderingBehavior.ALL),
    )
    assert metadata.operator_class == "cosmos.operators.local.DbtSourceLocalOperator"
    assert metadata.arguments["on_warning_callback"] is operator_args_callback


@pytest.mark.parametrize("use_task_group", (None, True, False))
def test_create_task_metadata_seed(caplog, use_task_group):
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.SEED.value}.my_folder.my_seed",
        resource_type=DbtResourceType.SEED,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    if use_task_group is None:
        metadata = create_task_metadata(
            sample_node, execution_mode=ExecutionMode.DOCKER, args={}, dbt_dag_task_group_identifier=""
        )
    else:
        metadata = create_task_metadata(
            sample_node,
            execution_mode=ExecutionMode.DOCKER,
            args={},
            dbt_dag_task_group_identifier="",
            use_task_group=use_task_group,
        )

    if not use_task_group:
        assert metadata.id == "my_seed_seed"
    else:
        assert metadata.id == "seed"

    assert metadata.operator_class == "cosmos.operators.docker.DbtSeedDockerOperator"
    assert metadata.arguments == {"select": "my_seed"}


def test_create_task_metadata_snapshot(caplog):
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.SNAPSHOT.value}.my_folder.my_snapshot",
        resource_type=DbtResourceType.SNAPSHOT,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_task_metadata(
        sample_node, execution_mode=ExecutionMode.KUBERNETES, args={}, dbt_dag_task_group_identifier=""
    )
    assert metadata.id == "my_snapshot_snapshot"
    assert metadata.operator_class == "cosmos.operators.kubernetes.DbtSnapshotKubernetesOperator"
    assert metadata.arguments == {"select": "my_snapshot"}


def _normalize_task_id(node: DbtNode) -> str:
    """for test_create_task_metadata_normalize_task_id"""
    return f"new_task_id_{node.name}_{node.resource_type.value}"


def _normalize_task_display_name(node: DbtNode) -> str:
    """for test_create_task_metadata_normalize_task_id"""
    return f"new_task_display_name_{node.name}_{node.resource_type.value}"


@pytest.mark.parametrize(
    "node_type,node_id,normalize_task_id,normalize_task_display_name,use_task_group,test_behavior,expected_node_id,expected_display_name",
    [
        # normalize_task_id is None (default)
        (
            DbtResourceType.MODEL,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            None,
            None,
            False,
            None,
            "test_node_run",
            None,
        ),
        (
            DbtResourceType.SOURCE,
            f"{DbtResourceType.SOURCE.value}.my_folder.test_node",
            None,
            None,
            False,
            None,
            "test_node_source",
            None,
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.SEED.value}.my_folder.test_node",
            None,
            None,
            False,
            None,
            "test_node_seed",
            None,
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.SEED.value}.my_folder.test_node",
            None,
            None,
            False,
            TestBehavior.BUILD,
            "test_node_seed_build",
            None,
        ),
        # normalize_task_id is passed and use_task_group is False
        (
            DbtResourceType.MODEL,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            False,
            None,
            "new_task_id_test_node_model",
            "test_node_run",
        ),
        (
            DbtResourceType.SOURCE,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            False,
            None,
            "new_task_id_test_node_source",
            "test_node_source",
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            False,
            None,
            "new_task_id_test_node_seed",
            "test_node_seed",
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            False,
            TestBehavior.BUILD,
            "new_task_id_test_node_seed",
            "test_node_seed_build",
        ),
        # normalize_task_id is passed together with normalize_task_display_name
        (
            DbtResourceType.MODEL,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            _normalize_task_display_name,
            False,
            None,
            "new_task_id_test_node_model",
            "new_task_display_name_test_node_model",
        ),
        (
            DbtResourceType.SOURCE,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            _normalize_task_display_name,
            False,
            None,
            "new_task_id_test_node_source",
            "new_task_display_name_test_node_source",
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            _normalize_task_display_name,
            False,
            None,
            "new_task_id_test_node_seed",
            "new_task_display_name_test_node_seed",
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            _normalize_task_display_name,
            False,
            TestBehavior.BUILD,
            "new_task_id_test_node_seed",
            "new_task_display_name_test_node_seed",
        ),
        # normalize_task_id is not passed but normalize_task_display_name is passed
        (
            DbtResourceType.MODEL,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            None,
            _normalize_task_display_name,
            False,
            None,
            "test_node_run",
            "new_task_display_name_test_node_model",
        ),
        (
            DbtResourceType.SOURCE,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            None,
            _normalize_task_display_name,
            False,
            None,
            "test_node_source",
            "new_task_display_name_test_node_source",
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            None,
            _normalize_task_display_name,
            False,
            None,
            "test_node_seed",
            "new_task_display_name_test_node_seed",
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            None,
            _normalize_task_display_name,
            False,
            TestBehavior.BUILD,
            "test_node_seed_build",
            "new_task_display_name_test_node_seed",
        ),
        # normalize_task_id is passed and use_task_group is True
        (
            DbtResourceType.MODEL,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            True,
            None,
            "run",
            None,
        ),
        (
            DbtResourceType.SOURCE,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            True,
            None,
            "source",
            None,
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            True,
            None,
            "seed",
            None,
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.MODEL.value}.my_folder.test_node",
            _normalize_task_id,
            None,
            True,
            TestBehavior.BUILD,
            "build",
            None,
        ),
    ],
)
def test_create_task_metadata_normalize_task_id(
    node_type,
    node_id,
    normalize_task_id,
    normalize_task_display_name,
    use_task_group,
    test_behavior,
    expected_node_id,
    expected_display_name,
):
    node = DbtNode(
        unique_id=node_id,
        resource_type=node_type,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    args = {}
    metadata = create_task_metadata(
        node,
        execution_mode=ExecutionMode.LOCAL,
        args=args,
        dbt_dag_task_group_identifier="",
        use_task_group=use_task_group,
        render_config=RenderConfig(
            normalize_task_id=normalize_task_id,
            normalize_task_display_name=normalize_task_display_name,
            source_rendering_behavior=SourceRenderingBehavior.ALL,
            test_behavior=test_behavior,
        ),
    )
    assert metadata.id == expected_node_id
    if expected_display_name:
        assert metadata.arguments["task_display_name"] == expected_display_name
    else:
        assert "task_display_name" not in metadata.arguments


@pytest.mark.integration
def test_build_airflow_graph_with_build_and_buildable_indirect_selection():
    with DAG("test-build-buildable", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        render_config = RenderConfig(
            test_behavior=TestBehavior.BUILD,
        )
        build_airflow_graph(
            nodes=sample_nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.BUILDABLE,
            task_args=task_args,
            dbt_project_name="astro_shop",
            render_config=render_config,
        )

    topological_sort = [task.task_id for task in dag.topological_sort()]
    expected_sort = ["seed_parent_seed_build", "parent_model_build", "child_model_build", "child2_v2_model_build"]
    assert topological_sort == expected_sort

    for task in dag.tasks:
        if hasattr(task, "indirect_selection"):
            assert task.indirect_selection == TestIndirectSelection.BUILDABLE.value


@pytest.mark.parametrize(
    "node_type,node_unique_id,test_indirect_selection,additional_arguments",
    [
        (
            DbtResourceType.MODEL,
            f"{DbtResourceType.MODEL.value}.my_folder.node_name",
            TestIndirectSelection.EAGER,
            {"select": "node_name"},
        ),
        (
            DbtResourceType.MODEL,
            f"{DbtResourceType.MODEL.value}.my_folder.node_name.v1",
            TestIndirectSelection.EAGER,
            {"select": "node_name.v1"},
        ),
        (
            DbtResourceType.SEED,
            f"{DbtResourceType.SEED.value}.my_folder.node_name",
            TestIndirectSelection.CAUTIOUS,
            {"select": "node_name", "indirect_selection": "cautious"},
        ),
        (
            DbtResourceType.SOURCE,
            f"{DbtResourceType.SOURCE.value}.my_folder.node_name",
            TestIndirectSelection.BUILDABLE,
            {"select": "source:node_name", "indirect_selection": "buildable"},
        ),
        (
            DbtResourceType.SNAPSHOT,
            f"{DbtResourceType.SNAPSHOT.value}.my_folder.node_name",
            TestIndirectSelection.EMPTY,
            {"select": "node_name", "indirect_selection": "empty"},
        ),
    ],
)
def test_create_test_task_metadata(node_type, node_unique_id, test_indirect_selection, additional_arguments):
    sample_node = DbtNode(
        unique_id=node_unique_id,
        resource_type=node_type,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_test_task_metadata(
        test_task_name="test_no_nulls",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=test_indirect_selection,
        task_args={"task_arg": "value"},
        on_warning_callback=True,
        node=sample_node,
    )
    assert metadata.id == "test_no_nulls"
    assert metadata.operator_class == "cosmos.operators.local.DbtTestLocalOperator"
    assert metadata.arguments == {
        **{"task_arg": "value", "on_warning_callback": True, "emit_datasets": False},
        **additional_arguments,
    }


def test_create_test_task_metadata_honors_on_warning_callback_from_task_args():
    """An ``on_warning_callback`` passed through ``operator_args`` (and therefore already inside ``task_args``)
    must not be dropped by an unset top-level ``on_warning_callback``.

    See https://github.com/astronomer/astronomer-cosmos/issues/2869.
    """
    operator_args_callback = MagicMock()
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.node_name",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_test_task_metadata(
        test_task_name="test",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"on_warning_callback": operator_args_callback},
        node=sample_node,
    )
    assert metadata.arguments["on_warning_callback"] is operator_args_callback


def test_create_test_task_metadata_top_level_on_warning_callback_takes_precedence():
    """When ``on_warning_callback`` is given both top-level and through ``operator_args``, the top-level
    DbtDag / DbtTaskGroup argument wins.

    See https://github.com/astronomer/astronomer-cosmos/issues/2869.
    """
    operator_args_callback = MagicMock()
    top_level_callback = MagicMock()
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.node_name",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_test_task_metadata(
        test_task_name="test",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"on_warning_callback": operator_args_callback},
        on_warning_callback=top_level_callback,
        node=sample_node,
    )
    assert metadata.arguments["on_warning_callback"] is top_level_callback


@pytest.mark.parametrize(
    "task_args_callback,top_level_callback,expected_callback",
    [
        pytest.param("task_args", None, "task_args", id="only-operator-args"),
        pytest.param(None, "top_level", "top_level", id="only-top-level"),
        pytest.param("task_args", "top_level", "top_level", id="top-level-wins"),
        pytest.param(None, None, None, id="neither-set"),
    ],
)
def test_honor_on_warning_callback(task_args_callback, top_level_callback, expected_callback):
    """The key is always set, so the operator is handed an explicit ``None`` when neither form is used, but a
    ``task_args`` value is only overwritten when the top-level argument is set.

    See https://github.com/astronomer/astronomer-cosmos/issues/2869.
    """
    callbacks = {"task_args": MagicMock(), "top_level": MagicMock(), None: None}
    task_args = {} if task_args_callback is None else {"on_warning_callback": callbacks[task_args_callback]}

    _honor_on_warning_callback(task_args, callbacks[top_level_callback])

    assert "on_warning_callback" in task_args
    assert task_args["on_warning_callback"] is callbacks[expected_callback]


@pytest.mark.parametrize(
    "exclude,expected_exclude",
    [
        (["resource_type:unit_test"], "resource_type:unit_test"),
        (["resource_type:unit_test", "tag:skip_in_tests"], "resource_type:unit_test tag:skip_in_tests"),
    ],
)
def test_create_test_task_metadata_forwards_render_config_exclude_to_node_test(exclude, expected_exclude):
    """RenderConfig.exclude must reach per-model (AFTER_EACH) / detached test tasks, not only AFTER_ALL.

    See https://github.com/astronomer/astronomer-cosmos/issues/1763.
    """
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.node_name",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_test_task_metadata(
        test_task_name="test",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"task_arg": "value"},
        node=sample_node,
        render_config=RenderConfig(exclude=exclude),
    )
    assert metadata.arguments["select"] == "node_name"
    assert metadata.arguments["exclude"] == expected_exclude


def test_create_test_task_metadata_without_render_config_exclude_preserves_existing_exclude():
    """An empty RenderConfig.exclude must not clobber an exclude supplied through operator/task args."""
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.node_name",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_test_task_metadata(
        test_task_name="test",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"exclude": "tag:my_custom_exclude"},
        node=sample_node,
        render_config=RenderConfig(exclude=[]),
    )
    assert metadata.arguments["exclude"] == "tag:my_custom_exclude"


def test_create_test_task_metadata_unions_render_config_exclude_with_existing_exclude():
    """A render-level exclude must be unioned with (not overwrite) an operator/task-args exclude."""
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.node_name",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_test_task_metadata(
        test_task_name="test",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"exclude": "tag:foo"},
        node=sample_node,
        render_config=RenderConfig(exclude=["resource_type:unit_test"]),
    )
    # Both the operator-supplied and render-level exclusions are preserved (additive).
    assert metadata.arguments["exclude"] == "tag:foo resource_type:unit_test"


def test_create_test_task_metadata_does_not_duplicate_overlapping_excludes():
    """An exclude present in both task args and RenderConfig must appear only once."""
    sample_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.node_name",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )
    metadata = create_test_task_metadata(
        test_task_name="test",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"exclude": "resource_type:unit_test"},
        node=sample_node,
        render_config=RenderConfig(exclude=["resource_type:unit_test", "tag:foo"]),
    )
    assert metadata.arguments["exclude"] == "resource_type:unit_test tag:foo"


@pytest.mark.parametrize(
    "input,expected", [("snake_case", "SnakeCase"), ("snake_case_with_underscores", "SnakeCaseWithUnderscores")]
)
def test_snake_case_to_camelcase(input, expected):
    assert _snake_case_to_camelcase(input) == expected


def test_airflow_kwargs_generation():
    """
    airflow_kwargs_generation should always contain dag.
    """
    task_args = {
        "group_id": "fake_group_id",
        "project_dir": SAMPLE_PROJ_PATH,
        "conn_id": "fake_conn",
        "render_config": RenderConfig(
            select=["fake-render"], group_nodes_by_folder=True, source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR
        ),
        "default_args": {"retries": 2},
        "profile_config": ProfileConfig(
            profile_name="default",
            target_name="default",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="fake_conn",
                profile_args={"schema": "public"},
            ),
        ),
        "dag": DAG(dag_id="fake_dag_name"),
    }
    result = airflow_kwargs(**task_args)

    assert "dag" in result


@pytest.mark.parametrize(
    "dbt_extra_config,expected_owner",
    [
        ({}, DEFAULT_OWNER),
        ({"meta": {}}, DEFAULT_OWNER),
        ({"meta": {"owner": ""}}, DEFAULT_OWNER),
        ({"meta": {"owner": "dbt-owner"}}, "dbt-owner"),
    ],
)
def test_owner(dbt_extra_config, expected_owner):
    with DAG("test-task-group-after-each", start_date=datetime(2022, 1, 1)) as dag:
        node = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.my_model",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent.sql"),
            tags=["has_child"],
            config={"materialized": "view", **dbt_extra_config},
            depends_on=[],
        )

    output: TaskGroup = generate_task_or_group(
        dag=dag,
        task_group=None,
        node=node,
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={
            "project_dir": SAMPLE_PROJ_PATH,
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        },
        dbt_project_name="astro_shop",
        node_converters={},
        render_config=RenderConfig(
            test_behavior=TestBehavior.AFTER_EACH,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            enable_owner_inheritance=True,
        ),
        on_warning_callback=None,
    )

    assert len(output.leaves) == 1
    assert output.leaves[0].owner == expected_owner


@pytest.mark.parametrize("test_behavior", [TestBehavior.NONE, TestBehavior.AFTER_EACH, TestBehavior.AFTER_ALL])
def test_test_behavior_for_watcher_mode(test_behavior):
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

    build_airflow_graph(
        nodes=sample_nodes,
        dag=dag,
        execution_mode=ExecutionMode.WATCHER,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args=task_args,
        render_config=RenderConfig(
            test_behavior=test_behavior,
        ),
        dbt_project_name="astro_shop",
    )
    tasks = dag.tasks
    if test_behavior == TestBehavior.NONE:
        for task in tasks:
            assert not isinstance(task, DbtTestWatcherOperator or DbtTestLocalOperator)
        assert len(tasks) == 5
    if test_behavior == TestBehavior.AFTER_EACH:
        assert len(tasks) == 6
    if test_behavior == TestBehavior.AFTER_ALL:
        assert any(isinstance(task, DbtTestLocalOperator) for task in tasks)
        assert len(tasks) == 6


@pytest.mark.parametrize("test_behavior", [TestBehavior.NONE, TestBehavior.AFTER_ALL])
@pytest.mark.parametrize("selector", [None, "my_selector"])
def test_watcher_producer_uses_resource_type_flag_to_exclude_tests(test_behavior, selector):
    """The producer should use --resource-type to exclude tests, regardless of whether a selector is used."""
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

    render_config = RenderConfig(test_behavior=test_behavior)
    if selector:
        render_config = RenderConfig(test_behavior=test_behavior, selector=selector)

    build_airflow_graph(
        nodes=sample_nodes,
        dag=dag,
        execution_mode=ExecutionMode.WATCHER,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args=task_args,
        render_config=render_config,
        dbt_project_name="astro_shop",
    )
    producer_task = next(task for task in dag.tasks if isinstance(task, DbtProducerWatcherOperator))

    # Should use --resource-type flags, not --exclude
    expected_resource_types = [rt.value for rt in SUPPORTED_BUILD_RESOURCES]
    flags = producer_task.dbt_cmd_flags
    actual_resource_types = [flags[i + 1] for i in range(len(flags)) if flags[i] == "--resource-type"]
    assert actual_resource_types == expected_resource_types
    assert "resource_type:test" not in (producer_task.exclude or "")


def _build_watcher_graph_with_render_config(render_config):
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

    build_airflow_graph(
        nodes=sample_nodes,
        dag=dag,
        execution_mode=ExecutionMode.WATCHER,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args=task_args,
        render_config=render_config,
        dbt_project_name="astro_shop",
    )
    return next(task for task in dag.tasks if isinstance(task, DbtProducerWatcherOperator))


@pytest.mark.parametrize("argument", ["select", "exclude"])
@pytest.mark.parametrize(
    "selector",
    [
        "resource_type:semantic_metric_view",
        "+resource_type:semantic_metric_view",
        "tag:a,resource_type:semantic_metric_view",
    ],
)
def test_watcher_producer_rejects_semantic_metric_view_resource_type_selector(argument, selector):
    """dbt rejects ``resource_type:semantic_metric_view``, so the watcher producer can't be given it."""
    render_config = RenderConfig(**{argument: [selector]})

    with pytest.raises(CosmosValueError, match=rf"RenderConfig.{argument} uses 'resource_type:semantic_metric_view'"):
        _build_watcher_graph_with_render_config(render_config)


@pytest.mark.parametrize("selector", ["config.materialized:metric_view", "config.materialized:semantic_view"])
def test_watcher_producer_forwards_materialization_selector_for_semantic_metric_views(selector):
    producer_task = _build_watcher_graph_with_render_config(RenderConfig(select=[selector]))

    assert producer_task.select == selector


def test_watcher_producer_resource_types_are_all_known_to_dbt():
    """The producer passes SUPPORTED_BUILD_RESOURCES to dbt as ``--resource-type``. dbt rejects ``semantic_metric_view``
    (a Cosmos-only type), and it does not need it: dbt still sees metric views as ``model``, which is already built."""
    assert DbtResourceType.MODEL in SUPPORTED_BUILD_RESOURCES
    assert DbtResourceType.SEMANTIC_METRIC_VIEW not in SUPPORTED_BUILD_RESOURCES


@pytest.mark.parametrize("test_behavior", [TestBehavior.NONE, TestBehavior.AFTER_ALL])
def test_watcher_producer_preserves_existing_dbt_cmd_flags(test_behavior):
    """The producer should not mutate the original dbt_cmd_flags list and should preserve existing flags."""
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        original_flags = ["--full-refresh"]
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "dbt_cmd_flags": original_flags,
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

    build_airflow_graph(
        nodes=sample_nodes,
        dag=dag,
        execution_mode=ExecutionMode.WATCHER,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args=task_args,
        render_config=RenderConfig(test_behavior=test_behavior),
        dbt_project_name="astro_shop",
    )
    producer_task = next(task for task in dag.tasks if isinstance(task, DbtProducerWatcherOperator))

    # Original flags should not be mutated
    assert original_flags == ["--full-refresh"]
    # Producer should have the original flag plus the resource-type flags
    assert "--full-refresh" in producer_task.dbt_cmd_flags
    assert "--resource-type" in producer_task.dbt_cmd_flags


@pytest.fixture
def nodes_with_profile_overrides():
    restricted_model = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.restricted_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/restricted_model.sql"),
        config={"materialized": "table", "meta": {"cosmos": {"profile_config": {"target_name": "restricted"}}}},
    )
    default_model = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.default_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/default_model.sql"),
        config={"materialized": "table"},
        has_test=True,
        has_non_detached_test=True,
    )
    restricted_test = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.restricted_test",
        resource_type=DbtResourceType.TEST,
        depends_on=[default_model.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/schema.yml"),
        config={"meta": {"cosmos": {"profile_config": {"target_name": "restricted"}}}},
    )
    restricted_multi_parent_test = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.restricted_multi_parent_test",
        resource_type=DbtResourceType.TEST,
        depends_on=[restricted_model.unique_id, default_model.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/schema.yml"),
        config={"meta": {"cosmos": {"profile_config": {"target_name": "restricted"}}}},
    )
    return {
        node.unique_id: node
        for node in (restricted_model, default_model, restricted_test, restricted_multi_parent_test)
    }


PROFILE_OVERRIDE_WARNING = "which ignores their meta.cosmos.profile_config"


def _get_profile_override_warning(caplog):
    warnings = [message for message in caplog.messages if PROFILE_OVERRIDE_WARNING in message]
    assert warnings, f"No profile override warning in: {caplog.messages}"
    return warnings[0]


def _render_with_profile_overrides(nodes, execution_mode, test_behavior, should_detach_multiple_parents_tests=False):
    with DAG("test-profile-overrides", start_date=datetime(2022, 1, 1)) as dag:
        build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=execution_mode,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args={
                "project_dir": SAMPLE_PROJ_PATH,
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn", profile_args={"schema": "public"}
                    ),
                ),
            },
            render_config=RenderConfig(
                test_behavior=test_behavior,
                should_detach_multiple_parents_tests=should_detach_multiple_parents_tests,
            ),
            dbt_project_name="astro_shop",
        )


@pytest.mark.parametrize(
    "test_behavior,should_detach_multiple_parents_tests,is_detached_test_listed",
    [
        (TestBehavior.AFTER_EACH, True, True),
        (TestBehavior.AFTER_EACH, False, False),
        (TestBehavior.NONE, True, False),
        (TestBehavior.AFTER_ALL, True, False),
    ],
)
def test_watcher_warns_about_profile_overrides_ignored_by_the_producer(
    caplog, nodes_with_profile_overrides, test_behavior, should_detach_multiple_parents_tests, is_detached_test_listed
):
    _render_with_profile_overrides(
        nodes_with_profile_overrides, ExecutionMode.WATCHER, test_behavior, should_detach_multiple_parents_tests
    )

    warning = _get_profile_override_warning(caplog)
    assert f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.restricted_model" in warning
    assert "default_model" not in warning
    assert "restricted_test" not in warning
    assert ("restricted_multi_parent_test" in warning) is is_detached_test_listed


def test_watcher_warning_lists_at_most_ten_overridden_nodes(caplog):
    overridden_models = [
        DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.model_{index:02d}",
            resource_type=DbtResourceType.MODEL,
            depends_on=[],
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path(f"models/model_{index:02d}.sql"),
            config={"materialized": "table", "meta": {"cosmos": {"profile_config": {"target_name": "restricted"}}}},
        )
        for index in range(12)
    ]

    _warn_about_profile_overrides_ignored_by_watcher_producer(
        {model.unique_id: model for model in overridden_models}, ExecutionMode.WATCHER, RenderConfig()
    )

    warning = _get_profile_override_warning(caplog)
    assert "model_09" in warning
    assert "model_10" not in warning
    assert "model_09 and 2 more." in warning


@pytest.mark.parametrize(
    "execution_mode,source_rendering_behavior,has_freshness,is_source_listed",
    [
        (ExecutionMode.WATCHER, SourceRenderingBehavior.ALL, True, True),
        (ExecutionMode.WATCHER, SourceRenderingBehavior.ALL, False, False),
        (ExecutionMode.WATCHER, SourceRenderingBehavior.NONE, True, False),
        (ExecutionMode.WATCHER_KUBERNETES, SourceRenderingBehavior.ALL, True, False),
        (ExecutionMode.WATCHER_GCP_GKE, SourceRenderingBehavior.ALL, True, False),
    ],
)
def test_watcher_warns_about_source_overrides_only_when_the_producer_checks_freshness(
    caplog, execution_mode, source_rendering_behavior, has_freshness, is_source_listed
):
    source = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.{SAMPLE_PROJ_PATH.stem}.raw.orders",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/sources.yml"),
        config={"meta": {"cosmos": {"profile_config": {"target_name": "restricted"}}}},
        has_freshness=has_freshness,
    )

    _warn_about_profile_overrides_ignored_by_watcher_producer(
        {source.unique_id: source}, execution_mode, RenderConfig(source_rendering_behavior=source_rendering_behavior)
    )

    assert (source.unique_id in caplog.text) is is_source_listed


def test_watcher_does_not_validate_overrides_of_tests_the_producer_skips(caplog):
    malformed_test = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.malformed_test",
        resource_type=DbtResourceType.TEST,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/schema.yml"),
        config={"meta": {"cosmos": {"profile_config": ""}}},
    )

    _warn_about_profile_overrides_ignored_by_watcher_producer(
        {malformed_test.unique_id: malformed_test},
        ExecutionMode.WATCHER,
        RenderConfig(test_behavior=TestBehavior.NONE),
    )

    assert PROFILE_OVERRIDE_WARNING not in caplog.text


def test_watcher_warning_does_not_validate_meta_left_to_task_creation(caplog):
    malformed_model = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.malformed_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/malformed_model.sql"),
        config={"materialized": "table", "meta": {"cosmos": "not a dict"}},
    )

    _warn_about_profile_overrides_ignored_by_watcher_producer(
        {malformed_model.unique_id: malformed_model}, ExecutionMode.WATCHER, RenderConfig()
    )

    assert PROFILE_OVERRIDE_WARNING not in caplog.text


def test_watcher_does_not_warn_about_ephemeral_model_overrides(caplog):
    ephemeral_model = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.ephemeral_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/ephemeral_model.sql"),
        config={"materialized": "ephemeral", "meta": {"cosmos": {"profile_config": {"target_name": "restricted"}}}},
    )

    _warn_about_profile_overrides_ignored_by_watcher_producer(
        {ephemeral_model.unique_id: ephemeral_model}, ExecutionMode.WATCHER, RenderConfig()
    )

    assert PROFILE_OVERRIDE_WARNING not in caplog.text


def test_local_does_not_warn_about_profile_overrides(caplog, nodes_with_profile_overrides):
    _render_with_profile_overrides(nodes_with_profile_overrides, ExecutionMode.LOCAL, TestBehavior.AFTER_EACH)

    assert PROFILE_OVERRIDE_WARNING not in caplog.text


def test_custom_meta(hierarchical_naming_disabled):
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        build_airflow_graph(
            nodes=sample_nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            render_config=RenderConfig(
                group_nodes_by_folder=True,
                test_behavior=TestBehavior.AFTER_EACH,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            ),
            dbt_project_name="astro_shop",
        )
        # test custom meta (queue, pool)
        for task in dag.tasks:
            if task.task_id == "gen2.models.child2_v2_run":
                assert task.pool == "custom_pool"
            else:
                assert task.pool == "default_pool"

            if task.task_id == "gen2.models.child_run":
                assert task.queue == "custom_queue"
            else:
                assert task.queue == "default"


def test_add_teardown_task_raises_error_without_async_py_requirements():
    """Test that an error is raised if async_py_requirements is not provided."""
    task_args = {}

    sample_dag = DAG(dag_id="test_dag")
    sample_tasks_map = {
        "task_1": Mock(downstream_list=[]),
        "task_2": Mock(downstream_list=[]),
    }

    with pytest.raises(CosmosValueError, match="ExecutionConfig.AIRFLOW_ASYNC needs async_py_requirements to be set"):
        _add_teardown_task(sample_dag, ExecutionMode.AIRFLOW_ASYNC, task_args, sample_tasks_map, None, None)


@pytest.mark.parametrize(
    "enable_owner_inheritance,node_owner,expected_owner",
    [
        (True, "dbt-owner", "dbt-owner"),  # Default behavior - inherit owner
        (False, "dbt-owner", ""),  # Disable inheritance - empty string
        (True, "", ""),  # No owner to inherit - empty string
        (False, "", ""),  # No owner to inherit, disable inheritance - empty string
    ],
)
def test_create_task_metadata_disable_owner_inheritance(enable_owner_inheritance, node_owner, expected_owner):
    """Test that enable_owner_inheritance parameter works correctly in create_task_metadata."""
    node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.my_model",
        resource_type=DbtResourceType.MODEL,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/parent.sql"),
        tags=["has_child"],
        config={"materialized": "view", "meta": {"owner": node_owner}},
        depends_on=[],
    )

    task_metadata = create_task_metadata(
        node=node,
        execution_mode=ExecutionMode.LOCAL,
        args={"project_dir": SAMPLE_PROJ_PATH},
        dbt_dag_task_group_identifier="test_dag",
        render_config=RenderConfig(
            enable_owner_inheritance=enable_owner_inheritance,
        ),
    )

    assert task_metadata is not None
    assert task_metadata.owner == expected_owner


@pytest.mark.parametrize(
    "enable_owner_inheritance,node_owner,expected_owner",
    [
        (True, "dbt-owner", "dbt-owner"),  # Default behavior - inherit owner
        (False, "dbt-owner", ""),  # Disable inheritance - empty string
        (True, "", ""),  # No owner to inherit - empty string
        (False, "", ""),  # No owner to inherit, disable inheritance - empty string
    ],
)
def test_create_test_task_metadata_disable_owner_inheritance(enable_owner_inheritance, node_owner, expected_owner):
    """Test that enable_owner_inheritance parameter works correctly in create_test_task_metadata."""
    node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.my_folder.my_model",
        resource_type=DbtResourceType.MODEL,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/parent.sql"),
        tags=["has_child"],
        config={"materialized": "view", "meta": {"owner": node_owner}},
        depends_on=[],
    )

    test_metadata = create_test_task_metadata(
        test_task_name="test_my_model",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"project_dir": SAMPLE_PROJ_PATH},
        node=node,
        enable_owner_inheritance=enable_owner_inheritance,
    )

    assert test_metadata.owner == expected_owner


def test_create_test_task_metadata_disable_owner_inheritance_without_node():
    """Test that enable_owner_inheritance has no effect when node is None."""
    test_metadata = create_test_task_metadata(
        test_task_name="test_all",
        execution_mode=ExecutionMode.LOCAL,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"project_dir": SAMPLE_PROJ_PATH},
        node=None,
        enable_owner_inheritance=False,
    )

    assert test_metadata.owner == ""


@pytest.mark.parametrize(
    "enable_owner_inheritance,node_owner,expected_owner",
    [
        (True, "dbt-owner", "dbt-owner"),  # Default behavior - inherit owner
        (False, "dbt-owner", DEFAULT_OWNER),  # Disable inheritance - use default owner
        (True, "", DEFAULT_OWNER),  # No owner to inherit - use default owner
        (False, "", DEFAULT_OWNER),  # No owner to inherit, disable inheritance - use default owner
    ],
)
def test_generate_task_or_group_disable_owner_inheritance(enable_owner_inheritance, node_owner, expected_owner):
    """Test that enable_owner_inheritance parameter works correctly in generate_task_or_group."""
    with DAG("test-disable-owner-inheritance", start_date=datetime(2022, 1, 1)) as dag:
        node = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.my_model",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent.sql"),
            tags=["has_child"],
            config={"materialized": "view", "meta": {"owner": node_owner}},
            depends_on=[],
        )

        task_or_group = generate_task_or_group(
            dag=dag,
            task_group=None,
            node=node,
            execution_mode=ExecutionMode.LOCAL,
            task_args={
                "project_dir": SAMPLE_PROJ_PATH,
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn",
                        profile_args={"schema": "public"},
                    ),
                ),
            },
            render_config=RenderConfig(
                test_behavior=TestBehavior.NONE,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
                enable_owner_inheritance=enable_owner_inheritance,
            ),
            test_indirect_selection=TestIndirectSelection.EAGER,
            on_warning_callback=None,
            node_converters={},
        )

        assert task_or_group is not None
        assert task_or_group.owner == expected_owner


@pytest.mark.parametrize(
    "test_behavior,enable_owner_inheritance",
    [
        (TestBehavior.AFTER_EACH, True),
        (TestBehavior.AFTER_EACH, False),
        (TestBehavior.AFTER_ALL, True),
        (TestBehavior.AFTER_ALL, False),
        (TestBehavior.BUILD, True),
        (TestBehavior.BUILD, False),
    ],
)
def test_build_airflow_graph_disable_owner_inheritance(test_behavior, enable_owner_inheritance):
    """Test that enable_owner_inheritance parameter works correctly in build_airflow_graph."""
    with DAG("test-disable-owner-inheritance-graph", start_date=datetime(2022, 1, 1)) as dag:
        node_with_owner = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.model_with_owner",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent.sql"),
            tags=["has_child"],
            config={"materialized": "view", "meta": {"owner": "test-owner"}},
            depends_on=[],
            has_test=True,
            has_non_detached_test=True,
        )

        nodes = {node_with_owner.unique_id: node_with_owner}

        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

        tasks_map = build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            render_config=RenderConfig(
                test_behavior=test_behavior,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
                enable_owner_inheritance=enable_owner_inheritance,
            ),
            dbt_project_name="test_project",
        )

        # Check the main model task
        model_task = tasks_map[node_with_owner.unique_id]
        if test_behavior == TestBehavior.AFTER_EACH:
            assert isinstance(model_task, TaskGroup)

            run_task = model_task.children["model_with_owner.run"]
            expected_owner = DEFAULT_OWNER if not enable_owner_inheritance else "test-owner"
            assert run_task.owner == expected_owner

            test_task = model_task.children["model_with_owner.test"]
            assert test_task.owner == expected_owner
        else:
            expected_owner = DEFAULT_OWNER if not enable_owner_inheritance else "test-owner"
            assert model_task.owner == expected_owner

        if test_behavior == TestBehavior.AFTER_ALL:
            test_tasks = [task for task in dag.tasks if task.task_id.endswith("_test")]
            assert len(test_tasks) == 1
            test_task = test_tasks[0]
            assert test_task.owner == DEFAULT_OWNER


def test_build_airflow_graph_disable_owner_inheritance_with_detached_tests():
    """Test that enable_owner_inheritance works correctly with detached test nodes."""
    with DAG("test-disable-owner-inheritance-detached", start_date=datetime(2022, 1, 1)) as dag:
        parent_node1 = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.parent1",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent1.sql"),
            config={"materialized": "view", "meta": {"owner": "parent1-owner"}},
            depends_on=[],
        )

        parent_node2 = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.parent2",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent2.sql"),
            config={"materialized": "view", "meta": {"owner": "parent2-owner"}},
            depends_on=[],
        )

        test_node = DbtNode(
            unique_id=f"{DbtResourceType.TEST.value}.my_folder.test_both_parents",
            resource_type=DbtResourceType.TEST,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/tests/test_both_parents.sql"),
            config={"meta": {"owner": "test-owner"}},
            depends_on=[parent_node1.unique_id, parent_node2.unique_id],
        )

        nodes = {
            parent_node1.unique_id: parent_node1,
            parent_node2.unique_id: parent_node2,
            test_node.unique_id: test_node,
        }

        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

        tasks_map = build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            render_config=RenderConfig(
                test_behavior=TestBehavior.BUILD,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
                should_detach_multiple_parents_tests=True,
                enable_owner_inheritance=False,
            ),
            dbt_project_name="test_project",
        )

        for task_id, task in tasks_map.items():
            assert task.owner == DEFAULT_OWNER, f"Task {task_id} should have default owner when inheritance is disabled"


def convert_task(dag: DAG, task_group: TaskGroup, node: DbtNode, task_id: str, **kwargs):
    """
    Converts task to an empty operator.  Helper function to test node_converter logic.
    """
    return EmptyOperator(dag=dag, task_group=task_group, task_id=task_id)


@pytest.mark.integration
@pytest.mark.parametrize(
    "test_behavior,node_converters,expected_task_types",
    [
        (
            TestBehavior.AFTER_EACH,
            {DbtResourceType("test"): convert_task},
            {
                "seed_parent_seed": DbtSeedLocalOperator,
                "parent.run": DbtRunLocalOperator,
                "parent.test": EmptyOperator,
                "child_run": DbtRunLocalOperator,
                "child2_v2_run": DbtRunLocalOperator,
            },
        ),
        (
            TestBehavior.AFTER_EACH,
            {DbtResourceType("model"): convert_task},
            {
                "seed_parent_seed": DbtSeedLocalOperator,
                "parent.run": EmptyOperator,
                "parent.test": DbtTestLocalOperator,
                "child_run": EmptyOperator,
                "child2_v2_run": EmptyOperator,
            },
        ),
        (
            TestBehavior.AFTER_ALL,
            {DbtResourceType("test"): convert_task},
            {
                "seed_parent_seed": DbtSeedLocalOperator,
                "parent_run": DbtRunLocalOperator,
                "astro_shop_test": EmptyOperator,
                "child_run": DbtRunLocalOperator,
                "child2_v2_run": DbtRunLocalOperator,
            },
        ),
        (
            TestBehavior.AFTER_ALL,
            {DbtResourceType("model"): convert_task},
            {
                "seed_parent_seed": DbtSeedLocalOperator,
                "parent_run": EmptyOperator,
                "astro_shop_test": DbtTestLocalOperator,
                "child_run": EmptyOperator,
                "child2_v2_run": EmptyOperator,
            },
        ),
        (
            TestBehavior.BUILD,
            {DbtResourceType("test"): convert_task},
            {
                "seed_parent_seed_build": DbtBuildLocalOperator,
                "parent_model_build": DbtBuildLocalOperator,
                "child_model_build": DbtBuildLocalOperator,
                "child2_v2_model_build": DbtBuildLocalOperator,
            },
        ),
        (
            TestBehavior.BUILD,
            {DbtResourceType("model"): convert_task},
            {
                "seed_parent_seed_build": DbtBuildLocalOperator,
                "parent_model_build": EmptyOperator,
                "child_model_build": EmptyOperator,
                "child2_v2_model_build": EmptyOperator,
            },
        ),
        (
            TestBehavior.NONE,
            {DbtResourceType("test"): convert_task},
            {
                "seed_parent_seed": DbtSeedLocalOperator,
                "parent_run": DbtRunLocalOperator,
                "child_run": DbtRunLocalOperator,
                "child2_v2_run": DbtRunLocalOperator,
            },
        ),
        (
            TestBehavior.NONE,
            {DbtResourceType("model"): convert_task},
            {
                "seed_parent_seed": DbtSeedLocalOperator,
                "parent_run": EmptyOperator,
                "child_run": EmptyOperator,
                "child2_v2_run": EmptyOperator,
            },
        ),
    ],
)
def test_build_airflow_graph_with_node_convert(test_behavior, node_converters, expected_task_types):
    """
    Tests node converter logic for different test behaviors.
    Seed, Model, Snapshot, and Source should work fairly similarly in all situations,
    so we'll choose just one of those DBT resource types (Model)
    as well as Tests which behave very differently.
    """

    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }
        build_airflow_graph(
            nodes=sample_nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            render_config=RenderConfig(
                test_behavior=test_behavior,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
                node_converters=node_converters,
                node_conversion_by_task_group=False,
            ),
            dbt_project_name="astro_shop",
        )

    assert len(dag.task_dict) == len(expected_task_types)
    for id, task in dag.task_dict.items():
        assert isinstance(task, expected_task_types[id])


def test_skip_test_task_when_only_detached_tests_exist():
    """Test that no empty test task is created when only detached tests exist with AFTER_EACH test behavior."""
    with DAG("test-skip-test-when-only-detached-tests-exist", start_date=datetime(2025, 1, 1)) as dag:
        parent_node1 = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.parent1",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent1.sql"),
            config={"materialized": "view", "meta": {"owner": "parent1-owner"}},
            depends_on=[],
        )

        parent_node2 = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.parent2",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/parent2.sql"),
            config={"materialized": "view", "meta": {"owner": "parent2-owner"}},
            depends_on=[],
        )

        parent1_test_node = DbtNode(
            unique_id=f"{DbtResourceType.MODEL.value}.my_folder.test_parent1",
            resource_type=DbtResourceType.MODEL,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/models/test_parent1.sql"),
            config={"materialized": "view", "meta": {"owner": "parent1-owner"}},
            depends_on=[parent_node1.unique_id],
        )

        detached_test_node = DbtNode(
            unique_id=f"{DbtResourceType.TEST.value}.my_folder.test_both_parents",
            resource_type=DbtResourceType.TEST,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("gen2/tests/test_both_parents.sql"),
            config={"meta": {"owner": "test-owner"}},
            depends_on=[parent_node1.unique_id, parent_node2.unique_id],
        )

        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

        nodes = {
            parent_node1.unique_id: parent_node1,
            parent_node2.unique_id: parent_node2,
            parent1_test_node.unique_id: parent1_test_node,
            detached_test_node.unique_id: detached_test_node,
        }

        tasks_map = build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=task_args,
            render_config=RenderConfig(
                test_behavior=TestBehavior.AFTER_EACH,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
                should_detach_multiple_parents_tests=True,
            ),
            dbt_project_name="test_project",
        )

        expected_task_ids = [
            "model.my_folder.parent1",
            "model.my_folder.parent2",
            "model.my_folder.test_parent1",
            "test.my_folder.test_both_parents",
        ]

        assert list(tasks_map.keys()) == expected_task_ids


@pytest.mark.parametrize("test_behavior", [TestBehavior.NONE, TestBehavior.AFTER_EACH, TestBehavior.AFTER_ALL])
def test_test_behavior_for_watcher_kubernetes_mode(test_behavior: TestBehavior) -> None:
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "image": "dbt-image:latest",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

    build_airflow_graph(
        nodes=sample_nodes,
        dag=dag,
        execution_mode=ExecutionMode.WATCHER_KUBERNETES,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args=task_args,
        render_config=RenderConfig(
            test_behavior=test_behavior,
        ),
        dbt_project_name="astro_shop",
    )
    tasks = dag.tasks
    if test_behavior == TestBehavior.NONE:
        assert len(tasks) == 5
    if test_behavior == TestBehavior.AFTER_EACH:
        from cosmos.operators.watcher_kubernetes import DbtTestWatcherKubernetesOperator

        assert any(isinstance(task, DbtTestWatcherKubernetesOperator) for task in tasks)
        assert len(tasks) == 6
    if test_behavior == TestBehavior.AFTER_ALL:
        from cosmos.operators.kubernetes import DbtTestKubernetesOperator

        assert any(isinstance(task, DbtTestKubernetesOperator) for task in tasks)
        assert len(tasks) == 6


def test_create_test_task_metadata_watcher_kubernetes_after_all():
    """
    Test that create_test_task_metadata creates a DbtTestKubernetesOperator
    when test_behavior is AFTER_ALL and execution_mode is WATCHER_KUBERNETES.
    """
    render_config = RenderConfig(
        test_behavior=TestBehavior.AFTER_ALL,
    )

    metadata = create_test_task_metadata(
        test_task_name="my_project_test",
        execution_mode=ExecutionMode.WATCHER_KUBERNETES,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args={"project_dir": SAMPLE_PROJ_PATH},
        render_config=render_config,
    )

    assert metadata.id == "my_project_test"
    assert metadata.operator_class == "cosmos.operators.kubernetes.DbtTestKubernetesOperator"


class TestConvertListToStr:
    """Tests for the _convert_list_to_str helper function."""

    def test_empty_list_returns_none(self):
        assert _convert_list_to_str([]) is None

    def test_single_item_list(self):
        assert _convert_list_to_str(["tag:nightly"]) == "tag:nightly"

    def test_multiple_items_list(self):
        assert _convert_list_to_str(["tag:nightly", "model_a"]) == "tag:nightly model_a"

    def test_none_returns_none(self):
        assert _convert_list_to_str(None) is None

    def test_string_passthrough(self):
        assert _convert_list_to_str("tag:nightly") == "tag:nightly"

    def test_empty_string_passthrough(self):
        assert _convert_list_to_str("") == ""


class TestExcludeDetachedTestsIfNeeded:
    """Tests for exclude_detached_tests_if_needed with string-based exclude."""

    def test_exclude_not_set_with_detached_tests(self):
        """When exclude is not in task_args, detached tests should produce a string."""
        node = DbtNode(
            unique_id="model.my_folder.my_model",
            resource_type=DbtResourceType.MODEL,
            depends_on=[],
            path_base=Path("."),
            original_file_path=Path("."),
        )
        detached_test = DbtNode(
            unique_id="test.my_folder.test_detached",
            resource_type=DbtResourceType.TEST,
            depends_on=["model.my_folder.my_model", "model.my_folder.other_model"],
            path_base=Path("."),
            original_file_path=Path("."),
        )
        task_args: dict = {}
        detached_from_parent = {"model.my_folder.my_model": [detached_test]}

        exclude_detached_tests_if_needed(node, task_args, detached_from_parent)

        assert isinstance(task_args["exclude"], str)
        assert task_args["exclude"] == "test_detached"

    def test_exclude_is_string_with_detached_tests(self):
        """When exclude is already a string, detached tests should be appended as space-separated."""
        node = DbtNode(
            unique_id="model.my_folder.my_model",
            resource_type=DbtResourceType.MODEL,
            depends_on=[],
            path_base=Path("."),
            original_file_path=Path("."),
        )
        detached_test = DbtNode(
            unique_id="test.my_folder.test_detached",
            resource_type=DbtResourceType.TEST,
            depends_on=["model.my_folder.my_model", "model.my_folder.other_model"],
            path_base=Path("."),
            original_file_path=Path("."),
        )
        task_args: dict = {"exclude": "existing_exclude"}
        detached_from_parent = {"model.my_folder.my_model": [detached_test]}

        exclude_detached_tests_if_needed(node, task_args, detached_from_parent)

        assert isinstance(task_args["exclude"], str)
        assert task_args["exclude"] == "existing_exclude test_detached"

    def test_exclude_is_list_with_detached_tests(self):
        """Backward compatibility: when exclude is a list, result should still be a string."""
        node = DbtNode(
            unique_id="model.my_folder.my_model",
            resource_type=DbtResourceType.MODEL,
            depends_on=[],
            path_base=Path("."),
            original_file_path=Path("."),
        )
        detached_test = DbtNode(
            unique_id="test.my_folder.test_detached",
            resource_type=DbtResourceType.TEST,
            depends_on=["model.my_folder.my_model", "model.my_folder.other_model"],
            path_base=Path("."),
            original_file_path=Path("."),
        )
        task_args: dict = {"exclude": ["existing_exclude"]}
        detached_from_parent = {"model.my_folder.my_model": [detached_test]}

        exclude_detached_tests_if_needed(node, task_args, detached_from_parent)

        assert isinstance(task_args["exclude"], str)
        assert task_args["exclude"] == "existing_exclude test_detached"

    def test_no_detached_tests(self):
        """When there are no detached tests, exclude should not be set."""
        node = DbtNode(
            unique_id="model.my_folder.my_model",
            resource_type=DbtResourceType.MODEL,
            depends_on=[],
            path_base=Path("."),
            original_file_path=Path("."),
        )
        task_args: dict = {}
        exclude_detached_tests_if_needed(node, task_args, {})

        assert "exclude" not in task_args


class TestSelectExcludeAsStringsInOperators:
    """Tests verifying that select/exclude/selector are passed as strings (not lists) to operators."""

    @pytest.mark.integration
    def test_after_all_passes_select_as_string(self):
        """When test_behavior is AFTER_ALL, select from RenderConfig should be a string in the operator."""
        with DAG("test-select-str", start_date=datetime(2022, 1, 1)) as dag:
            task_args = {
                "project_dir": SAMPLE_PROJ_PATH,
                "conn_id": "fake_conn",
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn",
                        profile_args={"schema": "public"},
                    ),
                ),
            }
            render_config = RenderConfig(
                select=["tag:some", "model_a"],
                test_behavior=TestBehavior.AFTER_ALL,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            )
            build_airflow_graph(
                nodes=sample_nodes,
                dag=dag,
                execution_mode=ExecutionMode.LOCAL,
                test_indirect_selection=TestIndirectSelection.EAGER,
                task_args=task_args,
                dbt_project_name="astro_shop",
                render_config=render_config,
            )

        # The test task (AFTER_ALL) should have select as a string, not a list
        test_task = dag.task_dict["astro_shop_test"]
        assert isinstance(test_task.select, str)
        assert test_task.select == "tag:some model_a"

    @pytest.mark.integration
    def test_after_all_passes_exclude_as_string(self):
        """When test_behavior is AFTER_ALL, exclude from RenderConfig should be a string in the operator."""
        with DAG("test-exclude-str", start_date=datetime(2022, 1, 1)) as dag:
            task_args = {
                "project_dir": SAMPLE_PROJ_PATH,
                "conn_id": "fake_conn",
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn",
                        profile_args={"schema": "public"},
                    ),
                ),
            }
            render_config = RenderConfig(
                exclude=["tag:nightly", "model_b"],
                test_behavior=TestBehavior.AFTER_ALL,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            )
            build_airflow_graph(
                nodes=sample_nodes,
                dag=dag,
                execution_mode=ExecutionMode.LOCAL,
                test_indirect_selection=TestIndirectSelection.EAGER,
                task_args=task_args,
                dbt_project_name="astro_shop",
                render_config=render_config,
            )

        test_task = dag.task_dict["astro_shop_test"]
        assert isinstance(test_task.exclude, str)
        assert test_task.exclude == "tag:nightly model_b"

    @pytest.mark.integration
    def test_after_all_empty_select_is_none(self):
        """When test_behavior is AFTER_ALL and select is empty, it should be None in the operator."""
        with DAG("test-empty-select", start_date=datetime(2022, 1, 1)) as dag:
            task_args = {
                "project_dir": SAMPLE_PROJ_PATH,
                "conn_id": "fake_conn",
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn",
                        profile_args={"schema": "public"},
                    ),
                ),
            }
            render_config = RenderConfig(
                test_behavior=TestBehavior.AFTER_ALL,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            )
            build_airflow_graph(
                nodes=sample_nodes,
                dag=dag,
                execution_mode=ExecutionMode.LOCAL,
                test_indirect_selection=TestIndirectSelection.EAGER,
                task_args=task_args,
                dbt_project_name="astro_shop",
                render_config=render_config,
            )

        test_task = dag.task_dict["astro_shop_test"]
        assert test_task.select is None
        assert test_task.exclude is None

    def test_create_test_task_metadata_after_all_converts_select(self):
        """create_test_task_metadata should convert list select/exclude to strings for AFTER_ALL."""
        render_config = RenderConfig(
            select=["tag:some", "model_a"],
            exclude=["tag:nightly"],
            test_behavior=TestBehavior.AFTER_ALL,
        )
        metadata = create_test_task_metadata(
            test_task_name="test_all",
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args={"project_dir": SAMPLE_PROJ_PATH},
            render_config=render_config,
        )
        assert metadata.arguments["select"] == "tag:some model_a"
        assert metadata.arguments["exclude"] == "tag:nightly"
        assert metadata.arguments["selector"] is None

    def test_create_test_task_metadata_after_all_empty_lists(self):
        """create_test_task_metadata should convert empty lists to None."""
        render_config = RenderConfig(
            test_behavior=TestBehavior.AFTER_ALL,
        )
        metadata = create_test_task_metadata(
            test_task_name="test_all",
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args={"project_dir": SAMPLE_PROJ_PATH},
            render_config=render_config,
        )
        assert metadata.arguments["select"] is None
        assert metadata.arguments["exclude"] is None
        assert metadata.arguments["selector"] is None


@pytest.mark.parametrize(
    "source_rendering_behavior, expected_flag",
    [
        (SourceRenderingBehavior.ALL, True),
        (SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS, True),
        (SourceRenderingBehavior.NONE, False),
    ],
)
def test_add_watcher_producer_task_sets_check_source_freshness_flag(source_rendering_behavior, expected_flag):
    """_add_watcher_producer_task passes _check_source_freshness based on source_rendering_behavior."""
    render_config = RenderConfig(source_rendering_behavior=source_rendering_behavior)
    task_args = {"project_dir": "/tmp/sample_project", "profile_config": None}

    with patch("cosmos.airflow.graph.create_airflow_task") as mock_create_task:
        mock_create_task.return_value = MagicMock()

        _add_watcher_producer_task(
            dag=MagicMock(),
            task_group=None,
            tasks_map={},
            render_config=render_config,
            task_args=task_args,
        )

        task_metadata = mock_create_task.call_args[0][0]
        if expected_flag:
            assert task_metadata.arguments["_check_source_freshness"] is True
        else:
            assert "_check_source_freshness" not in task_metadata.arguments


@pytest.mark.parametrize("emit_datasets", [True, False])
def test_add_watcher_producer_task_preserves_consumer_emit_datasets_flag(emit_datasets):
    """The producer does not emit datasets, but it needs to know whether consumers will."""
    task_args = {"project_dir": "/tmp/sample_project", "profile_config": None, "emit_datasets": emit_datasets}

    with patch("cosmos.airflow.graph.create_airflow_task") as mock_create_task:
        mock_create_task.return_value = MagicMock()

        _add_watcher_producer_task(
            dag=MagicMock(),
            task_group=None,
            tasks_map={},
            render_config=RenderConfig(),
            task_args=task_args,
        )

    task_metadata = mock_create_task.call_args[0][0]
    assert task_metadata.arguments["emit_datasets"] is False
    assert task_metadata.arguments["_should_generate_model_uris"] is emit_datasets


def test_add_watcher_producer_task_passes_freshness_callback_via_setup_operator_args():
    """freshness_callback supplied via setup_operator_args (merged into task_args before the call) is forwarded to the producer."""
    my_callback = MagicMock()
    render_config = RenderConfig(source_rendering_behavior=SourceRenderingBehavior.ALL)
    # setup_operator_args is merged into task_args by the caller (generate_task_or_task_group)
    task_args = {"project_dir": "/tmp/sample_project", "profile_config": None, "freshness_callback": my_callback}

    with patch("cosmos.airflow.graph.create_airflow_task") as mock_create_task:
        mock_create_task.return_value = MagicMock()
        _add_watcher_producer_task(
            dag=MagicMock(), task_group=None, tasks_map={}, render_config=render_config, task_args=task_args
        )

    task_metadata = mock_create_task.call_args[0][0]
    assert task_metadata.arguments["freshness_callback"] is my_callback


@pytest.mark.parametrize("depends_on_past", [False, True])
@pytest.mark.parametrize("test_behavior", [TestBehavior.NONE, TestBehavior.AFTER_EACH, TestBehavior.AFTER_ALL])
def test_watcher_dependency_wiring(test_behavior, depends_on_past):
    with DAG("test-id", start_date=datetime(2022, 1, 1), default_args={"depends_on_past": depends_on_past}) as dag:
        task_args = {
            "project_dir": SAMPLE_PROJ_PATH,
            "conn_id": "fake_conn",
            "profile_config": ProfileConfig(
                profile_name="default",
                target_name="default",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="fake_conn",
                    profile_args={"schema": "public"},
                ),
            ),
        }

    child_2b = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.child2.v2_b",
        resource_type=DbtResourceType.MODEL,
        depends_on=[parent_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen3/models/child2_v2.sql"),
        tags=["nightly"],
        config={"materialized": "table", "meta": {"cosmos": {"operator_kwargs": {"pool": "custom_pool"}}}},
        has_test=True,
        has_non_detached_test=True,
    )
    child_2b_test = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.child2.test_v2_b",
        resource_type=DbtResourceType.TEST,
        depends_on=[child_2b.unique_id],
        path_base=Path("."),
        original_file_path=Path("."),
    )

    build_airflow_graph(
        nodes={child_2b.unique_id: child_2b, child_2b_test.unique_id: child_2b_test, **sample_nodes},
        dag=dag,
        execution_mode=ExecutionMode.WATCHER,
        test_indirect_selection=TestIndirectSelection.EAGER,
        task_args=task_args,
        render_config=RenderConfig(
            test_behavior=test_behavior,
        ),
        dbt_project_name="astro_shop",
        task_group=TaskGroup("tg", dag=dag),
    )
    if not depends_on_past:
        assert dag.task_dict["tg.dbt_producer_watcher_done"].upstream_task_ids == {"tg.dbt_producer_watcher"}
        assert all(task.wait_for_downstream is False for task in dag.tasks)
        return

    assert all(task.wait_for_downstream is True for task in dag.tasks if task.task_id != "tg.dbt_producer_watcher_done")
    if test_behavior == TestBehavior.NONE:
        assert dag.task_dict["tg.dbt_producer_watcher_done"].upstream_task_ids == {
            "tg.child_run",
            "tg.dbt_producer_watcher",
            "tg.child2_v2_run",
            "tg.child2_v2_b_run",
        }
    if test_behavior == TestBehavior.AFTER_EACH:
        assert dag.task_dict["tg.dbt_producer_watcher_done"].upstream_task_ids == {
            "tg.child_run",
            "tg.dbt_producer_watcher",
            "tg.child2_v2_run",
            "tg.child2_v2_b.test",
        }
    if test_behavior == TestBehavior.AFTER_ALL:
        assert dag.task_dict["tg.dbt_producer_watcher_done"].upstream_task_ids == {
            "tg.dbt_producer_watcher",
            "tg.astro_shop_test",
        }


def _seed_node():
    return DbtNode(
        unique_id=f"{DbtResourceType.SEED.value}.my_folder.my_seed",
        resource_type=DbtResourceType.SEED,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=[],
        config={},
    )


@pytest.mark.parametrize("test_behavior", [TestBehavior.AFTER_EACH, TestBehavior.BUILD])
def test_create_task_metadata_seed_rendering_none(test_behavior):
    """SeedRenderingBehavior.NONE drops the seed regardless of test behavior (incl. BUILD)."""
    metadata = create_task_metadata(
        _seed_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(seed_rendering_behavior=SeedRenderingBehavior.NONE, test_behavior=test_behavior),
    )
    assert metadata is None


@pytest.mark.parametrize("test_behavior", [TestBehavior.AFTER_EACH, TestBehavior.BUILD])
def test_create_task_metadata_seed_rendering_render_only(test_behavior):
    """RENDER_ONLY renders the seed as an EmptyOperator placeholder, never a dbt seed/build task."""
    metadata = create_task_metadata(
        _seed_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(
            seed_rendering_behavior=SeedRenderingBehavior.RENDER_ONLY, test_behavior=test_behavior
        ),
    )
    assert metadata.id == "my_seed_seed"
    assert metadata.operator_class == EMPTY_OPERATOR_CLASS_PATH


def test_create_task_metadata_seed_rendering_when_seed_changes_sets_flag():
    """WHEN_SEED_CHANGES renders the normal seed operator and flags change detection in extra_context."""
    metadata = create_task_metadata(
        _seed_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(seed_rendering_behavior=SeedRenderingBehavior.WHEN_SEED_CHANGES),
    )
    assert metadata.operator_class == "cosmos.operators.local.DbtSeedLocalOperator"
    assert metadata.extra_context["should_run_if_seed_changed"] is True


def test_create_task_metadata_seed_rendering_always_no_flag():
    """ALWAYS (default) renders the normal seed operator without the change-detection flag."""
    metadata = create_task_metadata(
        _seed_node(),
        execution_mode=ExecutionMode.LOCAL,
        args={},
        dbt_dag_task_group_identifier="",
        render_config=RenderConfig(seed_rendering_behavior=SeedRenderingBehavior.ALWAYS),
    )
    assert metadata.operator_class == "cosmos.operators.local.DbtSeedLocalOperator"
    assert "should_run_if_seed_changed" not in metadata.extra_context


def _model_with_node_retries(retries):
    return DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.proj.my_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("models/my_model.sql"),
        tags=[],
        config={"materialized": "table", "meta": {"cosmos": {"operator_kwargs": {"retries": retries}}}},
        has_test=True,
    )


def test_retries_after_all_separates_model_and_test():
    """Per-node ``retries`` reaches the model task, while the AFTER_ALL test task (node=None) keeps the DAG default.

    This is the supported way to retry model runs but not tests (issue #2130).
    """
    node = _model_with_node_retries(2)
    model_meta = create_task_metadata(
        node, execution_mode=ExecutionMode.LOCAL, args={"retries": 0}, dbt_dag_task_group_identifier="dag"
    )
    test_meta = create_test_task_metadata(
        "proj_test",
        ExecutionMode.LOCAL,
        TestIndirectSelection.EAGER,
        task_args={"retries": 0},
        render_config=RenderConfig(test_behavior=TestBehavior.AFTER_ALL, select=[], exclude=[]),
    )
    assert model_meta.arguments["retries"] == 2
    assert test_meta.arguments["retries"] == 0


def test_retries_after_each_test_inherits_model_operator_kwargs():
    """AFTER_EACH builds the test task from the model node, so per-node ``retries`` also applies to the test,
    unless the test itself declares an override (see ``test_test_node_operator_kwargs_override_the_ones_inherited_from_the_model``).
    """
    node = _model_with_node_retries(2)
    test_meta = create_test_task_metadata(
        "test",
        ExecutionMode.LOCAL,
        TestIndirectSelection.EAGER,
        task_args={"retries": 0},
        node=node,
    )
    assert test_meta.arguments["retries"] == 2


def _model_and_test_nodes(model_kwargs, test_kwargs, second_test_kwargs=None):
    model = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.my_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/my_model.sql"),
        config={"materialized": "table", "meta": {"cosmos": {"operator_kwargs": model_kwargs}}},
        has_test=True,
        has_non_detached_test=True,
    )
    nodes = {model.unique_id: model}
    for index, kwargs in enumerate([test_kwargs, second_test_kwargs]):
        if kwargs is None:
            continue
        test = DbtNode(
            unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.my_test_{index}",
            resource_type=DbtResourceType.TEST,
            depends_on=[model.unique_id],
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path("models/schema.yml"),
            config={"meta": {"cosmos": {"operator_kwargs": kwargs}}},
        )
        nodes[test.unique_id] = test
    return nodes


def _render_after_each(dag_id, nodes, retries=3):
    with DAG(dag_id, start_date=datetime(2022, 1, 1)) as dag:
        build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args={
                "project_dir": SAMPLE_PROJ_PATH,
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn", profile_args={"schema": "public"}
                    ),
                ),
                "retries": retries,
            },
            render_config=RenderConfig(test_behavior=TestBehavior.AFTER_EACH),
            dbt_project_name="astro_shop",
        )
    return dag


def test_test_node_operator_kwargs_override_the_ones_inherited_from_the_model():
    """A test declaring `retries` overrides the value it would inherit from the model it tests (#2130)."""
    nodes = _model_and_test_nodes(model_kwargs={"retries": 2}, test_kwargs={"retries": 0})
    dag = _render_after_each("test-test-node-kwargs", nodes)
    assert dag.task_dict["my_model.run"].retries == 2
    assert dag.task_dict["my_model.test"].retries == 0


def test_test_node_operator_kwargs_are_merged_with_the_ones_inherited_from_the_model():
    """Arguments the test does not declare are still inherited from the model it tests."""
    nodes = _model_and_test_nodes(model_kwargs={"retries": 2, "pool": "model_pool"}, test_kwargs={"retries": 0})
    dag = _render_after_each("test-test-node-kwargs-merge", nodes)
    assert dag.task_dict["my_model.test"].retries == 0
    assert dag.task_dict["my_model.test"].pool == "model_pool"


def test_conflicting_test_node_operator_kwargs_log_warning(caplog):
    """Tests of a node run in a single task, so conflicting values are resolved as last-one-wins, with a warning."""
    nodes = _model_and_test_nodes(model_kwargs={}, test_kwargs={"retries": 1}, second_test_kwargs={"retries": 0})
    dag = _render_after_each("test-conflicting-test-node-kwargs", nodes)
    assert dag.task_dict["my_model.test"].retries == 0
    assert "declare conflicting values for the operator_kwarg <retries>" in caplog.text


def test_detached_test_node_operator_kwargs_are_not_applied_to_the_parent_test_task():
    """Detached tests run in their own task, so their kwargs do not leak into their parents' test tasks."""
    parent = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.my_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/my_model.sql"),
        config={"materialized": "table"},
        has_test=True,
    )
    detached_test = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.my_detached_test",
        resource_type=DbtResourceType.TEST,
        depends_on=[parent.unique_id, "model.other"],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/schema.yml"),
        config={"meta": {"cosmos": {"operator_kwargs": {"retries": 0}}}},
    )
    nodes = {parent.unique_id: parent, detached_test.unique_id: detached_test}
    assert calculate_test_operator_kwargs(nodes, detached_nodes={detached_test.unique_id: detached_test}) == {}


def test_test_node_operator_kwargs_do_not_apply_to_after_all_test_task():
    """The TestBehavior.AFTER_ALL task is not associated with any node, so it keeps the DAG-level arguments."""
    nodes = _model_and_test_nodes(model_kwargs={"retries": 2}, test_kwargs={"retries": 0})
    with DAG("test-test-node-kwargs-after-all", start_date=datetime(2022, 1, 1)) as dag:
        build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args={
                "project_dir": SAMPLE_PROJ_PATH,
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="fake_conn", profile_args={"schema": "public"}
                    ),
                ),
                "retries": 3,
            },
            render_config=RenderConfig(test_behavior=TestBehavior.AFTER_ALL),
            dbt_project_name="astro_shop",
        )
    assert dag.task_dict["my_model_run"].retries == 2
    assert dag.task_dict["astro_shop_test"].retries == 3


def test_templated_node_conn_id_takes_precedence_over_templated_group_conn_id():
    overridden_model = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.overridden_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/overridden_model.sql"),
        config={
            "materialized": "table",
            "meta": {"cosmos": {"profile_config": {"profile_mapping": {"conn_id": "{{ params.node_conn }}"}}}},
        },
    )
    default_model = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.default_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/default_model.sql"),
        config={"materialized": "table"},
    )
    with DAG("test-templated-node-conn-id", start_date=datetime(2022, 1, 1)) as dag:
        build_airflow_graph(
            nodes={node.unique_id: node for node in (overridden_model, default_model)},
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args={
                "project_dir": SAMPLE_PROJ_PATH,
                "profile_config": ProfileConfig(
                    profile_name="default",
                    target_name="default",
                    profile_mapping=PostgresUserPasswordProfileMapping(
                        conn_id="{{ params.group_conn }}", profile_args={"schema": "public"}
                    ),
                ),
            },
            render_config=RenderConfig(test_behavior=TestBehavior.NONE),
            dbt_project_name="astro_shop",
        )
    context = {"params": {"group_conn": "rendered_group_conn", "node_conn": "rendered_node_conn"}}
    overridden_task = dag.task_dict["overridden_model_run"]
    default_task = dag.task_dict["default_model_run"]

    overridden_task.render_template_fields(context)
    default_task.render_template_fields(context)

    assert overridden_task.profile_config.profile_mapping.conn_id == "rendered_node_conn"
    assert default_task.profile_config.profile_mapping.conn_id == "rendered_group_conn"


def _cross_folder_model(name: str, folder: str, depends_on: list[str]) -> DbtNode:
    return DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.{name}",
        resource_type=DbtResourceType.MODEL,
        depends_on=depends_on,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path(f"models/{folder}/{name}.sql"),
        tags=[],
        config={"materialized": "view"},
    )


@pytest.fixture
def airflow_orders_task_groups_as_units(monkeypatch):
    monkeypatch.setattr("cosmos.airflow.graph.AIRFLOW_VERSION", Version("3.3.1"))


def _folder_cycle_task_args() -> dict:
    return {
        "project_dir": SAMPLE_PROJ_PATH,
        "conn_id": "fake_conn",
        "profile_config": ProfileConfig(
            profile_name="default",
            target_name="default",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="fake_conn", profile_args={"schema": "public"}),
        ),
    }


def _build_cross_folder_dag(
    nodes: dict[str, DbtNode], outer_group_id: str | None = None, **render_config_kwargs
) -> DAG:
    with DAG("test-folder-cycle", start_date=datetime(2022, 1, 1)) as dag:
        build_airflow_graph(
            nodes=nodes,
            dag=dag,
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            task_args=_folder_cycle_task_args(),
            dbt_project_name="astro_shop",
            task_group=TaskGroup(outer_group_id) if outer_group_id else None,
            render_config=RenderConfig(
                **{
                    "group_nodes_by_folder": True,
                    "source_rendering_behavior": SOURCE_RENDERING_BEHAVIOR,
                    **render_config_kwargs,
                }
            ),
        )
    return dag


def test_build_airflow_graph_warns_when_folder_task_groups_form_a_cycle(
    hierarchical_naming_disabled, airflow_orders_task_groups_as_units, caplog
):
    model_2 = _cross_folder_model("model_2", "folder_a", [])
    model_3 = _cross_folder_model("model_3", "folder_b", [])
    model_1 = _cross_folder_model("model_1", "folder_a", [model_3.unique_id])
    model_4 = _cross_folder_model("model_4", "folder_b", [model_2.unique_id])
    nodes = {node.unique_id: node for node in (model_1, model_2, model_3, model_4)}

    with caplog.at_level(logging.WARNING, logger="cosmos.airflow.graph"):
        _build_cross_folder_dag(nodes)

    warnings = [
        record.getMessage() for record in caplog.records if "depend on each other in a cycle" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert "models.folder_a, models.folder_b" in warnings[0]
    assert f"{model_2.unique_id} -> {model_4.unique_id}" in warnings[0]
    assert f"{model_3.unique_id} -> {model_1.unique_id}" in warnings[0]


def test_build_airflow_graph_does_not_warn_when_folder_task_groups_are_acyclic(
    hierarchical_naming_disabled, airflow_orders_task_groups_as_units, caplog
):
    model_2 = _cross_folder_model("model_2", "folder_a", [])
    model_3 = _cross_folder_model("model_3", "folder_b", [model_2.unique_id])
    model_4 = _cross_folder_model("model_4", "folder_b", [model_2.unique_id])
    nodes = {node.unique_id: node for node in (model_2, model_3, model_4)}

    with caplog.at_level(logging.WARNING, logger="cosmos.airflow.graph"):
        _build_cross_folder_dag(nodes)

    assert not [record for record in caplog.records if "depend on each other in a cycle" in record.getMessage()]


def test_build_airflow_graph_warns_when_a_folder_cycle_passes_through_ancestor_folder_tasks(
    hierarchical_naming_disabled, airflow_orders_task_groups_as_units, caplog
):
    model_a = _cross_folder_model("a", "g", [])
    model_x = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.x",
        resource_type=DbtResourceType.MODEL,
        depends_on=[model_a.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/x.sql"),
        tags=[],
        config={"materialized": "view"},
    )
    model_y = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.y",
        resource_type=DbtResourceType.MODEL,
        depends_on=[model_x.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/y.sql"),
        tags=[],
        config={"materialized": "view"},
    )
    model_b = _cross_folder_model("b", "g", [model_y.unique_id])
    nodes = {node.unique_id: node for node in (model_a, model_x, model_y, model_b)}

    with caplog.at_level(logging.WARNING, logger="cosmos.airflow.graph"):
        _build_cross_folder_dag(nodes)

    warnings = [
        record.getMessage() for record in caplog.records if "depend on each other in a cycle" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert "models.g, models.x_run, models.y_run" in warnings[0]
    assert f"{model_x.unique_id} -> {model_y.unique_id}" in warnings[0]


def test_build_airflow_graph_skips_folder_cycle_check_before_airflow_3_3_1(hierarchical_naming_disabled, monkeypatch):
    monkeypatch.setattr("cosmos.airflow.graph.AIRFLOW_VERSION", Version("3.3.0"))
    model_2 = _cross_folder_model("model_2", "folder_a", [])
    model_3 = _cross_folder_model("model_3", "folder_b", [])
    model_1 = _cross_folder_model("model_1", "folder_a", [model_3.unique_id])
    model_4 = _cross_folder_model("model_4", "folder_b", [model_2.unique_id])
    nodes = {node.unique_id: node for node in (model_1, model_2, model_3, model_4)}

    with patch("cosmos.airflow.graph.warn_or_raise_on_folder_task_group_cycles") as folder_cycle_check:
        _build_cross_folder_dag(nodes)

    folder_cycle_check.assert_not_called()


def _node_at(
    path: str, resource_type: DbtResourceType, depends_on: list[DbtNode], package: str = SAMPLE_PROJ_PATH.stem, **kwargs
) -> DbtNode:
    return DbtNode(
        unique_id=f"{resource_type.value}.{package}.{Path(path).stem}",
        resource_type=resource_type,
        depends_on=[node.unique_id for node in depends_on],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path(path),
        tags=[],
        config=kwargs.pop("config", {}),
        **kwargs,
    )


def _model_at(path: str, depends_on: list[DbtNode], package: str = SAMPLE_PROJ_PATH.stem) -> DbtNode:
    return _node_at(path, DbtResourceType.MODEL, depends_on, package, config={"materialized": "view"})


def _nodes_of(*nodes: DbtNode) -> dict[str, DbtNode]:
    return {node.unique_id: node for node in nodes}


def _folder_cycle_nodes() -> dict[str, DbtNode]:
    # model_2 -> model_4 and model_3 -> model_1 make folder_a and folder_b cyclic, model_6 sits in their shared parent
    model_2 = _model_at("models/folder_a/model_2.sql", [])
    model_3 = _model_at("models/folder_b/model_3.sql", [])
    model_1 = _model_at("models/folder_a/model_1.sql", [model_3])
    model_4 = _model_at("models/folder_b/model_4.sql", [model_2])
    model_5 = _model_at("models/folder_c/model_5.sql", [model_1])
    model_6 = _model_at("models/model_6.sql", [model_4])
    test_1 = _node_at("models/folder_a/schema.yml", DbtResourceType.TEST, [model_1])
    return _nodes_of(model_1, model_2, model_3, model_4, model_5, model_6, test_1)


def _with_tests(nodes: dict[str, DbtNode]) -> dict[str, DbtNode]:
    for node in nodes.values():
        node.has_non_detached_test = node.resource_type == DbtResourceType.MODEL
    return nodes


def _legacy_leaf_name_cycle_nodes() -> dict[str, DbtNode]:
    # models/a/s and models/b/s collapse into one group under the legacy naming, so a and b form a cycle
    x = _model_at("models/a/s/x.sql", [])
    y = _model_at("models/b/s/y.sql", [])
    w = _model_at("models/b/w.sql", [y])
    return _nodes_of(x, y, w, _model_at("models/a/v.sql", [w]))


def _legacy_path_through_merged_folder_nodes() -> dict[str, DbtNode]:
    # Under the legacy naming, models/a/d resolves to the folder d, so k stays put while a merges with b
    d = _model_at("models/d/d.sql", [])
    x = _model_at("models/a/x.sql", [])
    y = _model_at("models/b/y.sql", [x])
    return _nodes_of(d, x, y, _model_at("models/a/v.sql", [y]), _model_at("models/a/d/k.sql", []))


def _nested_cycle_nodes() -> dict[str, DbtNode]:
    x = _model_at("models/a/x/x.sql", [])
    z = _model_at("models/b/z.sql", [x])
    y = _model_at("models/a/y/y.sql", [z])
    return _nodes_of(x, z, y, _model_at("models/a/x/w.sql", [y]))


def _cycles_at_two_levels_nodes() -> dict[str, DbtNode]:
    # a and b form a cycle under models, and x and y form one under models/a, found in that order
    p = _model_at("models/b/p.sql", [])
    q = _model_at("models/a/x/q.sql", [p])
    s = _model_at("models/a/y/s.sql", [q])
    return _nodes_of(p, q, _model_at("models/b/r.sql", [q]), s, _model_at("models/a/x/t.sql", [s]))


def _root_cycle_nodes() -> dict[str, DbtNode]:
    # r sits outside any folder and is not part of the cycle, so it keeps its place
    m = _model_at("models/m.sql", [])
    s = _model_at("snapshots/s.sql", [m])
    return _nodes_of(m, _model_at("models/n.sql", [s]), s, _model_at("r.sql", []))


def _same_name_cycle_nodes() -> dict[str, DbtNode]:
    # A model and a snapshot share the name dup, but their task ids differ, so they can share a merged TaskGroup
    model = _model_at("models/a/dup.sql", [])
    snapshot = _node_at("models/b/dup.sql", DbtResourceType.SNAPSHOT, [])
    return _nodes_of(model, snapshot, _model_at("models/b/y.sql", [model]), _model_at("models/a/z.sql", [snapshot]))


def _detached_test_cycle_nodes() -> dict[str, DbtNode]:
    # The detached test lands in the folder of the last node (F), so a -> test and f -> a2 make A and F cyclic
    a, b, f = _model_at("models/A/a.sql", []), _model_at("models/B/b.sql", []), _model_at("models/F/f.sql", [])
    test = _node_at("models/schema.yml", DbtResourceType.TEST, [a, b])
    return _nodes_of(a, b, _model_at("models/A/a2.sql", [f]), test, f)


def _empty_operator_converter(dag, task_group, task_id, **_):
    return EmptyOperator(dag=dag, task_group=task_group, task_id=task_id)


def _task_group_converter(dag, task_group, node, **_):
    with TaskGroup(group_id=node.name, parent_group=task_group, dag=dag) as group:
        EmptyOperator(task_id="run")
    return group


def _root_level_converter(dag, task_id, **_):
    # Ignores the TaskGroup it is given, so the task lands at the root of the DAG
    return EmptyOperator(dag=dag, task_id=task_id)


@pytest.mark.parametrize(
    "nodes, render_config_kwargs, outer_group_id, expected_task_ids",
    [
        pytest.param(
            _folder_cycle_nodes(),
            {},
            None,
            {f"models.model_{index}_run" for index in (1, 2, 3, 4, 6)} | {"models.folder_c.model_5_run"},
            id="sibling_folders",
        ),
        pytest.param(_nested_cycle_nodes(), {}, None, {f"models.{name}_run" for name in "xzyw"}, id="nested_folders"),
        pytest.param(
            _legacy_leaf_name_cycle_nodes(), {}, None, {f"models.{name}_run" for name in "xywv"}, id="legacy_naming"
        ),
        pytest.param(
            _legacy_path_through_merged_folder_nodes(),
            {},
            None,
            {"models.d.d_run", "models.x_run", "models.y_run", "models.v_run", "models.d.k_run"},
            id="legacy_path_through_merged_folder",
        ),
        pytest.param(
            _cycles_at_two_levels_nodes(),
            {},
            None,
            {f"models.{name}_run" for name in "pqrst"},
            id="cycles_at_two_levels",
        ),
        pytest.param(_root_cycle_nodes(), {}, None, {"m_run", "s_run", "n_run", "r_run"}, id="no_shared_parent"),
        pytest.param(
            _root_cycle_nodes(),
            {},
            "outer",
            {"outer.m_run", "outer.s_run", "outer.n_run", "r_run"},
            id="outer_task_group",
        ),
        pytest.param(
            _same_name_cycle_nodes(),
            {},
            None,
            {"models.dup_run", "models.dup_snapshot", "models.y_run", "models.z_run"},
            id="same_name_different_task_ids",
        ),
        pytest.param(
            _with_tests(_folder_cycle_nodes()),
            {"node_converters": {DbtResourceType.MODEL: _task_group_converter}},
            None,
            {f"models.model_{index}.run" for index in (1, 2, 3, 4, 6)} | {"models.folder_c.model_5.run"},
            id="task_group_converter",
        ),
        pytest.param(
            _detached_test_cycle_nodes(),
            {"should_detach_multiple_parents_tests": True, "test_behavior": TestBehavior.AFTER_EACH},
            None,
            {"models.B.b_run", "models.a_run", "models.a2_run", "models.f_run", "models.schema_test"},
            id="detached_test",
        ),
    ],
)
def test_build_airflow_graph_merges_cyclic_folders_into_their_shared_parent(
    hierarchical_naming_disabled,
    airflow_orders_task_groups_as_units,
    caplog,
    nodes,
    render_config_kwargs,
    outer_group_id,
    expected_task_ids,
):
    with caplog.at_level(logging.INFO, logger="cosmos.airflow.graph"):
        dag = _build_cross_folder_dag(
            nodes,
            outer_group_id,
            folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE,
            **render_config_kwargs,
        )

    assert set(dag.task_dict) == expected_task_ids
    assert all(list(group) for group in dag.task_group_dict.values()), "a merged folder left an empty TaskGroup"
    messages = [record.getMessage() for record in caplog.records]
    assert any(message.startswith("Merging ") for message in messages)
    assert not [message for message in messages if message.startswith("The folder TaskGroups")]


def _source_with_converter_nodes() -> dict[str, DbtNode]:
    source = _node_at("models/sources/src.yml", DbtResourceType.SOURCE, [])
    return _nodes_of(source, _model_at("models/a/m.sql", [source]))


def _unrendered_seed_nodes() -> dict[str, DbtNode]:
    # Under the legacy naming, the unrendered seed decides where the shared leaf folder "b" sits
    seed = _node_at("seeds/b/dx.csv", DbtResourceType.SEED, [])
    return _nodes_of(seed, _model_at("models/b/c/n1.sql", [seed]))


def _test_in_its_own_folder_nodes() -> dict[str, DbtNode]:
    model = _model_at("models/a/m.sql", [])
    return _nodes_of(model, _node_at("models/d/schema.yml", DbtResourceType.TEST, [model]))


def _cycle_through_unrendered_node_nodes() -> dict[str, DbtNode]:
    # a and b form a cycle only through the exposure e, which Cosmos does not render without a node converter
    x = _model_at("models/a/x.sql", [])
    e = _node_at("models/b/e.yml", DbtResourceType.EXPOSURE, [x])
    return _nodes_of(x, e, _model_at("models/a/y.sql", [e]))


@pytest.mark.parametrize(
    "nodes, render_config_kwargs",
    [
        pytest.param(
            _unrendered_seed_nodes(),
            {"seed_rendering_behavior": SeedRenderingBehavior.NONE},
            id="unrendered_seed_with_legacy_naming",
        ),
        pytest.param(
            _source_with_converter_nodes(),
            {
                "source_rendering_behavior": SourceRenderingBehavior.NONE,
                "node_converters": {DbtResourceType.SOURCE: _empty_operator_converter},
            },
            id="source_with_node_converter",
        ),
        pytest.param(_test_in_its_own_folder_nodes(), {}, id="test_in_its_own_folder"),
        pytest.param(_cycle_through_unrendered_node_nodes(), {}, id="cycle_through_unrendered_node"),
    ],
)
def test_build_airflow_graph_merge_leaves_acyclic_folders_as_warn_renders_them(
    hierarchical_naming_disabled, nodes, render_config_kwargs
):
    warn_dag = _build_cross_folder_dag(nodes, **render_config_kwargs)
    merge_dag = _build_cross_folder_dag(
        nodes, folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE, **render_config_kwargs
    )

    assert set(merge_dag.task_dict) == set(warn_dag.task_dict)
    assert set(merge_dag.task_group_dict) == set(warn_dag.task_group_dict)


def test_build_airflow_graph_merge_skips_task_metadata_pass_without_a_cycle(hierarchical_naming_disabled):
    with patch(
        "cosmos.airflow.graph._get_rendered_task_or_group_ids", wraps=_get_rendered_task_or_group_ids
    ) as get_rendered_ids:
        _build_cross_folder_dag(
            _test_in_its_own_folder_nodes(), folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE
        )
        _build_cross_folder_dag(
            _cycle_through_unrendered_node_nodes(), folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE
        )

    assert get_rendered_ids.call_count == 1


def _package_name_clash_nodes() -> dict[str, DbtNode]:
    # model x from the project and model x from a package end up in the same merged TaskGroup
    project_x = _model_at("models/a/x.sql", [])
    package_x = _model_at("models/b/x.sql", [], package="pkg")
    return _nodes_of(
        project_x, package_x, _model_at("models/b/y.sql", [project_x]), _model_at("models/a/z.sql", [package_x])
    )


def _merged_node_first_clash_nodes() -> dict[str, DbtNode]:
    # x from models/a is merged into models, where the package model x already sits
    project_x = _model_at("models/a/x.sql", [])
    b = _model_at("models/b/b.sql", [project_x])
    return _nodes_of(project_x, b, _model_at("models/a/a.sql", [b]), _model_at("models/x.sql", [], package="pkg"))


def _folder_name_clash_nodes() -> dict[str, DbtNode]:
    # Model x renders as TaskGroup x with its tests, and lands next to the folder TaskGroup models/x
    x = _model_at("models/a/x.sql", [])
    x.has_non_detached_test = True
    b = _model_at("models/b/b.sql", [x])
    return _nodes_of(x, b, _model_at("models/a/a.sql", [b]), _model_at("models/x/y.sql", []))


def _detached_test_clash_nodes() -> dict[str, DbtNode]:
    # The detached test schema_test moves with the folder F into models, next to the TaskGroup of model schema_test
    a, b, f = _model_at("models/A/a.sql", []), _model_at("models/B/b.sql", []), _model_at("models/F/f.sql", [])
    schema_test = _model_at("models/A/schema_test.sql", [])
    schema_test.has_non_detached_test = True
    test = _node_at("models/schema.yml", DbtResourceType.TEST, [a, b])
    return _nodes_of(a, b, _model_at("models/A/a2.sql", [f]), schema_test, test, f)


@pytest.mark.parametrize(
    "nodes, render_config_kwargs, expected_message",
    [
        pytest.param(
            _package_name_clash_nodes(),
            {},
            f"put model.pkg.x in the TaskGroup <models> next to model.{SAMPLE_PROJ_PATH.stem}.x",
            id="node",
        ),
        pytest.param(
            _merged_node_first_clash_nodes(),
            {},
            f"put model.pkg.x in the TaskGroup <models> next to model.{SAMPLE_PROJ_PATH.stem}.x",
            id="merged_node_first",
        ),
        pytest.param(
            _folder_name_clash_nodes(),
            {},
            f"put model.{SAMPLE_PROJ_PATH.stem}.x in the TaskGroup <models> next to the folder TaskGroup <models/x>",
            id="folder",
        ),
        pytest.param(
            _detached_test_clash_nodes(),
            {"should_detach_multiple_parents_tests": True, "test_behavior": TestBehavior.AFTER_EACH},
            f"put test.{SAMPLE_PROJ_PATH.stem}.schema in the TaskGroup <models> next to "
            f"model.{SAMPLE_PROJ_PATH.stem}.schema_test",
            id="detached_test",
        ),
        pytest.param(
            _root_cycle_nodes(),
            {
                "test_behavior": TestBehavior.AFTER_ALL,
                "normalize_task_id": lambda node: "astro_shop_test" if node.name == "n" else f"{node.name}_run",
            },
            f"put model.{SAMPLE_PROJ_PATH.stem}.n in the TaskGroup <the root> next to the AFTER_ALL test task",
            id="after_all_test",
        ),
    ],
)
def test_build_airflow_graph_merge_raises_when_merged_ids_would_clash(
    hierarchical_naming_disabled, nodes, render_config_kwargs, expected_message
):
    with pytest.raises(CosmosValueError, match=expected_message):
        _build_cross_folder_dag(
            nodes, folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE, **render_config_kwargs
        )


def test_build_airflow_graph_merge_does_nothing_without_group_nodes_by_folder(hierarchical_naming_disabled, caplog):
    with caplog.at_level(logging.INFO, logger="cosmos.airflow.graph"):
        dag = _build_cross_folder_dag(
            _package_name_clash_nodes(),
            group_nodes_by_folder=False,
            folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE,
            normalize_task_id=lambda node: node.unique_id.replace(".", "__"),
        )

    assert len(dag.task_dict) == 4
    assert not [record for record in caplog.records if record.getMessage().startswith("Merging ")]


def test_build_airflow_graph_merge_warns_about_a_cycle_it_could_not_foresee(
    hierarchical_naming_disabled, monkeypatch, caplog
):
    # The converter puts s at the root, so models/a and s depend on each other although they share a folder.
    # MERGE checks for a cycle left on every Airflow version.
    monkeypatch.setattr("cosmos.airflow.graph.AIRFLOW_VERSION", Version("3.2.0"))
    m1 = _model_at("models/a/m1.sql", [])
    s = _node_at("models/a/s.sql", DbtResourceType.SNAPSHOT, [m1])
    nodes = _nodes_of(m1, s, _model_at("models/a/m2.sql", [s]))

    with caplog.at_level(logging.WARNING, logger="cosmos.airflow.graph"):
        _build_cross_folder_dag(
            nodes,
            folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE,
            node_converters={DbtResourceType.SNAPSHOT: _root_level_converter},
        )

    assert [record for record in caplog.records if "The folder merge did not resolve this cycle" in record.getMessage()]


def test_build_airflow_graph_raises_when_folder_task_groups_form_a_cycle(hierarchical_naming_disabled, monkeypatch):
    # RAISE is explicit opt-in, so it applies on every Airflow version
    monkeypatch.setattr("cosmos.airflow.graph.AIRFLOW_VERSION", Version("3.2.0"))
    with pytest.raises(CosmosValueError, match="models.folder_a, models.folder_b depend on each other in a cycle"):
        _build_cross_folder_dag(
            _folder_cycle_nodes(), folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.RAISE
        )


@pytest.mark.parametrize(
    "nodes, expected_task_ids",
    [
        pytest.param(
            _legacy_leaf_name_cycle_nodes(),
            {"models.a.s.x_run", "models.b.s.y_run", "models.b.w_run", "models.a.v_run"},
            id="same_named_folders_stay_apart",
        ),
        pytest.param(
            _folder_cycle_nodes(),
            {f"models.model_{index}_run" for index in (1, 2, 3, 4, 6)} | {"models.folder_c.model_5_run"},
            id="sibling_folders",
        ),
    ],
)
def test_build_airflow_graph_merges_cyclic_folders_with_hierarchical_naming(monkeypatch, nodes, expected_task_ids):
    monkeypatch.setattr("cosmos.settings.enable_hierarchical_naming_for_group_nodes_by_folder", True)

    dag = _build_cross_folder_dag(nodes, folder_task_group_cycle_behavior=FolderTaskGroupCycleBehavior.MERGE)

    assert set(dag.task_dict) == expected_task_ids


def test_format_edge_labels_lists_at_most_ten_edges():
    labels = [f"model.p.{index} -> model.p.{index + 1}" for index in range(12)]

    assert _format_edge_labels(labels) == "; ".join(labels[:10]) + " (and 2 more)"


@pytest.mark.parametrize(
    "resource_type, render_config_kwargs, node_kwargs",
    [
        pytest.param(DbtResourceType.MODEL, {}, {}, id="model"),
        pytest.param(DbtResourceType.MODEL, {}, {"has_non_detached_test": True}, id="model_with_tests"),
        pytest.param(DbtResourceType.TEST, {}, {}, id="test"),
        pytest.param(DbtResourceType.EXPOSURE, {}, {}, id="unsupported_type"),
        pytest.param(DbtResourceType.SEED, {"seed_rendering_behavior": SeedRenderingBehavior.NONE}, {}, id="seed_none"),
        pytest.param(
            DbtResourceType.SEED,
            {"seed_rendering_behavior": SeedRenderingBehavior.RENDER_ONLY},
            {},
            id="seed_render_only",
        ),
        pytest.param(
            DbtResourceType.SOURCE, {"source_rendering_behavior": SourceRenderingBehavior.NONE}, {}, id="source_none"
        ),
        pytest.param(
            DbtResourceType.SOURCE,
            {"source_rendering_behavior": SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS},
            {},
            id="source_without_tests_or_freshness",
        ),
        pytest.param(
            DbtResourceType.SOURCE,
            {"source_rendering_behavior": SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS},
            {"has_freshness": True},
            id="source_with_freshness",
        ),
        pytest.param(
            DbtResourceType.SOURCE,
            {"source_rendering_behavior": SourceRenderingBehavior.ALL, "source_pruning": True},
            {},
            id="pruned_source",
        ),
        pytest.param(
            DbtResourceType.SOURCE,
            {"source_rendering_behavior": SourceRenderingBehavior.ALL, "test_behavior": TestBehavior.BUILD},
            {},
            id="source_with_build",
        ),
        pytest.param(DbtResourceType.MODEL, {}, {"config": {"materialized": "ephemeral"}}, id="ephemeral_model"),
        pytest.param(
            DbtResourceType.MODEL, {"normalize_task_id": lambda node: f"custom_{node.name}"}, {}, id="normalize_task_id"
        ),
        pytest.param(
            DbtResourceType.SOURCE,
            {"source_rendering_behavior": SourceRenderingBehavior.ALL, "test_behavior": TestBehavior.BUILD},
            {"has_non_detached_test": True, "has_freshness": True},
            id="source_with_tests_and_build",
        ),
        pytest.param(
            DbtResourceType.EXPOSURE,
            {"node_converters": {DbtResourceType.EXPOSURE: _empty_operator_converter}},
            {},
            id="node_converter",
        ),
        pytest.param(
            DbtResourceType.MODEL,
            {"node_converters": {DbtResourceType.MODEL: _task_group_converter}},
            {"has_non_detached_test": True},
            id="task_group_converter",
        ),
    ],
)
def test_get_rendered_task_or_group_ids_matches_generate_task_or_group(
    resource_type, render_config_kwargs, node_kwargs, caplog
):
    node = _node_at("models/a/node.sql", resource_type, [], **node_kwargs)
    nodes = _nodes_of(node)
    render_config = RenderConfig(**render_config_kwargs)
    with DAG("test-rendered-task-or-group-id", start_date=datetime(2022, 1, 1)) as dag:
        task_or_group = generate_task_or_group(
            dag=dag,
            task_group=None,
            node=node,
            task_args=_folder_cycle_task_args(),
            render_config=render_config,
            node_converters=render_config.node_converters or {},
            execution_mode=ExecutionMode.LOCAL,
            test_indirect_selection=TestIndirectSelection.EAGER,
            filtered_nodes=nodes,
        )

    caplog.clear()
    rendered_ids = _get_rendered_task_or_group_ids(
        nodes, render_config, ExecutionMode.LOCAL, _folder_cycle_task_args(), TestIndirectSelection.EAGER
    )

    assert (node.unique_id in rendered_ids) == (task_or_group is not None)
    if resource_type in (render_config.node_converters or {}):
        # A converter's ids are only known once it runs
        assert rendered_ids[node.unique_id] is None
    elif task_or_group is not None:
        expected_id = task_or_group.group_id if isinstance(task_or_group, TaskGroup) else task_or_group.task_id
        assert rendered_ids[node.unique_id] == expected_id
    assert not caplog.records, "predicting the rendered ids must not log, the real rendering logs once"


@pytest.mark.parametrize(
    "value, expected",
    [
        ("merge", FolderTaskGroupCycleBehavior.MERGE),
        (FolderTaskGroupCycleBehavior.RAISE, FolderTaskGroupCycleBehavior.RAISE),
        ("MERGE", None),
    ],
)
def test_render_config_validates_folder_task_group_cycle_behavior(value, expected):
    if expected is None:
        with pytest.raises(CosmosValueError, match=r"one of \['warn', 'merge', 'raise'\]"):
            RenderConfig(folder_task_group_cycle_behavior=value)
    else:
        assert RenderConfig(folder_task_group_cycle_behavior=value).folder_task_group_cycle_behavior is expected
