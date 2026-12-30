import logging
from contextlib import nullcontext as does_not_raise
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import ParamValidationError
from airflow.models import DAG
from packaging.version import Version

from cosmos import DbtDag, settings
from cosmos.airflow.compatibility import EmptyOperator
from cosmos.config import AIConfig, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import (
    AIRFLOW_VERSION,
    DbtResourceType,
    ExecutionMode,
    InvocationMode,
    LoadMode,
    SeedRenderingBehavior,
    SourceRenderingBehavior,
    TestBehavior,
)
from cosmos.converter import (
    DbtToAirflowConverter,
    _calculate_manifest_version_hash,
    validate_arguments,
    validate_initial_user_config,
)
from cosmos.dbt.graph import DbtGraph, DbtNode
from cosmos.exceptions import CosmosValueError
from cosmos.operators.local import (
    DbtBuildLocalOperator,
    DbtRunLocalOperator,
    DbtSourceLocalOperator,
    DbtTestLocalOperator,
)
from cosmos.profiles.postgres import PostgresUserPasswordProfileMapping
from cosmos.telemetry import _decompress_telemetry_metadata

SAMPLE_PROFILE_YML = Path(__file__).parent / "sample/profiles.yml"
SAMPLE_DBT_PROJECT = Path(__file__).parent / "sample/"
SAMPLE_DBT_MANIFEST = Path(__file__).parent / "sample/manifest.json"
MULTIPLE_PARENTS_TEST_DBT_PROJECT = Path(__file__).parent.parent / "dev/dags/dbt/multiple_parents_test/"
DBT_PROJECTS_PROJ_WITH_DEPS_DIR = Path(__file__).parent.parent / "dev/dags/dbt" / "jaffle_shop"
ALTERED_JAFFLE_SHOP_DBT_PROJECT = Path(__file__).parent.parent / "dev/dags/dbt" / "altered_jaffle_shop"

skipif_airflow_lt_3_dag_doc_hash = pytest.mark.skipif(
    AIRFLOW_VERSION < Version("3.0.0"),
    reason="dbt project hash in doc_md is only applied on Airflow 3+",
)

sample_profile_config = ProfileConfig(
    profile_name="my_profile_name",
    target_name="my_target_name",
    profiles_yml_filepath=SAMPLE_PROFILE_YML,
)


@pytest.mark.parametrize("argument_key", ["tags", "paths"])
def test_validate_arguments_tags(argument_key):
    selector_name = argument_key[:-1]
    project_config = ProjectConfig(manifest_path=SAMPLE_DBT_MANIFEST, project_name="xubiru")
    render_config = RenderConfig(
        select=[f"{selector_name}:a,{selector_name}:b"], exclude=[f"{selector_name}:b,{selector_name}:c"]
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    task_args = {}
    with pytest.raises(CosmosValueError) as err:
        validate_arguments(
            execution_config=execution_config,
            profile_config=profile_config,
            project_config=project_config,
            render_config=render_config,
            task_args=task_args,
        )
    expected = f"Can't specify the same {selector_name} in `select` and `exclude`: {{'b'}}"
    assert err.value.args[0] == expected


def test_validate_arguments_exception():
    render_config = RenderConfig(load_method=LoadMode.DBT_LS, dbt_deps=False)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(
        execution_mode=ExecutionMode.LOCAL, dbt_project_path=DBT_PROJECTS_PROJ_WITH_DEPS_DIR
    )
    project_config = ProjectConfig()

    task_args = {"install_deps": True}  # this has to be the opposite of RenderConfig.dbt_deps
    with pytest.raises(CosmosValueError) as err:
        validate_arguments(
            execution_config=execution_config,
            profile_config=profile_config,
            project_config=project_config,
            render_config=render_config,
            task_args=task_args,
        )
    expected = "When using `LoadMode.DBT_LS` and `ExecutionMode.LOCAL`, the value of `dbt_deps` in `RenderConfig` should be the same as the `operator_args['install_deps']` value."
    assert err.value.args[0] == expected


def test_validate_arguments_skips_install_deps_mismatch_check_when_execution_config_overrides():
    """When ExecutionConfig.install_dbt_deps is set, it intentionally overrides the parse-time value for
    execution only, so the parse-time consistency check against RenderConfig.dbt_deps must be skipped."""
    render_config = RenderConfig(load_method=LoadMode.DBT_LS, dbt_deps=True)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(
        execution_mode=ExecutionMode.LOCAL,
        dbt_project_path=DBT_PROJECTS_PROJ_WITH_DEPS_DIR,
        install_dbt_deps="{{ params.install_deps }}",
    )
    project_config = ProjectConfig()

    validate_arguments(
        execution_config=execution_config,
        profile_config=profile_config,
        project_config=project_config,
        render_config=render_config,
        task_args={"install_deps": "{{ params.install_deps }}"},
    )


@pytest.mark.parametrize(
    "execution_mode",
    (ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV),
)
def test_validate_initial_user_config_no_profile(execution_mode):
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    profile_config = None
    project_config = ProjectConfig()
    with pytest.raises(CosmosValueError) as err_info:
        validate_initial_user_config(execution_config, profile_config, project_config, None, {})
    err_msg = f"The profile_config is mandatory when using {execution_mode}"
    assert err_info.value.args[0] == err_msg


@pytest.mark.parametrize(
    "execution_mode",
    (ExecutionMode.DOCKER, ExecutionMode.KUBERNETES),
)
def test_validate_initial_user_config_expects_profile(execution_mode):
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    profile_config = None
    project_config = ProjectConfig()
    assert validate_initial_user_config(execution_config, profile_config, project_config, None, {}) is None


@pytest.mark.parametrize("operator_args", [{"env": {"key": "value"}}, {"install_deps": {"key": "value"}}])
def test_validate_user_config_operator_args_deprecated(operator_args):
    """Deprecating warnings should be raised when using operator_args with "env" or "install_deps"."""
    project_config = ProjectConfig()
    execution_config = ExecutionConfig()
    render_config = RenderConfig()
    profile_config = MagicMock()

    with pytest.deprecated_call():
        validate_initial_user_config(execution_config, profile_config, project_config, render_config, operator_args)


def test_validate_user_config_fails_project_config_and_operator_args_overlap():
    """
    The validation should fail if a user specifies both a ProjectConfig and operator_args with env_vars/env
    that overlap.
    """
    project_config = ProjectConfig(
        project_name="fake-project", dbt_project_path="/some/project/path", env_vars={"key": "value"}
    )
    execution_config = ExecutionConfig()
    render_config = RenderConfig()
    profile_config = MagicMock()
    operator_args = {"env": {"key": "value"}}

    expected_error_msg = (
        "ProjectConfig.env_vars and operator_args with 'env' are mutually exclusive and only one can be used."
    )
    with pytest.raises(CosmosValueError, match=expected_error_msg):
        validate_initial_user_config(execution_config, profile_config, project_config, render_config, operator_args)


def test_validate_user_config_fails_project_config_render_config_env_vars():
    """
    The validation should fail if a user specifies both ProjectConfig.env_vars and RenderConfig.env_vars.
    """
    project_config = ProjectConfig(env_vars={"key": "value"})
    execution_config = ExecutionConfig()
    render_config = RenderConfig(env_vars={"key": "value"})
    profile_config = MagicMock()
    operator_args = {}

    expected_error_match = "Both ProjectConfig.env_vars and RenderConfig.env_vars were provided.*"
    with pytest.raises(CosmosValueError, match=expected_error_match):
        validate_initial_user_config(execution_config, profile_config, project_config, render_config, operator_args)


@patch("cosmos.converter.is_dbt_installed_in_same_environment", return_value=False)
def test_validate_initial_user_config_dbt_runner_without_dbt_installed(mock_is_dbt_installed):
    """Test that validation fails when using DBT_RUNNER but dbt is not installed in the same environment."""
    project_config = ProjectConfig()
    execution_config = ExecutionConfig()
    render_config = RenderConfig(invocation_mode=InvocationMode.DBT_RUNNER)
    profile_config = MagicMock()
    operator_args = {}

    expected_error_match = "RenderConfig.invocation_mode is set to InvocationMode.DBT_RUNNER, but dbt is not installed in the same environment as Airflow.*"
    with pytest.raises(CosmosValueError, match=expected_error_match):
        validate_initial_user_config(execution_config, profile_config, project_config, render_config, operator_args)


@patch("cosmos.converter.get_system_dbt", return_value="/usr/local/bin/dbt")
@patch("cosmos.converter.is_dbt_installed_in_same_environment", return_value=True)
def test_validate_initial_user_config_dbt_runner_with_different_dbt_executable_path(
    mock_is_dbt_installed, mock_get_system_dbt
):
    """Test that validation fails when using DBT_RUNNER with a custom dbt_executable_path that differs from system dbt."""
    project_config = ProjectConfig()
    execution_config = ExecutionConfig()
    render_config = RenderConfig(invocation_mode=InvocationMode.DBT_RUNNER, dbt_executable_path="/custom/path/to/dbt")
    profile_config = MagicMock()
    operator_args = {}

    expected_error_match = (
        "RenderConfig.dbt_executable_path is set, but it is not the same as the system dbt executable path.*"
    )
    with pytest.raises(CosmosValueError, match=expected_error_match):
        validate_initial_user_config(execution_config, profile_config, project_config, render_config, operator_args)


@patch("cosmos.converter.get_system_dbt", return_value="/usr/local/bin/dbt")
@patch("cosmos.converter.is_dbt_installed_in_same_environment", return_value=True)
def test_validate_initial_user_config_dbt_runner_with_matching_dbt_executable_path(
    mock_is_dbt_installed, mock_get_system_dbt
):
    """Test that validation passes when using DBT_RUNNER with a dbt_executable_path matching system dbt."""
    project_config = ProjectConfig()
    execution_config = ExecutionConfig()
    render_config = RenderConfig(invocation_mode=InvocationMode.DBT_RUNNER, dbt_executable_path="/usr/local/bin/dbt")
    profile_config = MagicMock()
    operator_args = {}

    # Should not raise any exception
    validate_initial_user_config(execution_config, profile_config, project_config, render_config, operator_args)


@patch("cosmos.converter.is_dbt_installed_in_same_environment", return_value=True)
def test_validate_initial_user_config_dbt_runner_without_dbt_executable_path(mock_is_dbt_installed):
    """Test that validation passes when using DBT_RUNNER without setting dbt_executable_path."""
    project_config = ProjectConfig()
    execution_config = ExecutionConfig()
    render_config = RenderConfig(invocation_mode=InvocationMode.DBT_RUNNER)
    profile_config = MagicMock()
    operator_args = {}

    # Should not raise any exception
    validate_initial_user_config(execution_config, profile_config, project_config, render_config, operator_args)


def test_validate_arguments_schema_in_task_args():
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL, dbt_project_path="/tmp/project-dir")
    render_config = RenderConfig()
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    task_args = {"schema": "abcd"}
    project_config = ProjectConfig(manifest_path=SAMPLE_DBT_MANIFEST, project_name="something")
    validate_arguments(
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
        task_args=task_args,
        project_config=project_config,
    )
    assert profile_config.profile_mapping.profile_args["schema"] == "abcd"


AI_CONFIG = AIConfig(llm_conn_id="my_llm_conn", diagnose_on_failure=True)


def _validate_ai_config(execution_mode, ai_config):
    validate_arguments(
        execution_config=ExecutionConfig(execution_mode=execution_mode),
        profile_config=MagicMock(),
        render_config=RenderConfig(),
        task_args={"ai_config": ai_config},
        project_config=ProjectConfig(manifest_path=SAMPLE_DBT_MANIFEST, project_name="something"),
    )


@pytest.mark.parametrize(
    "execution_mode",
    [
        ExecutionMode.KUBERNETES,
        ExecutionMode.DOCKER,
        ExecutionMode.AIRFLOW_ASYNC,
        ExecutionMode.GCP_GKE,
        # The WATCHER producer runs a single dbt build for the DAG, so there is no per-task failure to diagnose.
        ExecutionMode.WATCHER,
    ],
)
def test_validate_arguments_ai_config_unsupported_execution_mode_raises(execution_mode):
    with pytest.raises(CosmosValueError, match="only supported with ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV"):
        _validate_ai_config(execution_mode, AI_CONFIG)


@pytest.mark.parametrize("execution_mode", [ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV])
def test_validate_arguments_ai_config_supported_execution_mode_is_accepted(execution_mode):
    _validate_ai_config(execution_mode, AI_CONFIG)


@pytest.mark.parametrize("execution_mode", [ExecutionMode.KUBERNETES, ExecutionMode.WATCHER])
def test_validate_arguments_ai_config_without_diagnosis_is_accepted_in_any_execution_mode(execution_mode):
    _validate_ai_config(execution_mode, AIConfig(llm_conn_id="my_llm_conn", diagnose_on_failure=False))


parent_seed = DbtNode(
    unique_id=f"{DbtResourceType.SEED}.{SAMPLE_DBT_PROJECT.stem}.seed_parent",
    resource_type=DbtResourceType.SEED,
    depends_on=[],
    path_base=Path("."),
    original_file_path=Path("."),
)
nodes = {"seed_parent": parent_seed}


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [
        (ExecutionMode.KUBERNETES, {}),
        (ExecutionMode.DOCKER, {"image": "sample-image"}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_creates_dag_with_seed(mock_load_dbt_graph, execution_mode, operator_args):
    """
    This test validates that a project, given only a project path as a Path() Object, and seeds
    is able to successfully generate a converter
    """
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    render_config = RenderConfig(emit_datasets=True)
    profile_config = ProfileConfig(
        profile_name="my_profile_name",
        target_name="my_target_name",
        profiles_yml_filepath=SAMPLE_PROFILE_YML,
    )
    converter = DbtToAirflowConverter(
        dag=DAG("sample_dag", start_date=datetime(2024, 4, 16)),
        nodes=nodes,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args=operator_args,
    )
    assert converter


@pytest.mark.integration
def test_converter_creates_dag_with_test_with_multiple_parents():
    """
    Validate topology of a project that uses the MULTIPLE_PARENTS_TEST_DBT_PROJECT project
    """
    project_config = ProjectConfig(dbt_project_path=MULTIPLE_PARENTS_TEST_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig(should_detach_multiple_parents_tests=True)
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )
    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        converter = DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )
    tasks = converter.tasks_map

    assert len(converter.tasks_map) == 4

    # We exclude the test that depends on combined_model and model_a from their commands
    args = tasks["model.my_dbt_project.combined_model"].children["combined_model.test"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "combined_model", "--exclude", "custom_test_combined_model_combined_model_"]

    args = tasks["model.my_dbt_project.model_a"].children["model_a.test"].build_cmd({})[0]
    assert args[1:] == [
        "test",
        "--select",
        "model_a",
        "--exclude",
        "custom_test_combined_model_combined_model_",
    ]

    # The test for model_b should not be changed, since it is not a parent of this test
    args = tasks["model.my_dbt_project.model_b"].children["model_b.test"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "model_b"]

    # We should have a task dedicated to run the test with multiple parents
    args = tasks["test.my_dbt_project.custom_test_combined_model_combined_model_.c6e4587380"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "custom_test_combined_model_combined_model_"]
    assert (
        tasks["test.my_dbt_project.custom_test_combined_model_combined_model_.c6e4587380"].task_id
        == "custom_test_combined_model_combined_model__test"
    )


@pytest.mark.integration
def test_converter_passes_render_config_exclude_to_test_tasks():
    """
    RenderConfig.exclude must be forwarded to the generated test tasks for every test behavior,
    not only TestBehavior.AFTER_ALL — i.e. exclude=["resource_type:unit_test"] reaches the
    ``dbt test`` command of each per-model / detached test task.

    See https://github.com/astronomer/astronomer-cosmos/issues/1763
    and https://github.com/astronomer/astronomer-cosmos/issues/1865.
    """
    project_config = ProjectConfig(dbt_project_path=MULTIPLE_PARENTS_TEST_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig(should_detach_multiple_parents_tests=True, exclude=["resource_type:unit_test"])
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )
    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        converter = DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )
    tasks = converter.tasks_map

    assert len(converter.tasks_map) == 4

    # The render-level exclusion is prepended to each test command; for parents of the detached
    # test the detached test name is then appended (exclusions are additive).
    args = tasks["model.my_dbt_project.combined_model"].children["combined_model.test"].build_cmd({})[0]
    assert args[1:] == [
        "test",
        "--select",
        "combined_model",
        "--exclude",
        "resource_type:unit_test custom_test_combined_model_combined_model_",
    ]

    args = tasks["model.my_dbt_project.model_a"].children["model_a.test"].build_cmd({})[0]
    assert args[1:] == [
        "test",
        "--select",
        "model_a",
        "--exclude",
        "resource_type:unit_test custom_test_combined_model_combined_model_",
    ]

    # model_b is not a parent of the detached test, so it only carries the render-level exclusion
    args = tasks["model.my_dbt_project.model_b"].children["model_b.test"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "model_b", "--exclude", "resource_type:unit_test"]

    # The detached (multiple-parents) test task also honors the render-level exclusion
    args = tasks["test.my_dbt_project.custom_test_combined_model_combined_model_.c6e4587380"].build_cmd({})[0]
    assert args[1:] == [
        "test",
        "--select",
        "custom_test_combined_model_combined_model_",
        "--exclude",
        "resource_type:unit_test",
    ]


@pytest.mark.integration
def test_converter_creates_dag_with_test_with_multiple_parents_with_should_detach_multiple_parents_tests_false():
    """
    Validate topology of a project that uses the MULTIPLE_PARENTS_TEST_DBT_PROJECT project
    """
    project_config = ProjectConfig(dbt_project_path=MULTIPLE_PARENTS_TEST_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig(should_detach_multiple_parents_tests=False)
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )
    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        converter = DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )
    tasks = converter.tasks_map

    assert len(converter.tasks_map) == 3

    # We exclude the test that depends on combined_model and model_a from their commands
    args = tasks["model.my_dbt_project.combined_model"].children["combined_model.test"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "combined_model"]

    args = tasks["model.my_dbt_project.model_a"].children["model_a.test"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "model_a"]

    # The test for model_b should not be changed, since it is not a parent of this test
    args = tasks["model.my_dbt_project.model_b"].children["model_b.test"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "model_b"]


@pytest.mark.integration
def test_converter_creates_dag_with_test_with_multiple_parents_test_afterall():
    """
    Validate topology of a project that uses the MULTIPLE_PARENTS_TEST_DBT_PROJECT project
    """
    project_config = ProjectConfig(dbt_project_path=MULTIPLE_PARENTS_TEST_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig(test_behavior=TestBehavior.AFTER_ALL, should_detach_multiple_parents_tests=True)
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )
    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        converter = DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )
    tasks = converter.tasks_map

    assert len(converter.tasks_map) == 4

    assert tasks["model.my_dbt_project.combined_model"].task_id == "combined_model_run"
    assert tasks["model.my_dbt_project.model_a"].task_id == "model_a_run"
    assert tasks["model.my_dbt_project.model_b"].task_id == "model_b_run"
    assert tasks["model.my_dbt_project.combined_model"].downstream_task_ids == {"multiple_parents_test_test"}
    assert tasks["model.my_dbt_project.model_a"].downstream_task_ids == {"combined_model_run"}
    assert tasks["model.my_dbt_project.model_b"].downstream_task_ids == {"combined_model_run"}
    multiple_parents_test_test_args = tasks["model.my_dbt_project.combined_model"].downstream_list[0].build_cmd({})[0]
    assert multiple_parents_test_test_args[1:] == ["test"]


@pytest.mark.integration
def test_converter_creates_dag_with_after_all_test_uses_project_name_from_project_config():
    """
    Validate that when using LoadMode.DBT_MANIFEST with project_name set in ProjectConfig
    but no dbt_project_path in RenderConfig, the test task name uses project_config.project_name
    instead of falling back to an empty string.
    """
    project_config = ProjectConfig(manifest_path=SAMPLE_DBT_MANIFEST, project_name="jaffle_shop")
    execution_config = ExecutionConfig(
        execution_mode=ExecutionMode.LOCAL,
        dbt_project_path=SAMPLE_DBT_PROJECT,  # Required for execution, but not used for project_name
    )
    render_config = RenderConfig(
        test_behavior=TestBehavior.AFTER_ALL,
        load_method=LoadMode.DBT_MANIFEST,
        # Note: dbt_project_path is NOT set, so render_config.project_name will be empty
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )

    # Find the test task created with AFTER_ALL behavior
    test_tasks = [task for task in dag.tasks if task.task_id.endswith("_test")]
    assert len(test_tasks) == 1, "Expected exactly one test task with AFTER_ALL behavior"
    test_task = test_tasks[0]

    # Verify the test task name uses project_config.project_name instead of empty string
    assert test_task.task_id == "jaffle_shop_test", (
        f"Expected test task name to be 'jaffle_shop_test' but got '{test_task.task_id}'. "
        "This validates that dbt_project_name falls back to project_config.project_name "
        "when render_config.project_name is empty."
    )


@pytest.mark.integration
def test_converter_creates_dag_with_test_with_multiple_parents_test_none():
    """
    Validate topology of a project that uses the MULTIPLE_PARENTS_TEST_DBT_PROJECT project
    """
    project_config = ProjectConfig(dbt_project_path=MULTIPLE_PARENTS_TEST_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig(test_behavior=TestBehavior.NONE, should_detach_multiple_parents_tests=True)
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )
    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        converter = DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )
    tasks = converter.tasks_map

    assert len(converter.tasks_map) == 3

    assert tasks["model.my_dbt_project.combined_model"].task_id == "combined_model_run"
    assert tasks["model.my_dbt_project.model_a"].task_id == "model_a_run"
    assert tasks["model.my_dbt_project.model_b"].task_id == "model_b_run"
    assert tasks["model.my_dbt_project.combined_model"].downstream_task_ids == set()
    assert tasks["model.my_dbt_project.model_b"].downstream_task_ids == {"combined_model_run"}
    assert tasks["model.my_dbt_project.model_b"].downstream_task_ids == {"combined_model_run"}


@pytest.mark.integration
def test_converter_creates_dag_with_test_with_multiple_parents_and_build():
    """
    Validate topology of a project that uses the MULTIPLE_PARENTS_TEST_DBT_PROJECT project and uses TestBehavior.BUILD
    """
    project_config = ProjectConfig(dbt_project_path=MULTIPLE_PARENTS_TEST_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig(test_behavior=TestBehavior.BUILD, should_detach_multiple_parents_tests=True)
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )
    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        converter = DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )
    tasks = converter.tasks_map

    assert len(converter.tasks_map) == 4

    # We exclude the test that depends on combined_model and model_a from their commands
    args = tasks["model.my_dbt_project.combined_model"].build_cmd({})[0]
    assert args[1:] == [
        "build",
        "--select",
        "fqn:my_dbt_project.combined_model",
        "--exclude",
        "custom_test_combined_model_combined_model_",
    ]

    args = tasks["model.my_dbt_project.model_a"].build_cmd({})[0]
    assert args[1:] == [
        "build",
        "--select",
        "fqn:my_dbt_project.model_a",
        "--exclude",
        "custom_test_combined_model_combined_model_",
    ]

    # The command for model_b should not add any exclusions, since it is not a parent of this test
    args = tasks["model.my_dbt_project.model_b"].build_cmd({})[0]
    assert args[1:] == ["build", "--select", "fqn:my_dbt_project.model_b"]

    # We should have a task dedicated to run the test with multiple parents
    args = tasks["test.my_dbt_project.custom_test_combined_model_combined_model_.c6e4587380"].build_cmd({})[0]
    assert args[1:] == ["test", "--select", "custom_test_combined_model_combined_model_"]


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [
        (ExecutionMode.KUBERNETES, {}),
        (ExecutionMode.DOCKER, {"image": "sample-image"}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_creates_dag_with_project_path_str(mock_load_dbt_graph, execution_mode, operator_args):
    """
    This test validates that a project, given only a project path as a string, and seeds
    is able to successfully generate a converter
    """
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT.as_posix())
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    render_config = RenderConfig(emit_datasets=True)
    converter = DbtToAirflowConverter(
        dag=DAG("sample_dag", start_date=datetime(2024, 4, 16)),
        nodes=nodes,
        project_config=project_config,
        profile_config=sample_profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args=operator_args,
    )
    assert converter


@pytest.mark.parametrize(
    "execution_mode,virtualenv_dir,operator_args",
    [
        (ExecutionMode.KUBERNETES, Path("/some/virtualenv/dir"), {}),
        (ExecutionMode.DOCKER, Path("/some/virtualenv/dir"), {"image": "sample-image"}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_raises_warning(mock_load_dbt_graph, execution_mode, virtualenv_dir, operator_args, caplog):
    """
    This test will raise a warning if we are trying to pass ExecutionMode != `VirtualEnv`
    and still pass a defined `virtualenv_dir`
    """
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT.as_posix())
    execution_config = ExecutionConfig(execution_mode=execution_mode, virtualenv_dir=virtualenv_dir)
    render_config = RenderConfig(emit_datasets=True)

    DbtToAirflowConverter(
        dag=DAG("sample_dag", start_date=datetime(2024, 4, 16)),
        nodes=nodes,
        project_config=project_config,
        profile_config=sample_profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args=operator_args,
    )

    assert "`ExecutionConfig.virtualenv_dir` is only supported when \
                ExecutionConfig.execution_mode is set to ExecutionMode.VIRTUALENV." in caplog.text


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [
        (ExecutionMode.KUBERNETES, {}),
        (ExecutionMode.DOCKER, {"image": "sample-image"}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_fails_execution_config_no_project_dir(mock_load_dbt_graph, execution_mode, operator_args):
    """
    This test validates that a project, given a manifest path and project name, with seeds
    is able to successfully generate a converter
    """
    project_config = ProjectConfig(manifest_path=SAMPLE_DBT_MANIFEST.as_posix(), project_name="sample")
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    render_config = RenderConfig(emit_datasets=True)
    with pytest.raises(CosmosValueError) as err_info:
        DbtToAirflowConverter(
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args=operator_args,
        )
    assert (
        err_info.value.args[0]
        == "ExecutionConfig.dbt_project_path is required for the execution of dbt tasks in all execution modes."
    )


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [
        (ExecutionMode.KUBERNETES, {}),
        (ExecutionMode.DOCKER, {"image": "sample-image"}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_fails_project_config_path_and_execution_config_path(
    mock_load_dbt_graph, execution_mode, operator_args
):
    """
    This test ensures that we fail if we defined project path in ProjectConfig and ExecutionConfig
    They are mutually exclusive, so this should be allowed.
    """
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT.as_posix())
    execution_config = ExecutionConfig(execution_mode=execution_mode, dbt_project_path=SAMPLE_DBT_PROJECT.as_posix())
    render_config = RenderConfig(emit_datasets=True)
    with pytest.raises(CosmosValueError) as err_info:
        DbtToAirflowConverter(
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args=operator_args,
        )
    assert (
        err_info.value.args[0]
        == "ProjectConfig.dbt_project_path is mutually exclusive with RenderConfig.dbt_project_path and ExecutionConfig.dbt_project_path.If using RenderConfig.dbt_project_path or ExecutionConfig.dbt_project_path, ProjectConfig.dbt_project_path should be None"
    )


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [
        (ExecutionMode.KUBERNETES, {}),
        (ExecutionMode.DOCKER, {"image": "sample-image"}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_fails_no_manifest_no_render_config(mock_load_dbt_graph, execution_mode, operator_args):
    """
    This test ensures that we fail if we define project path in ProjectConfig and ExecutionConfig
    They are mutually exclusive, so this should be allowed.
    """
    project_config = ProjectConfig()
    execution_config = ExecutionConfig(execution_mode=execution_mode, dbt_project_path=SAMPLE_DBT_PROJECT.as_posix())
    render_config = RenderConfig(emit_datasets=True)
    with pytest.raises(CosmosValueError) as err_info:
        DbtToAirflowConverter(
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args=operator_args,
        )
    assert (
        err_info.value.args[0]
        == "RenderConfig.dbt_project_path is required for rendering an airflow DAG from a DBT Graph if no manifest is provided."
    )


@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.build_airflow_graph")
@patch("cosmos.dbt.graph.LegacyDbtProject")
def test_converter_project_config_dbt_vars_with_custom_load_mode(
    mock_legacy_dbt_project, mock_validate_project, mock_build_airflow_graph
):
    """Tests that if ProjectConfig.dbt_vars are used with RenderConfig.load_method of "custom" that the
    expected dbt_vars are passed to LegacyDbtProject.
    """
    project_config = ProjectConfig(
        project_name="fake-project", dbt_project_path="/some/project/path", dbt_vars={"key": "value"}
    )
    execution_config = ExecutionConfig()
    render_config = RenderConfig(load_method=LoadMode.CUSTOM)

    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args={},
        )
    _, kwargs = mock_legacy_dbt_project.call_args
    assert kwargs["dbt_vars"] == {"key": "value"}


@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.build_airflow_graph")
@patch("cosmos.converter.DbtGraph")
def test_converter_multiple_calls_same_operator_args(mock_dbt_graph, mock_build_airflow_graph, mock_validate_project):
    """Tests if the DbttoAirflowConverter is called more than once with the same operator_args, the
    operator_args are not modified.
    """
    project_config = ProjectConfig(
        project_name="fake-project", dbt_project_path="/some/project/path", dbt_vars={"a-key": "a-value"}
    )
    execution_config = ExecutionConfig()
    render_config = RenderConfig()
    operator_args = {
        "install_deps": True,
        "vars": {"key": "value"},
        "env": {"key": "value"},
    }
    original_operator_args = operator_args.copy()
    for _ in range(2):
        with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
            DbtToAirflowConverter(
                dag=dag,
                nodes=nodes,
                project_config=project_config,
                profile_config=sample_profile_config,
                execution_config=execution_config,
                render_config=render_config,
                operator_args=operator_args,
            )
    assert operator_args == original_operator_args
    assert mock_build_airflow_graph.call_args.kwargs["task_args"]["vars"] == {"key": "value"}
    assert mock_dbt_graph.call_args.kwargs["dbt_vars"] == {"a-key": "a-value"}


@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.build_airflow_graph")
@patch("cosmos.converter.DbtGraph.load")
def test_validate_converter_fetches_project_name_from_render_config(
    mock_dbt_graph_load, mock_build_airflow_graph, mock_validate_project
):
    """
    Allow DbtToAirflowConverter to work when using:
     - RenderMode.DBT_LS
     - ExecutionConfig(dbt_project_path)
     - RenderConfig(dbt_project_path)
    In other words, when ProjectConfig does not contain name.

    This scenario can be useful when using ExecutionMode.KUBERNETES or other similar ones and was found out during:
    https://github.com/astronomer/astronomer-cosmos/pull/1297
    """
    execution_config = ExecutionConfig(dbt_project_path="/data/project1")
    project_config = ProjectConfig()

    render_config = RenderConfig(dbt_project_path="/home/usr/airflow/project1")

    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )

    mock_build_airflow_graph.assert_called_once()
    assert mock_build_airflow_graph.call_args.kwargs["dbt_project_name"] == "project1"


@pytest.mark.parametrize(
    "execution_mode,operator_args,install_dbt_deps,expected",
    [
        (ExecutionMode.KUBERNETES, {}, False, None),
        (ExecutionMode.LOCAL, {}, False, False),
        (ExecutionMode.VIRTUALENV, {}, False, False),
        (ExecutionMode.WATCHER, {}, False, False),
        (ExecutionMode.LOCAL, {}, True, True),
        (ExecutionMode.VIRTUALENV, {}, True, True),
        (ExecutionMode.WATCHER, {}, True, True),
        (ExecutionMode.KUBERNETES, {"install_deps": True}, False, True),
        (ExecutionMode.LOCAL, {"install_deps": True}, False, True),
        (ExecutionMode.VIRTUALENV, {"install_deps": True}, False, True),
        (ExecutionMode.WATCHER, {"install_deps": True}, False, True),
    ],
)
@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.validate_initial_user_config")
@patch("cosmos.converter.DbtGraph")
@patch("cosmos.converter.build_airflow_graph")
def test_project_config_install_dbt_deps_overrides_operator_args(
    mock_build_airflow_graph,
    mock_user_config,
    mock_dbt_graph,
    mock_validate_project,
    execution_mode,
    operator_args,
    install_dbt_deps,
    expected,
):
    """Tests that the value project_config.install_dbt_deps is used to define operator_args["install_deps"] if
    execution mode is ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV, or ExecutionMode.WATCHER and operator_args["install_deps"] is not
    already defined.
    """
    project_config = ProjectConfig(project_name="fake-project", dbt_project_path="/some/project/path")
    project_config.install_dbt_deps = install_dbt_deps
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    render_config = MagicMock()
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args=operator_args,
        )
    _, kwargs = mock_build_airflow_graph.call_args

    assert kwargs["task_args"].get("install_deps", None) == expected


@pytest.mark.parametrize(
    "execution_install_dbt_deps,project_install_dbt_deps,expected",
    [
        # When set, ExecutionConfig.install_dbt_deps overrides ProjectConfig.install_dbt_deps for execution.
        (False, True, False),
        (True, False, True),
        ("{{ params.install_deps }}", True, "{{ params.install_deps }}"),
        # When None (default), it falls back to ProjectConfig.install_dbt_deps.
        (None, False, False),
        (None, True, True),
    ],
)
@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.validate_initial_user_config")
@patch("cosmos.converter.DbtGraph")
@patch("cosmos.converter.build_airflow_graph")
def test_execution_config_install_dbt_deps_overrides_project_config(
    mock_build_airflow_graph,
    mock_user_config,
    mock_dbt_graph,
    mock_validate_project,
    execution_install_dbt_deps,
    project_install_dbt_deps,
    expected,
):
    """ExecutionConfig.install_dbt_deps (which may be an Airflow template) overrides
    ProjectConfig.install_dbt_deps for task execution; when None it falls back to the project value."""
    project_config = ProjectConfig(project_name="fake-project", dbt_project_path="/some/project/path")
    project_config.install_dbt_deps = project_install_dbt_deps
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL, install_dbt_deps=execution_install_dbt_deps)
    render_config = MagicMock()
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args={},
        )
    _, kwargs = mock_build_airflow_graph.call_args

    assert kwargs["task_args"].get("install_deps", None) == expected


@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.validate_initial_user_config")
@patch("cosmos.converter.DbtGraph")
@patch("cosmos.converter.build_airflow_graph")
def test_execution_config_install_dbt_deps_takes_precedence_over_operator_args(
    mock_build_airflow_graph,
    mock_user_config,
    mock_dbt_graph,
    mock_validate_project,
):
    """ExecutionConfig.install_dbt_deps must win over a deprecated ``operator_args['install_deps']`` so the
    skipped parse-time consistency check cannot mask a silent mismatch."""
    project_config = ProjectConfig(project_name="fake-project", dbt_project_path="/some/project/path")
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL, install_dbt_deps=False)
    render_config = MagicMock()
    with DAG("test-id", start_date=datetime(2022, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args={"install_deps": True},
        )
    _, kwargs = mock_build_airflow_graph.call_args

    assert kwargs["task_args"].get("install_deps", None) is False


@pytest.mark.parametrize("invocation_mode", [None, InvocationMode.SUBPROCESS, InvocationMode.DBT_RUNNER])
@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.validate_initial_user_config")
@patch("cosmos.converter.DbtGraph")
@patch("cosmos.converter.build_airflow_graph")
def test_converter_invocation_mode_added_to_task_args(
    mock_build_airflow_graph, mock_user_config, mock_dbt_graph, mock_validate_project, invocation_mode
):
    """Tests that the `task_args` passed to build_airflow_graph has invocation_mode if it is not None."""
    project_config = ProjectConfig(project_name="fake-project", dbt_project_path="/some/project/path")
    execution_config = ExecutionConfig(invocation_mode=invocation_mode)
    render_config = MagicMock()

    with DAG("test-id", start_date=datetime(2024, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args={},
        )
    _, kwargs = mock_build_airflow_graph.call_args
    if invocation_mode:
        assert kwargs["task_args"]["invocation_mode"] == invocation_mode
    else:
        assert "invocation_mode" not in kwargs["task_args"]


@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.validate_initial_user_config")
@patch("cosmos.converter.DbtGraph")
@patch("cosmos.converter.build_airflow_graph")
def test_converter_uses_cache_dir(
    mock_build_airflow_graph,
    mock_dbt_graph,
    mock_user_config,
    mock_validate_project,
):
    """Tests that DbtGraph and operator and Airflow task args contain expected cache dir ."""
    project_config = ProjectConfig(project_name="fake-project", dbt_project_path="/some/project/path")
    execution_config = ExecutionConfig()
    render_config = RenderConfig(enable_mock_profile=False)

    with DAG("test-id", start_date=datetime(2024, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args={},
        )
    task_args_cache_dir = mock_build_airflow_graph.call_args[1]["task_args"]["cache_dir"]
    dbt_graph_cache_dir = mock_dbt_graph.call_args[1]["cache_dir"]

    assert mock_dbt_graph.call_args.kwargs["cache_identifier"] == "test-id"
    assert task_args_cache_dir == settings.cache_dir / "test-id"
    assert task_args_cache_dir == dbt_graph_cache_dir


@pytest.mark.parametrize(
    "identifier,custom_dir,enabled",
    [
        (None, False, True),
        ("sales.v2", False, True),
        (None, True, True),
        ("sales.v2", True, True),
        ("sales.v2", True, False),
    ],
)
def test_render_config_cache_overrides(tmp_path, monkeypatch, identifier, custom_dir, enabled):
    from cosmos import DbtTaskGroup

    monkeypatch.setattr(settings, "enable_cache", enabled)
    directory = tmp_path / "local" if custom_dir else None
    config = RenderConfig(cache_identifier=identifier, cache_dir=directory)
    with (
        DAG("orders", start_date=datetime(2024, 1, 1)),
        patch("cosmos.converter.DbtGraph.load"),
        patch("cosmos.converter.build_airflow_graph") as build_graph,
    ):
        group = DbtTaskGroup(
            group_id="daily",
            project_config=ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT),
            profile_config=sample_profile_config,
            render_config=config,
        )

    graph = group.dbt_graph
    expected_id = identifier or "orders__daily"
    expected_dir = (directory or settings.cache_dir) / "orders__daily"
    assert graph.cache_key == (f"cosmos_cache__{expected_id}" if enabled else "")
    assert graph.cache_dir == (expected_dir if enabled else None)
    assert build_graph.call_args.kwargs["task_args"]["cache_dir"] == graph.cache_dir
    assert graph.airflow_metadata["dag_id"] == "orders"
    assert graph.airflow_metadata["task_group_id"] == "daily"
    if enabled:
        assert (expected_dir / "target").is_dir()
    else:
        assert not directory.exists()


@pytest.mark.parametrize("custom_root", [False, True])
@patch("cosmos.settings.enable_cache", True)
@patch("cosmos.converter.DbtGraph.load")
def test_dags_share_cache_key_but_keep_separate_partial_parse_files(mock_load, tmp_path, custom_root):
    config = RenderConfig(cache_identifier="sales", cache_dir=tmp_path if custom_root else None)

    def make_graph(dag_id):
        return DbtDag(
            dag_id=dag_id,
            start_date=datetime(2024, 1, 1),
            project_config=ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT),
            profile_config=sample_profile_config,
            render_config=config,
        ).dbt_graph

    daily = make_graph("daily")
    weekly = make_graph("weekly")
    assert daily.cache_key == weekly.cache_key == "cosmos_cache__sales"
    root = tmp_path if custom_root else settings.cache_dir
    assert daily.cache_dir == root / "daily"
    assert weekly.cache_dir == root / "weekly"
    assert daily.airflow_metadata["dag_id"] == "daily"
    assert weekly.airflow_metadata["dag_id"] == "weekly"


def test_dags_reuse_yaml_selectors_with_shared_identifier(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "enable_cache", True)
    monkeypatch.setattr(settings, "enable_cache_dbt_yaml_selectors", True)
    config = RenderConfig(
        load_method=LoadMode.DBT_MANIFEST, selector="staging_models", cache_identifier="sales", cache_dir=tmp_path
    )

    def make_dag(dag_id):
        return DbtDag(
            dag_id=dag_id,
            start_date=datetime(2024, 1, 1),
            project_config=ProjectConfig(
                dbt_project_path=DBT_PROJECTS_PROJ_WITH_DEPS_DIR,
                manifest_path=SAMPLE_DBT_PROJECT / "manifest_selectors.json",
                install_dbt_deps=False,
            ),
            profile_config=sample_profile_config,
            render_config=config,
        )

    with (
        patch("cosmos.dbt.graph._configure_remote_cache_dir", return_value=None),
        patch("cosmos.dbt.graph.Variable") as variable,
    ):
        variable.get.return_value = {}
        daily = make_dag("daily")
        assert variable.set.call_args.args[0] == "cosmos_cache__sales"
        variable.get.return_value = variable.set.call_args.args[1].copy()
        with patch.object(DbtGraph, "parse_yaml_selectors") as parse:
            weekly = make_dag("weekly")
        variable.get.assert_called_with("cosmos_cache__sales", deserialize_json=True)
        parse.assert_not_called()
        variable.set.assert_called_once()
    assert daily.task_ids and set(daily.task_ids) == set(weekly.task_ids)


@patch("cosmos.settings.enable_cache", False)
@patch("cosmos.config.ProjectConfig.validate_project")
@patch("cosmos.converter.validate_initial_user_config")
@patch("cosmos.converter.DbtGraph")
@patch("cosmos.converter.build_airflow_graph")
def test_converter_disable_cache_sets_cache_dir_to_none(
    mock_build_airflow_graph,
    mock_dbt_graph,
    mock_user_config,
    mock_validate_project,
):
    """Tests that DbtGraph and operator and Airflow task args contain expected cache dir."""
    project_config = ProjectConfig(project_name="fake-project", dbt_project_path="/some/project/path")
    execution_config = ExecutionConfig()
    render_config = RenderConfig(enable_mock_profile=False)

    with DAG("test-id", start_date=datetime(2024, 1, 1)) as dag:
        DbtToAirflowConverter(
            dag=dag,
            nodes=nodes,
            project_config=project_config,
            profile_config=sample_profile_config,
            execution_config=execution_config,
            render_config=render_config,
            operator_args={},
        )
    task_args_cache_dir = mock_build_airflow_graph.call_args[1]["task_args"]["cache_dir"]
    dbt_graph_cache_dir = mock_dbt_graph.call_args[1]["cache_dir"]

    assert dbt_graph_cache_dir is None
    assert task_args_cache_dir == dbt_graph_cache_dir


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [
        (ExecutionMode.KUBERNETES, {}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_contains_dbt_graph(mock_load_dbt_graph, execution_mode, operator_args):
    """
    This test validates that DbtToAirflowConverter contains and exposes a DbtGraph instance
    """
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    render_config = RenderConfig(emit_datasets=True)
    profile_config = ProfileConfig(
        profile_name="my_profile_name",
        target_name="my_target_name",
        profiles_yml_filepath=SAMPLE_PROFILE_YML,
    )
    converter = DbtToAirflowConverter(
        dag=DAG("sample_dag", start_date=datetime(2024, 4, 16)),
        nodes=nodes,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args=operator_args,
    )
    assert isinstance(converter.dbt_graph, DbtGraph)


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [
        (ExecutionMode.KUBERNETES, {}),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_contains_tasks_map(mock_load_dbt_graph, execution_mode, operator_args):
    """
    This test validates that DbtToAirflowConverter contains and exposes a tasks map instance
    """
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    render_config = RenderConfig(emit_datasets=True)
    profile_config = ProfileConfig(
        profile_name="my_profile_name",
        target_name="my_target_name",
        profiles_yml_filepath=SAMPLE_PROFILE_YML,
    )
    converter = DbtToAirflowConverter(
        dag=DAG("sample_dag", start_date=datetime(2024, 1, 1)),
        nodes=nodes,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args=operator_args,
    )
    assert isinstance(converter.tasks_map, dict)


sample_model = DbtNode(
    unique_id=f"{DbtResourceType.MODEL}.{SAMPLE_DBT_PROJECT.stem}.sample_model",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=Path("."),
    original_file_path=Path("."),
)
nodes_with_model = {"sample_model": sample_model}


@patch("cosmos.airflow.graph.settings.pre_dbt_fusion", True)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes_with_model)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_creates_model_with_pre_dbt_fusion(mock_load_dbt_graph):
    """
    This test validates that DbtToAirflowConverter contains and exposes a tasks map instance
    """
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig(emit_datasets=True)
    profile_config = ProfileConfig(
        profile_name="my_profile_name",
        target_name="my_target_name",
        profiles_yml_filepath=SAMPLE_PROFILE_YML,
    )

    converter = DbtToAirflowConverter(
        dag=DAG("sample_dag", start_date=datetime(2024, 1, 1)),
        nodes=nodes,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args={},
    )
    assert isinstance(converter.tasks_map, dict)
    assert converter.tasks_map["sample_model"].models == "sample.sample_model"
    assert converter.tasks_map["sample_model"].select is None


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_hash_appended_to_empty_doc_md(mock_load_dbt_graph, mock_hash_func):
    """Test that dbt project hash is appended to DAG doc_md when doc_md is initially empty."""
    mock_hash_func.return_value = "abc123def456"
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1))
    assert dag.doc_md is None  # Initially empty

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="my_profile_name",
        target_name="my_target_name",
        profiles_yml_filepath=SAMPLE_PROFILE_YML,
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    assert dag.doc_md == "**dbt project hash:** `abc123def456`"
    mock_hash_func.assert_called_once()


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_hash_appended_to_existing_doc_md(mock_load_dbt_graph, mock_hash_func):
    """Test that dbt project hash is appended to existing DAG doc_md."""
    mock_hash_func.return_value = "xyz789abc123"
    existing_doc = "This is my existing DAG documentation.\n\nIt has multiple lines."
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1), doc_md=existing_doc)

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    expected_doc = existing_doc + "\n\n**dbt project hash:** `xyz789abc123`"
    assert dag.doc_md == expected_doc
    mock_hash_func.assert_called_once()


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter.logger")
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_hash_error_handling(mock_load_dbt_graph, mock_hash_func, mock_logger):
    """Test that hash creation errors are properly handled and logged."""
    mock_hash_func.side_effect = Exception("File system error")
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1))
    original_doc_md = dag.doc_md  # Should be None

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    # DAG doc_md should remain unchanged when error occurs
    assert dag.doc_md == original_doc_md

    # Error should be logged as warning
    mock_logger.warning.assert_called_once()
    warning_args = mock_logger.warning.call_args[0]
    assert "Failed to append dbt project hash to DAG documentation" in warning_args[0]
    assert "File system error" in str(warning_args[1])


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_hash_with_special_characters(mock_load_dbt_graph, mock_hash_func):
    """Test hash appending works correctly with special characters in existing doc_md."""
    mock_hash_func.return_value = "hash_with_special_chars!@#$%"
    existing_doc = "DAG with **markdown**, `code`, and [links](http://example.com)"
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1), doc_md=existing_doc)

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    expected_doc = existing_doc + "\n\n**dbt project hash:** `hash_with_special_chars!@#$%`"
    assert dag.doc_md == expected_doc


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter.logger")
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_successful_logging(mock_load_dbt_graph, mock_hash_func, mock_logger):
    """Test that successful hash appending is logged at debug level."""
    mock_hash_func.return_value = "test_hash_123"
    dag = DAG("test_dag_logging", start_date=datetime(2024, 1, 1))

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    # Check that the hash logging call was made (there are multiple debug calls now)
    debug_calls = [call.args[0] % call.args[1:] for call in mock_logger.debug.call_args_list if call.args]
    assert any(
        "Appended dbt project hash test_hash_123 to DAG test_dag_logging documentation" in call for call in debug_calls
    )


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter.settings.enable_dag_versioning", False)
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_skipped_when_setting_disabled(mock_load_dbt_graph, mock_hash_func):
    """Test that dbt project hash is not computed or appended when enable_dag_versioning is False."""
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1))
    assert dag.doc_md is None

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="my_profile_name",
        target_name="my_target_name",
        profiles_yml_filepath=SAMPLE_PROFILE_YML,
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    assert dag.doc_md is None
    mock_hash_func.assert_not_called()


def test_calculate_manifest_version_hash_is_content_derived(tmp_path):
    """The hash reflects the manifest's bytes, not its path."""
    manifest_a = tmp_path / "a.json"
    manifest_a.write_bytes(b'{"nodes": {"model.a": {}}}')

    manifest_b = tmp_path / "b.json"
    manifest_b.write_bytes(b'{"nodes": {"model.a": {}}}')

    manifest_c = tmp_path / "c.json"
    manifest_c.write_bytes(b'{"nodes": {"model.b": {}}}')

    assert _calculate_manifest_version_hash(manifest_a) == _calculate_manifest_version_hash(manifest_b)
    assert _calculate_manifest_version_hash(manifest_a) != _calculate_manifest_version_hash(manifest_c)


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_hash_folds_in_manifest_checksum_for_manifest_mode(
    mock_load_dbt_graph, mock_hash_func, tmp_path
):
    """Under LoadMode.DBT_MANIFEST, the manifest's checksum must be folded into the DAG-versioning hash."""
    mock_hash_func.return_value = "folder_hash"
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1))

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    converter = DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )
    hash_without_manifest = dag.doc_md

    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_bytes(b"manifest_v1")
    converter.dbt_graph.load_method = LoadMode.DBT_MANIFEST
    converter.dbt_graph.project.manifest_path = manifest_path
    dag.doc_md = None
    converter._add_dbt_project_hash_to_dag_docs(dag)
    hash_with_manifest_v1 = dag.doc_md

    manifest_path.write_bytes(b"manifest_v2")
    dag.doc_md = None
    converter._add_dbt_project_hash_to_dag_docs(dag)
    hash_with_manifest_v2 = dag.doc_md

    assert hash_without_manifest != hash_with_manifest_v1
    assert hash_with_manifest_v1 != hash_with_manifest_v2


@skipif_airflow_lt_3_dag_doc_hash
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_hash_survives_manifest_checksum_failure(mock_load_dbt_graph, mock_hash_func):
    """A manifest read failure must not drop the folder hash that was already computed."""
    mock_hash_func.return_value = "folder_hash"
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1))

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    converter = DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    converter.dbt_graph.load_method = LoadMode.DBT_MANIFEST
    converter.dbt_graph.project.manifest_path = MagicMock(open=MagicMock(side_effect=OSError("boom")))
    dag.doc_md = None
    converter._add_dbt_project_hash_to_dag_docs(dag)

    assert dag.doc_md is not None
    assert "folder_hash" in dag.doc_md


@pytest.mark.skipif(
    AIRFLOW_VERSION >= Version("3.0.0"),
    reason="Airflow 2.x skips dbt project hash; behavior asserted only on Airflow 2",
)
@patch("cosmos.converter._create_folder_version_hash")
@patch("cosmos.converter.DbtGraph.load")
def test_dag_versioning_skipped_on_airflow_2(mock_load_dbt_graph, mock_hash_func):
    """Hash is only for Airflow 3+ DAG versioning; Airflow 2.x skips hash computation."""
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1), doc_md="Existing docs")
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="my_profile_name",
        target_name="my_target_name",
        profiles_yml_filepath=SAMPLE_PROFILE_YML,
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    assert dag.doc_md == "Existing docs"
    mock_hash_func.assert_not_called()


@patch("cosmos.converter.logger")
@patch("cosmos.converter.DbtGraph.load")
def test_converter_logs_parsing_group_order(mock_load_dbt_graph, mock_logger):
    """Test that the converter logs group start before group end."""
    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    dag = DAG("test_dag", start_date=datetime(2024, 1, 1))

    DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
    )

    # Get all info log calls
    info_calls = [call[0][0] for call in mock_logger.info.call_args_list]

    # Find the indices of group start and end
    group_start_idx = info_calls.index("::group::Cosmos DAG parsing logs")
    group_end_idx = info_calls.index("::endgroup::Cosmos DAG parsing logs")

    # Verify that start comes before end
    assert group_start_idx < group_end_idx


@patch("cosmos.converter.should_emit", return_value=True)
@patch("cosmos.converter.DbtGraph.load")
def test_telemetry_metadata_storage(mock_load_dbt_graph, mock_should_emit):
    """Test that telemetry metadata is stored correctly in DAG params."""
    dag = DAG("test_dag_telemetry", start_date=datetime(2024, 1, 1))

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig()

    _ = DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
    )

    # Verify metadata is stored in dag.params
    assert "__cosmos_telemetry_metadata__" in dag.params
    compressed_metadata = dag.params["__cosmos_telemetry_metadata__"]

    # Verify it's compressed (should be a string)
    assert isinstance(compressed_metadata, str)

    # Decompress to verify the contents
    metadata = _decompress_telemetry_metadata(compressed_metadata)

    # Verify expected metadata keys are present
    assert "used_automatic_load_mode" in metadata
    assert "invocation_mode" in metadata
    assert "install_deps" in metadata
    assert "uses_node_converter" in metadata
    assert "test_behavior" in metadata
    assert "source_behavior" in metadata
    assert "profile_strategy" in metadata
    assert "profile_mapping_class" in metadata
    assert "database" in metadata


@patch("cosmos.converter.Param", side_effect=ParamValidationError("Invalid param"))
@patch("cosmos.converter.should_emit", return_value=True)
@patch("cosmos.converter.DbtGraph.load")
def test_telemetry_metadata_storage_handles_param_validation_error(
    mock_load_dbt_graph, mock_should_emit, mock_param, caplog
):
    """Test that ParamValidationError during telemetry metadata storage is caught and logged as a warning."""
    dag = DAG("test_dag_telemetry_param_error", start_date=datetime(2024, 1, 1))

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig()

    with caplog.at_level(logging.WARNING, logger="cosmos.converter"):
        # Should NOT raise, even though Param raises ParamValidationError
        _ = DbtToAirflowConverter(
            dag=dag,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            render_config=render_config,
        )

    # Verify a warning was logged
    "Failed to store compressed Cosmos telemetry metadata in DAG test_dag_telemetry_param_error params" in caplog.text

    # Verify metadata was NOT stored in dag.params (since the assignment failed)
    assert "__cosmos_telemetry_metadata__" not in dag.params


@patch("cosmos.converter.DbtGraph.load")
@patch("cosmos.converter.should_emit", return_value=False)
def test_telemetry_metadata_not_stored_when_disabled(mock_should_emit, mock_load_dbt_graph):
    """Test that telemetry metadata is NOT stored when telemetry is disabled."""
    dag = DAG("test_dag_telemetry_disabled", start_date=datetime(2024, 1, 1))

    project_config = ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)
    render_config = RenderConfig()

    _ = DbtToAirflowConverter(
        dag=dag,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
    )

    # Verify metadata is NOT stored when telemetry is disabled
    assert "__cosmos_telemetry_metadata__" not in dag.params


@pytest.mark.parametrize(
    "execution_mode, expectation",
    [
        (ExecutionMode.LOCAL, does_not_raise()),
        (ExecutionMode.VIRTUALENV, does_not_raise()),
        (ExecutionMode.AIRFLOW_ASYNC, does_not_raise()),
        (ExecutionMode.DOCKER, pytest.raises(CosmosValueError)),
        (ExecutionMode.KUBERNETES, pytest.raises(CosmosValueError)),
        (ExecutionMode.WATCHER, pytest.raises(CosmosValueError)),
    ],
)
def test_validate_arguments_seed_when_seed_changes_execution_mode(execution_mode, expectation):
    """WHEN_SEED_CHANGES is only allowed for worker-filesystem execution modes."""
    project_config = ProjectConfig(manifest_path=SAMPLE_DBT_MANIFEST, project_name="xubiru")
    render_config = RenderConfig(seed_rendering_behavior=SeedRenderingBehavior.WHEN_SEED_CHANGES)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
    )
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    with expectation:
        validate_arguments(
            execution_config=execution_config,
            profile_config=profile_config,
            project_config=project_config,
            render_config=render_config,
            task_args={},
        )


def _build_altered_jaffle_shop_dag(dag_id, ephemeral_models_as_empty_operator):
    """Render altered_jaffle_shop (which has a customers -> ephemeral_customers -> ephemeral_customers_downstream
    lineage) into a DbtDag by invoking ``dbt ls`` on the project, so tests can inspect the rendered tasks via
    ``dag.tasks_map``."""
    return DbtDag(
        dag_id=dag_id,
        start_date=datetime(2024, 4, 16),
        project_config=ProjectConfig(ALTERED_JAFFLE_SHOP_DBT_PROJECT),
        execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            test_behavior=TestBehavior.NONE,
            emit_datasets=False,
            ephemeral_models_as_empty_operator=ephemeral_models_as_empty_operator,
        ),
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="example_conn",
                profile_args={"schema": "public"},
                disable_event_tracking=True,
            ),
        ),
        operator_args={"install_deps": True},
    )


@pytest.mark.integration
def test_dbt_dag_renders_ephemeral_model_as_empty_operator():
    """By default, an ephemeral model is rendered as an EmptyOperator, and the dependency chain that passes
    through it (customers -> ephemeral_customers -> ephemeral_customers_downstream) is preserved."""
    dag = _build_altered_jaffle_shop_dag("ephemeral_dag", ephemeral_models_as_empty_operator=True)

    ephemeral_task = dag.tasks_map["model.altered_jaffle_shop.ephemeral_customers"]
    downstream_task = dag.tasks_map["model.altered_jaffle_shop.ephemeral_customers_downstream"]
    upstream_task = dag.tasks_map["model.altered_jaffle_shop.customers"]

    # The ephemeral model becomes an EmptyOperator instead of a dbt run task.
    assert isinstance(ephemeral_task, EmptyOperator)
    # The downstream (table) model is still a regular dbt run task.
    assert isinstance(downstream_task, DbtRunLocalOperator)
    # The lineage is preserved through the empty operator: customers >> ephemeral_customers >> downstream.
    assert upstream_task.task_id in ephemeral_task.upstream_task_ids
    assert downstream_task.task_id in ephemeral_task.downstream_task_ids


@pytest.mark.integration
def test_dbt_dag_renders_ephemeral_model_as_dbt_run_when_disabled():
    """With ephemeral_models_as_empty_operator=False, an ephemeral model is rendered as a regular dbt run task."""
    dag = _build_altered_jaffle_shop_dag("ephemeral_dag_disabled", ephemeral_models_as_empty_operator=False)

    ephemeral_task = dag.tasks_map["model.altered_jaffle_shop.ephemeral_customers"]
    assert isinstance(ephemeral_task, DbtRunLocalOperator)
    assert not isinstance(ephemeral_task, EmptyOperator)


@pytest.mark.parametrize(
    "test_behavior,expected_operator_classes",
    [
        pytest.param(TestBehavior.AFTER_EACH, (DbtSourceLocalOperator, DbtTestLocalOperator), id="after-each"),
        pytest.param(TestBehavior.BUILD, (DbtBuildLocalOperator, DbtSourceLocalOperator), id="build"),
        pytest.param(TestBehavior.AFTER_ALL, (DbtSourceLocalOperator, DbtTestLocalOperator), id="after-all"),
    ],
)
def test_dbt_dag_honors_on_warning_callback_from_operator_args(test_behavior, expected_operator_classes):
    """``on_warning_callback`` is a first-class DbtDag argument, but ``operator_args`` is also forwarded to the
    operators, so passing it there is a reasonable mental model. Every rendered operator that supports the
    callback (dbt test, dbt source freshness, dbt build) must receive it.

    See https://github.com/astronomer/astronomer-cosmos/issues/2869.
    """
    on_warning_callback = MagicMock()
    dag = DbtDag(
        dag_id=f"on_warning_callback_{test_behavior.value}",
        start_date=datetime(2024, 4, 16),
        project_config=ProjectConfig(
            dbt_project_path=ALTERED_JAFFLE_SHOP_DBT_PROJECT,
            manifest_path=ALTERED_JAFFLE_SHOP_DBT_PROJECT / "target" / "manifest.json",
        ),
        execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=test_behavior,
            source_rendering_behavior=SourceRenderingBehavior.ALL,
            emit_datasets=False,
        ),
        profile_config=sample_profile_config,
        operator_args={"on_warning_callback": on_warning_callback},
    )
    tasks = [task for task in dag.tasks if isinstance(task, expected_operator_classes)]
    # Every operator type that supports the callback is actually present in the rendered DAG.
    assert {type(task) for task in tasks} == set(expected_operator_classes)
    for task in tasks:
        assert task.on_warning_callback is on_warning_callback, task.task_id


@pytest.mark.parametrize(
    "operator_args, expected_emit_datasets",
    [
        ({}, True),
        ({"emit_datasets": False}, False),
        ({"emit_datasets": "{{ dag_run.run_type != 'backfill' }}"}, "{{ dag_run.run_type != 'backfill' }}"),
    ],
)
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
@patch("cosmos.converter.build_airflow_graph")
def test_operator_args_emit_datasets_overrides_render_config(
    mock_build_airflow_graph, mock_load_dbt_graph, operator_args, expected_emit_datasets
):
    """``emit_datasets`` is resolved at task execution, so ``operator_args`` must win over the
    parse-time ``RenderConfig`` default."""
    DbtToAirflowConverter(
        dag=DAG("sample_dag", start_date=datetime(2024, 4, 16)),
        nodes=nodes,
        project_config=ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT),
        profile_config=ProfileConfig(
            profile_name="my_profile_name",
            target_name="my_target_name",
            profiles_yml_filepath=SAMPLE_PROFILE_YML,
        ),
        execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL),
        render_config=RenderConfig(emit_datasets=True),
        operator_args=operator_args,
    )

    task_args = mock_build_airflow_graph.call_args.kwargs["task_args"]
    assert task_args["emit_datasets"] == expected_emit_datasets


def _convert_with_ai_config(execution_mode, *, ai_config=None, operator_args=None, emit_datasets=True):
    dag = DAG("sample_dag", start_date=datetime(2024, 4, 16))
    DbtToAirflowConverter(
        dag=dag,
        nodes=nodes,
        project_config=ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT.as_posix()),
        profile_config=sample_profile_config,
        execution_config=ExecutionConfig(execution_mode=execution_mode),
        render_config=RenderConfig(emit_datasets=emit_datasets),
        operator_args=operator_args,
        ai_config=ai_config,
    )
    return dag


@pytest.mark.parametrize(
    "execution_mode,operator_args",
    [(ExecutionMode.LOCAL, {}), (ExecutionMode.VIRTUALENV, {"py_requirements": ["dbt-postgres"]})],
)
@pytest.mark.parametrize("ai_config_source", ["argument", "operator_args"])
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_forwards_ai_config_to_the_dbt_tasks(
    mock_load_dbt_graph, ai_config_source, execution_mode, operator_args
):
    """Every dbt task of the supported modes holds the AIConfig, however it was passed."""
    if ai_config_source == "argument":
        dag = _convert_with_ai_config(execution_mode, ai_config=AI_CONFIG, operator_args=operator_args)
    else:
        dag = _convert_with_ai_config(execution_mode, operator_args={**operator_args, "ai_config": AI_CONFIG})

    dbt_tasks = [task for task in dag.tasks if hasattr(task, "ai_config")]
    assert dbt_tasks
    assert all(task.ai_config is AI_CONFIG for task in dbt_tasks)


@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_dbt_task_group_forwards_ai_config_to_its_tasks(mock_load_dbt_graph):
    """``ai_config`` is a converter argument, so ``DbtTaskGroup`` must pass it on and not hand it to ``TaskGroup``."""
    from cosmos import DbtTaskGroup

    with DAG("sample_dag", start_date=datetime(2024, 4, 16)) as dag:
        DbtTaskGroup(
            project_config=ProjectConfig(dbt_project_path=SAMPLE_DBT_PROJECT.as_posix()),
            profile_config=sample_profile_config,
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL),
            ai_config=AI_CONFIG,
        )

    dbt_tasks = [task for task in dag.tasks if hasattr(task, "ai_config")]
    assert dbt_tasks
    assert all(task.ai_config is AI_CONFIG for task in dbt_tasks)


@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_without_ai_config_leaves_the_tasks_unconfigured(mock_load_dbt_graph):
    dag = _convert_with_ai_config(ExecutionMode.LOCAL)

    dbt_tasks = [task for task in dag.tasks if hasattr(task, "ai_config")]
    assert dbt_tasks
    assert all(task.ai_config is None for task in dbt_tasks)


@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_rejects_ai_config_set_as_argument_and_in_operator_args(mock_load_dbt_graph):
    with pytest.raises(CosmosValueError, match="both as an argument and in operator_args"):
        _convert_with_ai_config(ExecutionMode.LOCAL, ai_config=AI_CONFIG, operator_args={"ai_config": AI_CONFIG})


@pytest.mark.parametrize("ai_config_source", ["argument", "operator_args"])
@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_accepts_a_disabled_ai_config_in_an_unsupported_execution_mode(mock_load_dbt_graph, ai_config_source):
    """An ``AIConfig`` that does not diagnose is harmless anywhere: those operators just don't receive it."""
    disabled = AIConfig(llm_conn_id="my_llm_conn")
    operator_args = {"image": "sample-image"}
    if ai_config_source == "argument":
        dag = _convert_with_ai_config(ExecutionMode.KUBERNETES, ai_config=disabled, operator_args=operator_args)
    else:
        dag = _convert_with_ai_config(ExecutionMode.KUBERNETES, operator_args={**operator_args, "ai_config": disabled})

    assert dag.tasks
    assert not any(hasattr(task, "ai_config") for task in dag.tasks)


@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_converter_rejects_ai_config_in_operator_args_for_unsupported_execution_mode(mock_load_dbt_graph):
    with pytest.raises(CosmosValueError, match="only supported with"):
        _convert_with_ai_config(
            ExecutionMode.KUBERNETES, operator_args={"ai_config": AI_CONFIG, "image": "sample-image"}
        )


@patch("cosmos.converter.DbtGraph.filtered_nodes", nodes)
@patch("cosmos.converter.DbtGraph.load")
def test_dag_with_ai_config_and_a_custom_output_type_serializes(mock_load_dbt_graph):
    """``AIConfig`` is an operator argument that is not serialized: Airflow must keep serializing the DAG."""
    from pydantic import BaseModel

    class Diagnosis(BaseModel):
        summary: str

    ai_config = AIConfig(
        llm_conn_id="my_llm_conn",
        diagnose_on_failure=True,
        diagnosis_output_type=Diagnosis,
        redactor=lambda text: text,
    )
    # No dataset outlets: serializing those looks up dataset aliases in the metadata DB, which unit tests don't have.
    dag = _convert_with_ai_config(ExecutionMode.LOCAL, ai_config=ai_config, emit_datasets=False)

    import json

    try:
        from airflow.serialization.serialized_objects import DagSerialization as Serializer  # Airflow 3.2+
    except ImportError:
        from airflow.serialization.serialized_objects import SerializedDAG as Serializer

    payload = json.loads(json.dumps(Serializer.to_dict(dag)))

    assert len(payload["dag"]["tasks"]) == len(dag.tasks)
    assert "ai_config" not in json.dumps(payload)
    assert "my_llm_conn" not in json.dumps(payload)
