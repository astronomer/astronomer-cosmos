from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

try:
    from airflow.sdk.definitions.context import Context
except ImportError:
    from airflow.utils.context import Context

from pendulum import datetime

from cosmos.config import ExecutionConfig
from cosmos.constants import ExecutionMode
from cosmos.operators.aws_ecs import (
    DbtAwsEcsBaseOperator,
    DbtBuildAwsEcsOperator,
    DbtLSAwsEcsOperator,
    DbtRunAwsEcsOperator,
    DbtRunOperationAwsEcsOperator,
    DbtSeedAwsEcsOperator,
    DbtSnapshotAwsEcsOperator,
    DbtSourceAwsEcsOperator,
    DbtTestAwsEcsOperator,
)


class ConcreteDbtAwsEcsOperator(DbtAwsEcsBaseOperator):
    base_cmd = ["cmd"]


def test_dbt_aws_ecs_operator_add_global_flags() -> None:
    """
    Check if global flags are added correctly.
    """
    dbt_base_operator = ConcreteDbtAwsEcsOperator(
        task_id="my-task",
        aws_conn_id="my-aws-conn-id",
        cluster="my-ecs-cluster",
        task_definition="my-dbt-task-definition",
        container_name="my-dbt-container-name",
        project_dir="my/dir",
        vars={
            "start_time": "{{ data_interval_start.strftime('%Y%m%d%H%M%S') }}",
            "end_time": "{{ data_interval_end.strftime('%Y%m%d%H%M%S') }}",
        },
        no_version_check=True,
    )
    assert dbt_base_operator.add_global_flags() == [
        "--vars",
        "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
        "--no-version-check",
    ]


@patch("cosmos.operators.base.context_to_airflow_vars")
def test_dbt_aws_ecs_operator_get_env(p_context_to_airflow_vars: MagicMock) -> None:
    """
    If an end user passes in a variable via the context that is also a global flag, validate that the both are kept
    """
    dbt_base_operator = ConcreteDbtAwsEcsOperator(
        task_id="my-task",
        aws_conn_id="my-aws-conn-id",
        cluster="my-ecs-cluster",
        task_definition="my-dbt-task-definition",
        container_name="my-dbt-container-name",
        project_dir="my/dir",
    )
    dbt_base_operator.env = {
        "start_date": "20220101",
        "end_date": "20220102",
        "some_path": Path(__file__),
        "retries": 3,
        ("tuple", "key"): "some_value",
    }
    p_context_to_airflow_vars.return_value = {"START_DATE": "2023-02-15 12:30:00"}
    env = dbt_base_operator.get_env(
        Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    expected_env = {
        "start_date": "20220101",
        "end_date": "20220102",
        "some_path": Path(__file__),
        "START_DATE": "2023-02-15 12:30:00",
    }
    assert env == expected_env


@patch("cosmos.operators.base.context_to_airflow_vars")
def test_dbt_aws_ecs_operator_check_environment_variables(
    p_context_to_airflow_vars: MagicMock,
) -> None:
    """
    If an end user passes in a variable via the context that is also a global flag, validate that the both are kept
    """
    dbt_base_operator = ConcreteDbtAwsEcsOperator(
        task_id="my-task",
        aws_conn_id="my-aws-conn-id",
        cluster="my-ecs-cluster",
        task_definition="my-dbt-task-definition",
        container_name="my-dbt-container-name",
        project_dir="my/dir",
        environment_variables={"FOO": "BAR"},
    )
    dbt_base_operator.env = {
        "start_date": "20220101",
        "end_date": "20220102",
        "some_path": Path(__file__),
        "retries": 3,
        "FOO": "foo",
        ("tuple", "key"): "some_value",
    }
    expected_env = {"start_date": "20220101", "end_date": "20220102", "some_path": Path(__file__), "FOO": "BAR"}
    dbt_base_operator.build_command(context=MagicMock())

    assert dbt_base_operator.environment_variables == expected_env


base_kwargs = {
    "task_id": "my-task",
    "aws_conn_id": "my-aws-conn-id",
    "cluster": "my-ecs-cluster",
    "task_definition": "my-dbt-task-definition",
    "container_name": "my-dbt-container-name",
    "environment_variables": {"FOO": "BAR", "OTHER_FOO": "OTHER_BAR"},
    "project_dir": "my/dir",
    "vars": {
        "start_time": "{{ data_interval_start.strftime('%Y%m%d%H%M%S') }}",
        "end_time": "{{ data_interval_end.strftime('%Y%m%d%H%M%S') }}",
    },
    "no_version_check": True,
}

result_map = {
    "ls": DbtLSAwsEcsOperator(**base_kwargs),
    "run": DbtRunAwsEcsOperator(**base_kwargs),
    "test": DbtTestAwsEcsOperator(**base_kwargs),
    "source": DbtSourceAwsEcsOperator(**base_kwargs),
    "seed": DbtSeedAwsEcsOperator(**base_kwargs),
    "build": DbtBuildAwsEcsOperator(**base_kwargs),
    "snapshot": DbtSnapshotAwsEcsOperator(**base_kwargs),
    "run-operation": DbtRunOperationAwsEcsOperator(macro_name="some-macro", **base_kwargs),
}


def test_dbt_aws_ecs_build_command():
    """
    Check whether the dbt command is built correctly.
    """
    for command_name, command_operator in result_map.items():
        command_operator.build_command(context=MagicMock(), cmd_flags=MagicMock())
        if command_name not in {"run-operation", "source"}:
            assert command_operator.command == [
                "dbt",
                command_name,
                "--vars",
                "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
                "--no-version-check",
            ]
        elif command_name == "source":
            assert command_operator.command == [
                "dbt",
                command_name,
                "freshness",
                "--vars",
                "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
                "--no-version-check",
            ]
        else:
            assert command_operator.command == [
                "dbt",
                command_name,
                "some-macro",
                "--vars",
                "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
                "--no-version-check",
            ]


@pytest.mark.parametrize("executable", ["/app/.venv/bin/dbt-ol", Path("/container/bin/dbt")])
def test_custom_dbt_executable(executable):
    operator = DbtRunAwsEcsOperator(dbt_executable_path=executable, **base_kwargs)
    operator.build_command(context=MagicMock())

    assert operator.overrides["containerOverrides"][0]["command"][0] == str(executable)


@pytest.mark.parametrize("executable", ["/host/bin/dbt", Path("/host/bin/dbt"), "", None])
def test_default_dbt_executable(executable):
    with patch("cosmos.dbt.executable.shutil.which", return_value="/host/bin/dbt"):
        operator = DbtRunAwsEcsOperator(dbt_executable_path=executable, **base_kwargs)
        operator.build_command(context=MagicMock())

    assert operator.overrides["containerOverrides"][0]["command"][0] == "dbt"


def test_default_dbt_executable_when_worker_path_changes():
    with patch("cosmos.dbt.executable.shutil.which", return_value="/parse-host/bin/dbt"):
        config = ExecutionConfig(execution_mode=ExecutionMode.AWS_ECS)
        operator = DbtRunAwsEcsOperator(dbt_executable_path=config.dbt_executable_path, **base_kwargs)

    with patch("cosmos.dbt.executable.shutil.which", return_value=None):
        operator.build_command(context=MagicMock())

    assert operator.overrides["containerOverrides"][0]["command"][0] == "dbt"


def test_dbt_aes_ecs_overrides_parameter():
    """
    Check whether overrides parameter passed on to EcsRunTaskOperator is built correctly.
    """

    run_operator = DbtRunAwsEcsOperator(**base_kwargs)
    run_operator.build_command(context=MagicMock(), cmd_flags=MagicMock())

    actual_overrides = run_operator.overrides

    assert "containerOverrides" in actual_overrides
    actual_container_overrides = actual_overrides["containerOverrides"][0]
    assert actual_container_overrides["name"] == "my-dbt-container-name"
    assert isinstance(actual_container_overrides["command"], list), "`command` should be of type list"

    assert "environment" in actual_container_overrides
    actual_env = actual_container_overrides["environment"]

    expected_env_vars = [{"name": "FOO", "value": "BAR"}, {"name": "OTHER_FOO", "value": "OTHER_BAR"}]

    for expected_env_var in expected_env_vars:
        assert expected_env_var in actual_env


@patch("cosmos.operators.aws_ecs.EcsRunTaskOperator.execute")
def test_dbt_aws_ecs_build_and_run_cmd(mock_execute):
    """
    Check that building methods run correctly.
    """

    dbt_base_operator = ConcreteDbtAwsEcsOperator(
        task_id="my-task",
        aws_conn_id="my-aws-conn-id",
        cluster="my-ecs-cluster",
        task_definition="my-dbt-task-definition",
        container_name="my-dbt-container-name",
        project_dir="my/dir",
        environment_variables={"FOO": "BAR"},
    )
    mock_build_command = MagicMock()
    dbt_base_operator.build_command = mock_build_command

    mock_context = MagicMock()
    dbt_base_operator.build_and_run_cmd(context=mock_context)

    mock_build_command.assert_called_with(mock_context, None)
    mock_execute.assert_called_once_with(dbt_base_operator, mock_context)


@patch("cosmos.operators.aws_ecs.EcsRunTaskOperator.execute")
def test_build_and_run_cmd_invokes_interceptors(mock_ecs_execute):
    """
    Test that build_and_run_cmd calls interceptors before build_command and that modified vars/env are used.
    """
    context = {"run_id": "test_run", "data_interval_start": MagicMock(), "data_interval_end": MagicMock()}
    interceptor_mock = MagicMock()

    def interceptor_modify_vars_and_env(ctx, task):
        interceptor_mock(ctx, task)
        task.vars = {"new_var": "new_var_value"}
        task.env = {"NEW_ENV_VAR": "new_env_var_value"}

    operator = ConcreteDbtAwsEcsOperator(
        task_id="my-task",
        aws_conn_id="my-aws-conn-id",
        cluster="my-ecs-cluster",
        task_definition="my-dbt-task-definition",
        container_name="my-dbt-container-name",
        project_dir="my/dir",
        vars=None,
        env=None,
        interceptors=[interceptor_modify_vars_and_env],
    )

    operator.build_and_run_cmd(context=context)

    interceptor_mock.assert_called_once_with(context, operator)
    assert operator.vars == {"new_var": "new_var_value"}
    assert operator.env == {"NEW_ENV_VAR": "new_env_var_value"}

    assert "--vars" in operator.command
    vars_idx = operator.command.index("--vars")
    assert "new_var: new_var_value" in operator.command[vars_idx + 1]
    assert operator.environment_variables.get("NEW_ENV_VAR") == "new_env_var_value"
