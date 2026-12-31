import base64
import json
import logging
import mimetypes
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import zlib
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, MagicMock, PropertyMock, call, mock_open, patch
from urllib.parse import urlparse

import attrs
import jinja2
import pytest
from airflow import DAG
from airflow import __version__ as airflow_version
from airflow.exceptions import AirflowException, AirflowSkipException, AirflowTaskTimeout

try:  # For Airflow 3
    from airflow.providers.standard.hooks.subprocess import SubprocessResult
except ImportError:  # For Airflow 2
    from airflow.hooks.subprocess import SubprocessResult
from airflow.models.taskinstance import TaskInstance

try:
    from airflow.sdk.definitions.context import Context
except ImportError:
    from airflow.utils.context import Context

from airflow.utils.state import DagRunState
from packaging import version
from pendulum import datetime

import cosmos.dbt.runner as dbt_runner
from cosmos import DbtDag, DbtTaskGroup, ProjectConfig, RenderConfig, cache
from cosmos.config import AIConfig, ProfileConfig
from cosmos.constants import InvocationMode
from cosmos.dbt.parser.output import (
    parse_number_of_warnings_subprocess,
)
from cosmos.exceptions import CosmosDbtRunError, CosmosValueError
from cosmos.hooks.subprocess import FullOutputSubprocessResult
from cosmos.operators.local import (
    AbstractDbtLocalBase,
    Asset,
    DbtBuildLocalOperator,
    DbtCloneLocalOperator,
    DbtCompileLocalOperator,
    DbtDocsAzureStorageLocalOperator,
    DbtDocsGCSLocalOperator,
    DbtDocsLocalOperator,
    DbtDocsS3LocalOperator,
    DbtLocalBaseOperator,
    DbtLSLocalOperator,
    DbtRunLocalOperator,
    DbtRunOperationLocalOperator,
    DbtSeedLocalOperator,
    DbtSnapshotLocalOperator,
    DbtSourceLocalOperator,
    DbtTestLocalOperator,
    _read_target_sources_json,
)
from cosmos.operators.watcher import DbtConsumerWatcherSensor
from cosmos.profiles import PostgresUserPasswordProfileMapping
from tests.conftest import make_task_instance
from tests.utils import new_test_dag
from tests.utils import test_dag as run_test_dag

DBT_PROJ_DIR = Path(__file__).parent.parent.parent / "dev/dags/dbt/jaffle_shop"
MULTI_FOLDER_DBT_PROJ_DIR = Path(__file__).parent.parent.parent / "dev/dags/dbt/multi_folder"
MINI_DBT_PROJ_DIR = Path(__file__).parent.parent / "sample/mini"
MINI_DBT_PROJ_DIR_FAILING_SCHEMA = MINI_DBT_PROJ_DIR / "schema_failing_test.yml"
MINI_DBT_PROJ_PROFILE = MINI_DBT_PROJ_DIR / "profiles.yml"

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=MagicMock(),
)

real_profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="example_conn",
        profile_args={"schema": "public"},
    ),
)

mini_profile_config = ProfileConfig(profile_name="mini", target_name="dev", profiles_yml_filepath=MINI_DBT_PROJ_PROFILE)

multi_folder_profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="example_conn",
        profile_args={"schema": "public"},
        disable_event_tracking=True,
    ),
)


@pytest.fixture
def failing_test_dbt_project(tmp_path):
    tmp_dir = tempfile.TemporaryDirectory()
    tmp_dir_path = Path(tmp_dir.name) / "mini"
    shutil.copytree(MINI_DBT_PROJ_DIR, tmp_dir_path)
    target_schema = tmp_dir_path / "models/schema.yml"
    target_schema.exists() and os.remove(target_schema)
    shutil.copy(MINI_DBT_PROJ_DIR_FAILING_SCHEMA, target_schema)
    yield tmp_dir_path
    tmp_dir.cleanup()


@pytest.fixture
def failing_error_test_dbt_project(failing_test_dbt_project):
    """Same as ``failing_test_dbt_project``, but the failing test has ``severity: error``."""
    schema = failing_test_dbt_project / "models/schema.yml"
    schema.write_text(schema.read_text().replace("severity: warn", "severity: error").replace("warn_if", "error_if"))
    return failing_test_dbt_project


class ConcreteDbtLocalBaseOperator(DbtLocalBaseOperator):
    base_cmd = ["cmd"]


def test_install_deps_in_empty_dir_becomes_false(tmpdir):
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=tmpdir, install_deps=True
    )
    assert not dbt_base_operator.install_deps
    assert not dbt_base_operator._should_install_deps()


def test_install_deps_is_a_template_field():
    """``install_deps`` must be a template field so users can pass Jinja-templated values
    (e.g. ``"{{ params.install_deps }}"``)."""
    assert "install_deps" in DbtLocalBaseOperator.template_fields


@pytest.mark.parametrize(
    "rendered_value, expected",
    [
        (True, True),
        (False, False),
        ("True", True),
        ("true", True),
        ("1", True),
        ("False", False),
        ("false", False),
        ("0", False),
    ],
)
def test_should_install_deps_resolves_rendered_template_value(rendered_value, expected):
    """After Airflow renders ``install_deps`` from a Jinja template, it can be either a real bool
    (``render_template_as_native_obj=True``) or a bool-like string (default). ``_should_install_deps``
    must normalize both to a real bool."""
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=DBT_PROJ_DIR, install_deps=True
    )
    # Simulate Airflow having rendered the templated field on the operator instance.
    dbt_base_operator.install_deps = rendered_value
    assert dbt_base_operator._should_install_deps() is expected


def test_should_install_deps_false_when_no_dependencies_file(tmpdir):
    """If the project has no packages.yml / dependencies.yml, ``dbt deps`` is never run regardless of
    the (possibly templated) ``install_deps`` value."""
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=tmpdir, install_deps="{{ params.install_deps }}"
    )
    # Even with a "truthy" string value at runtime, no deps file means we skip.
    dbt_base_operator.install_deps = "True"
    assert dbt_base_operator._should_install_deps() is False


def test_install_deps_preserves_template_string_when_dependencies_file_exists():
    """When a dependencies file is present, the operator must preserve the raw template string so
    Airflow can render it at task execution time."""
    template = "{{ params.install_deps }}"
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=DBT_PROJ_DIR, install_deps=template
    )
    assert dbt_base_operator.install_deps == template


@patch("cosmos.operators.local.has_non_empty_dependencies_file")
def test_install_deps_false_skips_dependencies_file_probe(mock_has_deps_file):
    """When ``install_deps`` is explicitly False, the dependencies-file probe must be skipped to avoid
    extra per-task filesystem I/O during DAG parsing."""
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=DBT_PROJ_DIR, install_deps=False
    )
    mock_has_deps_file.assert_not_called()
    assert dbt_base_operator._should_install_deps() is False


@pytest.mark.parametrize("field", ["compiled_sql", "freshness"])
def test_dbt_local_operator_rejects_output_only_template_fields(field):
    """``compiled_sql`` and ``freshness`` are populated by Cosmos at runtime.

    Passing them via ``operator_args`` (i.e. as kwargs to the operator) used to
    be silently overwritten in ``__init__``; we now fail fast at instantiation
    with a clear error so the misuse is caught immediately.
    """
    with pytest.raises(CosmosValueError, match=field):
        ConcreteDbtLocalBaseOperator(
            profile_config=profile_config,
            task_id="my-task",
            project_dir="my/dir",
            **{field: "value-the-user-tried-to-set"},
        )


def test_dbt_local_operator_rejects_multiple_output_only_template_fields():
    """When both forbidden fields are passed, the error names both of them."""
    with pytest.raises(CosmosValueError) as excinfo:
        ConcreteDbtLocalBaseOperator(
            profile_config=profile_config,
            task_id="my-task",
            project_dir="my/dir",
            compiled_sql="x",
            freshness="y",
        )
    message = str(excinfo.value)
    assert "compiled_sql" in message
    assert "freshness" in message


def test_dbt_base_operator_add_global_flags() -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        vars={
            "start_time": "{{ data_interval_start.strftime('%Y%m%d%H%M%S') }}",
            "end_time": "{{ data_interval_end.strftime('%Y%m%d%H%M%S') }}",
        },
        no_version_check=True,
        select=["my_first_model", "my_second_model"],
    )
    assert dbt_base_operator.add_global_flags() == [
        "--select",
        "my_first_model my_second_model",
        "--vars",
        "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
        "--no-version-check",
    ]


def test_dbt_local_operator_append_env_is_true_by_default() -> None:
    dbt_local_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        vars={
            "start_time": "{{ data_interval_start.strftime('%Y%m%d%H%M%S') }}",
            "end_time": "{{ data_interval_end.strftime('%Y%m%d%H%M%S') }}",
        },
        no_version_check=True,
        select=["my_first_model", "my_second_model"],
    )

    assert dbt_local_operator.append_env == True


def test_dbt_base_operator_add_user_supplied_flags() -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        dbt_cmd_flags=["--full-refresh"],
    )

    cmd, _ = dbt_base_operator.build_cmd(
        Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    assert cmd[-2] == "cmd"
    assert cmd[-1] == "--full-refresh"


def test_dbt_base_operator_add_user_supplied_global_flags() -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        dbt_cmd_global_flags=["--cache-selected-only"],
    )

    cmd, _ = dbt_base_operator.build_cmd(
        Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    assert cmd[-2] == "--cache-selected-only"
    assert cmd[-1] == "cmd"


@pytest.mark.parametrize(
    "invocation_mode, invoke_dbt_method, handle_exception_method",
    [
        (InvocationMode.SUBPROCESS, "run_subprocess", "handle_exception_subprocess"),
        (InvocationMode.DBT_RUNNER, "run_dbt_runner", "handle_exception_dbt_runner"),
    ],
)
def test_dbt_base_operator_set_invocation_methods(invocation_mode, invoke_dbt_method, handle_exception_method):
    """Tests that the right methods are mapped to DbtLocalBaseOperator.invoke_dbt and
    DbtLocalBaseOperator.handle_exception when a known invocation mode passed.
    """
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir="my/dir", invocation_mode=invocation_mode
    )
    assert dbt_base_operator.invoke_dbt.__name__ == invoke_dbt_method
    assert dbt_base_operator.handle_exception.__name__ == handle_exception_method


def test_dbt_base_operator_invalid_invocation_mode():
    """Tests that an invalid invocation_mode raises a ValueError when invoke_dbt or handle_exception is accessed."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
    )
    operator.invocation_mode = "invalid_mode"

    with pytest.raises(ValueError, match="Invalid invocation mode: invalid_mode"):
        _ = operator.invoke_dbt

    with pytest.raises(ValueError, match="Invalid invocation mode: invalid_mode"):
        _ = operator.handle_exception


@pytest.mark.parametrize(
    "can_import_dbt, invoke_dbt_method, handle_exception_method",
    [
        (False, "run_subprocess", "handle_exception_subprocess"),
        (True, "run_dbt_runner", "handle_exception_dbt_runner"),
    ],
)
def test_dbt_base_operator_discover_invocation_mode(can_import_dbt, invoke_dbt_method, handle_exception_method):
    """Tests that the right methods are mapped to DbtLocalBaseOperator.invoke_dbt and
    DbtLocalBaseOperator.handle_exception if dbt can be imported or not.
    """
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir="my/dir"
    )
    with patch.dict(sys.modules, {"dbt.cli.main": MagicMock()} if can_import_dbt else {"dbt.cli.main": None}):
        dbt_base_operator = ConcreteDbtLocalBaseOperator(
            profile_config=profile_config, task_id="my-task", project_dir="my/dir"
        )
        dbt_base_operator._discover_invocation_mode()
        assert dbt_base_operator.invocation_mode == (
            InvocationMode.DBT_RUNNER if can_import_dbt else InvocationMode.SUBPROCESS
        )
        assert dbt_base_operator.invoke_dbt.__name__ == invoke_dbt_method
        assert dbt_base_operator.handle_exception.__name__ == handle_exception_method


@pytest.mark.parametrize(
    "indirect_selection_type",
    [None, "cautious", "buildable", "empty"],
)
def test_dbt_base_operator_use_indirect_selection(indirect_selection_type) -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        indirect_selection=indirect_selection_type,
    )

    cmd, _ = dbt_base_operator.build_cmd(
        Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    if indirect_selection_type:
        assert cmd[-2] == "--indirect-selection"
        assert cmd[-1] == indirect_selection_type
    else:
        assert cmd[0].endswith("dbt")
        assert cmd[1] == "cmd"


def test_dbt_base_operator_run_dbt_runner_cannot_import():
    """Tests that the right error message is raised if dbtRunner cannot be imported."""
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        invocation_mode=InvocationMode.DBT_RUNNER,
    )
    expected_error_message = "Could not import dbt core. Ensure that dbt-core is installed and available in the environment where the operator is running."
    with patch.dict(sys.modules, {"dbt.cli.main": None}):
        with pytest.raises(CosmosDbtRunError, match=expected_error_message):
            dbt_base_operator.run_dbt_runner(command=["cmd"], env={}, cwd="some-project")


@patch("cosmos.dbt.project.os.environ")
@patch("cosmos.dbt.project.os.chdir")
def test_dbt_base_operator_run_dbt_runner(mock_chdir, mock_environ):
    """Tests that dbtRunner.invoke() is called with the expected cli args, that the
    cwd is changed to the expected directory, and env variables are set."""
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        invocation_mode=InvocationMode.DBT_RUNNER,
    )
    full_dbt_cmd = ["dbt", "run", "some_model"]
    env_vars = {"VAR1": "value1", "VAR2": "value2"}

    mock_dbt = MagicMock()
    with patch.dict(sys.modules, {"dbt.cli.main": mock_dbt}):
        dbt_base_operator.run_dbt_runner(command=full_dbt_cmd, env=env_vars, cwd="some-dir")

    mock_dbt_runner = mock_dbt.dbtRunner.return_value
    expected_cli_args = ["run", "some_model"]
    # Assert dbtRunner.invoke was called with the expected cli args
    assert mock_dbt_runner.invoke.call_count == 1
    assert mock_dbt_runner.invoke.call_args[0][0] == expected_cli_args
    # Assert cwd was changed to the expected directory
    assert mock_chdir.call_count == 2
    assert mock_chdir.call_args_list[0][0][0] == "some-dir"
    # Assert env variables were updated
    assert mock_environ.update.call_count == 1
    assert mock_environ.update.call_args[0][0] == env_vars


def test_run_subprocess_strips_dags_folder_from_pythonpath(tmp_path):
    """run_subprocess must strip the Airflow DAGs folder from the subprocess's PYTHONPATH so dbt's
    dbt_* plugin discovery does not import (and crash on) DAG files.
    See https://github.com/astronomer/astronomer-cosmos/issues/1673"""
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
    )
    mock_hook = MagicMock()
    dbt_base_operator.subprocess_hook = mock_hook

    dags_folder = str(tmp_path)
    other_entry = "/usr/local/astronomer-cosmos"
    env = {"PYTHONPATH": os.pathsep.join([other_entry, dags_folder])}

    with patch("airflow.settings.DAGS_FOLDER", dags_folder):
        dbt_base_operator.run_subprocess(command=["dbt", "run"], env=env, cwd="some-dir")

    passed_env = mock_hook.run_command.call_args.kwargs["env"]
    assert passed_env["PYTHONPATH"] == other_entry
    # the caller's env dict must not be mutated in place
    assert env["PYTHONPATH"] == os.pathsep.join([other_entry, dags_folder])


@pytest.mark.parametrize(
    ["skip_exception", "exception_code_returned", "expected_exception"],
    [
        (99, 99, AirflowSkipException),
        (80, 99, AirflowException),
        (None, 0, None),
    ],
    ids=[
        "Exception matches skip exception, airflow skip raised",
        "Exception does not match skip exception, airflow exception raised",
        "No exception raised",
    ],
)
def test_dbt_base_operator_exception_handling_subprocess(
    skip_exception, exception_code_returned, expected_exception
) -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        invocation_mode=InvocationMode.SUBPROCESS,
    )
    if expected_exception:
        with pytest.raises(expected_exception):
            dbt_base_operator.handle_exception(SubprocessResult(exception_code_returned, None))
    else:
        dbt_base_operator.handle_exception(SubprocessResult(exception_code_returned, None))


def test_dbt_base_operator_handle_exception_dbt_runner_unhandled_error():
    """Tests that an AirflowException is raised if the dbtRunner result is not successful with an unhandled error."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=MagicMock(),
        task_id="my-task",
        project_dir="my/dir",
    )
    result = MagicMock()
    result.success = False
    result.exception = "some exception"
    expected_error_message = "dbt invocation did not complete with unhandled error: some exception"

    with pytest.raises(CosmosDbtRunError, match=expected_error_message):
        operator.handle_exception_dbt_runner(result)


@patch("cosmos.dbt.runner.extract_message_by_status", return_value=(["node1", "node2"], ["error1", "error2"]))
def test_dbt_base_operator_handle_exception_dbt_runner_handled_error(mock_extract_dbt_runner_issues):
    """Tests that an AirflowException is raised if the dbtRunner result is not successful and with handled errors."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=MagicMock(),
        task_id="my-task",
        project_dir="my/dir",
    )
    result = MagicMock()
    result.success = False
    result.exception = None

    expected_error_message = "dbt invocation completed with errors: node1: error1\nnode2: error2"

    with pytest.raises(CosmosDbtRunError, match=expected_error_message):
        operator.handle_exception_dbt_runner(result)

    mock_extract_dbt_runner_issues.assert_called_once()


@patch("cosmos.operators.base.context_to_airflow_vars")
def test_dbt_base_operator_get_env(p_context_to_airflow_vars: MagicMock) -> None:
    """
    If an end user passes in a
    """
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir="my/dir", append_env=False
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


@patch("cosmos.operators.local.extract_log_issues")
def test_dbt_test_local_operator_invocation_mode_methods(mock_extract_log_issues):
    # test subprocess invocation mode
    operator = DbtTestLocalOperator(
        profile_config=profile_config,
        invocation_mode=InvocationMode.SUBPROCESS,
        task_id="my-task",
        project_dir="my/dir",
    )
    operator._set_test_result_parsing_methods()
    assert operator.parse_number_of_warnings == parse_number_of_warnings_subprocess
    result = MagicMock(full_output="some output")
    operator.extract_issues(result)
    mock_extract_log_issues.assert_called_once_with("some output")

    # test dbt runner invocation mode
    operator = DbtTestLocalOperator(
        profile_config=profile_config,
        invocation_mode=InvocationMode.DBT_RUNNER,
        task_id="my-task",
        project_dir="my/dir",
    )
    operator._set_test_result_parsing_methods()
    assert operator.extract_issues == dbt_runner.extract_message_by_status
    assert operator.parse_number_of_warnings == dbt_runner.parse_number_of_warnings


def _emitted_dataset_alias_names() -> set[str]:
    """Names of the dataset aliases attached to a dataset in the Airflow 2 metadata database."""
    from airflow.models.dataset import DatasetModel
    from airflow.utils.session import create_session

    with create_session() as session:
        return {alias.name for dataset in session.query(DatasetModel).all() for alias in dataset.aliases}


@pytest.mark.skipif(version.parse(airflow_version).major >= 3, reason="This test is specific for Airflow 2")
@pytest.mark.integration
def test_run_operator_dataset_inlets_and_outlets_airflow2(caplog):
    try:
        from airflow.models.asset import AssetAliasModel
    except ModuleNotFoundError:
        from airflow.models.dataset import DatasetAliasModel as AssetAliasModel

    with DAG("test_id_1", start_date=datetime(2022, 1, 1)) as dag:
        seed_operator = DbtSeedLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="seed",
            dag=dag,
            emit_datasets=False,
            dbt_cmd_flags=["--select", "raw_customers"],
            install_deps=True,
            append_env=True,
        )
        run_operator = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="run",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
        )
        test_operator = DbtTestLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="test",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
        )
        seed_operator >> run_operator >> test_operator

    assert seed_operator.outlets == []  # because emit_datasets=False,
    assert run_operator.outlets == [AssetAliasModel(name="test_id_1__run")]
    assert test_operator.outlets == [AssetAliasModel(name="test_id_1__test")]

    # On Airflow 2, dag.test() does not sync the DAG, so the DatasetAlias of the tasks has no row in the database yet
    # and the first dataset a task emits fails to flush (https://github.com/apache/airflow/issues/42495).
    dag.sync_to_db()
    new_test_dag(dag)

    # Only the run task emits a dataset: dbt test produces no model to track.
    assert "test_id_1__run" in _emitted_dataset_alias_names()


@pytest.mark.skipif(version.parse(airflow_version).major >= 3, reason="This test is specific for Airflow 2")
@pytest.mark.integration
def test_run_operator_dataset_manual_outlets_airflow2(caplog):
    from airflow.datasets import Dataset, DatasetAlias
    from airflow.models.dataset import DatasetAliasModel

    with DAG("test_id_1", start_date=datetime(2022, 1, 1)) as dag:
        seed_operator = DbtSeedLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="seed",
            dag=dag,
            emit_datasets=False,
            dbt_cmd_flags=["--select", "raw_customers"],
            install_deps=True,
            append_env=True,
        )

        run_operator_dataset = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="run_operator_dataset",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
            outlets=[Dataset(uri="manual_outlet__run_dataset")],
        )

        run_operator_alias = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="run_operator_alias",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
            outlets=[DatasetAlias(name="manual_outlet__run_alias")],
        )

        run_operator_alias_model = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="run_operator_alias_model",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
            outlets=[DatasetAliasModel(name="manual_outlet__run_alias_model")],
        )

        test_operator = DbtTestLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="test",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
        )
        seed_operator >> [run_operator_dataset, run_operator_alias, run_operator_alias_model] >> test_operator

    assert seed_operator.outlets == []  # because emit_datasets=False,

    # Handling Dataset
    assert run_operator_dataset.outlets == [
        DatasetAlias(name="manual_outlet__run_dataset"),
        DatasetAlias(name="test_id_1__run_operator_dataset"),
    ]

    assert all(isinstance(outlet, DatasetAlias) for outlet in run_operator_dataset.outlets)

    # Handling DatasetAlias
    assert run_operator_alias.outlets == [
        DatasetAlias(name="manual_outlet__run_alias"),
        DatasetAlias(name="test_id_1__run_operator_alias"),
    ]

    assert all(isinstance(outlet, DatasetAlias) for outlet in run_operator_alias.outlets)

    # Handling DatasetAliasModel passed by user and the DatasetAlias outlet by the Operator
    assert run_operator_alias_model.outlets == [
        DatasetAlias(name="manual_outlet__run_alias_model"),
        DatasetAlias(name="test_id_1__run_operator_alias_model"),
    ]

    assert all(isinstance(outlet, DatasetAlias) for outlet in run_operator_alias_model.outlets)

    assert test_operator.outlets == [DatasetAlias(name="test_id_1__test")]

    # On Airflow 2, dag.test() does not sync the DAG, so the DatasetAlias of the tasks has no row in the database yet
    # and the first dataset a task emits fails to flush (https://github.com/apache/airflow/issues/42495).
    dag.sync_to_db()
    new_test_dag(dag)

    assert {
        "manual_outlet__run_dataset",
        "manual_outlet__run_alias",
        "manual_outlet__run_alias_model",
        "test_id_1__run_operator_dataset",
        "test_id_1__run_operator_alias",
        "test_id_1__run_operator_alias_model",
    } <= _emitted_dataset_alias_names()


@pytest.mark.skipif(
    version.parse(airflow_version) < version.Version("3.0.0"),
    reason="From Airflow 3.0 onwards, we started using AssetAlias, which changed the original behaviour",
)
@pytest.mark.integration
def test_run_operator_dataset_inlets_and_outlets_airflow_3_onwards(caplog):
    with DAG("test_id_1", start_date=datetime(2022, 1, 1)) as dag:
        seed_operator = DbtSeedLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="seed",
            dag=dag,
            emit_datasets=False,
            dbt_cmd_flags=["--select", "raw_customers"],
            install_deps=True,
            append_env=True,
        )
        run_operator = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="run",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
        )
        test_operator = DbtTestLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="test",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
        )
        seed_operator >> run_operator >> test_operator

    caplog.clear()

    new_test_dag(dag)
    assert "Assigning outlets with DatasetAlias in Airflow 3" in caplog.text
    # The Asset URI host, port, and database name come from the example_conn connection, which
    # differs between setups (0.0.0.0 on a runner, the service hostname inside a container). Derive
    # them all so the assertion is host-agnostic.
    conn = urlparse(os.environ.get("AIRFLOW_CONN_EXAMPLE_CONN", "postgres://user:pass@0.0.0.0:5432/postgres"))
    db_name = conn.path.lstrip("/") or "postgres"
    expected_asset = f"postgres://{conn.hostname}:{conn.port or 5432}/{db_name}/public/stg_customers"
    if "tests.dbt_oss_plugin" in os.getenv("PYTEST_PLUGINS", ""):
        # The dbt-oss job runs the Postgres profile mapping above on BigQuery (tests/dbt_oss_plugin.py).
        from tests.dbt_oss_plugin import DEFAULT_BIGQUERY_PROJECT

        bigquery_project = os.getenv("COSMOS_TEST_BIGQUERY_PROJECT", DEFAULT_BIGQUERY_PROJECT)
        expected_asset = f"bigquery/{bigquery_project}/{os.environ['COSMOS_TEST_BIGQUERY_DATASET']}/stg_customers"
    assert f"Outlets: [Asset(name='{expected_asset}', uri='{expected_asset}'" in caplog.text


@pytest.mark.integration
def test_dbt_dag_with_group_nodes_by_folder():
    """
    Run a DbtDag with RenderConfig(group_nodes_by_folder=True) (ExecutionMode.LOCAL).
    Confirm the DAG runs successfully and tasks are grouped by folder (seeds_a, seeds_b, models_a, models_b).
    """
    grouped_dag = DbtDag(
        project_config=ProjectConfig(dbt_project_path=MULTI_FOLDER_DBT_PROJ_DIR),
        profile_config=multi_folder_profile_config,
        render_config=RenderConfig(group_nodes_by_folder=True, emit_datasets=False),
        operator_args={"install_deps": True},
        start_date=datetime(2024, 1, 1),
        dag_id="multi_folder_grouped_dag",
        default_args={"retries": 0},
    )
    outcome = new_test_dag(grouped_dag)
    assert outcome.state == DagRunState.SUCCESS

    # multi_folder has seeds_a (products), seeds_b (regions, region_managers), models_a (stg_products, dim_products), models_b (stg_regions)
    assert len(grouped_dag.dbt_graph.filtered_nodes) == 6  # 3 seeds + 3 models
    task_ids = set(grouped_dag.task_dict)
    assert len(task_ids) == 6  # 3 seeds + 3 model runs
    assert "seeds.seeds_a.products_seed" in task_ids
    assert "seeds.seeds_b.regions_seed" in task_ids
    assert "seeds.seeds_b.region_managers_seed" in task_ids
    assert "models.models_a.stg_products_run" in task_ids
    assert "models.models_a.dim_products_run" in task_ids
    assert "models.models_b.stg_regions_run" in task_ids

    # Check dependencies
    assert grouped_dag.task_dict["seeds.seeds_a.products_seed"].downstream_task_ids == {
        "models.models_a.stg_products_run"
    }
    assert grouped_dag.task_dict["seeds.seeds_b.regions_seed"].downstream_task_ids == {
        "models.models_b.stg_regions_run"
    }
    assert grouped_dag.task_dict["seeds.seeds_b.region_managers_seed"].downstream_task_ids == {
        "models.models_b.stg_regions_run"
    }


@pytest.mark.integration
def test_dbt_task_group_with_group_nodes_by_folder():
    """
    Run a DAG containing a DbtTaskGroup with RenderConfig(group_nodes_by_folder=True) (ExecutionMode.LOCAL).
    Confirm the DAG runs successfully and tasks are grouped by folder.
    """
    with DAG(
        dag_id="multi_folder_grouped_task_group_dag",
        start_date=datetime(2024, 1, 1),
        default_args={"retries": 0},
    ) as dag:
        DbtTaskGroup(
            group_id="multi_folder_dbt",
            project_config=ProjectConfig(dbt_project_path=MULTI_FOLDER_DBT_PROJ_DIR),
            profile_config=multi_folder_profile_config,
            render_config=RenderConfig(group_nodes_by_folder=True, emit_datasets=False),
            operator_args={"install_deps": True},
        )
    outcome = new_test_dag(dag)
    assert outcome.state == DagRunState.SUCCESS

    task_ids = set(dag.task_dict)
    assert len(task_ids) == 6  # 3 seeds + 3 model runs
    assert "multi_folder_dbt.seeds.seeds_a.products_seed" in task_ids
    assert "multi_folder_dbt.seeds.seeds_b.regions_seed" in task_ids
    assert "multi_folder_dbt.seeds.seeds_b.region_managers_seed" in task_ids
    assert "multi_folder_dbt.models.models_a.stg_products_run" in task_ids
    assert "multi_folder_dbt.models.models_a.dim_products_run" in task_ids
    assert "multi_folder_dbt.models.models_b.stg_regions_run" in task_ids


@pytest.mark.skipif(
    version.parse(airflow_version).major < 3,
    reason="Airflow 3.0 only supports assets when setting enable_dataset_alias=True (default)",
)
@pytest.mark.integration
@patch("cosmos.settings.enable_dataset_alias", 0)
def test_run_operator_dataset_with_airflow_3_and_enabled_dataset_alias_false_fails(caplog):
    with DAG("test-id-1", start_date=datetime(2022, 1, 1)) as dag:
        run_operator = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=Path(__file__).parent.parent.parent / "dev/dags/dbt/altered_jaffle_shop",
            task_id="run",
            dbt_cmd_flags=["--models", "customers"],
            install_deps=True,
            append_env=True,
        )
        run_operator

    caplog.set_level(logging.ERROR)
    caplog.clear()
    run_test_dag(dag, expected_dag_state=DagRunState.FAILED)

    assert "ERROR" in caplog.text
    assert "To emit datasets with Airflow 3, the setting `enable_dataset_alias` must be True (default)." in caplog.text


@patch("cosmos.settings.enable_dataset_alias", 0)
@pytest.mark.integration
def test_run_operator_dataset_inlets_and_outlets_disabled_via_envvar(caplog):
    with DAG("test_id_2", start_date=datetime(2022, 1, 1)) as dag:
        run_operator = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="run",
            dag=dag,
            dbt_cmd_flags=["--models", "stg_customers"],
            install_deps=True,
            append_env=True,
        )
    assert run_operator.outlets == []


@pytest.mark.skipif(
    version.parse(airflow_version) >= version.parse("3"),
    reason="We do not support emitting assets with Airflow 3.0 without dataset alias.",
)
@pytest.mark.integration
@pytest.mark.skip(reason="Multibyte model removed from altered_jaffle_shop; will be restored in a dedicated project")
@patch("cosmos.settings.enable_dataset_alias", 0)
def test_run_operator_dataset_url_encoded_names_in_airflow2(caplog):
    try:
        from airflow.sdk.definitions.asset import Dataset
    except ImportError:
        from airflow.datasets import Dataset

    with DAG("test-id-1", start_date=datetime(2022, 1, 1)) as dag:
        run_operator = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=Path(__file__).parent.parent.parent / "dev/dags/dbt/altered_jaffle_shop",
            task_id="run",
            dbt_cmd_flags=["--models", "ｍｕｌｔｉｂｙｔｅ"],
            install_deps=True,
            append_env=True,
        )
        run_operator

    run_test_dag(dag)

    assert run_operator.outlets == [
        Dataset(
            uri="postgres://0.0.0.0:5432/postgres.public.%EF%BD%8D%EF%BD%95%EF%BD%8C%EF%BD%94%EF%BD%89%EF%BD%82%EF%BD%99%EF%BD%94%EF%BD%85",
            extra=None,
        )
    ]


@pytest.mark.skipif(
    version.parse(airflow_version) >= version.parse("3"),
    reason="We do not support emitting assets with Airflow 3.0 without dataset alias.",
)
@pytest.mark.integration
@pytest.mark.skip(reason="Multibyte model removed from altered_jaffle_shop; will be restored in a dedicated project")
@patch("cosmos.settings.use_dataset_airflow3_uri_standard", 1)
@patch("cosmos.settings.enable_dataset_alias", 0)
def test_run_operator_dataset_url_encoded_names_in_airflow2_with_airflow3_uri(caplog):
    try:
        from airflow.sdk.definitions.asset import Dataset
    except ImportError:
        from airflow.datasets import Dataset

    with DAG("test-id-1", start_date=datetime(2022, 1, 1)) as dag:
        run_operator = DbtRunLocalOperator(
            profile_config=real_profile_config,
            project_dir=Path(__file__).parent.parent.parent / "dev/dags/dbt/altered_jaffle_shop",
            task_id="run",
            dbt_cmd_flags=["--models", "ｍｕｌｔｉｂｙｔｅ"],
            install_deps=True,
            append_env=True,
        )
        run_operator

    run_test_dag(dag)

    assert run_operator.outlets == [
        Dataset(
            uri="postgres://0.0.0.0:5432/postgres/public/%EF%BD%8D%EF%BD%95%EF%BD%8C%EF%BD%94%EF%BD%89%EF%BD%82%EF%BD%99%EF%BD%94%EF%BD%85",
            extra=None,
        )
    ]


@pytest.mark.integration
def test_run_operator_caches_partial_parsing(caplog, tmp_path):
    caplog.clear()
    caplog.set_level(logging.DEBUG)
    with DAG("test-partial-parsing", start_date=datetime(2022, 1, 1)) as dag:
        seed_operator = DbtSeedLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="seed",
            dbt_cmd_flags=["--select", "raw_customers"],
            install_deps=True,
            append_env=True,
            cache_dir=cache._obtain_cache_dir_path("test-partial-parsing", tmp_path),
            invocation_mode=InvocationMode.SUBPROCESS,
        )
        seed_operator

    run_test_dag(dag)

    # Unable to do partial parsing because saved manifest not found. Starting full parse.
    assert "Unable to do partial parsing" in caplog.text

    caplog.clear()
    run_test_dag(dag)

    assert not "Unable to do partial parsing" in caplog.text


@pytest.mark.integration
def test_run_operator_copies_manifest_file(caplog, tmp_path):
    manifest_filepath = DBT_PROJ_DIR / "target/manifest.json"
    assert manifest_filepath.exists()
    caplog.clear()
    caplog.set_level(logging.DEBUG)
    with DAG("test-partial-parsing", start_date=datetime(2022, 1, 1)) as dag:
        seed_operator = DbtSeedLocalOperator(
            profile_config=real_profile_config,
            project_dir=DBT_PROJ_DIR,
            task_id="seed",
            dbt_cmd_flags=["--select", "raw_customers"],
            install_deps=True,
            append_env=True,
            cache_dir=cache._obtain_cache_dir_path("test-partial-parsing", tmp_path),
            invocation_mode=InvocationMode.SUBPROCESS,
            manifest_filepath=manifest_filepath,
        )
        seed_operator

    run_test_dag(dag)

    assert caplog.text.count("Copying the manifest from") == 1


def test_dbt_base_operator_no_partial_parse() -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        partial_parse=False,
    )

    cmd, _ = dbt_base_operator.build_cmd(
        Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )

    assert "--no-partial-parse" in cmd


@pytest.mark.integration
@pytest.mark.parametrize("invocation_mode", [InvocationMode.SUBPROCESS, InvocationMode.DBT_RUNNER])
def test_run_test_operator_with_callback(invocation_mode, failing_test_dbt_project):
    on_warning_callback = MagicMock()

    with DAG("test-id-2", start_date=datetime(2022, 1, 1)) as dag:
        run_operator = DbtSeedLocalOperator(
            profile_config=mini_profile_config,
            project_dir=failing_test_dbt_project,
            task_id="run",
            append_env=True,
        )
        test_operator = DbtTestLocalOperator(
            profile_config=mini_profile_config,
            project_dir=failing_test_dbt_project,
            task_id="test",
            append_env=True,
            on_warning_callback=on_warning_callback,
            invocation_mode=invocation_mode,
        )

        build_operator = DbtBuildLocalOperator(
            profile_config=mini_profile_config,
            project_dir=failing_test_dbt_project,
            task_id="build",
            append_env=True,
            on_warning_callback=on_warning_callback,
            invocation_mode=invocation_mode,
        )

        run_operator >> build_operator >> test_operator
    run_test_dag(dag)
    assert on_warning_callback.called


@pytest.mark.integration
@pytest.mark.parametrize("invocation_mode", [InvocationMode.SUBPROCESS, InvocationMode.DBT_RUNNER])
def test_run_test_operator_without_callback(invocation_mode):
    on_warning_callback = MagicMock()

    with DAG("test-id-3", start_date=datetime(2022, 1, 1)) as dag:
        run_operator = DbtSeedLocalOperator(
            profile_config=mini_profile_config,
            project_dir=MINI_DBT_PROJ_DIR,
            task_id="run",
            append_env=True,
            invocation_mode=invocation_mode,
        )
        test_operator = DbtTestLocalOperator(
            profile_config=mini_profile_config,
            project_dir=MINI_DBT_PROJ_DIR,
            task_id="test",
            append_env=True,
            on_warning_callback=on_warning_callback,
            invocation_mode=invocation_mode,
        )
        run_operator >> test_operator
    run_test_dag(dag)
    assert not on_warning_callback.called


@pytest.mark.integration
def test_run_test_operator_with_callback_and_trailing_dbt_output(failing_test_dbt_project):
    """Regression for issues #1951, #2492 and #2014.

    In SUBPROCESS invocation mode the dbt warning count used to be parsed from only the last
    stdout line. Running dbt with ``--debug`` makes it print a resource report and a
    "Command ... succeeded" line *after* the ``Done. ... WARN=N ...`` summary, so the summary is
    no longer the last line. Before the fix on_warning_callback was silently skipped; now it must
    fire with the warning details in the context.
    """
    on_warning_callback = MagicMock()

    with DAG("test-warning-trailing-output", start_date=datetime(2022, 1, 1)) as dag:
        seed_operator = DbtSeedLocalOperator(
            profile_config=mini_profile_config,
            project_dir=failing_test_dbt_project,
            task_id="seed",
            append_env=True,
            invocation_mode=InvocationMode.SUBPROCESS,
        )
        test_operator = DbtTestLocalOperator(
            profile_config=mini_profile_config,
            project_dir=failing_test_dbt_project,
            task_id="test",
            append_env=True,
            on_warning_callback=on_warning_callback,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_cmd_global_flags=["--debug"],
        )
        seed_operator >> test_operator
    run_test_dag(dag)

    assert on_warning_callback.called
    context = on_warning_callback.call_args.args[0]
    assert context.get("test_names")
    assert context.get("test_results")


@pytest.mark.integration
def test_run_test_operator_subprocess_failure_exposes_failing_tests(failing_error_test_dbt_project):
    """In SUBPROCESS mode the exception for a failing dbt test names the failing test and its detail. Issue #1806."""
    raised: list[str] = []
    original = DbtTestLocalOperator.handle_exception_subprocess

    def capture(self, result):
        try:
            original(self, result)
        except AirflowException as exc:
            raised.append(str(exc))
            raise

    with DAG("test-failure-details-subprocess", start_date=datetime(2022, 1, 1)) as dag:
        seed_operator = DbtSeedLocalOperator(
            profile_config=mini_profile_config,
            project_dir=failing_error_test_dbt_project,
            task_id="seed",
            append_env=True,
            invocation_mode=InvocationMode.SUBPROCESS,
        )
        test_operator = DbtTestLocalOperator(
            profile_config=mini_profile_config,
            project_dir=failing_error_test_dbt_project,
            task_id="test",
            append_env=True,
            invocation_mode=InvocationMode.SUBPROCESS,
        )
        seed_operator >> test_operator

    with patch.object(DbtTestLocalOperator, "handle_exception_subprocess", capture):
        run_test_dag(dag, expected_dag_state=DagRunState.FAILED)

    assert raised, "dbt test was expected to fail"
    assert "accepted_values_mini_orders_status__placed" in raised[0]
    if dbt_runner.is_dbt_v2():
        assert "failed row(s)" in raised[0]
    else:
        assert "Got " in raised[0] and "results, configured to fail if" in raised[0]


@pytest.mark.integration
def test_run_operator_emits_events():
    class MockRun:
        facets = {"c": 3}

    class MockJob:
        facets = {"d": 4}

    class MockEvent:
        inputs = [1]
        outputs = [2]
        run = MockRun()
        job = MockJob()

    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )
    dbt_base_operator.openlineage_events_completes = [MockEvent(), MockEvent()]
    facets = dbt_base_operator.get_openlineage_facets_on_complete(dbt_base_operator)
    assert facets.inputs == [1]
    assert facets.outputs == [2]
    assert facets.run_facets == {"c": 3}
    assert facets.job_facets == {"d": 4}


def test_run_operator_emits_events_without_openlineage_events_completes(caplog):
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )
    delattr(dbt_base_operator, "openlineage_events_completes")

    task_instance = make_task_instance(dbt_base_operator)

    facets = dbt_base_operator.get_openlineage_facets_on_complete(task_instance)

    assert facets.inputs == []
    assert facets.outputs == []
    assert facets.run_facets == {}
    assert facets.job_facets == {}
    assert "Unable to emit OpenLineage events due to lack of dependencies or data." in caplog.text


@patch("cosmos.dataset.AIRFLOW_VERSION", new=version.Version("3.0.0"))
@patch("cosmos.dataset.settings")
def test_get_datasets_warns_uri_migration_once(mock_settings, caplog):
    """get_datasets creates each Asset once, and emits the Airflow 3 URI migration warning once (#2778)."""
    mock_settings.use_dataset_airflow3_uri_standard = False

    class MockOutput:
        def __init__(self, name):
            self.namespace = "postgres://host:5432"
            self.name = name

    class MockEvent:
        outputs = [
            MockOutput("db.public.t1"),
            MockOutput("db.public.t2"),
            MockOutput("db.public.t3"),
            MockOutput("db.public.t1"),
        ]

    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )
    dbt_base_operator.openlineage_events_completes = [MockEvent()]

    with caplog.at_level(logging.WARNING):
        assets = dbt_base_operator.get_datasets("outputs")

    assert len(assets) == 3
    assert caplog.text.count("Airflow 3.0.0 Asset (Dataset) URIs validation rules changed") == 1


def _write_target_sql_fixture(tmp_path: Path) -> None:
    """Create a fake dbt ``target/`` tree with two .sql files and one non-SQL artefact."""
    compiled_dir = tmp_path / "target" / "compiled" / "pkg" / "models"
    run_dir = tmp_path / "target" / "run" / "pkg" / "models"
    compiled_dir.mkdir(parents=True)
    run_dir.mkdir(parents=True)
    (compiled_dir / "a.sql").write_text("SELECT 1\n")
    (run_dir / "b.sql").write_text("SELECT 2\n")
    # Non-SQL artefact under target/ must be ignored.
    (tmp_path / "target" / "manifest.json").write_text("{}")


def _assert_compiled_sql_aggregated(operator: AbstractDbtLocalBase) -> None:
    """Verify aggregated ``compiled_sql`` contains both fixture files, excludes non-SQL, and has no trailing blank line."""
    assert "-- target/compiled/pkg/models/a.sql" in operator.compiled_sql
    assert "-- target/run/pkg/models/b.sql" in operator.compiled_sql
    assert "SELECT 1" in operator.compiled_sql
    assert "SELECT 2" in operator.compiled_sql
    assert "manifest.json" not in operator.compiled_sql
    # Invariant: chunks are separated by a blank line and the aggregated string has no
    # leading or trailing whitespace.
    assert "\n\n" in operator.compiled_sql
    assert operator.compiled_sql == operator.compiled_sql.strip()


@pytest.mark.skipif(version.parse(airflow_version).major == 3, reason="Test only applies to Airflow 2")
def test_store_compiled_sql_airflow2(tmp_path: Path) -> None:
    # should_store_compiled_sql=False is a no-op even when target/ has files.
    _write_target_sql_fixture(tmp_path)
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=str(tmp_path),
        should_store_compiled_sql=False,
    )
    dbt_base_operator.store_compiled_sql(
        tmp_project_dir=str(tmp_path),
        context=Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    assert dbt_base_operator.compiled_sql == ""

    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=str(tmp_path),
        should_store_compiled_sql=True,
    )
    dbt_base_operator.store_compiled_sql(
        tmp_project_dir=str(tmp_path),
        context=Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    _assert_compiled_sql_aggregated(dbt_base_operator)

    # _override_rtif tries to access context["ti"]; it should raise KeyError when ti is absent.
    with pytest.raises(KeyError):
        dbt_base_operator._override_rtif(
            context=Context(execution_date=datetime(2023, 2, 15, 12, 30)),
        )


@pytest.mark.skipif(version.parse(airflow_version).major == 2, reason="Test only applies to Airflow 3")
def test_store_compiled_sql_airflow3(tmp_path: Path) -> None:
    # should_store_compiled_sql=False is a no-op even when target/ has files.
    _write_target_sql_fixture(tmp_path)
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=str(tmp_path),
        should_store_compiled_sql=False,
    )
    dbt_base_operator.store_compiled_sql(
        tmp_project_dir=str(tmp_path),
        context=Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    assert dbt_base_operator.compiled_sql == ""

    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=str(tmp_path),
        should_store_compiled_sql=True,
    )
    dbt_base_operator.store_compiled_sql(
        tmp_project_dir=str(tmp_path),
        context=Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    _assert_compiled_sql_aggregated(dbt_base_operator)

    # Airflow 3 only flips a flag; Airflow itself re-renders templates post-execute.
    dbt_base_operator._override_rtif(
        context=Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    assert dbt_base_operator.overwrite_rtif_after_execution is True


@pytest.mark.parametrize(
    "operator_class,kwargs,expected_call_kwargs",
    [
        (
            DbtSeedLocalOperator,
            {"full_refresh": True},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["seed", "--full-refresh"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtBuildLocalOperator,
            {"full_refresh": True},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["build", "--full-refresh"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtRunLocalOperator,
            {"full_refresh": True},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["run", "--full-refresh"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtCloneLocalOperator,
            {"full_refresh": True},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["clone", "--full-refresh"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtTestLocalOperator,
            {},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["test"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtTestLocalOperator,
            {"select": []},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["test"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtTestLocalOperator,
            {"full_refresh": True, "select": ["tag:daily"], "exclude": ["tag:disabled"]},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["test", "--select", "tag:daily", "--exclude", "tag:disabled"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtTestLocalOperator,
            {"full_refresh": True, "selector": "nightly_snowplow"},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["test", "--selector", "nightly_snowplow"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
        (
            DbtRunOperationLocalOperator,
            {"args": {"days": 7, "dry_run": True}, "macro_name": "bla"},
            {
                "context": {},
                "env": {},
                "cmd_flags": ["run-operation", "bla", "--args", "{days: 7, dry_run: true}"],
                "run_as_async": False,
                "async_context": None,
                "push_run_results_to_xcom": False,
            },
        ),
    ],
)
@patch("cosmos.operators.local.DbtLocalBaseOperator.run_command")
def test_operator_execute_with_flags(mock_run_cmd, operator_class, kwargs, expected_call_kwargs):
    task = operator_class(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        invocation_mode=InvocationMode.DBT_RUNNER,
        **kwargs,
    )
    task.get_env = MagicMock(return_value={})
    task.execute(context={})
    mock_run_cmd.assert_called_once_with(
        cmd=[task.dbt_executable_path, *expected_call_kwargs.pop("cmd_flags")], **expected_call_kwargs
    )


@pytest.mark.parametrize(
    "operator_class",
    (
        DbtLSLocalOperator,
        DbtSnapshotLocalOperator,
        DbtTestLocalOperator,
        DbtBuildLocalOperator,
        DbtDocsLocalOperator,
        DbtDocsS3LocalOperator,
        DbtDocsAzureStorageLocalOperator,
        DbtDocsGCSLocalOperator,
    ),
)
@patch("cosmos.operators.local.DbtLocalBaseOperator.build_and_run_cmd")
def test_operator_execute_without_flags(mock_build_and_run_cmd, operator_class):
    operator_class_kwargs = {
        DbtDocsS3LocalOperator: {"aws_conn_id": "fake-conn", "bucket_name": "fake-bucket"},
        DbtDocsAzureStorageLocalOperator: {"azure_conn_id": "fake-conn", "container_name": "fake-container"},
        DbtDocsGCSLocalOperator: {"connection_id": "fake-conn", "bucket_name": "fake-bucket"},
    }
    task = operator_class(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        invocation_mode=InvocationMode.DBT_RUNNER,
        **operator_class_kwargs.get(operator_class, {}),
    )
    task.execute(context={})
    mock_build_and_run_cmd.assert_called_once_with(context={}, cmd_flags=[])


class _OLEvent:
    """Minimal stand-in for an OpenLineage ``RunEvent``."""

    def __init__(self, inputs=(), outputs=(), run_facets=None, job_facets=None):
        self.inputs = list(inputs)
        self.outputs = list(outputs)
        self.run = SimpleNamespace(facets=run_facets or {})
        self.job = SimpleNamespace(facets=job_facets or {})


def _make_local_operator(**kwargs):
    return ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=DBT_PROJ_DIR,
        should_store_compiled_sql=False,
        **kwargs,
    )


@pytest.mark.parametrize(
    "parsed, expected",
    [
        pytest.param(
            SimpleNamespace(completes=["complete"], fails=["fail"], aborts=["abort"]),
            ["complete", "fail", "abort"],
            id="completes_fails_and_aborts",
        ),
        pytest.param(SimpleNamespace(completes=["complete"]), ["complete"], id="older_library_without_fails_or_aborts"),
        pytest.param(
            SimpleNamespace(completes=["complete"], fails=None, aborts=["abort"]),
            ["complete", "abort"],
            id="fails_is_none",
        ),
        pytest.param(SimpleNamespace(completes=[], fails=[], aborts=[]), [], id="no_events"),
    ],
)
@patch("cosmos.operators.local.DbtLocalBaseOperator._get_dbt_local_artifact_processor")
def test_calculate_openlineage_events_completes_stores_all_events(mock_get_processor, parsed, expected):
    """COMPLETE, FAIL (failed tests) and ABORT (skipped tests) events are all stored, whatever the library version."""
    mock_get_processor.return_value.return_value.parse.return_value = parsed
    operator = _make_local_operator()

    assert operator.calculate_openlineage_events_completes(env={}, project_dir=DBT_PROJ_DIR) is True

    assert operator.openlineage_events_completes == expected


@pytest.mark.parametrize(
    "failure, expected_level",
    [
        pytest.param("loading", logging.WARNING, id="unexpected_error_loading_the_processor"),
        pytest.param("construction", logging.WARNING, id="unexpected_error_building_the_processor"),
        pytest.param("parse", logging.WARNING, id="unexpected_error_parsing"),
        pytest.param("parse_result_without_completes", logging.WARNING, id="unexpected_parse_result"),
        pytest.param("profiles_dir", logging.WARNING, id="unexpected_error_adding_the_profiles_dir"),
        pytest.param("expected_error", logging.DEBUG, id="expected_error"),
    ],
)
@patch("cosmos.operators.local.DbtLocalBaseOperator._get_dbt_local_artifact_processor")
def test_calculate_openlineage_events_completes_never_raises(
    mock_get_processor, failure, expected_level, caplog, monkeypatch
):
    """Any error while extracting lineage is logged, drops the stored events and restores the env: the task goes on."""
    processor_class = mock_get_processor.return_value
    if failure == "loading":
        mock_get_processor.side_effect = RuntimeError("boom")
    elif failure == "construction":
        processor_class.side_effect = RuntimeError("boom")
    elif failure == "parse":
        processor_class.return_value.parse.side_effect = RuntimeError("boom")
    elif failure == "parse_result_without_completes":
        processor_class.return_value.parse.return_value = SimpleNamespace()
    elif failure == "profiles_dir":
        monkeypatch.setattr("cosmos.dbt.runner.is_dbt_v2", lambda: True)
        monkeypatch.setattr(
            DbtLocalBaseOperator, "_openlineage_requires_profiles_dir_in_run_results", staticmethod(lambda: True)
        )
        monkeypatch.setattr(
            DbtLocalBaseOperator,
            "_add_missing_profiles_dir_to_run_results",
            staticmethod(MagicMock(side_effect=OSError("boom"))),
        )
    else:  # e.g. a command that doesn't produce the artifacts the processor needs
        processor_class.return_value.parse.side_effect = KeyError("boom")
    monkeypatch.delenv("COSMOS_TEST_OL_ENV", raising=False)
    operator = _make_local_operator()
    operator.openlineage_events_completes = [_OLEvent()]  # stale events of a previous run
    caplog.set_level(logging.DEBUG)

    result = operator.calculate_openlineage_events_completes(env={"COSMOS_TEST_OL_ENV": "x"}, project_dir=DBT_PROJ_DIR)

    assert result is True
    assert operator.openlineage_events_completes == []
    assert "COSMOS_TEST_OL_ENV" not in os.environ
    [record] = [r for r in caplog.records if r.getMessage() == "Unable to parse OpenLineage events"]
    assert record.levelno == expected_level
    assert record.exc_info is not None


@patch("cosmos.operators.local.DbtLocalBaseOperator._get_dbt_local_artifact_processor")
def test_calculate_openlineage_events_completes_sets_env_only_while_parsing(mock_get_processor, monkeypatch):
    """The processor reads the dbt env vars from ``os.environ`` when built and when parsing; they're removed after."""
    monkeypatch.delenv("COSMOS_TEST_OL_ENV", raising=False)
    seen = []

    def build_processor(**kwargs):
        seen.append(os.environ.get("COSMOS_TEST_OL_ENV"))
        processor = MagicMock()
        processor.parse.side_effect = lambda: seen.append(os.environ.get("COSMOS_TEST_OL_ENV")) or SimpleNamespace(
            completes=[]
        )
        return processor

    mock_get_processor.return_value.side_effect = build_processor

    _make_local_operator().calculate_openlineage_events_completes(
        env={"COSMOS_TEST_OL_ENV": "value"}, project_dir=DBT_PROJ_DIR
    )

    assert seen == ["value", "value"]
    assert "COSMOS_TEST_OL_ENV" not in os.environ


@pytest.mark.parametrize("stored_on", ["operator", "task_instance"])
def test_get_openlineage_facets_on_complete_merges_all_stored_events(stored_on):
    """Each dataset is reported once with the facets of all events (e.g. a model and its failed tests)."""
    from openlineage.client.event_v2 import InputDataset, OutputDataset
    from openlineage.client.facet_v2 import data_quality_assertions_dataset

    namespace = "postgres://host:5432"
    assertions = data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(
        assertions=[data_quality_assertions_dataset.Assertion(assertion="not_null", success=False)]
    )
    source = InputDataset(namespace=namespace, name="db.public.source")
    model = OutputDataset(namespace=namespace, name="db.public.model")
    tested_model = InputDataset(
        namespace=namespace, name="db.public.model", facets={"dataQualityAssertions": assertions}
    )
    events = [
        _OLEvent(inputs=[source], outputs=[model], run_facets={"run": 1}, job_facets={"job": 1}),  # the model
        _OLEvent(inputs=[source], outputs=[model]),  # e.g. a snapshot of it
        _OLEvent(inputs=[tested_model], run_facets={"test_run": 2}, job_facets={"test_job": 2}),  # its failed tests
    ]
    operator = _make_local_operator()
    task_instance = SimpleNamespace()
    if stored_on == "operator":
        operator.openlineage_events_completes = events
    else:  # Airflow 2 stores the events on the task instance
        delattr(operator, "openlineage_events_completes")
        task_instance.openlineage_events_completes = events

    facets = operator.get_openlineage_facets_on_complete(task_instance)

    assert facets.inputs == [source, tested_model]
    assert facets.outputs == [model]
    assert facets.run_facets == {"run": 1, "test_run": 2}
    assert facets.job_facets == {"job": 1, "test_job": 2}


def test_get_openlineage_facets_on_complete_merges_test_run_facets():
    """The ``test`` facets of several singular tests are merged instead of the last one overwriting the others."""

    @attrs.define
    class TestRunFacet:
        tests: list

    operator = _make_local_operator()
    operator.openlineage_events_completes = [
        _OLEvent(run_facets={"test": TestRunFacet(tests=["passed"]), "sql": "select 1"}),
        _OLEvent(run_facets={"test": TestRunFacet(tests=["failed"])}),
    ]

    facets = operator.get_openlineage_facets_on_complete(operator)

    assert facets.run_facets == {"test": TestRunFacet(tests=["passed", "failed"]), "sql": "select 1"}


@pytest.mark.parametrize("test_status", ["pass", "fail", "skipped"])
def test_calculate_openlineage_events_completes_with_the_real_processor(test_status, tmp_path):
    """The real processor's events of a model and its tests reach the task's lineage, whatever the test result.

    With openlineage-integration-common >= 1.47.0, failed and skipped tests are FAIL events (skipped tests will be
    ABORT events once OpenLineage/OpenLineage#5214 is released, which this test can't check yet).
    """
    model, test = "model.proj.orders", "test.proj.not_null_orders_id"
    node = {
        "database": "db",
        "schema": "public",
        "description": "",
        "config": {},
        "columns": {},
        "tags": [],
        "meta": {},
    }
    manifest = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"},
        "nodes": {
            model: {**node, "unique_id": model, "resource_type": "model", "name": "orders", "alias": "orders"},
            test: {
                **node,
                "unique_id": test,
                "resource_type": "test",
                "name": "not_null_orders_id",
                "attached_node": model,
                "test_metadata": {"name": "not_null", "kwargs": {"column_name": "id"}},
            },
        },
        "sources": {},
        "parent_map": {model: [], test: [model]},
    }
    timing = [{"name": "execute", "started_at": "2026-01-01T00:00:00Z", "completed_at": "2026-01-01T00:00:01Z"}]
    run_results = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v6.json"},
        "args": {"which": "build"},
        "results": [
            {"unique_id": unique_id, "status": status, "timing": timing, "failures": None}
            for unique_id, status in ((model, "success"), (test, test_status))
        ],
    }
    profile = {"type": "postgres", "host": "host", "port": 5432, "dbname": "db"}
    (tmp_path / "dbt_project.yml").write_text("name: proj\nversion: '1.0'\nprofile: proj\n")
    operator = _make_local_operator()

    with patch(
        "openlineage.common.provider.dbt.local.DbtLocalArtifactProcessor.get_dbt_metadata",
        return_value=(manifest, run_results, profile, None),
    ):
        assert operator.calculate_openlineage_events_completes(env={}, project_dir=tmp_path) is True
    facets = operator.get_openlineage_facets_on_complete(operator)

    assert [dataset.name for dataset in facets.outputs] == ["db.public.orders"]
    [orders] = [dataset for dataset in facets.inputs if dataset.name == "db.public.orders"]
    [assertion] = orders.facets["dataQualityAssertions"].assertions
    assert assertion.success is (test_status == "pass")
    # The tested model is an outlet of the model run and an inlet of its tests
    assert [asset.uri for asset in operator.get_datasets("inputs")] == [
        asset.uri for asset in operator.get_datasets("outputs")
    ]


def _write_run_results(path: Path, args: dict | None) -> None:
    path.write_text(json.dumps({"metadata": {}, "results": [], "args": args} if args is not None else {"results": []}))


@pytest.mark.parametrize(
    "dbt_command_line, env, expected",
    [
        (["dbt", "build", "--profiles-dir", "/tmp/profiles"], {}, "/tmp/profiles"),
        (["dbt", "build", "--profiles-dir=/tmp/profiles"], {}, "/tmp/profiles"),
        (["dbt", "build"], {"DBT_PROFILES_DIR": "/from/env"}, "/from/env"),
        (["dbt", "build", "--profiles-dir", "/from/command"], {"DBT_PROFILES_DIR": "/from/env"}, "/from/command"),
        (["dbt", "build", "--profiles-dir", "/a", "--profiles-dir=/b"], {}, "/b"),
        # The executable and the directory can be ``Path`` objects, as in the command of the watcher producer.
        ([Path("/usr/bin/dbt"), "build", "--profiles-dir", Path("/tmp/profiles")], {}, "/tmp/profiles"),
    ],
)
def test_add_missing_profiles_dir_to_run_results(tmp_path, dbt_command_line, env, expected):
    """dbt 2 (dbt-oss) does not write ``args.profiles_dir``, which openlineage-integration-common reads."""
    run_results = tmp_path / "run_results.json"
    _write_run_results(run_results, {"command": "build", "which": "build"})

    with patch.dict(os.environ, env):
        DbtLocalBaseOperator._add_missing_profiles_dir_to_run_results(run_results, dbt_command_line)

    args = json.loads(run_results.read_text())["args"]
    assert args == {"command": "build", "which": "build", "profiles_dir": expected}


@pytest.mark.parametrize(
    "content, dbt_command_line",
    [
        pytest.param(
            json.dumps({"args": {"which": "run", "profiles_dir": "/written/by/dbt"}}),
            ["dbt", "run", "--profiles-dir", "/x"],
            id="keeps_the_value_dbt_wrote",
        ),
        pytest.param(None, ["dbt", "run", "--profiles-dir", "/x"], id="missing_file"),
        pytest.param("not json", ["dbt", "run", "--profiles-dir", "/x"], id="invalid_json"),
        pytest.param(json.dumps({"results": []}), ["dbt", "run", "--profiles-dir", "/x"], id="no_args"),
        pytest.param(json.dumps({"args": "text"}), ["dbt", "run", "--profiles-dir", "/x"], id="args_not_a_dict"),
        pytest.param(json.dumps({"args": {"which": "run"}}), ["dbt", "run"], id="no_profiles_dir_to_add"),
    ],
)
def test_add_missing_profiles_dir_to_run_results_leaves_the_file_alone(
    tmp_path, monkeypatch, content, dbt_command_line
):
    run_results = tmp_path / "run_results.json"
    if content is not None:
        run_results.write_text(content)

    monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
    DbtLocalBaseOperator._add_missing_profiles_dir_to_run_results(run_results, dbt_command_line)

    assert (run_results.read_text() if content is not None else None) == content


def test_add_missing_profiles_dir_to_run_results_without_a_path():
    DbtLocalBaseOperator._add_missing_profiles_dir_to_run_results(None, ["dbt", "run", "--profiles-dir", "/x"])


@patch(
    "cosmos.operators.local.DbtLocalBaseOperator._openlineage_requires_profiles_dir_in_run_results", return_value=True
)
@patch("cosmos.dbt.runner.is_dbt_v2", return_value=True)
@patch("cosmos.operators.local.DbtLocalBaseOperator._add_missing_profiles_dir_to_run_results")
@patch("cosmos.operators.local.DbtLocalBaseOperator._get_dbt_local_artifact_processor")
def test_calculate_openlineage_events_completes_adds_the_profiles_dir_before_parsing(
    mock_get_processor, mock_add_profiles_dir, mock_is_dbt_v2, mock_requires_profiles_dir
):
    instance = mock_get_processor.return_value.return_value
    instance.run_result_path = "/project/target/run_results.json"

    def parse():
        mock_add_profiles_dir.assert_called_once()  # the key is expected before the library reads the file
        return MagicMock(completes=[])

    instance.parse.side_effect = parse
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=DBT_PROJ_DIR, should_store_compiled_sql=False
    )
    command = ["dbt", "run", "--profiles-dir", "/profiles"]

    dbt_base_operator.calculate_openlineage_events_completes(env={}, project_dir=DBT_PROJ_DIR, dbt_command_line=command)

    mock_add_profiles_dir.assert_called_once_with("/project/target/run_results.json", command)
    assert instance.parse.called


@pytest.mark.parametrize(
    "is_dbt_v2, library_requires_it, expected_call",
    [
        pytest.param(True, True, True, id="dbt_2_and_library_needs_it"),
        # dbt Fusion used with a dbt 1.x environment: no change.
        pytest.param(False, True, False, id="not_dbt_2"),
        # openlineage-integration-common 1.44.0 and later use the --profiles-dir lookup themselves.
        pytest.param(True, False, False, id="library_does_not_need_it"),
    ],
)
@patch("cosmos.operators.local.DbtLocalBaseOperator._add_missing_profiles_dir_to_run_results")
@patch("cosmos.operators.local.DbtLocalBaseOperator._get_dbt_local_artifact_processor")
def test_calculate_openlineage_events_completes_adds_the_profiles_dir_only_when_needed(
    mock_get_processor, mock_add_profiles_dir, is_dbt_v2, library_requires_it, expected_call
):
    instance = mock_get_processor.return_value.return_value
    instance.run_result_path = "/project/target/run_results.json"
    instance.parse.return_value = MagicMock(completes=[])
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=DBT_PROJ_DIR, should_store_compiled_sql=False
    )
    command = ["dbt", "run", "--profiles-dir", "/profiles"]

    with (
        patch("cosmos.dbt.runner.is_dbt_v2", return_value=is_dbt_v2),
        patch(
            "cosmos.operators.local.DbtLocalBaseOperator._openlineage_requires_profiles_dir_in_run_results",
            return_value=library_requires_it,
        ),
    ):
        dbt_base_operator.calculate_openlineage_events_completes(
            env={}, project_dir=DBT_PROJ_DIR, dbt_command_line=command
        )

    if expected_call:
        mock_add_profiles_dir.assert_called_once_with("/project/target/run_results.json", command)
    else:
        mock_add_profiles_dir.assert_not_called()
    assert instance.parse.called


@pytest.mark.parametrize(
    "installed_version, expected",
    [("1.40.0", True), ("1.43.0", True), ("1.44.0", False), ("1.54.0", False), ("not a version", True)],
)
def test_openlineage_requires_profiles_dir_in_run_results(installed_version, expected):
    with patch("cosmos.operators.local.version", return_value=installed_version):
        assert DbtLocalBaseOperator._openlineage_requires_profiles_dir_in_run_results() is expected


def test_openlineage_requires_profiles_dir_in_run_results_when_the_library_is_not_found():
    with patch("cosmos.operators.local.version", side_effect=PackageNotFoundError):
        assert DbtLocalBaseOperator._openlineage_requires_profiles_dir_in_run_results() is True


def _write_versioned_model_artifacts(project_dir: Path) -> None:
    """Write the dbt artifacts of a ``dbt run`` of a versioned model: ``stg_users`` (versions 1 and 2) reads ``raw.users``."""
    (project_dir / "dbt_project.yml").write_text("name: my_project\n" "version: '1.0'\n" "profile: my_profile\n")
    (project_dir / "profiles.yml").write_text(
        "my_profile:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: postgres\n"
        "      host: my-host\n"
        "      port: 5432\n"
        "      dbname: my_db\n"
        "      schema: my_schema\n"
    )

    target = project_dir / "target"
    target.mkdir()

    model_ids = {v: f"model.my_project.stg_users.v{v}" for v in (1, 2)}
    source_id = "source.my_project.raw.users"

    manifest = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"},
        "nodes": {
            model_id: {
                "unique_id": model_id,
                "resource_type": "model",
                "name": "stg_users",
                "description": "",
                "alias": f"stg_users_v{v}",
                "version": v,
                "latest_version": 2,
                "database": "my_db",
                "schema": "my_schema",
                "columns": {},
                "compiled_code": "select * from my_db.raw.users",
            }
            for v, model_id in model_ids.items()
        },
        "sources": {
            source_id: {
                "unique_id": source_id,
                "resource_type": "source",
                "name": "users",
                "description": "",
                "database": "my_db",
                "schema": "raw",
                "columns": {},
            }
        },
        "parent_map": {model_id: [source_id] for model_id in model_ids.values()},
    }

    run_results = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v6.json"},
        "args": {"which": "run", "profiles_dir": str(project_dir)},
        "results": [
            {
                "unique_id": model_id,
                "status": "success",
                "timing": [
                    {
                        "name": "execute",
                        "started_at": "2026-01-01T00:00:00.000000Z",
                        "completed_at": "2026-01-01T00:00:01.000000Z",
                    }
                ],
                "adapter_response": {},
            }
            for model_id in model_ids.values()
        ],
    }

    (target / "manifest.json").write_text(json.dumps(manifest))
    (target / "run_results.json").write_text(json.dumps(run_results))


@pytest.mark.parametrize(
    "names_datasets_after_model_name",
    [
        pytest.param(False, id="library_uses_the_alias"),
        # The alias is also kept when Cosmos applies its fallback for openlineage-integration-common 1.37.0 and older.
        pytest.param(True, id="cosmos_fallback_applied"),
    ],
)
@patch("cosmos.dataset.settings")
def test_get_datasets_uses_the_alias_of_versioned_models(mock_settings, tmp_path, names_datasets_after_model_name):
    """Regression for #2525: the outlet of a versioned model is the materialized relation, including ``_v1``."""
    # Use the same URI standard on every Airflow version
    mock_settings.use_dataset_airflow3_uri_standard = True
    _write_versioned_model_artifacts(tmp_path)

    operator = ConcreteDbtLocalBaseOperator(
        profile_config=ProfileConfig(
            profile_name="my_profile", target_name="dev", profiles_yml_filepath=tmp_path / "profiles.yml"
        ),
        task_id="my-task",
        project_dir=tmp_path,
        should_store_compiled_sql=False,
    )

    with patch(
        "cosmos.operators.local.DbtLocalBaseOperator._openlineage_names_datasets_after_model_name",
        return_value=names_datasets_after_model_name,
    ):
        operator.calculate_openlineage_events_completes(env={}, project_dir=tmp_path)

    assert [asset.uri for asset in operator.get_datasets("outputs")] == [
        "postgres://my-host:5432/my_db/my_schema/stg_users_v1",
        "postgres://my-host:5432/my_db/my_schema/stg_users_v2",
    ]

    # Sources keep their name, as they have no alias. Both models share the source, which is deduplicated.
    assert [asset.uri for asset in operator.get_datasets("inputs")] == ["postgres://my-host:5432/my_db/raw/users"]


@pytest.mark.parametrize(
    "installed_version, expected",
    [("1.23.0", True), ("1.37.0", True), ("1.38.0", False), ("1.43.0", False), ("not a version", True)],
)
def test_openlineage_names_datasets_after_model_name(installed_version, expected):
    with patch("cosmos.operators.local.version", return_value=installed_version):
        assert DbtLocalBaseOperator._openlineage_names_datasets_after_model_name() is expected


def test_openlineage_names_datasets_after_model_name_when_the_library_is_not_found():
    with patch("cosmos.operators.local.version", side_effect=PackageNotFoundError):
        assert DbtLocalBaseOperator._openlineage_names_datasets_after_model_name() is True


def test_name_openlineage_datasets_after_alias():
    """The processor reads model, seed and snapshot nodes with their alias as name; other nodes are unchanged."""
    nodes = {
        "model.p.stg_users.v1": {"name": "stg_users", "alias": "stg_users_v1"},
        "model.p.stg_users.v2": {"name": "stg_users", "alias": "stg_users_v2"},
        "model.p.orders": {"name": "orders", "alias": "custom_orders"},
        "seed.p.countries": {"name": "countries", "alias": "countries"},
        "snapshot.p.users_snapshot": {"name": "users_snapshot", "alias": "users_history"},
        "model.p.no_alias": {"name": "no_alias"},
        "test.p.not_null_orders_id": {"name": "not_null_orders_id", "alias": "not_null_orders_id_alias"},
    }
    sources = {"source.p.raw.users": {"name": "users"}}
    manifest = {"nodes": nodes, "sources": sources, "parent_map": {}}
    processor = MagicMock()
    processor.get_dbt_metadata.return_value = (manifest, "run_results", "profile", "catalog")

    DbtLocalBaseOperator._name_openlineage_datasets_after_alias(processor)
    new_manifest, *other_metadata = processor.get_dbt_metadata()

    assert {unique_id: node["name"] for unique_id, node in new_manifest["nodes"].items()} == {
        "model.p.stg_users.v1": "stg_users_v1",
        "model.p.stg_users.v2": "stg_users_v2",
        "model.p.orders": "custom_orders",
        "seed.p.countries": "countries",
        "snapshot.p.users_snapshot": "users_history",
        "model.p.no_alias": "no_alias",
        "test.p.not_null_orders_id": "not_null_orders_id",
    }
    assert new_manifest["sources"] == sources
    assert other_metadata == ["run_results", "profile", "catalog"]
    # The manifest read by the processor is not changed in place.
    assert nodes["model.p.stg_users.v1"]["name"] == "stg_users"


@patch("cosmos.operators.local.DbtLocalBaseOperator._name_openlineage_datasets_after_alias")
@patch("cosmos.operators.local.DbtLocalBaseOperator._get_dbt_local_artifact_processor")
@pytest.mark.parametrize("names_datasets_after_model_name", [True, False])
def test_calculate_openlineage_events_completes_names_datasets_after_alias_only_when_needed(
    mock_get_processor, mock_name_after_alias, names_datasets_after_model_name
):
    instance = mock_get_processor.return_value.return_value
    instance.parse.return_value = MagicMock(completes=[])
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=DBT_PROJ_DIR, should_store_compiled_sql=False
    )

    with patch(
        "cosmos.operators.local.DbtLocalBaseOperator._openlineage_names_datasets_after_model_name",
        return_value=names_datasets_after_model_name,
    ):
        dbt_base_operator.calculate_openlineage_events_completes(env={}, project_dir=DBT_PROJ_DIR)

    if names_datasets_after_model_name:
        mock_name_after_alias.assert_called_once_with(instance)
    else:
        mock_name_after_alias.assert_not_called()


def test_dbt_local_artifact_processor_imported_lazily():
    """Regression: importing ``cosmos.operators.local`` must not import the heavy openlineage
    ``DbtLocalArtifactProcessor`` at module load (that import is what we defer to keep it off the DAG-parse path).

    Runs in a subprocess with a meta-path finder that blocks ``openlineage.common.provider.dbt.local``, so importing
    Cosmos succeeds only if that import is genuinely deferred. This holds whether or not openlineage is installed."""
    code = "\n".join(
        [
            "import sys",
            "from importlib.abc import MetaPathFinder",
            "BLOCKED = 'openlineage.common.provider.dbt.local'",
            "class _Blocker(MetaPathFinder):",
            "    def find_spec(self, name, path, target=None):",
            "        assert name != BLOCKED, BLOCKED + ' imported at module load time'",
            "        return None",
            "sys.meta_path.insert(0, _Blocker())",
            "import cosmos.operators.local",
            "print('OK')",
        ]
    )
    # timeout so a stalled child fails the test deterministically instead of hanging the suite.
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert "OK" in result.stdout


@patch("cosmos.operators.local.DbtLocalBaseOperator._handle_post_execution")
@patch("cosmos.operators.local.DbtLocalBaseOperator.handle_exception")
@patch("cosmos.operators.local.DbtLocalBaseOperator._get_dbt_local_artifact_processor")
@patch("cosmos.config.ProfileConfig.ensure_profile")
@patch("cosmos.operators.local.DbtLocalBaseOperator.invoke_dbt")
@patch("cosmos.operators.local.DbtLocalBaseOperator._clone_project")
@patch("cosmos.operators.local.tempfile.TemporaryDirectory")
def test_run_command_passes_full_cmd_with_profiles_dir_to_openlineage_processor(
    mock_tmp_dir,
    mock_clone_project,
    mock_invoke_dbt,
    mock_ensure_profile,
    mock_get_processor,
    mock_handle_exception,
    mock_handle_post_execution,
    tmp_path,
):
    """Tests that run_command forwards the full dbt CLI (including --profiles-dir) to DbtLocalArtifactProcessor."""
    profile_path = tmp_path / "profiles" / "profiles.yml"
    mock_tmp_dir.return_value.__enter__.return_value = str(tmp_path)
    mock_ensure_profile.return_value.__enter__.return_value = (profile_path, {})
    mock_invoke_dbt.return_value = MagicMock()

    mock_processor = mock_get_processor.return_value
    mock_processor_instance = MagicMock()
    mock_processor_instance.parse.return_value = MagicMock(completes=[])
    mock_processor.return_value = mock_processor_instance

    # Simulate DbtLocalArtifactProcessor.__init__ accepting dbt_command_line
    mock_sig = MagicMock()
    mock_sig.parameters = {"dbt_command_line": MagicMock()}

    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        emit_datasets=False,
        install_deps=False,
        invocation_mode=InvocationMode.SUBPROCESS,
    )

    with patch("cosmos.operators.local.inspect.signature", return_value=mock_sig):
        operator.run_command(
            cmd=["dbt", "cmd"],
            env={},
            context={"run_id": "test_run_id", "task_instance": MagicMock()},
        )

    mock_processor.assert_called_once()
    call_kwargs = mock_processor.call_args.kwargs
    assert "dbt_command_line" in call_kwargs
    assert "--profiles-dir" in call_kwargs["dbt_command_line"]
    # Verify the base command is also present (full_cmd = cmd + flags)
    assert "dbt" in call_kwargs["dbt_command_line"]
    assert "cmd" in call_kwargs["dbt_command_line"]


@pytest.mark.parametrize(
    "operator_class,expected_template",
    [
        (
            DbtSeedLocalOperator,
            (
                "env",
                "select",
                "exclude",
                "selector",
                "vars",
                "models",
                "dbt_cmd_flags",
                "emit_datasets",
                "compiled_sql",
                "freshness",
                "install_deps",
                "full_refresh",
            ),
        ),
        (
            DbtRunLocalOperator,
            (
                "env",
                "select",
                "exclude",
                "selector",
                "vars",
                "models",
                "dbt_cmd_flags",
                "emit_datasets",
                "compiled_sql",
                "freshness",
                "install_deps",
                "full_refresh",
            ),
        ),
        (
            DbtBuildLocalOperator,
            (
                "env",
                "select",
                "exclude",
                "selector",
                "vars",
                "models",
                "dbt_cmd_flags",
                "emit_datasets",
                "compiled_sql",
                "freshness",
                "install_deps",
                "full_refresh",
            ),
        ),
        (
            DbtSourceLocalOperator,
            (
                "env",
                "select",
                "exclude",
                "selector",
                "vars",
                "models",
                "dbt_cmd_flags",
                "emit_datasets",
                "compiled_sql",
                "freshness",
                "install_deps",
            ),
        ),
    ],
)
def test_dbt_base_operator_template_fields(operator_class, expected_template):
    # Check if value of template fields is what we expect for the operators we're validating
    dbt_base_operator = operator_class(profile_config=profile_config, task_id="my-task", project_dir="my/dir")
    assert dbt_base_operator.template_fields == expected_template


@patch.object(DbtDocsGCSLocalOperator, "required_files", ["file1", "file2"])
def test_dbt_docs_gcs_local_operator():
    mock_gcs = MagicMock()
    with patch.dict(sys.modules, {"airflow.providers.google.cloud.hooks.gcs": mock_gcs}):
        operator = DbtDocsGCSLocalOperator(
            task_id="fake-task",
            project_dir="fake-dir",
            profile_config=profile_config,
            connection_id="fake-conn",
            bucket_name="fake-bucket",
            folder_dir="fake-folder",
        )
        operator.upload_to_cloud_storage("fake-dir")

        # assert that GCSHook was called with the connection id
        mock_gcs.GCSHook.assert_called_once_with("fake-conn")

        mock_hook = mock_gcs.GCSHook.return_value
        # assert that upload was called twice with the expected arguments
        assert mock_hook.upload.call_count == 2
        expected_upload_calls = [
            call(filename="fake-dir/target/file1", bucket_name="fake-bucket", object_name="fake-folder/file1"),
            call(filename="fake-dir/target/file2", bucket_name="fake-bucket", object_name="fake-folder/file2"),
        ]
        mock_hook.upload.assert_has_calls(expected_upload_calls)


@pytest.mark.integration
@patch("cosmos.operators.local.AbstractDbtLocalBase._upload_sql_files")
@patch("cosmos.operators.local.DbtLocalBaseOperator._override_rtif")
@patch("cosmos.operators.local.DbtLocalBaseOperator.handle_exception_subprocess")
@patch("cosmos.config.ProfileConfig.ensure_profile")
@patch("cosmos.operators.local.DbtLocalBaseOperator.run_subprocess")
@patch("cosmos.operators.local.DbtLocalBaseOperator.run_dbt_runner")
@patch("cosmos.operators.local.tempfile.TemporaryDirectory")
@pytest.mark.parametrize("invocation_mode", [InvocationMode.SUBPROCESS, InvocationMode.DBT_RUNNER])
def test_operator_execute_deps_parameters(
    mock_temporary_directory,
    mock_dbt_runner,
    mock_subprocess,
    mock_ensure_profile,
    mock_exception_handling,
    mock_override_rtif,
    mock_upload_sql_files,
    invocation_mode,
    tmp_path,
):
    project_dir = tmp_path / "mock_project_tmp_dir"
    project_dir.mkdir()

    expected_call_kwargs = [
        "/usr/local/bin/dbt",
        "deps",
        "--project-dir",
        project_dir.as_posix(),
        "--profiles-dir",
        "/path/to",
        "--profile",
        "default",
        "--target",
        "dev",
    ]
    task = DbtRunLocalOperator(
        dag=DAG("sample_dag", start_date=datetime(2024, 4, 16)),
        profile_config=real_profile_config,
        task_id="my-task",
        project_dir=DBT_PROJ_DIR,
        install_deps=True,
        emit_datasets=False,
        dbt_executable_path="/usr/local/bin/dbt",
        invocation_mode=invocation_mode,
    )
    mock_ensure_profile.return_value.__enter__.return_value = (Path("/path/to/profile"), {"ENV_VAR": "value"})
    mock_temporary_directory.return_value.__enter__.return_value = project_dir.as_posix()
    task.execute(context={"task_instance": MagicMock(), "run_id": "test_run_id"})
    if invocation_mode == InvocationMode.SUBPROCESS:
        assert mock_subprocess.call_args_list[0].kwargs["command"] == expected_call_kwargs
    elif invocation_mode == InvocationMode.DBT_RUNNER:
        mock_dbt_runner.all_args_list[0].kwargs["command"] == expected_call_kwargs


def test_dbt_docs_local_operator_with_static_flag():
    # Check when static flag is passed, the required files are correctly adjusted to a single file
    operator = DbtDocsLocalOperator(
        task_id="fake-task",
        project_dir="fake-dir",
        profile_config=profile_config,
        dbt_cmd_flags=["--static"],
    )
    assert operator.required_files == ["static_index.html"]


def test_dbt_docs_local_operator_ignores_graph_gpickle():
    # Check when --no-write-json is passed, graph.gpickle is removed.
    # This is only currently relevant for subclasses, but will become more generally relevant in the future.
    class CustomDbtDocsLocalOperator(DbtDocsLocalOperator):
        required_files = ["index.html", "manifest.json", "graph.gpickle", "catalog.json"]

    operator = CustomDbtDocsLocalOperator(
        task_id="fake-task",
        project_dir="fake-dir",
        profile_config=profile_config,
        dbt_cmd_global_flags=["--no-write-json"],
    )
    assert operator.required_files == ["index.html", "manifest.json", "catalog.json"]


# mimetypes also reads the host's mime.types files, so a host that knows parquet reports its own type for it.
PARQUET_CONTENT_TYPE = mimetypes.guess_type("x.parquet")[0] or "application/octet-stream"


def _docs_target_dir(tmp_path, dbt_oss: bool) -> str:
    """A project dir whose target/ holds the docs written by dbt 1 or by dbt-oss."""
    target = tmp_path / "target"
    if dbt_oss:
        files = ["index.html", "manifest.json", "run_results.json", "assets/app.js", "assets/styles/site.css"]
        files += ["assets/styles/theme.css"]
        files += ["info_schema/v1/dbt.models.parquet", "private/index/x.parquet"]
    else:
        files = ["index.html", "manifest.json", "catalog.json", "run_results.json"]
    for name in files:
        (target / name).parent.mkdir(parents=True, exist_ok=True)
        (target / name).write_text("x")
    return tmp_path.as_posix()


def _docs_operator(operator_class, **kwargs):
    return operator_class(
        task_id="fake-task",
        project_dir="fake-dir",
        profile_config=profile_config,
        connection_id="fake-conn",
        bucket_name="fake-bucket",
        **kwargs,
    )


def test_dbt_docs_files_to_upload_is_required_files_for_dbt_1(tmp_path):
    operator = DbtDocsLocalOperator(task_id="fake-task", project_dir="fake-dir", profile_config=profile_config)
    target_dir = _docs_target_dir(tmp_path, dbt_oss=False) + "/target"
    assert operator._files_to_upload(target_dir) == ["index.html", "manifest.json", "catalog.json"]


def test_dbt_docs_files_to_upload_is_required_files_when_target_is_missing():
    operator = DbtDocsLocalOperator(task_id="fake-task", project_dir="fake-dir", profile_config=profile_config)
    assert operator._files_to_upload("fake-dir/target") == ["index.html", "manifest.json", "catalog.json"]


def test_dbt_docs_files_to_upload_is_the_site_for_dbt_oss(tmp_path):
    operator = DbtDocsLocalOperator(task_id="fake-task", project_dir="fake-dir", profile_config=profile_config)
    target_dir = _docs_target_dir(tmp_path, dbt_oss=True) + "/target"
    # The site only: not run_results.json nor the private/ state that dbt-oss also writes to target/.
    assert operator._files_to_upload(target_dir) == [
        "index.html",
        "manifest.json",
        "assets/app.js",
        "assets/styles/site.css",
        "assets/styles/theme.css",
        "info_schema/v1/dbt.models.parquet",
    ]


def test_dbt_docs_files_to_upload_is_sorted_whatever_the_order_of_the_filesystem(tmp_path):
    operator = DbtDocsLocalOperator(task_id="fake-task", project_dir="fake-dir", profile_config=profile_config)
    target_dir = _docs_target_dir(tmp_path, dbt_oss=True) + "/target"
    rglob = Path.rglob

    def reversed_rglob(self, pattern):
        return iter(sorted(rglob(self, pattern), reverse=True))

    with patch.object(Path, "rglob", reversed_rglob):
        files = operator._files_to_upload(target_dir)

    assert files == [
        "index.html",
        "manifest.json",
        "assets/app.js",
        "assets/styles/site.css",
        "assets/styles/theme.css",
        "info_schema/v1/dbt.models.parquet",
    ]


def test_dbt_docs_keeps_dbt_1_files_when_catalog_json_is_present(tmp_path):
    operator = DbtDocsLocalOperator(task_id="fake-task", project_dir="fake-dir", profile_config=profile_config)
    target_dir = _docs_target_dir(tmp_path, dbt_oss=True) + "/target"
    (tmp_path / "target" / "catalog.json").write_text("x")
    assert operator._files_to_upload(target_dir) == ["index.html", "manifest.json", "catalog.json"]


def test_dbt_docs_gcs_local_operator_uploads_the_dbt_oss_site(tmp_path):
    project_dir = _docs_target_dir(tmp_path, dbt_oss=True)
    mock_gcs = MagicMock()
    with patch.dict(sys.modules, {"airflow.providers.google.cloud.hooks.gcs": mock_gcs}):
        operator = _docs_operator(DbtDocsGCSLocalOperator, folder_dir="docs")
        operator.upload_to_cloud_storage(project_dir)

    calls = mock_gcs.GCSHook.return_value.upload.call_args_list
    # GCSHook.upload would send application/octet-stream for all of them without a mime_type.
    assert [(c.kwargs["object_name"], c.kwargs["mime_type"]) for c in calls] == [
        ("docs/index.html", "text/html"),
        ("docs/manifest.json", "application/json"),
        ("docs/assets/app.js", mimetypes.guess_type("app.js")[0]),
        ("docs/assets/styles/site.css", "text/css"),
        ("docs/assets/styles/theme.css", "text/css"),
        ("docs/info_schema/v1/dbt.models.parquet", PARQUET_CONTENT_TYPE),
    ]


def test_dbt_docs_gcs_local_operator_sets_no_mime_type_for_dbt_1(tmp_path):
    project_dir = _docs_target_dir(tmp_path, dbt_oss=False)
    mock_gcs = MagicMock()
    with patch.dict(sys.modules, {"airflow.providers.google.cloud.hooks.gcs": mock_gcs}):
        operator = _docs_operator(DbtDocsGCSLocalOperator)
        operator.upload_to_cloud_storage(project_dir)

    calls = mock_gcs.GCSHook.return_value.upload.call_args_list
    assert [c.kwargs["object_name"] for c in calls] == ["index.html", "manifest.json", "catalog.json"]
    assert all("mime_type" not in c.kwargs for c in calls)


def test_dbt_docs_s3_local_operator_uploads_dbt_1_files_as_html(tmp_path):
    project_dir = _docs_target_dir(tmp_path, dbt_oss=False)
    mock_s3 = MagicMock()
    with patch.dict(sys.modules, {"airflow.providers.amazon.aws.hooks.s3": mock_s3}):
        operator = _docs_operator(DbtDocsS3LocalOperator)
        operator.upload_to_cloud_storage(project_dir)

    mock_s3.S3Hook.assert_called_once_with("fake-conn", extra_args={"ContentType": "text/html"})
    keys = [c.kwargs["key"] for c in mock_s3.S3Hook.return_value.load_file.call_args_list]
    assert keys == ["index.html", "manifest.json", "catalog.json"]


def test_dbt_docs_s3_local_operator_uploads_the_dbt_oss_site_with_content_types(tmp_path):
    project_dir = _docs_target_dir(tmp_path, dbt_oss=True)
    uploads = []

    def make_hook(connection_id, extra_args):
        hook = MagicMock()
        hook.load_file.side_effect = lambda **kwargs: uploads.append((kwargs["key"], extra_args["ContentType"]))
        return hook

    mock_s3 = MagicMock()
    mock_s3.S3Hook.side_effect = make_hook
    with patch.dict(sys.modules, {"airflow.providers.amazon.aws.hooks.s3": mock_s3}):
        operator = _docs_operator(DbtDocsS3LocalOperator, folder_dir="docs")
        operator.upload_to_cloud_storage(project_dir)

    assert uploads == [
        ("docs/index.html", "text/html"),
        ("docs/manifest.json", "application/json"),
        ("docs/assets/app.js", mimetypes.guess_type("app.js")[0]),
        ("docs/assets/styles/site.css", "text/css"),
        ("docs/assets/styles/theme.css", "text/css"),
        ("docs/info_schema/v1/dbt.models.parquet", PARQUET_CONTENT_TYPE),
    ]
    # One hook per content type, not one per file: six files, one of the five types is shared by two of them.
    assert mock_s3.S3Hook.call_count == 5


def test_dbt_docs_azure_local_operator_uploads_the_dbt_oss_site_with_content_types(tmp_path):
    project_dir = _docs_target_dir(tmp_path, dbt_oss=True)
    mock_wasb = MagicMock()
    mock_blob = MagicMock()
    mock_blob.ContentSettings.side_effect = lambda content_type: content_type
    modules = {
        "airflow.providers.microsoft.azure.hooks.wasb": mock_wasb,
        "azure.storage.blob": mock_blob,
    }
    with patch.dict(sys.modules, modules):
        operator = _docs_operator(DbtDocsAzureStorageLocalOperator)
        operator.upload_to_cloud_storage(project_dir)

    calls = mock_wasb.WasbHook.return_value.load_file.call_args_list
    assert [(c.kwargs["blob_name"], c.kwargs["content_settings"]) for c in calls] == [
        ("index.html", "text/html"),
        ("manifest.json", "application/json"),
        ("assets/app.js", mimetypes.guess_type("app.js")[0]),
        ("assets/styles/site.css", "text/css"),
        ("assets/styles/theme.css", "text/css"),
        ("info_schema/v1/dbt.models.parquet", PARQUET_CONTENT_TYPE),
    ]


def test_dbt_docs_azure_local_operator_sets_no_content_settings_for_dbt_1(tmp_path):
    project_dir = _docs_target_dir(tmp_path, dbt_oss=False)
    mock_wasb = MagicMock()
    with patch.dict(sys.modules, {"airflow.providers.microsoft.azure.hooks.wasb": mock_wasb}):
        operator = _docs_operator(DbtDocsAzureStorageLocalOperator)
        operator.upload_to_cloud_storage(project_dir)

    calls = mock_wasb.WasbHook.return_value.load_file.call_args_list
    assert [c.kwargs["blob_name"] for c in calls] == ["index.html", "manifest.json", "catalog.json"]
    assert all("content_settings" not in c.kwargs for c in calls)


@patch("cosmos.hooks.subprocess.FullOutputSubprocessHook.send_sigint")
def test_dbt_local_operator_on_kill_sigint(mock_send_sigint) -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        cancel_query_on_kill=True,
        invocation_mode=InvocationMode.SUBPROCESS,
    )

    dbt_base_operator.on_kill()

    mock_send_sigint.assert_called_once()


@patch("cosmos.hooks.subprocess.FullOutputSubprocessHook.send_sigterm")
def test_dbt_local_operator_on_kill_sigterm(mock_send_sigterm) -> None:
    dbt_base_operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        cancel_query_on_kill=False,
        invocation_mode=InvocationMode.SUBPROCESS,
    )

    dbt_base_operator.on_kill()

    mock_send_sigterm.assert_called_once()


def test_handle_exception_subprocess(caplog):
    """
    Test the handle_exception_subprocess method of the DbtLocalBaseOperator class for non-zero dbt exit code.
    """
    caplog.set_level(logging.ERROR)
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=None,
        task_id="my-task",
        project_dir="my/dir",
    )
    full_output = ["n" * n for n in range(1, 1000)]
    result = FullOutputSubprocessResult(exit_code=1, output="test", full_output=full_output)

    # Test when exit_code is non-zero
    with pytest.raises(AirflowException) as err_context:
        operator.handle_exception_subprocess(result)

    assert len(str(err_context.value)) < 100  # Ensure the error message is not too long
    assert "\n".join(full_output) in caplog.text


def test_handle_exception_subprocess_surfaces_failing_tests():
    """Failing dbt nodes are included in the raised exception. Issue #1806."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=None,
        task_id="my-task",
        project_dir="my/dir",
    )
    full_output = [
        "20:30:02  Failure in test not_null_my_model_id (models/schema.yml)",
        "20:30:02    Got 5 results, configured to fail if != 0",
    ]
    result = FullOutputSubprocessResult(exit_code=1, output="test", full_output=full_output)

    with pytest.raises(AirflowException) as err_context:
        operator.handle_exception_subprocess(result)

    message = str(err_context.value)
    assert "non-zero exit code 1" in message
    assert "not_null_my_model_id" in message
    assert "Got 5 results, configured to fail if != 0" in message


@pytest.fixture
def mock_context():
    return MagicMock()


@pytest.fixture
def mock_session():
    return MagicMock()


@patch("cosmos.operators.local.Path")
def test_store_freshness_json(mock_path_class, mock_context, mock_session):
    instance = DbtSourceLocalOperator(
        task_id="test",
        profile_config=None,
        project_dir="my/dir",
    )

    # Mock the behavior of Path.exists() and Path.read_text()
    mock_sources_json_path = MagicMock()
    mock_path_class.return_value = mock_sources_json_path
    mock_sources_json_path.exists.return_value = True
    mock_sources_json_path.read_text.return_value = '{"key": "value"}'

    # Expected formatted JSON content
    expected_freshness = json.dumps({"key": "value"}, indent=4)

    # Call the method under test
    instance.store_freshness_json(tmp_project_dir="/mock/dir", context=mock_context)

    # Verify the freshness attribute is set correctly
    assert instance.freshness == expected_freshness


@patch("cosmos.operators.local.Path")
def test_store_freshness_json_no_file(mock_path_class, mock_context, mock_session):
    # Create an instance of the class that contains the method
    instance = DbtSourceLocalOperator(
        task_id="test",
        profile_config=None,
        project_dir="my/dir",
    )

    # Mock the behavior of Path.exists() and Path.read_text()
    mock_sources_json_path = MagicMock()
    mock_path_class.return_value = mock_sources_json_path
    mock_sources_json_path.exists.return_value = False

    # Call the method under test
    instance.store_freshness_json(tmp_project_dir="/mock/dir", context=mock_context)

    # Verify the freshness attribute is set correctly
    assert instance.freshness == ""


def test_store_freshness_not_store_compiled_sql(mock_context, mock_session):
    instance = DbtSourceLocalOperator(
        task_id="test",
        profile_config=None,
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )

    # Call the method under test
    instance.store_freshness_json(tmp_project_dir="/mock/dir", context=mock_context)

    # Verify the freshness attribute is set correctly
    assert instance.freshness == ""


@pytest.mark.parametrize(
    "invocation_mode, expected_extract_function",
    [
        (InvocationMode.SUBPROCESS, "cosmos.operators.local.extract_freshness_warn_msg"),
        (InvocationMode.DBT_RUNNER, "cosmos.dbt.runner.extract_message_by_status"),
    ],
)
def test_handle_warnings(invocation_mode, expected_extract_function, mock_context):
    result = MagicMock()

    instance = DbtSourceLocalOperator(
        task_id="test",
        profile_config=None,
        project_dir="my/dir",
        on_warning_callback=lambda context: print(context),
        invocation_mode=invocation_mode,
    )

    with (
        patch(expected_extract_function) as mock_extract_issues,
        patch.object(instance, "on_warning_callback") as mock_on_warning_callback,
    ):
        mock_extract_issues.return_value = (["test_name1", "test_name2"], ["test_name1", "test_name2"])

        instance._handle_warnings(result, mock_context)

        mock_extract_issues.assert_called_once_with(result)

        mock_on_warning_callback.assert_called_once_with(
            {**mock_context, "test_names": ["test_name1", "test_name2"], "test_results": ["test_name1", "test_name2"]}
        )


def test_dbt_compile_local_operator_initialisation():
    operator = DbtCompileLocalOperator(
        task_id="fake-task",
        profile_config=profile_config,
        project_dir="fake-dir",
    )
    assert operator.should_upload_compiled_sql is True
    assert "compile" in operator.base_cmd


@patch("cosmos.operators.local.DbtLocalBaseOperator._override_rtif")
@patch("cosmos.operators.local.AbstractDbtLocalBase._upload_sql_files")
@patch("cosmos.operators.local.AbstractDbtLocalBase.store_compiled_sql")
def test_dbt_compile_local_operator_execute(store_compiled_sql, _upload_sql_files, mock_override_rtif):
    operator = DbtCompileLocalOperator(
        task_id="fake-task",
        profile_config=profile_config,
        project_dir="fake-dir",
    )

    operator._handle_post_execution("fake-dir", {})

    assert operator.should_upload_compiled_sql is True
    _upload_sql_files.assert_called_once()
    store_compiled_sql.assert_called_once()
    mock_override_rtif.assert_called_once()


def test_dbt_clone_local_operator_initialisation():
    operator = DbtCloneLocalOperator(
        profile_config=profile_config,
        project_dir=DBT_PROJ_DIR,
        task_id="clone",
        dbt_cmd_flags=["--state", "/usr/local/airflow/dbt/jaffle_shop/target"],
        install_deps=True,
        append_env=True,
    )

    assert "clone" in operator.base_cmd


@pytest.mark.parametrize(
    "rem_target_path, rem_target_path_conn_id",
    [
        (None, "aws_s3_conn"),
        ("unknown://some-bucket/cache", None),
    ],
)
def test_config_remote_target_path_unset_settings(rem_target_path, rem_target_path_conn_id):
    with patch("cosmos.operators.local.remote_target_path", new=rem_target_path):
        with patch("cosmos.operators.local.remote_target_path_conn_id", new=rem_target_path_conn_id):
            operator = DbtCompileLocalOperator(
                task_id="fake-task",
                profile_config=profile_config,
                project_dir="fake-dir",
            )
            target_path, target_conn = operator._configure_remote_target_path()
        assert target_path is None
        assert target_conn is None


@patch("cosmos.operators.local.remote_target_path", new="s3://some-bucket/target")
@patch("cosmos.operators.local.remote_target_path_conn_id", new="aws_s3_conn")
@patch("cosmos.operators.local.ObjectStoragePath")
def test_configure_remote_target_path(mock_object_storage_path):
    operator = DbtCompileLocalOperator(
        task_id="fake-task",
        profile_config=profile_config,
        project_dir="fake-dir",
    )
    mock_remote_path = MagicMock()
    mock_object_storage_path.return_value.exists.return_value = True
    mock_object_storage_path.return_value = mock_remote_path
    target_path, target_conn = operator._configure_remote_target_path()
    assert target_path == mock_remote_path
    assert target_conn == "aws_s3_conn"
    mock_object_storage_path.assert_called_with("s3://some-bucket/target", conn_id="aws_s3_conn")

    mock_object_storage_path.return_value.exists.return_value = False
    mock_object_storage_path.return_value.mkdir.return_value = MagicMock()
    _, _ = operator._configure_remote_target_path()
    mock_object_storage_path.return_value.mkdir.assert_called_with(parents=True, exist_ok=True)


@patch("cosmos.operators.local.DbtCompileLocalOperator._configure_remote_target_path")
def test_upload_compiled_sql_no_remote_path_raises_error(mock_configure_remote):
    operator = DbtCompileLocalOperator(
        task_id="fake-task",
        profile_config=profile_config,
        project_dir="fake-dir",
    )

    mock_configure_remote.return_value = (None, None)

    tmp_project_dir = "/fake/tmp/project"

    with pytest.raises(CosmosValueError, match="remote target path is not configured"):
        operator._upload_sql_files(tmp_project_dir, "compiled")


def test_upload_sql_files_xcom(tmp_path):
    sql_query = "SELECT 1;"
    sql_file = tmp_path / "target" / "models" / "dest.sql"
    sql_file.parent.mkdir(parents=True, exist_ok=True)
    sql_file.write_text(sql_query)

    mock_context = {"ti": MagicMock()}

    obj = DbtRunLocalOperator(
        task_id="test",
        project_dir="/tmp",
        profile_config=profile_config,
    )
    obj._construct_dest_file_path = lambda a, b, c, d: "dest.sql"

    obj._upload_sql_files_xcom(mock_context, str(tmp_path), "models")

    compressed_sql = zlib.compress(sql_query.encode("utf-8"))
    compressed_b64_sql = base64.b64encode(compressed_sql).decode("utf-8")
    mock_context["ti"].xcom_push.assert_called_once_with(key="dest.sql", value=compressed_b64_sql)


@patch("cosmos.settings.upload_sql_to_xcom", False)
@patch("cosmos.operators.local.ObjectStoragePath.copy")
@patch("cosmos.operators.local.ObjectStoragePath")
@patch("cosmos.operators.local.DbtCompileLocalOperator._configure_remote_target_path")
def test_upload_compiled_sql_should_upload(mock_configure_remote, mock_object_storage_path, mock_copy):
    """Test upload_compiled_sql when should_upload_compiled_sql is True and uploads files."""
    operator = DbtCompileLocalOperator(
        task_id="fake-task",
        profile_config=profile_config,
        project_dir="fake-dir",
        dag=DAG("test_dag", start_date=datetime(2024, 4, 16)),
        extra_context={"dbt_dag_task_group_identifier": "test_dag"},
    )

    mock_configure_remote.return_value = ("mock_remote_path", "mock_conn_id")

    tmp_project_dir = "/fake/tmp/project"
    source_compiled_dir = Path(tmp_project_dir) / "target" / "compiled"

    file1 = MagicMock(spec=Path)
    file1.is_file.return_value = True
    file1.__str__.return_value = str(source_compiled_dir / "file1.sql")

    file2 = MagicMock(spec=Path)
    file2.is_file.return_value = True
    file2.__str__.return_value = str(source_compiled_dir / "file2.sql")

    files = [file1, file2]

    operator.extra_context["run_id"] = "test_run_id"
    with patch.object(Path, "rglob", return_value=files):
        operator._upload_sql_files(tmp_project_dir, "compiled")

        for file_path in files:
            rel_path = os.path.relpath(str(file_path), str(source_compiled_dir))
            expected_dest_path = f"mock_remote_path/test_dag/test_run_id/compiled/{rel_path.lstrip('/')}"
            mock_object_storage_path.assert_any_call(expected_dest_path, conn_id="mock_conn_id")
            mock_object_storage_path.return_value.copy.assert_any_call(mock_object_storage_path.return_value)


def test_mock_dbt_adapter_valid_context():
    """
    Test that the _mock_dbt_adapter method calls the correct mock adapter function
    when provided with a valid async_context.
    """
    async_context = {
        "async_operator": MagicMock(),
        "profile_type": "bigquery",
    }
    AbstractDbtLocalBase.__abstractmethods__ = set()
    operator = AbstractDbtLocalBase(task_id="test_task", project_dir="test_project", profile_config=MagicMock())
    with patch("cosmos.operators.local.load_method_from_module") as mock_load_method:
        operator._mock_dbt_adapter(async_context)

    expected_module_path = "cosmos.operators._asynchronous.bigquery"
    expected_method_name = "_mock_bigquery_adapter"
    mock_load_method.assert_called_once_with(expected_module_path, expected_method_name)


def test_mock_dbt_adapter_missing_async_context():
    """
    Test that the _mock_dbt_adapter method raises a CosmosValueError
    when async_context is None.
    """
    AbstractDbtLocalBase.__abstractmethods__ = set()
    operator = AbstractDbtLocalBase(task_id="test_task", project_dir="test_project", profile_config=MagicMock())
    with pytest.raises(CosmosValueError, match="`async_context` is necessary for running the model asynchronously"):
        operator._mock_dbt_adapter(None)


def test_mock_dbt_adapter_missing_profile_type():
    """
    Test that the _mock_dbt_adapter method raises a CosmosValueError
    when profile_type is missing in async_context.
    """
    async_context = {
        "async_operator": MagicMock(),
    }
    AbstractDbtLocalBase.__abstractmethods__ = set()
    operator = AbstractDbtLocalBase(task_id="test_task", project_dir="test_project", profile_config=MagicMock())
    with pytest.raises(CosmosValueError, match="`profile_type` needs to be specified in `async_context`"):
        operator._mock_dbt_adapter(async_context)


def test_mock_dbt_adapter_unsupported_profile_type():
    """
    Test that the _mock_dbt_adapter method raises a CosmosValueError
    when the profile_type is not supported.
    """
    async_context = {
        "async_operator": MagicMock(),
        "profile_type": "unsupported_profile",
    }
    AbstractDbtLocalBase.__abstractmethods__ = set()
    operator = AbstractDbtLocalBase(task_id="test_task", project_dir="test_project", profile_config=MagicMock())
    with pytest.raises(
        ModuleNotFoundError,
        match="Module cosmos.operators._asynchronous.unsupported_profile not found",
    ):
        operator._mock_dbt_adapter(async_context)


@patch("airflow.providers.google.cloud.operators.bigquery.BigQueryInsertJobOperator.execute")
@patch("cosmos.operators.local.AbstractDbtLocalBase._read_run_sql_from_target_dir")
@patch("cosmos.operators.local.settings.enable_setup_async_task", False)
def test_async_execution_without_start_task(mock_read_sql, mock_bq_execute):
    from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

    mock_read_sql.return_value = "select * from 1;"
    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir="/tmp",
        profile_config=profile_config,
    )
    operator._handle_async_execution(
        "/tmp", {}, {"profile_type": "bigquery", "async_operator": BigQueryInsertJobOperator}
    )
    mock_bq_execute.assert_called_once()


def test_build_and_run_cmd_with_full_refresh_in_async_mode():
    """Test that build_and_run_cmd adds --full-refresh flag when full_refresh is True in async mode."""
    AbstractDbtLocalBase.__abstractmethods__ = set()

    with patch("cosmos.operators.local.settings.enable_setup_async_task", True):
        operator = AbstractDbtLocalBase(
            task_id="test_task",
            project_dir="/tmp",
            profile_config=profile_config,
        )
        operator.full_refresh = True

        with patch.object(operator, "build_cmd") as mock_build_cmd:
            mock_build_cmd.return_value = (["dbt", "run"], {})

            with patch.object(operator, "run_command"):
                operator.build_and_run_cmd(context={}, run_as_async=True)
                cmd_flags_arg = mock_build_cmd.call_args[1].get("cmd_flags", [])
                assert "--full-refresh" in cmd_flags_arg


@patch("cosmos.operators.local.DbtRunLocalOperator.run_command")
def test_build_and_run_cmd_invokes_interceptors(mock_run_command):
    """
    Test that `build_and_run_cmd` calls interceptors before `build_cmd` and that modified vars/env are used.
    """
    context = {"run_id": "test_run", "data_interval_start": MagicMock(), "data_interval_end": MagicMock()}
    interceptor_mock = MagicMock()

    def interceptor_modify_vars_and_env(context, task):
        interceptor_mock(context, task)
        task.vars = {"new_var": "new_var_value"}
        task.env = {"NEW_ENV_VAR": "new_env_var_value"}

    operator = DbtRunLocalOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        vars=None,
        env=None,
        interceptors=[interceptor_modify_vars_and_env],
    )

    operator.build_and_run_cmd(context=context)

    interceptor_mock.assert_called_once_with(context, operator)
    assert operator.vars == {"new_var": "new_var_value"}
    assert operator.env == {"NEW_ENV_VAR": "new_env_var_value"}

    call_kwargs = mock_run_command.call_args[1]
    cmd = call_kwargs["cmd"]
    env = call_kwargs["env"]

    assert "--vars" in cmd
    assert "--vars" == cmd[2]
    assert "new_var: new_var_value" in cmd[3]
    assert env.get("NEW_ENV_VAR") == "new_env_var_value"


def test_read_run_sql_from_target_dir():
    tmp_project_dir = "/tmp/project"
    sql_context = {"dbt_node_config": {"file_path": "/path/to/file.sql"}, "package_name": "package_name"}

    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir="/tmp",
        profile_config=profile_config,
    )

    expected_sql_content = "SELECT * FROM my_table;"
    with patch("pathlib.Path.open", new_callable=mock_open, read_data=expected_sql_content):
        result = operator._read_run_sql_from_target_dir(tmp_project_dir, sql_context)
        assert result == expected_sql_content


@patch("cosmos.operators.local.copy_dbt_packages")
@patch("cosmos.operators.local.create_symlinks")
def test_test_clone_project(create_symlinks_mock, copy_dbt_packages_mock, caplog):
    project_dir = Path("/fake/project")
    tmp_dir_path = Path("/fake/tmp")
    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir=project_dir,
        install_deps=False,
        copy_dbt_packages=True,
        profile_config=profile_config,
    )
    operator._clone_project(tmp_dir_path)

    create_symlinks_mock.assert_called_once_with(project_dir, tmp_dir_path, ignore_dbt_packages=True)
    copy_dbt_packages_mock.assert_called_once_with(project_dir, tmp_dir_path)

    assert f"Cloning project to writable temp directory {tmp_dir_path} from {project_dir}" in caplog.text
    assert "Copying dbt packages to temporary folder." in caplog.text
    assert "Completed copying dbt packages to temporary folder." in caplog.text


@pytest.mark.parametrize(
    "invocation_mode, runner_attr, failed_result, expected_exception, expected_message",
    [
        (
            InvocationMode.SUBPROCESS,
            "run_subprocess",
            FullOutputSubprocessResult(exit_code=2, output="error", full_output=["error"]),
            AirflowException,
            r"^dbt deps failed with exit code 2, so the dbt command was not run\.$",
        ),
        (
            InvocationMode.DBT_RUNNER,
            "run_dbt_runner",
            MagicMock(success=False, exception=OSError("Cannot call rmtree on a symbolic link")),
            CosmosDbtRunError,
            r"^dbt deps failed, so the dbt command was not run: Cannot call rmtree on a symbolic link$",
        ),
    ],
)
def test_install_dependencies_raises_when_dbt_deps_fails(
    invocation_mode, runner_attr, failed_result, expected_exception, expected_message, tmp_path
):
    """A failed ``dbt deps`` must fail the task instead of letting the main command run with stale packages."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config, task_id="my-task", project_dir=DBT_PROJ_DIR, invocation_mode=invocation_mode
    )
    with patch.object(DbtLocalBaseOperator, runner_attr, return_value=failed_result) as runner_mock:
        with pytest.raises(expected_exception, match=expected_message):
            operator._install_dependencies(tmp_path, [], {})
    assert runner_mock.call_args.kwargs["command"][1] == "deps"


def test_install_dependencies_adds_dbt_failure_details_to_the_error(tmp_path):
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=DBT_PROJ_DIR,
        invocation_mode=InvocationMode.SUBPROCESS,
    )
    output = ["[error] [PackageError (dbt1301)]: could not resolve package dbt_utils"]
    failed_result = FullOutputSubprocessResult(exit_code=1, output=output[0], full_output=output)
    with patch.object(DbtLocalBaseOperator, "run_subprocess", return_value=failed_result):
        with pytest.raises(AirflowException) as exc_info:
            operator._install_dependencies(tmp_path, [], {})
    assert str(exc_info.value) == (
        "dbt deps failed with exit code 1, so the dbt command was not run. Details:\n"
        "PackageError (dbt1301): could not resolve package dbt_utils"
    )


def test_install_dependencies_fails_instead_of_skipping_on_skip_exit_code(tmp_path):
    """``skip_exit_code`` is meant for the dbt command, so a ``dbt deps`` exiting with it still fails the task."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=DBT_PROJ_DIR,
        invocation_mode=InvocationMode.SUBPROCESS,
        skip_exit_code=1,
    )
    failed_result = FullOutputSubprocessResult(exit_code=1, output="error", full_output=["error"])
    with patch.object(DbtLocalBaseOperator, "run_subprocess", return_value=failed_result):
        with pytest.raises(AirflowException, match="dbt deps failed with exit code 1") as exc_info:
            operator._install_dependencies(tmp_path, [], {})
    assert not isinstance(exc_info.value, AirflowSkipException)


def test_install_dependencies_raises_when_dbt_runner_deps_fails_without_exception(tmp_path):
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=DBT_PROJ_DIR,
        invocation_mode=InvocationMode.DBT_RUNNER,
    )
    with patch.object(DbtLocalBaseOperator, "run_dbt_runner", return_value=MagicMock(success=False, exception=None)):
        with pytest.raises(CosmosDbtRunError, match=r"^dbt deps failed, so the dbt command was not run\.$"):
            operator._install_dependencies(tmp_path, [], {})


def test_install_dependencies_succeeds_when_dbt_deps_succeeds(tmp_path):
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=DBT_PROJ_DIR,
        invocation_mode=InvocationMode.SUBPROCESS,
    )
    ok_result = FullOutputSubprocessResult(exit_code=0, output="", full_output=[])
    with patch.object(DbtLocalBaseOperator, "run_subprocess", return_value=ok_result) as runner_mock:
        operator._install_dependencies(tmp_path, [], {})
    runner_mock.assert_called_once()


@pytest.mark.parametrize(
    "invocation_mode, runner_attr, failed_deps_result, expected_exception",
    [
        (
            InvocationMode.SUBPROCESS,
            "run_subprocess",
            FullOutputSubprocessResult(exit_code=2, output="error", full_output=["error"]),
            AirflowException,
        ),
        (
            InvocationMode.DBT_RUNNER,
            "run_dbt_runner",
            MagicMock(success=False, exception=OSError("Cannot call rmtree on a symbolic link")),
            CosmosDbtRunError,
        ),
    ],
)
@patch("cosmos.config.ProfileConfig.ensure_profile")
def test_run_command_does_not_run_dbt_command_after_dbt_deps_fails(
    mock_ensure_profile, invocation_mode, runner_attr, failed_deps_result, expected_exception, tmp_path
):
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    (project_dir / "packages.yml").write_text("packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.1.1\n")
    (project_dir / "dbt_project.yml").write_text("name: project\n")
    mock_ensure_profile.return_value.__enter__.return_value = (Path("/path/to/profile"), {})
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=project_dir,
        install_deps=True,
        emit_datasets=False,
        invocation_mode=invocation_mode,
    )
    invoked_commands = []

    def fake_runner(command, env, cwd, **kwargs):
        invoked_commands.append(command[1])
        return failed_deps_result

    with (
        patch.object(DbtLocalBaseOperator, runner_attr, side_effect=fake_runner),
        patch.object(DbtLocalBaseOperator, "_handle_post_execution") as post_execution_mock,
        pytest.raises(expected_exception, match="dbt deps failed"),
    ):
        operator.run_command(
            cmd=["dbt", "run"],
            env={},
            context={"run_id": "test_run_id", "task_instance": MagicMock()},
        )

    assert invoked_commands == ["deps"]
    post_execution_mock.assert_not_called()


@patch("cosmos.config.ProfileConfig.ensure_profile")
def test_run_command_resolves_packages_path_with_operator_env(mock_ensure_profile, tmp_path, monkeypatch):
    """The temp project must not contain a symlink to the packages folder that ``dbt deps`` will recreate,
    when ``packages-install-path`` depends on a variable that is only set in the operator ``env``."""
    monkeypatch.delenv("dbt_packages_suffix", raising=False)
    project_dir = tmp_path / "project"
    (project_dir / "dbt_packages_RB").mkdir(parents=True)
    (project_dir / "packages.yml").write_text("packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.1.1\n")
    (project_dir / "dbt_project.yml").write_text(
        "name: project\n"
        'packages-install-path: \'dbt_packages{{ "_" + env_var("dbt_packages_suffix","") '
        'if env_var("dbt_packages_suffix","")!="" }}\'\n'
    )
    mock_ensure_profile.return_value.__enter__.return_value = (Path("/path/to/profile"), {})
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir=project_dir,
        install_deps=True,
        emit_datasets=False,
        invocation_mode=InvocationMode.SUBPROCESS,
    )
    packages_folder_was_symlinked = []

    def fake_run_subprocess(command, env, cwd, **kwargs):
        if command[1] == "deps":
            packages_folder_was_symlinked.append(os.path.lexists(Path(cwd) / "dbt_packages_RB"))
        return FullOutputSubprocessResult(exit_code=0, output="", full_output=[])

    with (
        patch.object(DbtLocalBaseOperator, "run_subprocess", side_effect=fake_run_subprocess),
        patch.object(DbtLocalBaseOperator, "_handle_post_execution"),
        patch.object(DbtLocalBaseOperator, "calculate_openlineage_events_completes", return_value=False),
    ):
        operator.run_command(
            cmd=["dbt", "run"],
            env={"dbt_packages_suffix": "RB"},
            context={"run_id": "test_run_id", "task_instance": MagicMock()},
        )

    assert packages_folder_was_symlinked == [False]


@patch("cosmos.operators.local.AbstractDbtLocalBase.store_freshness_json")
@patch("cosmos.operators.local.AbstractDbtLocalBase.store_compiled_sql")
@patch("cosmos.operators.local.AbstractDbtLocalBase._override_rtif")
def test_handle_post_execution_with_multiple_callbacks(
    mock_override_rtif, mock_store_compiled_sql, mock_store_freshness_json
):
    multiple_callbacks = [MagicMock(), MagicMock(), MagicMock()]
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        callback=multiple_callbacks,
        callback_args={"arg1": "value1"},
    )

    context = {"dag_run": MagicMock(), "task": MagicMock()}
    operator._handle_post_execution("/tmp/project_dir", context)

    for callback_fn in multiple_callbacks:
        callback_fn.assert_called_once_with("/tmp/project_dir", arg1="value1", context=context)


@patch("cosmos.operators.local.load_method_from_module")
@patch("cosmos.operators.local.AbstractDbtLocalBase.store_freshness_json")
@patch("cosmos.operators.local.AbstractDbtLocalBase.store_compiled_sql")
@patch("cosmos.operators.local.AbstractDbtLocalBase._override_rtif")
def test_handle_post_execution_with_string_callback(
    mock_override_rtif, mock_store_compiled_sql, mock_store_freshness_json, mock_load_method
):
    resolved_callback = MagicMock()
    mock_load_method.return_value = resolved_callback
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        callback="cosmos.io.upload_to_aws_s3",
        callback_args={"arg1": "value1"},
    )

    context = {"dag_run": MagicMock(), "task": MagicMock()}
    operator._handle_post_execution("/tmp/project_dir", context)

    mock_load_method.assert_called_once_with("cosmos.io", "upload_to_aws_s3")
    resolved_callback.assert_called_once_with("/tmp/project_dir", arg1="value1", context=context)


@patch("cosmos.operators.local.load_method_from_module")
@patch("cosmos.operators.local.AbstractDbtLocalBase.store_freshness_json")
@patch("cosmos.operators.local.AbstractDbtLocalBase.store_compiled_sql")
@patch("cosmos.operators.local.AbstractDbtLocalBase._override_rtif")
def test_handle_post_execution_with_mixed_callbacks(
    mock_override_rtif, mock_store_compiled_sql, mock_store_freshness_json, mock_load_method
):
    resolved_callback = MagicMock()
    mock_load_method.return_value = resolved_callback
    direct_callback = MagicMock()
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        callback=[direct_callback, "cosmos.io.upload_to_aws_s3"],
        callback_args={"arg1": "value1"},
    )

    context = {"dag_run": MagicMock(), "task": MagicMock()}
    operator._handle_post_execution("/tmp/project_dir", context)

    mock_load_method.assert_called_once_with("cosmos.io", "upload_to_aws_s3")
    direct_callback.assert_called_once_with("/tmp/project_dir", arg1="value1", context=context)
    resolved_callback.assert_called_once_with("/tmp/project_dir", arg1="value1", context=context)


def test_resolve_callback_rejects_path_without_module():
    with pytest.raises(CosmosValueError, match="Invalid callback import path"):
        ConcreteDbtLocalBaseOperator._resolve_callback("upload_to_aws_s3")


@patch("cosmos.operators.local.load_method_from_module")
def test_resolve_callback_rejects_non_callable(mock_load_method):
    mock_load_method.return_value = "not-a-callable"
    with pytest.raises(CosmosValueError, match="did not resolve to a callable"):
        ConcreteDbtLocalBaseOperator._resolve_callback("cosmos.io.SOME_CONSTANT")


@pytest.mark.integration
@patch("cosmos.operators.local.AbstractDbtLocalBase._configure_remote_target_path")
@patch("cosmos.operators.local.ObjectStoragePath")
def test_delete_sql_files_directory_not_exists(mock_object_storage_path, mock_configure_remote, caplog):
    """Test the _delete_sql_files method when the remote directory doesn't exist."""
    caplog.set_level(logging.DEBUG)
    mock_path = MagicMock()
    mock_path.exists.return_value = False
    mock_object_storage_path.return_value = mock_path
    mock_configure_remote.return_value = (Path("/mock/path"), "mock_conn_id")

    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir="/project/dir",
        profile_config=profile_config,
        extra_context={"dbt_dag_task_group_identifier": "test_dag_task_group", "run_id": "test_run_id"},
    )
    operator._delete_sql_files()
    assert (
        "Remote run directory does not exist, skipping deletion: /mock/path/test_dag_task_group/test_run_id"
        in caplog.text
    )

    mock_path.rmdir.assert_not_called()


@pytest.mark.parametrize(
    "is_dbt_v2, expect_flag",
    [
        pytest.param(False, True, marks=pytest.mark.integration, id="dbt-core"),
        # dbt 2 has no static parser: it warns about the flag on every command and ``--warn-error`` fails on the warning
        pytest.param(True, False, id="dbt-v2"),
    ],
)
def test_generate_dbt_flags_no_static_parser(is_dbt_v2, expect_flag, tmp_path):
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="test-task",
        project_dir=tmp_path,
    )
    operator.invocation_mode = InvocationMode.DBT_RUNNER
    with patch("cosmos.dbt.runner.is_dbt_v2", return_value=is_dbt_v2):
        flags = operator._generate_dbt_flags(str(tmp_path), tmp_path / "profiles.yml")
    assert ("--no-static-parser" in flags) is expect_flag


def test_generate_dbt_flags_does_not_append_no_static_parser_in_subprocess(tmp_path):
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="test-task",
        project_dir=tmp_path,
    )
    operator.invocation_mode = InvocationMode.SUBPROCESS
    tmp_project_dir = str(tmp_path)
    profile_path = tmp_path / "profiles.yml"
    flags = operator._generate_dbt_flags(tmp_project_dir, profile_path)
    assert "--no-static-parser" not in flags


@pytest.mark.integration
@patch("cosmos.operators.local.AbstractDbtLocalBase._configure_remote_target_path")
def test_delete_sql_files_no_remote_target_configured(mock_configure_remote, caplog):
    """Test that _delete_sql_files exits early with a warning when remote path is not configured."""
    caplog.set_level(logging.WARNING)
    mock_configure_remote.return_value = (None, None)
    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir="/project/dir",
        profile_config=profile_config,
        extra_context={"dbt_dag_task_group_identifier": "test_dag_task_group", "run_id": "test_run_id"},
    )

    operator._delete_sql_files()
    expected_log_message = "Remote target path or connection ID not configured. Skipping deletion."
    assert expected_log_message in caplog.text

    mock_configure_remote.return_value = (Path("/mock/path"), None)
    operator._delete_sql_files()
    assert expected_log_message in caplog.text


@pytest.mark.skipif(version.parse(airflow_version).major == 3, reason="Test only applies to Airflow 2")
def test_override_rtif_airflow2_with_should_store_compiled_sql_false():
    """Test that _override_rtif does nothing in Airflow 2 when should_store_compiled_sql is False"""
    operator = DbtRunLocalOperator(
        task_id="test",
        profile_config=None,
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )

    context = {"task_instance": MagicMock()}

    operator._override_rtif(context)
    assert not context["task_instance"].called


@pytest.mark.skipif(version.parse(airflow_version).major == 2, reason="Test only applies to Airflow 3")
def test_override_rtif_airflow3_with_should_store_compiled_sql_false():
    """Test that _override_rtif sets overwrite_rtif_after_execution to False in Airflow 3 when should_store_compiled_sql is False"""
    operator = DbtRunLocalOperator(
        task_id="test",
        profile_config=None,
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )

    context = {"task_instance": MagicMock()}
    operator._override_rtif(context)
    assert operator.overwrite_rtif_after_execution is False


@pytest.mark.skipif(version.parse(airflow_version).major == 3, reason="Test only applies to Airflow 2")
def test_override_rtif_airflow2_filters_by_map_index():
    """Test that _override_rtif correctly filters by map_index for dynamically mapped tasks in Airflow 2.

    This test ensures that when deleting old RenderedTaskInstanceFields records,
    the map_index filter is applied so that only the current mapped task instance's
    records are deleted, not records from other mapped task instances.

    This addresses issue #2018 where SQL templated fields weren't properly rendered
    for dynamically mapped tasks.
    """
    from airflow.models.renderedtifields import RenderedTaskInstanceFields

    with DAG("test_dag", start_date=datetime(2023, 1, 1)) as dag:
        operator = DbtRunLocalOperator(
            task_id="test",
            profile_config=profile_config,
            project_dir="my/dir",
            should_store_compiled_sql=True,
            dag=dag,
        )

    mock_ti = MagicMock(spec=TaskInstance)
    mock_ti.dag_id = "test_dag"
    mock_ti.task_id = "test"
    mock_ti.run_id = "test_run_1"
    mock_ti.map_index = 2  # Simulating a mapped task instance
    mock_ti.task = operator

    context = {"ti": mock_ti}

    mock_session = MagicMock()
    mock_query = MagicMock()
    mock_filter = MagicMock()

    mock_session.query.return_value = mock_query
    mock_query.filter.return_value = mock_filter
    mock_filter.delete.return_value = None

    with patch("airflow.utils.session.provide_session") as mock_provide_session:

        def session_decorator(func):
            def wrapper(*args, **kwargs):
                return func(session=mock_session)

            return wrapper

        mock_provide_session.side_effect = session_decorator

        operator._override_rtif(context)

        mock_session.query.assert_called_once_with(RenderedTaskInstanceFields)
        mock_query.filter.assert_called_once()
        filter_call_arg_map_index = str(mock_query.filter.call_args.args[-1])
        assert filter_call_arg_map_index == "rendered_task_instance_fields.map_index = :map_index_1"


def test_dbt_cmd_flags_templating():
    """Test that dbt_cmd_flags supports Jinja templating."""
    from datetime import datetime

    from airflow import DAG

    dag = DAG("test_dag", start_date=datetime(2023, 1, 1))

    operator = DbtRunLocalOperator(
        task_id="test_templating",
        project_dir="my/dir",
        profile_config=profile_config,
        dbt_cmd_flags=[
            "--warn-error",
            "{% if params.event_time_start %}--event-time-start{% endif %}",
            "{% if params.event_time_start %}{{ params.event_time_start }}{% endif %}",
            "{% if params.event_time_end %}--event-time-end{% endif %}",
            "{% if params.event_time_end %}{{ params.event_time_end }}{% endif %}",
            "--select",
            "{{ params.model_name if params.model_name else 'default_model' }}",
        ],
        dag=dag,
    )

    # Test with parameters
    context = {
        "params": {"event_time_start": "2024-01-01", "event_time_end": "2024-01-31", "model_name": "stg_funnel_events"}
    }

    # Render templates
    operator.render_template_fields(context)

    # Verify the flags were templated correctly
    expected_flags = [
        "--warn-error",
        "--event-time-start",
        "2024-01-01",
        "--event-time-end",
        "2024-01-31",
        "--select",
        "stg_funnel_events",
    ]

    assert operator.dbt_cmd_flags == expected_flags


def test_dbt_cmd_flags_empty_template():
    """Test that empty template results are filtered out."""
    from datetime import datetime

    from airflow import DAG

    dag = DAG("test_dag", start_date=datetime(2023, 1, 1))

    operator = DbtRunLocalOperator(
        task_id="test_empty",
        project_dir="my/dir",
        profile_config=profile_config,
        dbt_cmd_flags=[
            "--warn-error",
            "{% if params.get('missing_param') %}--some-flag{% endif %}",  # Will be empty
            "{% if params.get('missing_param') %}{{ params.get('missing_param') }}{% endif %}",  # Will be empty
            "--select",
            "{{ params.model_name if params.model_name else 'default_model' }}",
        ],
        dag=dag,
    )

    context = {"params": {"model_name": "test_model"}}  # No missing_param

    # Render templates
    operator.render_template_fields(context)

    # Build command to test filtering
    dbt_cmd, _ = operator.build_cmd(context, [])

    # Verify empty flags are filtered out and only non-empty flags remain
    # The command should contain the non-empty flags but not the empty ones
    cmd_str = " ".join(dbt_cmd)
    assert "--warn-error" in cmd_str
    assert "--select" in cmd_str
    assert "test_model" in cmd_str
    assert "--some-flag" not in cmd_str  # Empty template should be filtered out


def test_dbt_cmd_flags_mixed_static_and_templated():
    """Test that dbt_cmd_flags works with a mix of static and templated values."""
    from datetime import datetime

    from airflow import DAG

    dag = DAG("test_dag", start_date=datetime(2023, 1, 1))

    operator = DbtRunLocalOperator(
        task_id="test_mixed",
        project_dir="my/dir",
        profile_config=profile_config,
        dbt_cmd_flags=[
            "--full-refresh",  # Static flag
            "--select",
            "{{ params.model_name }}",  # Templated value
            "{% if params.use_cache %}--cache{% endif %}",  # Conditional templated flag
            "--threads",
            "4",  # Static value
        ],
        dag=dag,
    )

    context = {"params": {"model_name": "my_model", "use_cache": True}}

    # Render templates
    operator.render_template_fields(context)

    expected_flags = ["--full-refresh", "--select", "my_model", "--cache", "--threads", "4"]

    assert operator.dbt_cmd_flags == expected_flags


def test_push_run_results_to_xcom_missing_file():
    """Test that _push_run_results_to_xcom raises AirflowException when run_results.json doesn't exist."""
    from airflow.exceptions import AirflowException

    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir="/tmp",
        profile_config=profile_config,
    )
    mock_ti = MagicMock()
    mock_context = {"ti": mock_ti}

    with pytest.raises(AirflowException) as exc_info:
        operator._push_run_results_to_xcom("/tmp", mock_context)
    assert "run_results.json not found" in str(exc_info.value)


def test_push_run_results_to_xcom_invalid_json(tmp_path):
    """Test that _push_run_results_to_xcom raises AirflowException when run_results.json is invalid JSON."""
    from airflow.exceptions import AirflowException

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results_path = target_dir / "run_results.json"
    run_results_path.write_text("invalid json{")

    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir=str(tmp_path),
        profile_config=profile_config,
    )
    mock_ti = MagicMock()
    mock_context = {"ti": mock_ti}

    with pytest.raises(AirflowException) as exc_info:
        operator._push_run_results_to_xcom(str(tmp_path), mock_context)
    assert "Invalid JSON in run_results.json" in str(exc_info.value)


def test_push_run_results_to_xcom_success(tmp_path):
    """Test that _push_run_results_to_xcom successfully pushes valid JSON to XCom."""
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results_path = target_dir / "run_results.json"
    test_data = {"results": [{"status": "success"}]}
    run_results_path.write_text(json.dumps(test_data))

    operator = DbtRunLocalOperator(
        task_id="test",
        project_dir=str(tmp_path),
        profile_config=profile_config,
    )
    mock_ti = MagicMock()
    mock_context = {"ti": mock_ti}

    operator._push_run_results_to_xcom(str(tmp_path), mock_context)

    mock_ti.xcom_push.assert_called_once()
    key, value = mock_ti.xcom_push.call_args[1]["key"], mock_ti.xcom_push.call_args[1]["value"]
    assert key == "run_results"

    decompressed = json.loads(zlib.decompress(base64.b64decode(value)).decode())
    assert decompressed == test_data


def test_dbt_cmd_flags_all_templated():
    """Test that dbt_cmd_flags works when all values are templated."""
    from datetime import datetime

    from airflow import DAG

    dag = DAG("test_dag", start_date=datetime(2023, 1, 1))

    operator = DbtRunLocalOperator(
        task_id="test_all_templated",
        project_dir="my/dir",
        profile_config=profile_config,
        dbt_cmd_flags=[
            "{{ params.flag1 }}",
            "{{ params.flag2 }}",
            "{{ params.value1 }}",
            "{{ params.value2 }}",
        ],
        dag=dag,
    )

    context = {"params": {"flag1": "--select", "flag2": "--exclude", "value1": "model1", "value2": "model2"}}

    # Render templates
    operator.render_template_fields(context)

    expected_flags = ["--select", "--exclude", "model1", "model2"]

    assert operator.dbt_cmd_flags == expected_flags


@patch("cosmos.settings.enable_uri_xcom", False)
def test_handle_datasets_does_not_push_uri_xcom_when_disabled():
    """Test that _handle_datasets does not push URI to XCom when enable_uri_xcom is False (default)."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )

    # Create mock Asset objects with uri attribute
    mock_outlet = MagicMock()
    mock_outlet.uri = "postgres://0.0.0.0:5432/postgres.public.test_table"

    mock_ti = MagicMock()
    mock_context = {"ti": mock_ti, "outlet_events": MagicMock()}

    # Mock get_datasets to return mock assets and register_dataset to avoid database interactions
    with (
        patch.object(operator, "get_datasets", side_effect=[[], [mock_outlet]]),
        patch.object(operator, "register_dataset"),
    ):
        operator._handle_datasets(mock_context)

    # Verify xcom_push was NOT called with "uri" key
    uri_xcom_calls = [call for call in mock_ti.xcom_push.call_args_list if call[1].get("key") == "uri"]
    assert len(uri_xcom_calls) == 0, "URI XCom should not be pushed when enable_uri_xcom is False"


@patch("cosmos.settings.enable_uri_xcom", True)
def test_handle_datasets_pushes_uri_xcom_when_enabled():
    """Test that _handle_datasets pushes URI to XCom when enable_uri_xcom is True."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )

    # Create mock Asset objects with uri attribute
    mock_outlet = MagicMock()
    mock_outlet.uri = "postgres://0.0.0.0:5432/postgres.public.test_table"

    mock_ti = MagicMock()
    mock_context = {"ti": mock_ti, "outlet_events": MagicMock()}

    # Mock get_datasets to return mock assets and register_dataset to avoid database interactions
    with (
        patch.object(operator, "get_datasets", side_effect=[[], [mock_outlet]]),
        patch.object(operator, "register_dataset"),
    ):
        operator._handle_datasets(mock_context)

    # Verify xcom_push was called with "uri" key and the correct value
    mock_ti.xcom_push.assert_called_once()
    call_kwargs = mock_ti.xcom_push.call_args[1]
    assert call_kwargs["key"] == "uri"
    assert isinstance(call_kwargs["value"], list)
    assert len(call_kwargs["value"]) == 1
    assert call_kwargs["value"][0] == "postgres://0.0.0.0:5432/postgres.public.test_table"


@patch("cosmos.settings.enable_uri_xcom", True)
def test_handle_datasets_pushes_multiple_uris_to_xcom():
    """Test that _handle_datasets pushes multiple URIs to XCom when there are multiple outlets."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )

    # Create mock Asset objects with uri attribute
    mock_outlet1 = MagicMock()
    mock_outlet1.uri = "postgres://0.0.0.0:5432/postgres.public.table1"
    mock_outlet2 = MagicMock()
    mock_outlet2.uri = "postgres://0.0.0.0:5432/postgres.public.table2"

    mock_ti = MagicMock()
    mock_context = {"ti": mock_ti, "outlet_events": MagicMock()}

    # Mock get_datasets to return mock assets and register_dataset to avoid database interactions
    with (
        patch.object(operator, "get_datasets", side_effect=[[], [mock_outlet1, mock_outlet2]]),
        patch.object(operator, "register_dataset"),
    ):
        operator._handle_datasets(mock_context)

    # Verify xcom_push was called with correct URIs
    mock_ti.xcom_push.assert_called_once()
    call_kwargs = mock_ti.xcom_push.call_args[1]
    assert call_kwargs["key"] == "uri"
    assert len(call_kwargs["value"]) == 2
    assert "postgres://0.0.0.0:5432/postgres.public.table1" in call_kwargs["value"]
    assert "postgres://0.0.0.0:5432/postgres.public.table2" in call_kwargs["value"]


@patch("cosmos.settings.enable_uri_xcom", True)
def test_handle_datasets_does_not_push_xcom_when_no_outlets():
    """Test that _handle_datasets does not push XCom when there are no outlets."""
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        should_store_compiled_sql=False,
    )

    mock_ti = MagicMock()
    mock_context = {"ti": mock_ti, "outlet_events": MagicMock()}

    # Mock get_datasets to return empty lists and register_dataset to avoid database interactions
    with (
        patch.object(operator, "get_datasets", side_effect=[[], []]),
        patch.object(operator, "register_dataset"),
    ):
        operator._handle_datasets(mock_context)

    # Verify xcom_push was NOT called (no outlets to push)
    uri_xcom_calls = [call for call in mock_ti.xcom_push.call_args_list if call[1].get("key") == "uri"]
    assert len(uri_xcom_calls) == 0, "URI XCom should not be pushed when there are no outlets"


@pytest.mark.parametrize(
    "namespace, ol_name, relation_name",
    [
        pytest.param(
            "postgres://host:5432", "postgres.public.customers", '"postgres"."public"."customers"', id="postgres"
        ),
        # Airflow normalises duckdb:///path to duckdb:/path, so the asset URI differs from the one Cosmos builds.
        pytest.param(
            "duckdb:///tmp/jaffle.duckdb", "jaffle.main.customers", '"jaffle"."main"."customers"', id="duckdb"
        ),
        pytest.param("snowflake://xy12345", "ANALYTICS.PUBLIC.CUSTOMERS", "ANALYTICS.PUBLIC.CUSTOMERS", id="snowflake"),
    ],
)
def test_get_outlet_extras_are_keyed_by_the_uri_of_each_outlet(tmp_path, namespace, ol_name, relation_name):
    (tmp_path / "target").mkdir()
    run_results = {
        "metadata": {"invocation_id": "inv-1"},
        "results": [
            {
                "unique_id": "model.jaffle_shop.customers",
                "relation_name": relation_name,
                "status": "success",
                "execution_time": 0.1,
                "adapter_response": {"_message": "SELECT 100", "code": "SELECT", "rows_affected": 100},
            }
        ],
    }
    (tmp_path / "target" / "run_results.json").write_text(json.dumps(run_results))
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        extra_context={
            "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "config": {"materialized": "table"}}
        },
    )
    customers = SimpleNamespace(namespace=namespace, name=ol_name)
    not_run = SimpleNamespace(namespace=namespace, name="other.schema.orders")
    operator.openlineage_events_completes = [SimpleNamespace(outputs=[customers, not_run])]
    customers_uri, _ = (outlet.uri for outlet in operator.get_datasets("outputs"))

    outlet_extras = operator._get_outlet_extras(tmp_path)

    assert outlet_extras == {
        customers_uri: {
            "dbt_unique_id": "model.jaffle_shop.customers",
            "dbt_resource_type": "model",
            "dbt_materialization": "table",
            "dbt_relation_name": relation_name,
            "dbt_execution_time_seconds": 0.1,
            "dbt_invocation_id": "inv-1",
            "dbt_adapter_message": "SELECT 100",
            "dbt_adapter_code": "SELECT",
            "dbt_rows_affected": 100,
        }
    }


@pytest.mark.parametrize(
    "outputs",
    [
        pytest.param([SimpleNamespace(namespace="postgres://host:5432", name=None)], id="output-without-name"),
        pytest.param(None, id="outputs-not-a-list"),
    ],
)
def test_get_outlet_extras_never_raises(tmp_path, caplog, outputs):
    (tmp_path / "target").mkdir()
    (tmp_path / "target" / "run_results.json").write_text(json.dumps({"metadata": None, "results": []}))
    operator = ConcreteDbtLocalBaseOperator(profile_config=profile_config, task_id="my-task", project_dir="my/dir")
    operator.openlineage_events_completes = [SimpleNamespace(outputs=outputs)]

    assert operator._get_outlet_extras(tmp_path) == {}
    assert "Unable to read dbt metadata for the asset events" in caplog.text


@pytest.mark.parametrize(
    "airflow_version, project_dir, expected_extras",
    [
        pytest.param("3.0.0", Path("/tmp/project"), {"uri": {"dbt_unique_id": "model.pkg.my_model"}}, id="airflow-3"),
        pytest.param("3.0.0", None, None, id="outside-a-dbt-run"),
        pytest.param("2.11.0", Path("/tmp/project"), None, id="airflow-2"),
    ],
)
def test_register_dataset_passes_outlet_extras(airflow_version, project_dir, expected_extras):
    operator = ConcreteDbtLocalBaseOperator(profile_config=profile_config, task_id="my-task", project_dir="my/dir")
    operator._dbt_run_project_dir = project_dir
    outlet = MagicMock(uri="uri")
    context = {"ti": MagicMock()}

    with (
        patch("cosmos.operators.local.AIRFLOW_VERSION", version.Version(airflow_version)),
        patch.object(
            operator, "_get_outlet_extras", autospec=True, return_value={"uri": {"dbt_unique_id": "model.pkg.my_model"}}
        ),
        patch("cosmos.dataset.register_dataset_on_task", autospec=True) as mock_register,
    ):
        operator.register_dataset([], [outlet], context)

    mock_register.assert_called_once_with(operator, [], [outlet], context, expected_extras)


class _OldSignatureRegisterDataset(ConcreteDbtLocalBaseOperator):
    """A subclass written against Cosmos 1.16, whose ``register_dataset`` takes no ``outlet_extras``."""

    def register_dataset(self, new_inlets, new_outlets, context):
        self.registered = (new_inlets, new_outlets)


class _RaisingRegisterDataset(ConcreteDbtLocalBaseOperator):
    def register_dataset(self, new_inlets, new_outlets, context):
        raise TypeError("a bug in the subclass")


class _OldSignatureHandleDatasets(ConcreteDbtLocalBaseOperator):
    def _handle_datasets(self, context):
        self.registered = "handled"


def _run_command_emitting(operator, tmp_path, **run_command_kwargs):
    """Run ``run_command`` with dbt and OpenLineage replaced, so that only the asset emission runs for real."""
    outlet = Asset("postgres://host:5432/db/public/customers")
    with (
        patch("cosmos.operators.local.tempfile.TemporaryDirectory") as mock_tmp_dir,
        patch("cosmos.operators.local.DbtLocalBaseOperator._clone_project"),
        patch("cosmos.config.ProfileConfig.ensure_profile") as mock_ensure_profile,
        patch("cosmos.operators.local.DbtLocalBaseOperator.invoke_dbt", return_value=MagicMock()),
        patch("cosmos.operators.local.DbtLocalBaseOperator.calculate_openlineage_events_completes", return_value=False),
        patch("cosmos.operators.local.DbtLocalBaseOperator.get_datasets", side_effect=[[], [outlet]]),
        patch("cosmos.operators.local.DbtLocalBaseOperator.handle_exception"),
        patch("cosmos.operators.local.DbtLocalBaseOperator._handle_post_execution"),
    ):
        mock_tmp_dir.return_value.__enter__.return_value = str(tmp_path)
        mock_ensure_profile.return_value.__enter__.return_value = (tmp_path / "profiles.yml", {})
        operator.run_command(
            cmd=["dbt", "run"],
            env={},
            context={"run_id": "run", "task_instance": MagicMock()},
            **run_command_kwargs,
        )
    return outlet


@pytest.mark.parametrize(
    "operator_class, expected",
    [
        pytest.param(_OldSignatureRegisterDataset, "outlets", id="register_dataset"),
        pytest.param(_OldSignatureHandleDatasets, "handled", id="_handle_datasets"),
    ],
)
def test_run_command_keeps_subclass_overrides_with_the_old_signature(tmp_path, operator_class, expected):
    operator = operator_class(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        install_deps=False,
        invocation_mode=InvocationMode.SUBPROCESS,
    )

    outlet = _run_command_emitting(operator, tmp_path)

    assert operator.registered == (([], [outlet]) if expected == "outlets" else expected)
    assert operator._dbt_run_project_dir is None


def test_run_command_does_not_swallow_a_type_error_from_register_dataset(tmp_path):
    operator = _RaisingRegisterDataset(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        install_deps=False,
        invocation_mode=InvocationMode.SUBPROCESS,
    )

    with pytest.raises(TypeError, match="a bug in the subclass"):
        _run_command_emitting(operator, tmp_path)
    assert operator._dbt_run_project_dir is None


class _RecordingRegisterDataset(ConcreteDbtLocalBaseOperator):
    def register_dataset(self, new_inlets, new_outlets, context):
        self.project_dir_when_registering = self._dbt_run_project_dir


@pytest.mark.parametrize("run_as_async", [False, True])
def test_run_command_reads_no_run_results_of_an_async_run(tmp_path, run_as_async):
    """An async run mocks the adapter, so its ``run_results.json`` must not become asset event metadata."""
    operator = _RecordingRegisterDataset(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        install_deps=False,
        invocation_mode=InvocationMode.SUBPROCESS,
    )

    with (
        patch("cosmos.operators.local.settings.enable_setup_async_task", False),
        patch("cosmos.operators.local.DbtLocalBaseOperator._mock_dbt_adapter"),
        patch("cosmos.operators.local.DbtLocalBaseOperator._handle_async_execution"),
    ):
        _run_command_emitting(operator, tmp_path, run_as_async=run_as_async, async_context={"profile_type": "bigquery"})

    assert operator.project_dir_when_registering == (None if run_as_async else tmp_path)


class TestReadTargetSourcesJson:
    def test_returns_dict_when_file_exists(self, tmp_path):
        target = tmp_path / "target"
        target.mkdir()
        sources_file = target / "sources.json"
        sources_file.write_text(json.dumps({"results": [{"unique_id": "source.pkg.src", "status": "pass"}]}))

        result = _read_target_sources_json(tmp_path)
        assert result is not None
        assert result["results"][0]["unique_id"] == "source.pkg.src"

    def test_returns_none_when_file_missing(self, tmp_path):
        result = _read_target_sources_json(tmp_path)
        assert result is None

    def test_returns_none_on_invalid_json(self, tmp_path):
        target = tmp_path / "target"
        target.mkdir()
        sources_file = target / "sources.json"
        sources_file.write_text("not valid json {{{{")

        result = _read_target_sources_json(tmp_path)
        assert result is None


def _seed_change_extra_context(*, checksum="current-checksum"):
    return {
        "should_run_if_seed_changed": True,
        "dbt_dag_task_group_identifier": "my_dag",
        "dbt_node_config": {
            "unique_id": "seed.pkg.my_seed",
            "checksum": checksum,
        },
    }


@patch("cosmos.cache.Variable")
@patch("cosmos.operators.local.DbtLocalBaseOperator.build_and_run_cmd")
def test_dbt_seed_local_operator_skips_when_unchanged(mock_build_and_run_cmd, mock_variable, caplog):
    """When the seed checksum is unchanged, execute() must not run `dbt seed` and must not raise (success)."""
    mock_variable.get.return_value = "current-checksum"  # stored == current
    operator = DbtSeedLocalOperator(
        profile_config=profile_config,
        task_id="my_seed",
        project_dir="my/dir",
        extra_context=_seed_change_extra_context(),
    )
    caplog.set_level(logging.INFO)
    operator.execute(context={})
    mock_build_and_run_cmd.assert_not_called()
    mock_variable.set.assert_not_called()
    assert "unchanged" in caplog.text


@patch("cosmos.cache.Variable")
@patch("cosmos.operators.local.DbtLocalBaseOperator.build_and_run_cmd")
def test_dbt_seed_local_operator_runs_and_persists_when_changed(mock_build_and_run_cmd, mock_variable):
    """When the seed checksum changed, execute() runs `dbt seed` and persists the new checksum."""
    mock_variable.get.return_value = "stale-checksum"  # differs from current
    operator = DbtSeedLocalOperator(
        profile_config=profile_config,
        task_id="my_seed",
        project_dir="my/dir",
        extra_context=_seed_change_extra_context(),
    )
    operator.execute(context={})
    mock_build_and_run_cmd.assert_called_once()
    mock_variable.set.assert_called_once()


@patch("cosmos.cache.Variable")
@patch("cosmos.operators.local.DbtLocalBaseOperator.build_and_run_cmd")
def test_dbt_seed_local_operator_runs_when_checksum_unresolved(mock_build_and_run_cmd, mock_variable):
    """When the current checksum could not be resolved, execute() runs the seed without touching Variables."""
    operator = DbtSeedLocalOperator(
        profile_config=profile_config,
        task_id="my_seed",
        project_dir="my/dir",
        extra_context=_seed_change_extra_context(checksum=None),
    )
    operator.execute(context={})
    mock_build_and_run_cmd.assert_called_once()
    mock_variable.get.assert_not_called()
    mock_variable.set.assert_not_called()


@patch("cosmos.cache.Variable")
@patch("cosmos.operators.local.DbtLocalBaseOperator.build_and_run_cmd")
def test_dbt_seed_local_operator_full_refresh_bypasses_detection(mock_build_and_run_cmd, mock_variable):
    """--full-refresh always runs the seed, even when the checksum is unchanged."""
    mock_variable.get.return_value = "current-checksum"  # unchanged
    operator = DbtSeedLocalOperator(
        profile_config=profile_config,
        task_id="my_seed",
        project_dir="my/dir",
        full_refresh=True,
        extra_context=_seed_change_extra_context(),
    )
    operator.execute(context={})
    mock_build_and_run_cmd.assert_called_once()
    mock_variable.get.assert_not_called()


@patch("cosmos.cache.Variable")
@patch("cosmos.operators.local.DbtLocalBaseOperator.build_and_run_cmd")
def test_dbt_seed_local_operator_runs_normally_without_change_detection(mock_build_and_run_cmd, mock_variable):
    """Without the change-detection flag (ALWAYS), execute() runs `dbt seed` and never touches Variables."""
    operator = DbtSeedLocalOperator(profile_config=profile_config, task_id="my_seed", project_dir="my/dir")
    operator.execute(context={})
    mock_build_and_run_cmd.assert_called_once()
    mock_variable.get.assert_not_called()


@pytest.mark.parametrize(
    "full_refresh,expected",
    [
        (True, True),
        (False, False),
        ("true", True),
        (" true ", True),  # rendered templates may carry surrounding whitespace
        ("false", False),
        ("", False),
    ],
)
def test_dbt_seed_local_operator_is_full_refresh(full_refresh, expected):
    operator = DbtSeedLocalOperator(
        profile_config=profile_config, task_id="my_seed", project_dir="my/dir", full_refresh=full_refresh
    )
    assert operator._is_full_refresh() is expected


def test_dbt_run_local_operator_rejects_output_only_template_fields():
    """A concrete local operator (through the mixin path) also rejects the fields.

    Exercises the real ``operator_args`` path: ``DbtRunLocalOperator`` routes
    through ``DbtLocalBaseOperator.__init__``, where the guard inspects the raw
    kwargs before they are segregated by argspec.
    """
    from cosmos.operators.local import DbtRunLocalOperator

    with pytest.raises(CosmosValueError, match="compiled_sql"):
        DbtRunLocalOperator(
            task_id="fake-task",
            profile_config=profile_config,
            project_dir="fake-dir",
            compiled_sql="SELECT 1",
            freshness="test",
        )


EMIT_DATASETS_VALUES = [
    (True, True),
    ("True", True),
    ("true", True),
    ("1", True),
    (" true ", True),
    (False, False),
    ("False", False),
    ("false", False),
    ("0", False),
    (" false ", False),
]


def test_emit_datasets_is_a_template_field():
    assert "emit_datasets" in DbtLocalBaseOperator.template_fields


@pytest.mark.parametrize("emit_datasets, expected_emission", EMIT_DATASETS_VALUES)
@patch("cosmos.operators.local.DbtLocalBaseOperator._handle_datasets")
@patch("cosmos.operators.local.DbtLocalBaseOperator._handle_post_execution")
@patch("cosmos.operators.local.DbtLocalBaseOperator.handle_exception")
@patch("cosmos.operators.local.DbtLocalBaseOperator.calculate_openlineage_events_completes")
@patch("cosmos.config.ProfileConfig.ensure_profile")
@patch("cosmos.operators.local.DbtLocalBaseOperator.invoke_dbt")
@patch("cosmos.operators.local.DbtLocalBaseOperator._clone_project")
@patch("cosmos.operators.local.tempfile.TemporaryDirectory")
def test_run_command_emits_datasets_only_when_flag_resolves_true(
    mock_tmp_dir,
    mock_clone_project,
    mock_invoke_dbt,
    mock_ensure_profile,
    mock_calculate_openlineage,
    mock_handle_exception,
    mock_handle_post_execution,
    mock_handle_datasets,
    emit_datasets,
    expected_emission,
    tmp_path,
):
    mock_tmp_dir.return_value.__enter__.return_value = str(tmp_path)
    mock_ensure_profile.return_value.__enter__.return_value = (tmp_path / "profiles.yml", {})
    mock_invoke_dbt.return_value = MagicMock()
    mock_calculate_openlineage.return_value = False

    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        emit_datasets=emit_datasets,
        install_deps=False,
        invocation_mode=InvocationMode.SUBPROCESS,
    )
    operator.run_command(
        cmd=["dbt", "cmd"],
        env={},
        context={"run_id": "test_run_id", "task_instance": MagicMock()},
    )

    assert mock_handle_datasets.called is expected_emission


# --- AI-assisted failure diagnosis -------------------------------------------------------------------------------------

AI_CONFIG = AIConfig(llm_conn_id="my_llm_conn", diagnose_on_failure=True)
FINAL_ATTEMPT_CONTEXT = {"ti": MagicMock(try_number=3, max_tries=2)}
DIAGNOSIS_TEXT = "-" * 80 + "\nAI diagnosis (confidence: high)\n" + "-" * 80 + "\nRoot cause:\n  Column foo is missing."


def _ai_operator(ai_config=AI_CONFIG, invocation_mode=InvocationMode.SUBPROCESS, **kwargs):
    return ConcreteDbtLocalBaseOperator(
        profile_config=None,
        task_id="my-task",
        project_dir="my/dir",
        invocation_mode=invocation_mode,
        ai_config=ai_config,
        **kwargs,
    )


def _failed_subprocess_result(full_output=None):
    return FullOutputSubprocessResult(exit_code=1, output="test", full_output=full_output or ["boom"])


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=DIAGNOSIS_TEXT)
def test_failure_is_followed_by_the_ai_diagnosis_on_the_final_attempt(mock_diagnose):
    operator = _ai_operator()

    with pytest.raises(AirflowException) as exc_info:
        operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    message = str(exc_info.value)
    # The dbt failure comes first, as retry policies and callbacks read the head of the message.
    assert message.startswith("dbt command failed. The command returned a non-zero exit code 1.")
    assert message.endswith(DIAGNOSIS_TEXT)
    assert message.index("dbt command failed") < message.index("AI diagnosis")
    mock_diagnose.assert_called_once()


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=DIAGNOSIS_TEXT)
def test_ai_diagnosis_goes_after_the_failing_node_details(mock_diagnose):
    operator = _ai_operator()
    log = [
        "10:00:00  Failure in test not_null_my_model_id (models/schema.yml)",
        "10:00:00    Got 5 results, configured to fail if != 0",
    ]

    with pytest.raises(AirflowException) as exc_info:
        operator._handle_exception_and_diagnose(_failed_subprocess_result(log), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    message = str(exc_info.value)
    assert (
        message.index("Details:")
        < message.index("Failure in test not_null_my_model_id")
        < message.index("AI diagnosis")
    )


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=DIAGNOSIS_TEXT)
def test_ai_diagnosis_keeps_the_exception_type_of_the_dbt_runner_path(mock_diagnose):
    operator = _ai_operator(invocation_mode=InvocationMode.DBT_RUNNER)
    result = MagicMock(success=False, exception="some exception")

    with pytest.raises(CosmosDbtRunError) as exc_info:
        operator._handle_exception_and_diagnose(result, "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    assert str(exc_info.value).startswith("dbt invocation did not complete with unhandled error: some exception")
    assert str(exc_info.value).endswith(DIAGNOSIS_TEXT)


@patch("cosmos.ai.context.build_failure_context")
@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=None)
def test_ai_diagnosis_is_given_the_artifacts_of_the_project_and_the_output(mock_diagnose, mock_build_context):
    operator = _ai_operator()

    with pytest.raises(AirflowException):
        operator._handle_exception_and_diagnose(
            _failed_subprocess_result(["line 1", "line 2"]), "/tmp/project", FINAL_ATTEMPT_CONTEXT
        )

    mock_build_context.assert_called_once_with("/tmp/project", "line 1\nline 2", AI_CONFIG, ANY)
    kwargs = mock_diagnose.call_args.kwargs
    assert kwargs["ai_config"] is AI_CONFIG
    assert kwargs["failure_context"] is mock_build_context.return_value


@patch("cosmos.ai.context.build_failure_context")
@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=None)
def test_ai_diagnosis_redacts_the_texts_of_the_failure_with_the_redactor_of_the_user(mock_diagnose, mock_build_context):
    config = AIConfig(llm_conn_id="my_llm_conn", diagnose_on_failure=True, redactor=lambda t: t.replace("pw", "***"))
    operator = _ai_operator(config)

    with pytest.raises(AirflowException):
        operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    redact = mock_build_context.call_args.args[3]
    assert redact("password=pw") == "password=***"


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=None)
def test_failure_message_is_unchanged_when_there_is_no_diagnosis(mock_diagnose):
    operator = _ai_operator()

    with pytest.raises(AirflowException) as exc_info:
        operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    assert str(exc_info.value) == "dbt command failed. The command returned a non-zero exit code 1."


@pytest.mark.parametrize(
    "ai_config",
    [None, AIConfig(llm_conn_id="my_llm_conn", diagnose_on_failure=False)],
    ids=["no_ai_config", "diagnosis_disabled"],
)
@patch("cosmos.ai.diagnostics.diagnose_dbt_failure")
def test_no_ai_diagnosis_unless_enabled(mock_diagnose, ai_config):
    operator = _ai_operator(ai_config=ai_config)

    with pytest.raises(AirflowException) as exc_info:
        operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    mock_diagnose.assert_not_called()
    assert "AI diagnosis" not in str(exc_info.value)


@pytest.mark.parametrize(
    "try_number, max_tries, diagnoses",
    [
        (1, 0, True),  # no retries: the first attempt is the final one
        (1, 2, False),  # first of three attempts
        (2, 2, False),  # second of three attempts
        (3, 2, True),  # final attempt
        (5, 2, True),  # beyond max_tries, e.g. after a manual clear
    ],
)
@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=DIAGNOSIS_TEXT)
def test_ai_diagnosis_only_runs_on_the_final_attempt(mock_diagnose, try_number, max_tries, diagnoses):
    operator = _ai_operator()
    context = {"ti": MagicMock(try_number=try_number, max_tries=max_tries)}

    with pytest.raises(AirflowException) as exc_info:
        operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", context)

    assert mock_diagnose.called is diagnoses
    assert ("AI diagnosis" in str(exc_info.value)) is diagnoses


@pytest.mark.parametrize("context", [{}, {"ti": MagicMock()}, {"ti": MagicMock(try_number=None, max_tries=None)}])
@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=DIAGNOSIS_TEXT)
def test_ai_diagnosis_runs_when_the_attempt_cannot_be_determined(mock_diagnose, context):
    operator = _ai_operator()

    with pytest.raises(AirflowException):
        operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", context)

    mock_diagnose.assert_called_once()


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure")
def test_skipped_task_is_not_diagnosed(mock_diagnose):
    operator = _ai_operator(skip_exit_code=1)

    with pytest.raises(AirflowSkipException):
        operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    mock_diagnose.assert_not_called()


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure")
def test_successful_command_is_not_diagnosed(mock_diagnose):
    operator = _ai_operator()
    result = FullOutputSubprocessResult(exit_code=0, output="ok", full_output=["ok"])

    operator._handle_exception_and_diagnose(result, "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    mock_diagnose.assert_not_called()


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", side_effect=RuntimeError("diagnosis bug"))
def test_a_failing_diagnosis_never_hides_the_dbt_failure(mock_diagnose, caplog):
    operator = _ai_operator()

    with caplog.at_level(logging.WARNING):
        with pytest.raises(AirflowException) as exc_info:
            operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    assert str(exc_info.value) == "dbt command failed. The command returned a non-zero exit code 1."
    assert "AI diagnosis failed unexpectedly" in caplog.text
    assert operator._ai_diagnosis_handle is None


def test_ai_diagnosis_without_its_dependencies_warns_and_keeps_the_dbt_failure(caplog):
    operator = _ai_operator()

    # ``None`` in ``sys.modules`` makes the import fail, as if pydantic or the provider were not installed.
    with patch.dict("sys.modules", {"cosmos.ai.diagnostics": None}), caplog.at_level(logging.WARNING):
        with pytest.raises(AirflowException) as exc_info:
            operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    assert str(exc_info.value) == "dbt command failed. The command returned a non-zero exit code 1."
    assert "astronomer-cosmos[ai]" in caplog.text
    assert "failed unexpectedly" not in caplog.text
    assert operator._ai_diagnosis_handle is None


def test_a_crash_deciding_whether_to_diagnose_never_hides_the_dbt_failure(caplog):
    operator = _ai_operator()

    with patch.object(operator, "_is_last_attempt", side_effect=RuntimeError("bug")):
        with caplog.at_level(logging.ERROR):
            with pytest.raises(AirflowException) as exc_info:
                operator._handle_exception_and_diagnose(
                    _failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT
                )

    assert str(exc_info.value) == "dbt command failed. The command returned a non-zero exit code 1."
    assert "failed unexpectedly" in caplog.text


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", side_effect=AirflowTaskTimeout("Timeout, PID: 1"))
def test_execution_timeout_during_the_ai_diagnosis_still_raises_the_dbt_failure(mock_diagnose, caplog):
    """``AirflowTaskTimeout`` is a ``BaseException``: callbacks would otherwise see it and not the dbt failure."""
    operator = _ai_operator()

    with caplog.at_level(logging.WARNING):
        with pytest.raises(AirflowException) as exc_info:
            operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    assert not isinstance(exc_info.value, AirflowTaskTimeout)
    assert str(exc_info.value) == "dbt command failed. The command returned a non-zero exit code 1."
    assert "execution_timeout was reached during the AI diagnosis" in caplog.text
    assert operator._ai_diagnosis_handle is None


@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=DIAGNOSIS_TEXT)
def test_ai_diagnosis_leaves_exceptions_without_a_text_message_untouched(mock_diagnose):
    operator = _ai_operator()
    exception = CosmosDbtRunError(404)

    with patch.object(
        ConcreteDbtLocalBaseOperator,
        "handle_exception",
        new_callable=PropertyMock,
        return_value=MagicMock(side_effect=exception),
    ):
        with pytest.raises(CosmosDbtRunError) as exc_info:
            operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    assert exc_info.value.args == (404,)


def test_on_kill_cancels_the_diagnosis_in_flight():
    operator = _ai_operator()
    token = MagicMock()
    cancelled = threading.Event()
    token.cancel.side_effect = cancelled.set
    observed = {}

    def diagnose_then_get_killed(**kwargs):
        observed["handle"] = kwargs["handle"]
        kwargs["handle"].token = token
        operator.on_kill()
        observed["cancelled"] = cancelled.wait(timeout=5)
        return None

    with patch("cosmos.ai.diagnostics.diagnose_dbt_failure", side_effect=diagnose_then_get_killed):
        with pytest.raises(AirflowException):
            operator._handle_exception_and_diagnose(_failed_subprocess_result(), "/tmp/project", FINAL_ATTEMPT_CONTEXT)

    assert operator._ai_diagnosis_handle is observed["handle"] or operator._ai_diagnosis_handle is None
    assert observed["cancelled"] is True
    # The handle is released once the diagnosis ends, so a later ``on_kill`` has nothing to cancel.
    assert operator._ai_diagnosis_handle is None


def test_on_kill_without_a_diagnosis_only_stops_dbt():
    operator = _ai_operator()
    operator.subprocess_hook = MagicMock()

    operator.on_kill()

    operator.subprocess_hook.send_sigint.assert_called_once()


@patch("cosmos.operators.local.DbtLocalBaseOperator._handle_post_execution")
@patch("cosmos.operators.local.DbtLocalBaseOperator.calculate_openlineage_events_completes", return_value=False)
@patch("cosmos.config.ProfileConfig.ensure_profile")
@patch("cosmos.operators.local.DbtLocalBaseOperator.invoke_dbt")
@patch("cosmos.operators.local.DbtLocalBaseOperator._clone_project")
@patch("cosmos.operators.local.tempfile.TemporaryDirectory")
@patch("cosmos.ai.diagnostics.diagnose_dbt_failure", return_value=DIAGNOSIS_TEXT)
def test_run_command_diagnoses_a_failed_dbt_command_inside_the_project_directory(
    mock_diagnose,
    mock_tmp_dir,
    mock_clone_project,
    mock_invoke_dbt,
    mock_ensure_profile,
    mock_calculate_openlineage,
    mock_handle_post_execution,
    tmp_path,
):
    mock_tmp_dir.return_value.__enter__.return_value = str(tmp_path)
    mock_ensure_profile.return_value.__enter__.return_value = (tmp_path / "profiles.yml", {})
    mock_invoke_dbt.return_value = _failed_subprocess_result()
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        install_deps=False,
        emit_datasets=False,
        invocation_mode=InvocationMode.SUBPROCESS,
        ai_config=AI_CONFIG,
    )

    with patch("cosmos.ai.context.build_failure_context") as mock_build_context:
        with pytest.raises(AirflowException) as exc_info:
            operator.run_command(
                cmd=["dbt", "cmd"], env={}, context={"run_id": "id", "ti": MagicMock(try_number=1, max_tries=0)}
            )

    # The artifacts are read from the temporary project, which is gone once ``run_command`` returns.
    mock_build_context.assert_called_once()
    assert mock_build_context.call_args.args[0] == str(tmp_path)
    # The limits of what is sent come from the user's ``AIConfig``.
    assert mock_build_context.call_args.args[2] is AI_CONFIG
    assert str(exc_info.value).endswith(DIAGNOSIS_TEXT)


@patch("cosmos.operators.local._read_target_sources_json", return_value={})
@patch("cosmos.config.ProfileConfig.ensure_profile")
@patch("cosmos.operators.local.DbtLocalBaseOperator.invoke_dbt")
@patch("cosmos.operators.local.DbtLocalBaseOperator._clone_project")
@patch("cosmos.operators.local.tempfile.TemporaryDirectory")
@patch("cosmos.ai.diagnostics.diagnose_dbt_failure")
def test_run_command_does_not_diagnose_the_source_freshness_check(
    mock_diagnose,
    mock_tmp_dir,
    mock_clone_project,
    mock_invoke_dbt,
    mock_ensure_profile,
    mock_read_sources,
    tmp_path,
):
    """``dbt source freshness`` exits non-zero by design when a source is stale: it is an outcome, not a failure."""
    mock_tmp_dir.return_value.__enter__.return_value = str(tmp_path)
    mock_ensure_profile.return_value.__enter__.return_value = (tmp_path / "profiles.yml", {})
    mock_invoke_dbt.return_value = _failed_subprocess_result()
    operator = ConcreteDbtLocalBaseOperator(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        install_deps=False,
        invocation_mode=InvocationMode.SUBPROCESS,
        ai_config=AI_CONFIG,
    )

    with pytest.raises(AirflowException):
        operator.run_command(
            cmd=["dbt", "cmd"],
            env={},
            context={"run_id": "id", "ti": MagicMock(try_number=1, max_tries=0), "_check_source_freshness": True},
        )

    mock_diagnose.assert_not_called()


@pytest.mark.parametrize(
    "conn_id_template",
    ["{{ params.conn_id }}", "{% if params.conn_id %}{{ params.conn_id }}{% endif %}"],
)
def test_render_template_fields_renders_templated_conn_id_on_a_copy(conn_id_template):
    templated_profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id=conn_id_template,
            profile_args={"schema": "public"},
        ),
    )
    operator = DbtRunLocalOperator(
        task_id="run",
        project_dir="my/dir",
        profile_config=templated_profile_config,
    )

    operator.render_template_fields({"params": {"conn_id": "rendered_conn"}})

    assert operator.profile_config.profile_mapping.conn_id == "rendered_conn"
    assert templated_profile_config.profile_mapping.conn_id == conn_id_template


def test_render_template_fields_twice_keeps_the_rendered_conn_id():
    operator = DbtRunLocalOperator(
        task_id="run",
        project_dir="my/dir",
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="{{ params.conn_id }}",
                profile_args={"schema": "public"},
            ),
        ),
    )
    context = {"params": {"conn_id": "rendered_conn"}}

    operator.render_template_fields(context)
    operator.render_template_fields(context)

    assert operator.profile_config.profile_mapping.conn_id == "rendered_conn"


@pytest.mark.parametrize("params", [{}, {"conn_id": " "}])
def test_render_template_fields_rejects_a_conn_id_that_renders_empty(params):
    operator = DbtRunLocalOperator(
        task_id="run",
        project_dir="my/dir",
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="{{ params.conn_id }}",
                profile_args={"schema": "public"},
            ),
        ),
    )

    with pytest.raises(CosmosValueError, match="rendered to an empty string in task 'run'"):
        operator.render_template_fields({"params": params})


def test_render_template_fields_applies_the_dag_template_undefined():
    with DAG("test-strict-conn-id", start_date=datetime(2024, 1, 1), template_undefined=jinja2.StrictUndefined):
        operator = DbtRunLocalOperator(
            task_id="run",
            project_dir="my/dir",
            profile_config=ProfileConfig(
                profile_name="default",
                target_name="dev",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="{{ params.conn_id }}",
                    profile_args={"schema": "public"},
                ),
            ),
        )

    with pytest.raises(jinja2.UndefinedError):
        operator.render_template_fields({"params": {}})


def test_render_template_fields_without_profile_config():
    sensor = DbtConsumerWatcherSensor(task_id="model_run", project_dir="my/dir", profile_config=None)

    sensor.render_template_fields({"params": {}})

    assert sensor.profile_config is None


@pytest.mark.parametrize("conn_id", ["123", "1e3", "000"])
def test_render_template_fields_keeps_conn_id_a_string_with_native_rendering(conn_id):
    with DAG("test-native-conn-id", start_date=datetime(2024, 1, 1), render_template_as_native_obj=True):
        operator = DbtRunLocalOperator(
            task_id="run",
            project_dir="my/dir",
            profile_config=ProfileConfig(
                profile_name="default",
                target_name="dev",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="{{ params.conn_id }}",
                    profile_args={"schema": "public"},
                ),
            ),
        )

    operator.render_template_fields({"params": {"conn_id": conn_id}})

    assert operator.profile_config.profile_mapping.conn_id == conn_id


def test_mapped_task_renders_templated_conn_id():
    with DAG("test-mapped-conn-id", start_date=datetime(2024, 1, 1), params={"conn_id": "rendered_conn"}) as dag:
        mapped_operator = DbtRunLocalOperator.partial(
            task_id="run",
            project_dir="my/dir",
            profile_config=ProfileConfig(
                profile_name="default",
                target_name="dev",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="{{ params.conn_id }}",
                    profile_args={"schema": "public"},
                ),
            ),
        ).expand(select=["model_a", "model_b"])
    context = {
        "ti": MagicMock(map_index=1),
        "dag": dag,
        "dag_run": MagicMock(conf={}),
        "params": dag.params,
        "run_id": "manual__test",
    }

    mapped_operator.render_template_fields(context)

    assert context["task"].profile_config.profile_mapping.conn_id == "rendered_conn"
