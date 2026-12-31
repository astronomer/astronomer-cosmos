from __future__ import annotations

import os
import subprocess
from abc import ABC
from pathlib import Path
from unittest.mock import MagicMock, Mock, mock_open, patch

import pytest

from cosmos.config import ProfileConfig
from cosmos.hooks.subprocess import FullOutputSubprocessResult
from cosmos.operators._asynchronous import SetupAsyncOperator, TeardownAsyncOperator
from cosmos.operators._asynchronous.base import DbtRunAirflowAsyncFactoryOperator, _create_async_operator_class
from cosmos.operators._asynchronous.bigquery import DbtRunAirflowAsyncBigqueryOperator
from cosmos.operators._asynchronous.databricks import DbtRunAirflowAsyncDatabricksOperator
from cosmos.operators.local import DbtRunLocalOperator


@pytest.mark.parametrize(
    "profile_type, dbt_class, expected_operator_class",
    [
        ("bigquery", "DbtRun", DbtRunAirflowAsyncBigqueryOperator),
        ("databricks", "DbtRun", DbtRunAirflowAsyncDatabricksOperator),
    ],
)
def test_create_async_operator_class(profile_type, dbt_class, expected_operator_class):
    """Test the successful loading of the async operator class."""

    operator_class = _create_async_operator_class(profile_type, dbt_class)

    assert operator_class == expected_operator_class


def test_create_async_operator_class_unsupported():

    with pytest.raises(ImportError, match="Error in loading class"):
        _create_async_operator_class("test_profile", "DbtRun")


@pytest.fixture
def profile_config_mock():
    """Fixture to create a mock ProfileConfig."""
    mock_config = MagicMock(spec=ProfileConfig)
    mock_config.get_profile_type.return_value = "bigquery"
    return mock_config


def test_create_async_operator_class_valid():
    """Test _create_async_operator_class returns the correct async operator class if available."""
    with patch("cosmos.operators._asynchronous.base.load_method_from_module") as mock_import:
        mock_class = MagicMock()

        mock_import.return_value = mock_class

        result = _create_async_operator_class("bigquery", "DbtRun")

        mock_import.assert_called_once_with(
            "cosmos.operators._asynchronous.bigquery", "DbtRunAirflowAsyncBigqueryOperator"
        )
        assert result == mock_class


class MockAsyncOperator(DbtRunLocalOperator):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)


@patch("cosmos.operators._asynchronous.base._create_async_operator_class", return_value=MockAsyncOperator)
def test_dbt_run_airflow_async_factory_operator_init(mock_create_class, profile_config_mock):

    operator = DbtRunAirflowAsyncFactoryOperator(
        task_id="test_task",
        project_dir="some/path",
        profile_config=profile_config_mock,
    )

    assert operator is not None
    assert isinstance(operator, MockAsyncOperator)


class _AbstractMixin(ABC):
    """Mirrors Airflow 3.4's ABC-based ``ResumableJobMixin``, which broke ``__bases__`` re-assignment."""


class AbstractMixinAsyncOperator(_AbstractMixin, MockAsyncOperator):
    pass


def test_dbt_run_airflow_async_factory_operator_resolves_per_instance(profile_config_mock):
    """Each instance gets its own async class, without re-basing the shared factory class."""
    async_operator_classes = (MockAsyncOperator, AbstractMixinAsyncOperator)
    operators = []
    for async_operator_class in async_operator_classes:
        with patch(
            "cosmos.operators._asynchronous.base._create_async_operator_class", return_value=async_operator_class
        ):
            operators.append(
                DbtRunAirflowAsyncFactoryOperator(
                    task_id="test_task", project_dir="some/path", profile_config=profile_config_mock
                )
            )

    for operator, async_operator_class in zip(operators, async_operator_classes):
        assert isinstance(operator, async_operator_class)
    assert not issubclass(DbtRunAirflowAsyncFactoryOperator, MockAsyncOperator)


@pytest.fixture
def mock_operator_params():
    return {
        "task_id": "test_task",
        "project_dir": "/tmp",
        "profile_config": MagicMock(get_profile_type=MagicMock(return_value="bigquery")),
    }


@pytest.fixture
def mock_load_method():
    """Mock load_method_from_module to return a fake function."""
    mock_function = MagicMock()
    mock_function.__name__ = "_mock_bigquery_adapter"
    mock_function.__module__ = "cosmos.operators._asynchronous.bigquery"
    with patch("cosmos._utils.importer.load_method_from_module", return_value=mock_function):
        yield mock_function


@pytest.fixture
def mock_file_operations():
    """Mock file reading/writing operations."""
    with patch("builtins.open", mock_open(read_data="#!/usr/bin/env python\n")) as mock_file:
        yield mock_file


@pytest.fixture
def mock_super_run_subprocess():
    with patch(
        "cosmos.operators.virtualenv.DbtRunVirtualenvOperator.run_subprocess",
        return_value=FullOutputSubprocessResult(0, "", ""),
    ) as mock_run:
        yield mock_run


def test_setup_run_subprocess(mock_operator_params, mock_load_method, mock_file_operations, mock_super_run_subprocess):
    op = SetupAsyncOperator(**mock_operator_params)
    op._py_bin = "/fake/venv/bin/python"
    command = ["dbt", "run"]
    env = {}
    cwd = "/tmp"

    op.run_subprocess(command, env, cwd)

    mock_file_operations.assert_called_with("/fake/venv/bin/dbt", "w")
    mock_super_run_subprocess.assert_called_once_with(command, env, cwd)


def test_setup_run_subprocess_writes_mock_script_module(tmp_path, mock_super_run_subprocess):
    """When the profile module exposes a setup-async mock script, write it next to dbt and import it."""
    dbt_bin = tmp_path / "dbt"
    dbt_bin.write_text("#!/usr/bin/env python\nprint('dbt')\n", encoding="utf-8")
    py_bin = tmp_path / "python"
    py_bin.write_text("", encoding="utf-8")

    mock_module = MagicMock()
    mock_module._SNOWFLAKE_SETUP_ASYNC_MOCK_SCRIPT = "def install():\n    pass\n"

    profile_config = MagicMock(spec=ProfileConfig)
    profile_config.get_profile_type.return_value = "snowflake"
    op = SetupAsyncOperator(
        task_id="test_task",
        project_dir="/tmp",
        profile_config=profile_config,
    )
    op._py_bin = str(py_bin)

    with patch("cosmos.operators._asynchronous.importlib.import_module", return_value=mock_module):
        op.run_subprocess(["dbt", "run"], {}, "/tmp")

    mock_path = tmp_path / "_cosmos_snowflake_setup_async_mock.py"
    assert mock_path.is_file()
    assert "def install():" in mock_path.read_text(encoding="utf-8")
    setup_bin = tmp_path / "dbt_cosmos_snowflake_setup_async"
    setup_contents = setup_bin.read_text(encoding="utf-8")
    assert "import _cosmos_snowflake_setup_async_mock" in setup_contents
    assert "_cosmos_setup_async_mock.install()" in setup_contents
    mock_super_run_subprocess.assert_called_once()


def test_setup_run_subprocess_mock_script_injection_is_idempotent(tmp_path, mock_super_run_subprocess):
    """Reusing virtualenv_dir must neither stack install() lines nor patch the shared dbt entrypoint."""
    dbt_bin = tmp_path / "dbt"
    original_contents = "#!/usr/bin/env python\nprint('dbt')\n"
    dbt_bin.write_text(original_contents, encoding="utf-8")
    dbt_bin.chmod(0o755)
    py_bin = tmp_path / "python"
    py_bin.write_text("", encoding="utf-8")

    mock_module = MagicMock()
    mock_module._SNOWFLAKE_SETUP_ASYNC_MOCK_SCRIPT = "def install():\n    pass\n"

    profile_config = MagicMock(spec=ProfileConfig)
    profile_config.get_profile_type.return_value = "snowflake"
    op = SetupAsyncOperator(
        task_id="test_task",
        project_dir="/tmp",
        profile_config=profile_config,
    )
    op._py_bin = str(py_bin)

    inject_line = (
        "import _cosmos_snowflake_setup_async_mock as _cosmos_setup_async_mock; _cosmos_setup_async_mock.install()\n"
    )
    with patch("cosmos.operators._asynchronous.importlib.import_module", return_value=mock_module):
        op.run_subprocess(["dbt", "run"], {}, "/tmp")
        op.run_subprocess(["dbt", "run"], {}, "/tmp")

    setup_bin = tmp_path / "dbt_cosmos_snowflake_setup_async"
    assert setup_bin.read_text(encoding="utf-8").count(inject_line) == 1
    assert os.access(setup_bin, os.X_OK)
    assert dbt_bin.read_text(encoding="utf-8") == original_contents
    assert mock_super_run_subprocess.call_count == 2


def test_setup_run_subprocess_runs_the_patched_copy(tmp_path):
    """End to end: the setup command runs mocked, while the virtualenv's own dbt does not."""
    dbt_bin = tmp_path / "dbt"
    dbt_bin.write_text("#!/usr/bin/env python3\nprint('dbt ran')\n", encoding="utf-8")
    dbt_bin.chmod(0o755)
    mock_module = MagicMock()
    mock_module._SNOWFLAKE_SETUP_ASYNC_MOCK_SCRIPT = "def install():\n    print('mock installed')\n"
    profile_config = MagicMock(spec=ProfileConfig)
    profile_config.get_profile_type.return_value = "snowflake"
    op = SetupAsyncOperator(task_id="test_task", project_dir="/tmp", profile_config=profile_config)
    op._py_bin = str(tmp_path / "python")

    with patch("cosmos.operators._asynchronous.importlib.import_module", return_value=mock_module):
        result = op.run_subprocess(["dbt", "run"], dict(os.environ), str(tmp_path))

    assert result.exit_code == 0
    assert result.full_output == ["mock installed", "dbt ran"]
    assert subprocess.run([str(dbt_bin)], capture_output=True, text=True).stdout == "dbt ran\n"


def test_setup_execute(mock_operator_params):
    op = SetupAsyncOperator(**mock_operator_params)

    with patch.object(op, "build_and_run_cmd") as mock_build_and_run:
        op.execute(context={"run_id": "test_run_id"})

        mock_build_and_run.assert_called_once_with(
            context={"run_id": "test_run_id"},
            cmd_flags=op.dbt_cmd_flags,
            run_as_async=True,
            async_context={"profile_type": "bigquery", "run_id": "test_run_id"},
        )


def test_setup_run_subprocess_py_bin_unset(
    mock_operator_params, mock_load_method, mock_file_operations, mock_super_run_subprocess
):
    op = SetupAsyncOperator(**mock_operator_params)
    command = ["dbt", "run"]
    env = {}
    cwd = "/tmp"

    with pytest.raises(AttributeError, match="_py_bin attribute not set for VirtualEnv operator"):
        op.run_subprocess(command, env, cwd)


@patch("cosmos.operators._asynchronous.ObjectStoragePath")
def test_execute_removes_existing_path(mock_object_storage_path):
    mock_path_instance = MagicMock()
    mock_path_instance.exists.return_value = True
    mock_object_storage_path.return_value = mock_path_instance

    operator = TeardownAsyncOperator(
        task_id="dbt_teardown_async",
        profile_config=Mock(),
        project_dir="fake-dir",
    )
    operator._configure_remote_target_path = MagicMock(return_value=("s3://my-bucket/path", "my_conn_id"))
    operator.extra_context = {"dbt_dag_task_group_identifier": "jaffle_shop"}

    mock_context = {"run_id": "run_456"}

    operator.execute(mock_context)

    expected_path = "s3://my-bucket/path/jaffle_shop/run_456"
    mock_object_storage_path.assert_called_once_with(expected_path, conn_id="my_conn_id")
    mock_path_instance.exists.assert_called_once()
    mock_path_instance.rmdir.assert_called_once_with(recursive=True)


def test_run_with_existing_venv(profile_config_mock):

    virtualenv_path = Path("/temp/myenv")

    with patch.object(Path, "mkdir") as mock_mkdir:
        # Simulate that the directory already exists
        mock_mkdir.return_value = None

        SetupAsyncOperator(
            task_id="test_task",
            project_dir="some/path",
            profile_config=profile_config_mock,
            virtualenv_dir=virtualenv_path,
        )
        # Assert that mkdir was called with expected arguments
        mock_mkdir.assert_called_once_with(parents=True, exist_ok=True)
