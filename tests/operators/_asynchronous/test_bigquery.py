from __future__ import annotations

import base64
import zlib
from unittest.mock import MagicMock, Mock, patch

import pytest
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from packaging.version import Version

from cosmos.config import ProfileConfig
from cosmos.constants import AIRFLOW_VERSION
from cosmos.exceptions import CosmosValueError
from cosmos.operators._asynchronous.bigquery import (
    DbtRunAirflowAsyncBigqueryOperator,
    _configure_bigquery_async_op_args,
    _mock_bigquery_adapter,
)
from cosmos.profiles import GoogleCloudServiceAccountDictProfileMapping


@pytest.fixture
def profile_config_mock():
    """Fixture to create a mock ProfileConfig."""
    mock_config = MagicMock(spec=ProfileConfig)
    mock_config.get_profile_type.return_value = "bigquery"
    mock_config.profile_mapping.conn_id = "google_cloud_default"
    mock_config.profile_mapping.profile = {"project": "test_project", "dataset": "test_dataset"}
    return mock_config


def test_dbt_run_airflow_async_bigquery_operator_init(profile_config_mock):
    """Test DbtRunAirflowAsyncBigqueryOperator initializes with correct attributes."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    assert isinstance(operator, DbtRunAirflowAsyncBigqueryOperator)
    assert isinstance(operator, BigQueryInsertJobOperator)
    assert operator.project_dir == "/path/to/project"
    assert operator.profile_config == profile_config_mock
    assert operator.gcp_conn_id == "google_cloud_default"
    assert operator.full_refresh is False  # Default value should be False


def test_dbt_run_airflow_async_bigquery_operator_init_with_deferrable_false_warns(profile_config_mock):
    """Passing deferrable=False must not raise TypeError, be overridden to True, and log a warning."""
    from unittest.mock import PropertyMock

    # The operator now logs through ``self.log``. On Airflow 3 that resolves to a non-propagating
    # structlog logger that pytest's ``caplog`` cannot capture, so assert on the logger directly.
    mock_log = MagicMock()
    with patch.object(DbtRunAirflowAsyncBigqueryOperator, "log", new_callable=PropertyMock, return_value=mock_log):
        operator = DbtRunAirflowAsyncBigqueryOperator(
            task_id="test_task",
            project_dir="/path/to/project",
            profile_config=profile_config_mock,
            dbt_kwargs={"task_id": "test_task"},
            deferrable=False,
        )
    assert operator.deferrable is True
    warning_messages = " ".join(str(call.args[0]) for call in mock_log.warning.call_args_list)
    assert "deferrable=True" in warning_messages


def test_dbt_run_airflow_async_bigquery_operator_init_deferrable_defaults_true(profile_config_mock):
    """deferrable defaults to True when not supplied."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert operator.deferrable is True


@pytest.mark.parametrize("field", ["compiled_sql", "freshness"])
def test_dbt_run_airflow_async_bigquery_operator_rejects_output_only_template_fields(profile_config_mock, field):
    """The async BigQuery path forwards ``dbt_kwargs`` raw and bypasses the sync
    guard, so it must reject output-only template fields on its own."""
    with pytest.raises(CosmosValueError, match=field):
        DbtRunAirflowAsyncBigqueryOperator(
            task_id="test_task",
            project_dir="/path/to/project",
            profile_config=profile_config_mock,
            dbt_kwargs={"task_id": "test_task", field: "value-the-user-tried-to-set"},
        )


def test_dbt_run_airflow_async_bigquery_operator_base_cmd(profile_config_mock):
    """Test base_cmd property returns the correct dbt command."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert operator.base_cmd == ["run"]


def test_get_sql_from_xcom(profile_config_mock):
    fake_sql = "SELECT 42;"
    compressed_sql = zlib.compress(fake_sql.encode("utf-8"))
    compressed_b64_sql = base64.b64encode(compressed_sql).decode("utf-8")

    mock_context = {"ti": MagicMock()}

    mock_context["ti"].xcom_pull.return_value = compressed_b64_sql

    obj = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    obj.project_dir = "/tmp/project/subdir"

    obj.async_context = {
        "dbt_node_config": {"file_path": "/tmp/project/models_test.sql"},
        "dbt_dag_task_group_identifier": "tg1",
        "run_id": "rid123",
    }

    expected_key = "models_test.sql"

    result = obj.get_sql_from_xcom(mock_context)

    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key=expected_key,
    )
    assert result == fake_sql


def _operator_with_async_node(
    profile_config_mock: MagicMock,
    project_dir: str,
    file_path: str,
    original_file_path: str,
    package_name: str | None,
) -> DbtRunAirflowAsyncBigqueryOperator:
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="example_model_run",
        project_dir=project_dir,
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "example_model_run"},
    )
    operator.project_dir = project_dir
    async_context: dict[str, object] = {
        "dbt_node_config": {"file_path": file_path, "original_file_path": original_file_path},
        "dbt_dag_task_group_identifier": "async_project_name_mismatch",
        "run_id": "manual__2025-01-01",
    }
    if package_name is not None:
        async_context["package_name"] = package_name
    operator.async_context = async_context
    return operator


def test_get_sql_from_xcom_uses_dbt_project_name_when_directory_differs(profile_config_mock):
    """The setup task uploads SQL under the dbt project name, not the directory name.

    ``dev/dags/dbt/simple`` is directory ``simple`` and ``name: my_dbt_project``. dbt writes
    ``target/run/my_dbt_project/models/example_model.sql``, so the XCom key is
    ``my_dbt_project_models_example_model.sql``.
    """
    fake_sql = "SELECT 1 AS id;"
    compressed_b64_sql = base64.b64encode(zlib.compress(fake_sql.encode("utf-8"))).decode("utf-8")
    mock_context = {"ti": MagicMock()}
    mock_context["ti"].xcom_pull.return_value = compressed_b64_sql

    operator = _operator_with_async_node(
        profile_config_mock,
        project_dir="/tmp/dbt/simple",
        file_path="/tmp/dbt/simple/models/example_model.sql",
        original_file_path="models/example_model.sql",
        package_name="my_dbt_project",
    )

    result = operator.get_sql_from_xcom(mock_context)

    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key="my_dbt_project_models_example_model.sql",
    )
    assert result == fake_sql


def test_get_sql_from_xcom_reads_project_name_from_dbt_project_yml(profile_config_mock, tmp_path):
    """When the node has no package name, the lookup still uses ``name`` from ``dbt_project.yml``."""
    project_dir = tmp_path / "simple"
    project_dir.mkdir()
    (project_dir / "dbt_project.yml").write_text("name: my_dbt_project\n")
    fake_sql = "SELECT 1 AS id;"
    compressed_b64_sql = base64.b64encode(zlib.compress(fake_sql.encode("utf-8"))).decode("utf-8")
    mock_context = {"ti": MagicMock()}
    mock_context["ti"].xcom_pull.return_value = compressed_b64_sql

    operator = _operator_with_async_node(
        profile_config_mock,
        project_dir=str(project_dir),
        file_path=str(project_dir / "models" / "example_model.sql"),
        original_file_path="models/example_model.sql",
        package_name=None,
    )

    result = operator.get_sql_from_xcom(mock_context)

    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key="my_dbt_project_models_example_model.sql",
    )
    assert result == fake_sql


def test_get_sql_from_xcom_falls_back_to_directory_when_project_yml_is_unreadable(profile_config_mock, tmp_path):
    """A project file that cannot be parsed keeps the directory-based lookup instead of failing the task."""
    project_dir = tmp_path / "simple"
    project_dir.mkdir()
    (project_dir / "dbt_project.yml").write_text("name: [broken\n")
    fake_sql = "SELECT 1 AS id;"
    compressed_b64_sql = base64.b64encode(zlib.compress(fake_sql.encode("utf-8"))).decode("utf-8")
    mock_context = {"ti": MagicMock()}
    mock_context["ti"].xcom_pull.return_value = compressed_b64_sql

    operator = _operator_with_async_node(
        profile_config_mock,
        project_dir=str(project_dir),
        file_path=str(project_dir / "models" / "example_model.sql"),
        original_file_path="models/example_model.sql",
        package_name=None,
    )

    operator.get_sql_from_xcom(mock_context)

    directory_name = project_dir.name
    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key=f"{directory_name}_models_example_model.sql",
    )


def test_get_sql_from_xcom_unchanged_when_directory_matches_project_name(profile_config_mock):
    """A project whose directory matches its dbt name keeps the same XCom key."""
    fake_sql = "SELECT 1 AS id;"
    compressed_b64_sql = base64.b64encode(zlib.compress(fake_sql.encode("utf-8"))).decode("utf-8")
    mock_context = {"ti": MagicMock()}
    mock_context["ti"].xcom_pull.return_value = compressed_b64_sql

    operator = _operator_with_async_node(
        profile_config_mock,
        project_dir="/tmp/dbt/jaffle_shop",
        file_path="/tmp/dbt/jaffle_shop/models/example_model.sql",
        original_file_path="models/example_model.sql",
        package_name="jaffle_shop",
    )

    operator.get_sql_from_xcom(mock_context)

    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key="jaffle_shop_models_example_model.sql",
    )


def test_get_sql_from_xcom_uses_node_package_for_installed_package(profile_config_mock):
    """Installed-package models are stored under that package, not the root project directory."""
    fake_sql = "SELECT 1 AS id;"
    compressed_b64_sql = base64.b64encode(zlib.compress(fake_sql.encode("utf-8"))).decode("utf-8")
    mock_context = {"ti": MagicMock()}
    mock_context["ti"].xcom_pull.return_value = compressed_b64_sql

    operator = _operator_with_async_node(
        profile_config_mock,
        project_dir="/tmp/dbt/simple",
        file_path="/tmp/dbt/simple/dbt_packages/dbt_utils/models/dates.sql",
        original_file_path="models/dates.sql",
        package_name="dbt_utils",
    )

    operator.get_sql_from_xcom(mock_context)

    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key="dbt_utils_models_dates.sql",
    )


def test_get_remote_sql_uses_dbt_project_name_when_directory_differs(profile_config_mock):
    """Remote SQL is read from ``run/<dbt project name>/...``, the path the setup task uploaded."""
    operator = _operator_with_async_node(
        profile_config_mock,
        project_dir="/tmp/dbt/simple",
        file_path="/tmp/dbt/simple/models/example_model.sql",
        original_file_path="models/example_model.sql",
        package_name="my_dbt_project",
    )

    fake_file = MagicMock()
    fake_file.read.return_value = "SELECT 1 AS id;"
    fake_path = MagicMock()
    fake_path.open.return_value.__enter__.return_value = fake_file

    with (
        patch("cosmos.operators._asynchronous.bigquery.remote_target_path", "file:///tmp/remote_target"),
        patch("cosmos.operators._asynchronous.bigquery.remote_target_path_conn_id", "fs_conn"),
        patch(_object_storage_path_target(), return_value=fake_path) as mock_storage_path,
    ):
        result = operator.get_remote_sql()

    assert result == "SELECT 1 AS id;"
    mock_storage_path.assert_called_once_with(
        "file:///tmp/remote_target/async_project_name_mismatch/manual__2025-01-01/run/my_dbt_project/models/example_model.sql",
        conn_id="fs_conn",
    )


@patch.object(DbtRunAirflowAsyncBigqueryOperator, "build_and_run_cmd")
@patch("cosmos.operators._asynchronous.bigquery.settings.enable_setup_async_task", False)
def test_dbt_run_airflow_async_bigquery_operator_execute(mock_build_and_run_cmd, profile_config_mock):
    """Test execute calls build_and_run_cmd with correct parameters."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    operator.emit_datasets = False

    # Mock context with run_id
    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"  # For context["run_id"]

    operator.execute(mock_context)

    # Check that build_and_run_cmd was called with the correct parameters
    # but ignore the run_id in async_context for the assertion
    assert mock_build_and_run_cmd.call_count == 1
    args, kwargs = mock_build_and_run_cmd.call_args
    assert kwargs["context"] == mock_context
    assert kwargs["run_as_async"] is True
    assert kwargs["async_context"]["profile_type"] == "bigquery"
    assert kwargs["async_context"]["async_operator"] == BigQueryInsertJobOperator


@pytest.fixture
def async_operator_mock():
    """Fixture to create a mock async operator object."""
    return Mock()


@pytest.mark.integration
def test_mock_bigquery_adapter():
    """Test _mock_bigquery_adapter to verify it modifies BigQueryConnectionManager.execute."""
    from dbt.adapters.bigquery.connections import BigQueryConnectionManager

    _mock_bigquery_adapter()

    assert hasattr(BigQueryConnectionManager, "execute")

    response, table = BigQueryConnectionManager.execute(None, sql="SELECT 1")
    assert response._message == "mock_bigquery_adapter_response"
    assert table is not None


def test_configure_bigquery_async_op_args_valid(async_operator_mock):
    """Test _configure_bigquery_async_op_args correctly configures the async operator."""
    sql_query = "SELECT * FROM test_table"

    result = _configure_bigquery_async_op_args(async_operator_mock, sql=sql_query)

    assert result == async_operator_mock
    assert result.configuration["query"]["query"] == sql_query
    assert result.configuration["query"]["useLegacySql"] is False


def test_configure_bigquery_async_op_args_missing_sql(async_operator_mock):
    """Test _configure_bigquery_async_op_args raises CosmosValueError when 'sql' is missing."""
    with pytest.raises(CosmosValueError, match="Keyword argument 'sql' is required for BigQuery Async operator"):
        _configure_bigquery_async_op_args(async_operator_mock)


@patch("cosmos.settings.upload_sql_to_xcom", False)
@patch("cosmos.operators._asynchronous.bigquery.DbtRunAirflowAsyncBigqueryOperator.get_remote_sql")
@patch("cosmos.operators._asynchronous.bigquery.DbtRunAirflowAsyncBigqueryOperator._override_rtif")
def test_store_compiled_sql(mock_override_rtif, mock_get_remote_sql, profile_config_mock):
    from airflow.models.taskinstance import TaskInstance

    mock_get_remote_sql.return_value = "SELECT * FROM test_table;"

    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    mock_task_instance = Mock(spec=TaskInstance)
    mock_task_instance.task = operator
    mock_context = {"ti": mock_task_instance}

    operator._store_template_fields(mock_context)
    # check if gcp_project and dataset are set after the tasks gets executed

    assert operator.compiled_sql == "SELECT * FROM test_table;"
    assert operator.dataset == "test_dataset"
    assert operator.gcp_project == "test_project"
    mock_override_rtif.assert_called()


@patch("cosmos.operators._asynchronous.bigquery.DbtRunAirflowAsyncBigqueryOperator._store_template_fields")
def test_execute_complete(mock_store_sql, profile_config_mock):
    # Create a mock context with run_id
    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"  # For context["run_id"]

    mock_event = {"job_id": "test_job"}

    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    operator.emit_datasets = False

    with patch.object(BigQueryInsertJobOperator, "execute_complete", return_value="test_job") as mock_super_execute:
        result = operator.execute_complete(mock_context, mock_event)

    assert result == "test_job"
    mock_super_execute.assert_called_once_with(context=mock_context, event=mock_event)
    mock_store_sql.assert_called_once_with(context=mock_context)


def test_dbt_run_airflow_async_bigquery_operator_with_full_refresh(profile_config_mock):
    """Test DbtRunAirflowAsyncBigqueryOperator initializes with full_refresh=True."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task", "full_refresh": True},
    )

    assert operator.full_refresh is True


@patch.object(DbtRunAirflowAsyncBigqueryOperator, "build_and_run_cmd")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_register_event")
@patch("cosmos.operators._asynchronous.bigquery.settings.enable_setup_async_task", False)
def test_execute_calls_register_event_when_emit_datasets_true(
    mock_register_event, mock_store_template_fields, mock_build_and_run_cmd, profile_config_mock
):
    """Test that _register_event is called when emit_datasets=True in execute method."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    operator.emit_datasets = True
    operator.gcp_project = "test_project"
    operator.dataset = "test_dataset"

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    mock_register_event.assert_called_once_with(mock_context)


@patch.object(DbtRunAirflowAsyncBigqueryOperator, "build_and_run_cmd")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_register_event")
@patch("cosmos.operators._asynchronous.bigquery.settings.enable_setup_async_task", False)
def test_execute_does_not_call_register_event_when_emit_datasets_false(
    mock_register_event, mock_store_template_fields, mock_build_and_run_cmd, profile_config_mock
):
    """Test that _register_event is NOT called when emit_datasets=False in execute method."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    operator.emit_datasets = False

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    mock_register_event.assert_not_called()


@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_register_event")
def test_execute_complete_calls_register_event_when_emit_datasets_true(
    mock_register_event, mock_store_template_fields, profile_config_mock
):
    """Test that _register_event is called when emit_datasets=True in execute_complete method."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    operator.emit_datasets = True
    operator.gcp_project = "test_project"
    operator.dataset = "test_dataset"

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"
    mock_event = {"job_id": "test_job"}

    with patch.object(BigQueryInsertJobOperator, "execute_complete", return_value="test_job"):
        operator.execute_complete(mock_context, mock_event)

    mock_register_event.assert_called_once_with(mock_context)


@patch.object(DbtRunAirflowAsyncBigqueryOperator, "register_dataset")
def test_register_event_with_uri(mock_register_dataset, profile_config_mock):
    """Test that _register_event correctly extracts table name from complex unique_id."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    operator.gcp_project = "my_project"
    operator.dataset = "my_dataset"
    operator.async_context = {"dbt_node_config": {"unique_id": "model.my_project.my_schema.my_complex_table_name"}}

    mock_context = MagicMock()

    operator._register_event(mock_context)

    # Verify register_dataset was called with correct table name (last part of unique_id)
    mock_register_dataset.assert_called_once()
    args, kwargs = mock_register_dataset.call_args
    assert args[0] == []  # inlets
    assert len(args[1]) == 1  # outlets
    if AIRFLOW_VERSION >= Version("3.0.0"):
        assert args[1][0].uri == "bigquery://my_project/my_dataset/my_complex_table_name"
    else:
        assert args[1][0].uri == "bigquery://my_project.my_dataset.my_complex_table_name/"


@patch("cosmos.operators._asynchronous.bigquery.settings.enable_dataset_alias", True)
def test_init_sets_outlets_when_dataset_alias_enabled(profile_config_mock):
    """When ``settings.enable_dataset_alias`` is True, ``__init__`` populates
    ``kwargs['outlets']`` with a DatasetAlias derived from the task_id (and optional task_group)."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert operator.outlets, "Expected outlets to be populated when dataset_alias is enabled"
    assert len(operator.outlets) == 1
    outlet = operator.outlets[0]
    assert outlet.__class__.__name__ in {"DatasetAlias", "AssetAlias"}
    assert "test_task" in outlet.name


@patch("cosmos.operators._asynchronous.bigquery.settings.enable_dataset_alias", False)
def test_init_skips_outlets_when_dataset_alias_disabled(profile_config_mock):
    """When ``settings.enable_dataset_alias`` is False the outlets branch in ``__init__`` is skipped."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert not operator.outlets


def _object_storage_path_target() -> str:
    """``get_remote_sql`` imports ``ObjectStoragePath`` from one of two locations depending on the
    installed Airflow version. Return the patch target that exists in the current environment."""
    try:
        import airflow.sdk  # noqa: F401

        return "airflow.sdk.ObjectStoragePath"
    except ImportError:
        return "airflow.io.path.ObjectStoragePath"


def test_get_remote_sql_reads_from_object_storage(profile_config_mock):
    """``get_remote_sql`` builds the remote path from the project / run / file path triple and
    reads the SQL via ``ObjectStoragePath.open``. This test exercises the real body of the method
    (previous tests only patched it out)."""
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/tmp/myproject/subdir",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.async_context = {
        "dbt_node_config": {"file_path": "/tmp/myproject/target/run/models/foo.sql"},
        "dbt_dag_task_group_identifier": "tg1",
        "run_id": "rid123",
    }

    fake_file = MagicMock()
    fake_file.read.return_value = "SELECT 1;"
    fake_path = MagicMock()
    fake_path.open.return_value.__enter__.return_value = fake_file

    with (
        patch("cosmos.operators._asynchronous.bigquery.remote_target_path", "s3://bucket/cosmos-async/"),
        patch("cosmos.operators._asynchronous.bigquery.remote_target_path_conn_id", "aws_default"),
        patch(_object_storage_path_target(), return_value=fake_path),
    ):
        result = operator.get_remote_sql()

    assert result == "SELECT 1;"
    fake_file.read.assert_called_once()
    fake_path.open.assert_called_once()


ASYNC_EMIT_DATASETS_VALUES = [
    (True, True),
    ("True", True),
    (" true ", True),
    (False, False),
    ("False", False),
    ("false", False),
    ("0", False),
    (" false ", False),
]


@pytest.mark.parametrize("emit_datasets, expected_emission", ASYNC_EMIT_DATASETS_VALUES)
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "build_and_run_cmd")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_register_event")
@patch("cosmos.operators._asynchronous.bigquery.settings.enable_setup_async_task", False)
def test_execute_resolves_rendered_emit_datasets(
    mock_register_event,
    mock_store_template_fields,
    mock_build_and_run_cmd,
    profile_config_mock,
    emit_datasets,
    expected_emission,
):
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = emit_datasets
    operator.gcp_project = "test_project"
    operator.dataset = "test_dataset"

    operator.execute(MagicMock())

    assert mock_register_event.called is expected_emission


@pytest.mark.parametrize("emit_datasets, expected_emission", ASYNC_EMIT_DATASETS_VALUES)
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncBigqueryOperator, "_register_event")
def test_execute_complete_resolves_rendered_emit_datasets(
    mock_register_event, mock_store_template_fields, profile_config_mock, emit_datasets, expected_emission
):
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = emit_datasets
    operator.gcp_project = "test_project"
    operator.dataset = "test_dataset"

    with patch.object(BigQueryInsertJobOperator, "execute_complete"):
        operator.execute_complete(MagicMock(), {"job_id": "job", "status": "success"})

    assert mock_register_event.called is expected_emission


def test_render_template_fields_renders_templated_gcp_conn_id():
    templated_profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=GoogleCloudServiceAccountDictProfileMapping(
            conn_id="{{ params.conn_id }}",
            profile_args={"dataset": "my_dataset"},
        ),
    )
    operator = DbtRunAirflowAsyncBigqueryOperator(
        task_id="run",
        project_dir="/path/to/project",
        profile_config=templated_profile_config,
        dbt_kwargs={"task_id": "run"},
    )

    operator.render_template_fields({"params": {"conn_id": "rendered_conn"}})

    assert operator.gcp_conn_id == "rendered_conn"
    assert operator.profile_config.profile_mapping.conn_id == "rendered_conn"
