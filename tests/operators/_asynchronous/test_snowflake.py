from __future__ import annotations

import base64
import sys
import types
import zlib
from collections.abc import Sequence
from functools import cached_property
from io import StringIO
from typing import Any
from unittest.mock import MagicMock, Mock, PropertyMock, patch

import pytest
from packaging.version import Version

# ---------------------------------------------------------------------------
# CI lockfiles may install dbt-snowflake but not apache-airflow-providers-snowflake.
# Inject a minimal FakeSnowflakeSqlApiOperator so the Cosmos module can import
# and so unit tests can exercise the operator without a live provider.
# ---------------------------------------------------------------------------
try:
    from airflow.providers.snowflake.operators.snowflake import (  # noqa: F401
        SnowflakeSqlApiOperator as _RealSnowflakeSqlApiOperator,
    )

    _PROVIDER_INSTALLED = True
except ImportError:
    _PROVIDER_INSTALLED = False

    try:
        from airflow.sdk.bases.operator import BaseOperator
    except ImportError:
        from airflow.models import BaseOperator

    class FakeSnowflakeSqlApiOperator(BaseOperator):  # type: ignore[misc]
        @cached_property
        def _hook(self) -> Any:  # type: ignore[misc]
            class FakeHook:
                def execute_query(
                    self,
                    sql: str,
                    statement_count: int,
                    query_tag: str = "",
                    bindings: Any = None,
                    timeout: int | None = None,
                ) -> list[str]:
                    return ["fake-query-id"]

            return FakeHook()

        template_fields: Sequence[str] = ("snowflake_conn_id", "sql")

        def __init__(
            self,
            sql: str = "",
            *,
            snowflake_conn_id: str = "snowflake_default",
            warehouse: str | None = None,
            database: str | None = None,
            role: str | None = None,
            schema: str | None = None,
            authenticator: str | None = None,
            session_parameters: dict[str, Any] | None = None,
            poll_interval: int = 5,
            statement_count: int = 0,
            bindings: dict[str, Any] | None = None,
            deferrable: bool = False,
            hook_params: dict[str, Any] | None = None,
            **kwargs: Any,
        ) -> None:
            super().__init__(**kwargs)
            self.sql = sql
            self.snowflake_conn_id = snowflake_conn_id
            self.warehouse = warehouse
            self.database = database
            self.role = role
            self.schema = schema
            self.authenticator = authenticator
            self.session_parameters = session_parameters
            self.poll_interval = poll_interval
            self.statement_count = statement_count
            self.bindings = bindings
            self.deferrable = deferrable
            # Like the provider: explicit hook_params win over the individual arguments.
            self.hook_params = {
                "warehouse": warehouse,
                "database": database,
                "role": role,
                "schema": schema,
                "session_parameters": session_parameters,
                **(hook_params or {}),
            }
            self.query_ids: list[str] = []

        def execute(self, context: Any) -> None:
            return None

        def execute_complete(self, context: Any, event: dict[str, Any] | None = None) -> None:
            return None

    providers_mod = types.ModuleType("airflow.providers")
    snowflake_mod = types.ModuleType("airflow.providers.snowflake")
    operators_mod = types.ModuleType("airflow.providers.snowflake.operators")
    snowflake_ops_mod = types.ModuleType("airflow.providers.snowflake.operators.snowflake")
    snowflake_ops_mod.SnowflakeSqlApiOperator = FakeSnowflakeSqlApiOperator  # type: ignore[attr-defined]

    sys.modules.setdefault("airflow.providers", providers_mod)
    sys.modules["airflow.providers.snowflake"] = snowflake_mod
    sys.modules["airflow.providers.snowflake.operators"] = operators_mod
    sys.modules["airflow.providers.snowflake.operators.snowflake"] = snowflake_ops_mod

    # Force a clean import of the Cosmos module against the stub.
    sys.modules.pop("cosmos.operators._asynchronous.snowflake", None)

from airflow.providers.snowflake.operators.snowflake import SnowflakeSqlApiOperator

from cosmos.config import ProfileConfig
from cosmos.constants import AIRFLOW_VERSION
from cosmos.exceptions import CosmosValueError
from cosmos.operators._asynchronous.snowflake import (
    DbtRunAirflowAsyncSnowflakeOperator,
    _configure_snowflake_async_op_args,
    _load_snowflake_setup_async_mock_namespace,
    _mock_snowflake_adapter,
)


@pytest.fixture
def profile_config_mock():
    """Fixture to create a mock ProfileConfig for Snowflake."""
    mock_config = MagicMock(spec=ProfileConfig)
    mock_config.get_profile_type.return_value = "snowflake"
    mock_config.profile_mapping.conn_id = "snowflake_default"
    mock_config.profile_mapping.profile = {
        "account": "xy12345.us-east-1",
        "user": "cosmos_user",
        "database": "ANALYTICS",
        "schema": "COSMOS",
        "warehouse": "COMPUTE_WH",
        "role": "TRANSFORMER",
    }
    return mock_config


def test_dbt_run_airflow_async_snowflake_operator_init(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )

    assert isinstance(operator, DbtRunAirflowAsyncSnowflakeOperator)
    assert isinstance(operator, SnowflakeSqlApiOperator)
    assert operator.project_dir == "/path/to/project"
    assert operator.profile_config == profile_config_mock
    assert operator.snowflake_conn_id == "snowflake_default"
    assert operator.statement_count == 0  # multi-statement enabled by default
    assert operator.full_refresh is False
    assert operator.deferrable is True

    operator._resolve_connection_params()
    assert operator.account == "xy12345.us-east-1"
    assert operator.database == "ANALYTICS"
    assert operator.schema == "COSMOS"
    assert operator.warehouse == "COMPUTE_WH"
    assert operator.role == "TRANSFORMER"
    assert operator.hook_params["warehouse"] == "COMPUTE_WH"
    assert operator.hook_params["role"] == "TRANSFORMER"


def _templated_operator(profile_config, **kwargs):
    return DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config,
        dbt_kwargs={"task_id": "test_task"},
        **kwargs,
    )


def test_init_does_not_read_the_profile(profile_config_mock):
    """The profile needs the Airflow connection, which may be missing or templated at parse time."""
    profile = PropertyMock(side_effect=RuntimeError("connection read at parse time"))
    with patch.object(type(profile_config_mock.profile_mapping), "profile", profile, create=True):
        del profile_config_mock.profile_mapping.__dict__["profile"]
        _templated_operator(profile_config_mock)
    profile.assert_not_called()


def test_rendered_operator_args_reach_hook_params(profile_config_mock):
    operator = _templated_operator(
        profile_config_mock,
        warehouse="{{ params.wh }}",
        role="{{ params.role }}",
        hook_params={"schema": "{{ params.schema }}"},
    )
    with patch(
        "cosmos.operators._asynchronous.snowflake.render_templated_conn_id",
        side_effect=lambda operator, profile_config, context: profile_config,
    ):
        operator.render_template_fields({"params": {"wh": "BIG_WH", "role": "LOADER", "schema": "RAW"}})
    operator._resolve_connection_params()

    assert operator.hook_params["warehouse"] == "BIG_WH"
    assert operator.hook_params["role"] == "LOADER"
    assert operator.hook_params["schema"] == "RAW"
    # Not set in operator_args, so it comes from the profile.
    assert operator.hook_params["database"] == "ANALYTICS"


@pytest.mark.parametrize("method", ["execute", "execute_complete"])
def test_connection_params_are_resolved_before_the_provider_runs(profile_config_mock, method):
    operator = _templated_operator(profile_config_mock)
    operator.emit_datasets = False
    seen: dict[str, Any] = {}

    def provider_method(*args, **kwargs):
        seen.update(operator.hook_params)

    with (
        patch.object(SnowflakeSqlApiOperator, method, side_effect=provider_method),
        patch.object(operator, "get_sql_from_xcom", return_value="select 1;"),
        patch.object(operator, "get_remote_sql", return_value="select 1;"),
        patch.object(operator, "_ensure_query_tag_on_hook"),
        patch.object(operator, "_store_template_fields"),
    ):
        getattr(operator, method)(context={"run_id": "run_1"})

    assert seen["warehouse"] == "COMPUTE_WH"


def test_dbt_run_airflow_async_snowflake_operator_passes_profile_query_tag(profile_config_mock):
    profile_config_mock.profile_mapping.profile["query_tag"] = "profile_tag"
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator._resolve_connection_params()
    assert operator.hook_params["session_parameters"] == {"QUERY_TAG": "profile_tag"}
    assert operator._effective_query_tag() == "profile_tag"


def test_effective_query_tag_prefers_alter_session_in_sql(profile_config_mock):
    profile_config_mock.profile_mapping.profile["query_tag"] = "profile_tag"
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.sql = "alter session set query_tag = 'model_tag';\n\ncreate table t as select 1;"
    assert operator._effective_query_tag() == "model_tag"


def test_ensure_query_tag_on_hook_passes_tag_to_execute_query(profile_config_mock):
    """Provider execute_query defaults query_tag=''; Cosmos must override that."""
    profile_config_mock.profile_mapping.profile["query_tag"] = "profile_tag"
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.sql = "alter session set query_tag = 'model_tag';\nselect 1;"
    captured: dict[str, Any] = {}

    def fake_execute_query(sql, statement_count, query_tag="", bindings=None, timeout=None):
        captured["query_tag"] = query_tag
        captured["sql"] = sql
        return ["qid-1"]

    hook = MagicMock()
    hook.execute_query = fake_execute_query
    with patch.object(type(operator), "_hook", new_callable=PropertyMock, return_value=hook):
        operator._ensure_query_tag_on_hook()
        hook.execute_query("select 1", 0)

    assert captured["query_tag"] == "model_tag"


def test_dbt_run_airflow_async_snowflake_operator_init_with_deferrable_false_warns(profile_config_mock):
    mock_log = MagicMock()
    with patch.object(DbtRunAirflowAsyncSnowflakeOperator, "log", new_callable=PropertyMock, return_value=mock_log):
        operator = DbtRunAirflowAsyncSnowflakeOperator(
            task_id="test_task",
            project_dir="/path/to/project",
            profile_config=profile_config_mock,
            dbt_kwargs={"task_id": "test_task"},
            deferrable=False,
        )
    assert operator.deferrable is True
    warning_messages = " ".join(str(call.args[0]) for call in mock_log.warning.call_args_list)
    assert "deferrable=True" in warning_messages


def test_dbt_run_airflow_async_snowflake_operator_statement_count_override(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
        statement_count=3,
    )
    assert operator.statement_count == 3


@pytest.mark.parametrize("field", ["compiled_sql", "freshness"])
def test_dbt_run_airflow_async_snowflake_operator_rejects_output_only_template_fields(profile_config_mock, field):
    with pytest.raises(CosmosValueError, match=field):
        DbtRunAirflowAsyncSnowflakeOperator(
            task_id="test_task",
            project_dir="/path/to/project",
            profile_config=profile_config_mock,
            dbt_kwargs={"task_id": "test_task", field: "value-the-user-tried-to-set"},
        )


def test_dbt_run_airflow_async_snowflake_operator_base_cmd(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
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

    obj = DbtRunAirflowAsyncSnowflakeOperator(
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

    result = obj.get_sql_from_xcom(mock_context)

    mock_context["ti"].xcom_pull.assert_called_once_with(
        task_ids="dbt_setup_async",
        key="models_test.sql",
    )
    assert result == fake_sql


@patch("cosmos.operators._asynchronous.snowflake.settings.enable_setup_async_task", False)
def test_dbt_run_airflow_async_snowflake_operator_rejects_setup_async_disabled(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    with pytest.raises(CosmosValueError, match="enable_setup_async_task=True"):
        operator.execute(MagicMock())


@pytest.fixture
def async_operator_mock():
    return Mock()


def test_configure_snowflake_async_op_args_valid(async_operator_mock):
    sql_query = "SELECT * FROM test_table; SELECT 2;"
    async_operator_mock.statement_count = 0

    result = _configure_snowflake_async_op_args(async_operator_mock, sql=sql_query)

    assert result == async_operator_mock
    assert result.sql == sql_query
    assert result.statement_count == 0


def test_configure_snowflake_async_op_args_missing_sql(async_operator_mock):
    with pytest.raises(CosmosValueError, match="Keyword argument 'sql' is required for Snowflake Async operator"):
        _configure_snowflake_async_op_args(async_operator_mock)


@patch("cosmos.operators._asynchronous.snowflake.settings.upload_sql_to_xcom", True)
@patch("cosmos.operators._asynchronous.snowflake.settings.enable_setup_async_task", True)
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "get_sql_from_xcom", return_value="SELECT 1;")
@patch.object(SnowflakeSqlApiOperator, "execute")
def test_execute_with_setup_async_sets_sql(mock_super_execute, mock_get_sql, profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = False
    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    with patch.object(operator, "_store_template_fields"):
        operator.execute(mock_context)

    assert operator.sql == "SELECT 1;"
    mock_super_execute.assert_called_once()


@patch("cosmos.operators._asynchronous.snowflake.settings.upload_sql_to_xcom", False)
@patch("cosmos.operators._asynchronous.snowflake.DbtRunAirflowAsyncSnowflakeOperator.get_remote_sql")
@patch("cosmos.operators._asynchronous.snowflake.DbtRunAirflowAsyncSnowflakeOperator._override_rtif")
def test_store_compiled_sql(mock_override_rtif, mock_get_remote_sql, profile_config_mock):
    mock_get_remote_sql.return_value = "SELECT * FROM test_table;"

    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    mock_context = {"ti": MagicMock()}

    operator._store_template_fields(mock_context)

    assert operator.compiled_sql == "SELECT * FROM test_table;"
    mock_override_rtif.assert_called()


@patch("cosmos.operators._asynchronous.snowflake.DbtRunAirflowAsyncSnowflakeOperator._store_template_fields")
def test_execute_complete(mock_store_sql, profile_config_mock):
    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"
    mock_event = {"status": "success", "statement_query_ids": ["qid-1"]}

    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = False

    with patch.object(SnowflakeSqlApiOperator, "execute_complete", return_value=None) as mock_super_execute:
        result = operator.execute_complete(mock_context, mock_event)

    assert result is None
    mock_super_execute.assert_called_once_with(context=mock_context, event=mock_event)
    mock_store_sql.assert_called_once_with(context=mock_context)


def test_dbt_run_airflow_async_snowflake_operator_with_full_refresh(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task", "full_refresh": True},
    )
    assert operator.full_refresh is True


@patch("cosmos.operators._asynchronous.snowflake.settings.upload_sql_to_xcom", True)
@patch("cosmos.operators._asynchronous.snowflake.settings.enable_setup_async_task", True)
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "get_sql_from_xcom", return_value="SELECT 1;")
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_register_event")
@patch.object(SnowflakeSqlApiOperator, "execute")
def test_execute_calls_register_event_when_emit_datasets_true(
    mock_super_execute, mock_register_event, mock_store_template_fields, mock_get_sql, profile_config_mock
):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = True

    mock_context = MagicMock()
    mock_context.__getitem__.return_value = "test_run_id"

    operator.execute(mock_context)

    mock_register_event.assert_called_once_with(mock_context)
    mock_super_execute.assert_called_once()


@patch("cosmos.operators._asynchronous.snowflake.settings.upload_sql_to_xcom", True)
@patch("cosmos.operators._asynchronous.snowflake.settings.enable_setup_async_task", True)
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "get_sql_from_xcom", return_value="SELECT 1;")
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_register_event")
@patch.object(SnowflakeSqlApiOperator, "execute")
def test_execute_does_not_call_register_event_when_emit_datasets_false(
    mock_super_execute, mock_register_event, mock_store_template_fields, mock_get_sql, profile_config_mock
):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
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


@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "register_dataset")
def test_register_event_with_account(mock_register_dataset, profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.account = "xy12345"
    operator.database = "ANALYTICS"
    operator.schema = "COSMOS"
    operator.async_context = {"dbt_node_config": {"unique_id": "model.my_project.my_complex_table_name"}}

    operator._register_event(MagicMock())

    mock_register_dataset.assert_called_once()
    args, _kwargs = mock_register_dataset.call_args
    assert args[0] == []
    assert len(args[1]) == 1
    if AIRFLOW_VERSION >= Version("3.0.0"):
        assert args[1][0].uri == "snowflake://xy12345/ANALYTICS/COSMOS/my_complex_table_name"
    else:
        assert "ANALYTICS" in args[1][0].uri
        assert "my_complex_table_name" in args[1][0].uri


@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "register_dataset")
def test_register_event_uses_resolved_database_schema_alias(mock_register_dataset, profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.account = "xy12345"
    operator.database = "ANALYTICS"
    operator.schema = "COSMOS"
    operator.sql = (
        '-- cosmos_async_relation: {"alias": "custom_alias", "database": "ANALYTICS", '
        '"schema": "COSMOS_CUSTOM_SUB"}\n\n'
        "create or replace table custom_alias as select 1;\n"
    )
    operator.async_context = {
        "dbt_node_config": {
            "unique_id": "model.my_project.m_custom_schema",
            # Mock-profile dbt ls would put mock_value here; setup marker must win.
            "database": "mock_value",
            "schema": "mock_value",
            "alias": "m_custom_schema",
        }
    }

    operator._register_event(MagicMock())

    args, _kwargs = mock_register_dataset.call_args
    uri = args[1][0].uri
    if AIRFLOW_VERSION >= Version("3.0.0"):
        assert uri == "snowflake://xy12345/ANALYTICS/COSMOS_CUSTOM_SUB/custom_alias"
    else:
        assert "COSMOS_CUSTOM_SUB" in uri
        assert "custom_alias" in uri


@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "register_dataset")
def test_register_event_ignores_mock_value_and_uses_profile(mock_register_dataset, profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.account = "xy12345"
    operator.database = "ANALYTICS"
    operator.schema = "COSMOS"
    operator.sql = "create or replace table events as select 1;\n"
    operator.async_context = {
        "dbt_node_config": {
            "unique_id": "model.my_project.events",
            "database": "mock_value",
            "schema": "mock_value",
            "name": "events",
            "config": {"schema": "COSMOS_CUSTOM_SUB", "alias": "aliased_tbl"},
        }
    }

    operator._register_event(MagicMock())

    args, _kwargs = mock_register_dataset.call_args
    uri = args[1][0].uri
    assert "mock_value" not in uri
    if AIRFLOW_VERSION >= Version("3.0.0"):
        assert uri == "snowflake://xy12345/ANALYTICS/COSMOS_CUSTOM_SUB/aliased_tbl"
    else:
        assert "COSMOS_CUSTOM_SUB" in uri
        assert "aliased_tbl" in uri


@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "register_dataset")
def test_register_event_without_account_skips(mock_register_dataset, profile_config_mock):
    """Snowflake Asset URIs require account/database/schema; skip emission when account is missing."""
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.account = ""
    operator.database = "ANALYTICS"
    operator.schema = "COSMOS"
    operator.async_context = {"dbt_node_config": {"unique_id": "model.my_project.my_model"}}

    operator._register_event(MagicMock())

    mock_register_dataset.assert_not_called()


@patch("cosmos.operators._asynchronous.snowflake.settings.enable_dataset_alias", True)
def test_init_sets_outlets_when_dataset_alias_enabled(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert operator.outlets
    assert len(operator.outlets) == 1
    outlet = operator.outlets[0]
    assert outlet.__class__.__name__ in {"DatasetAlias", "AssetAlias"}
    assert "test_task" in outlet.name


@patch("cosmos.operators._asynchronous.snowflake.settings.enable_dataset_alias", False)
def test_init_skips_outlets_when_dataset_alias_disabled(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    assert not operator.outlets


def _object_storage_path_target() -> str:
    try:
        import airflow.sdk  # noqa: F401

        return "airflow.sdk.ObjectStoragePath"
    except ImportError:
        return "airflow.io.path.ObjectStoragePath"


def test_get_remote_sql_reads_from_object_storage(profile_config_mock):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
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
        patch("cosmos.operators._asynchronous.snowflake.remote_target_path", "s3://bucket/cosmos-async/"),
        patch("cosmos.operators._asynchronous.snowflake.remote_target_path_conn_id", "aws_default"),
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
@patch("cosmos.operators._asynchronous.snowflake.settings.upload_sql_to_xcom", True)
@patch("cosmos.operators._asynchronous.snowflake.settings.enable_setup_async_task", True)
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "get_sql_from_xcom", return_value="SELECT 1;")
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_register_event")
@patch.object(SnowflakeSqlApiOperator, "execute")
def test_execute_resolves_rendered_emit_datasets(
    mock_super_execute,
    mock_register_event,
    mock_store_template_fields,
    mock_get_sql,
    profile_config_mock,
    emit_datasets,
    expected_emission,
):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = emit_datasets

    operator.execute(MagicMock())

    assert mock_register_event.called is expected_emission


@pytest.mark.parametrize("emit_datasets, expected_emission", ASYNC_EMIT_DATASETS_VALUES)
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_store_template_fields")
@patch.object(DbtRunAirflowAsyncSnowflakeOperator, "_register_event")
def test_execute_complete_resolves_rendered_emit_datasets(
    mock_register_event, mock_store_template_fields, profile_config_mock, emit_datasets, expected_emission
):
    operator = DbtRunAirflowAsyncSnowflakeOperator(
        task_id="test_task",
        project_dir="/path/to/project",
        profile_config=profile_config_mock,
        dbt_kwargs={"task_id": "test_task"},
    )
    operator.emit_datasets = emit_datasets

    with patch.object(SnowflakeSqlApiOperator, "execute_complete"):
        operator.execute_complete(MagicMock(), {"status": "success", "statement_query_ids": ["q1"]})

    assert mock_register_event.called is expected_emission


def test_provider_stub_flag_is_boolean():
    """Sanity check so the stub path is exercised in CI without the real provider."""
    assert isinstance(_PROVIDER_INSTALLED, bool)


def test_profile_mapping_missing_raises(profile_config_mock):
    profile_config_mock.profile_mapping = None
    with pytest.raises(CosmosValueError, match="profile_mapping"):
        DbtRunAirflowAsyncSnowflakeOperator(
            task_id="test_task",
            project_dir="/path/to/project",
            profile_config=profile_config_mock,
            dbt_kwargs={"task_id": "test_task"},
        )


READ_ONLY_STATEMENTS = [
    "show objects in schema.jaffle limit 10000",
    "show user functions in schema.jaffle",
    "describe table schema.jaffle.orders_incremental",
    '/* {"app": "dbt"} */\ndescribe table x',
    "-- comment\nselect 1",
    "with c as (select 1 as a) select * from c",
    "use warehouse COMPUTE_WH",
    "alter session set query_tag = 'dbt'",
]

WRITE_STATEMENTS = [
    "create or replace transient table x as select 1",
    "create or replace temporary view x__dbt_tmp as (select 1)",
    "merge into x using y on x.id = y.id when matched then update set id = y.id",
    "insert into x select 1",
    "drop view if exists x__dbt_tmp",
    "delete from x",
    "with c as (select 1 as a) insert into x select * from c",
    "begin",
    "commit",
    "alter table x add column y int",
]


@pytest.fixture(scope="module")
def snowflake_setup_mock_ns():
    pytest.importorskip("snowflake.connector")
    return _load_snowflake_setup_async_mock_namespace()


@pytest.mark.parametrize("sql", READ_ONLY_STATEMENTS)
def test_setup_mock_classifies_metadata_reads_as_read_only(snowflake_setup_mock_ns, sql):
    assert snowflake_setup_mock_ns["is_read_only"](sql) is True


@pytest.mark.parametrize("sql", WRITE_STATEMENTS)
def test_setup_mock_classifies_writes_as_not_read_only(snowflake_setup_mock_ns, sql):
    assert snowflake_setup_mock_ns["is_read_only"](sql) is False


@pytest.mark.parametrize(
    "sql",
    [
        "USE WAREHOUSE COMPUTE_WH; DELETE FROM t",
        "SELECT 1; INSERT INTO t VALUES (1)",
        "select '--' as x; delete from t",
        "/* c */ select 1; delete from t",
        "SHOW TABLES; TRUNCATE t",
        "ALTER SESSION SET x=1; DROP TABLE t",
        "SELECT SYSTEM$WAIT(1)",
        "SELECT SYSTEM$CANCEL_ALL_QUERIES()",
        r"select 'it\'s'; delete from audit",
        "select $$it's$$; delete from audit",
        "select 1 // it's\n; delete from audit",
        "select '--', system$cancel_all_queries()",
        "select '/*', system$cancel_all_queries(), '*/'",
    ],
)
def test_setup_mock_rejects_multi_statement_and_system_as_not_read_only(snowflake_setup_mock_ns, sql):
    assert snowflake_setup_mock_ns["is_read_only"](sql) is False


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("select '--' as x; delete from t", ["select '--' as x;", "delete from t"]),
        ("USE WAREHOUSE wh; DELETE FROM t", ["USE WAREHOUSE wh;", "DELETE FROM t"]),
        ("alter session set query_tag = 'a;b'; select 1", ["alter session set query_tag = 'a;b';", "select 1"]),
        ("select 1", ["select 1"]),
        (r"select 'it\'s'; delete from audit", [r"select 'it\'s';", "delete from audit"]),
        ("select $$a;b$$; select 2", ["select $$a;b$$;", "select 2"]),
        ("select 1; -- done", ["select 1; -- done"]),
        ("-- only a comment", []),
    ],
)
def test_split_sql_statements_respects_strings_and_comments(snowflake_setup_mock_ns, sql, expected):
    assert snowflake_setup_mock_ns["split_sql_statements"](sql) == expected


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("create schema if not exists ANALYTICS.COSMOS", True),
        ("/* dbt */ create schema if not exists ANALYTICS.COSMOS;", True),
        ("create schema if not exists x; insert into x.log values (1)", False),
        ("create schema x", False),
        ("CREATE DATABASE FOO", False),
        ("create database if not exists FOO", False),
        ("create table x as select 1", False),
        ("create or replace temporary view x as select 1", False),
    ],
)
def test_setup_mock_detects_schema_ddl(snowflake_setup_mock_ns, sql, expected):
    assert snowflake_setup_mock_ns["is_schema_ddl"](sql) is expected


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("delete from t", "delete from t;"),
        ("delete from t;", "delete from t;"),
        ("delete from t where d < current_date -- cleanup", "delete from t where d < current_date -- cleanup\n;"),
        ("delete from t -- cleanup;", "delete from t -- cleanup;\n;"),
        ("delete from t; -- cleanup", "delete from t;"),
        ("delete from t // cleanup", "delete from t // cleanup\n;"),
        ("select '-- not a comment'", "select '-- not a comment';"),
        ("-- only a comment", ""),
    ],
)
def test_ensure_semicolon_ignores_trailing_comments(snowflake_setup_mock_ns, sql, expected):
    assert snowflake_setup_mock_ns["_ensure_semicolon"](sql) == expected


def test_reject_persist_docs_columns(snowflake_setup_mock_ns):
    model = _model("model.proj.docs", "table", {"persist_docs": {"relation": True, "columns": True}})
    with pytest.raises(RuntimeError, match="persist_docs with columns"):
        snowflake_setup_mock_ns["reject_unsupported_model"](model)


def test_accept_persist_docs_relation_only(snowflake_setup_mock_ns):
    model = _model("model.proj.docs", "table", {"persist_docs": {"relation": True, "columns": False}})
    snowflake_setup_mock_ns["reject_unsupported_model"](model)


@pytest.mark.parametrize(
    "dist, ver",
    [
        ("dbt-oss", "2.0.0"),
        ("dbt-core", "2.0.0"),
        ("dbt", "2.1.0"),
    ],
)
def test_require_dbt_core_1x_rejects_dbt_2(snowflake_setup_mock_ns, dist, ver, monkeypatch):
    class _NotFound(Exception):
        pass

    def version_for(name: str) -> str:
        if name == dist:
            return ver
        raise _NotFound(name)

    import importlib.metadata as metadata

    monkeypatch.setattr(metadata, "PackageNotFoundError", _NotFound)
    monkeypatch.setattr(metadata, "version", version_for)
    with pytest.raises(RuntimeError, match="requires dbt-core 1.x"):
        snowflake_setup_mock_ns["require_dbt_core_1x"]()


def test_require_dbt_core_1x_accepts_1x(snowflake_setup_mock_ns, monkeypatch):
    class _NotFound(Exception):
        pass

    def version_for(name: str) -> str:
        if name == "dbt-core":
            return "1.10.8"
        raise _NotFound(name)

    import importlib.metadata as metadata

    monkeypatch.setattr(metadata, "PackageNotFoundError", _NotFound)
    monkeypatch.setattr(metadata, "version", version_for)
    snowflake_setup_mock_ns["require_dbt_core_1x"]()


def _model(unique_id: str, materialization: str, config: dict[str, Any] | None = None) -> MagicMock:
    model = MagicMock()
    model.unique_id = unique_id
    model.get_materialization.return_value = materialization
    model.config = config or {}
    return model


def test_reject_unsupported_materialization(snowflake_setup_mock_ns):
    model = _model("model.proj.mv", "dynamic_table")
    with pytest.raises(RuntimeError, match="does not support materialization 'dynamic_table'"):
        snowflake_setup_mock_ns["reject_unsupported_model"](model)


def test_reject_microbatch_incremental_strategy(snowflake_setup_mock_ns):
    model = _model(
        "model.proj.mb",
        "incremental",
        {"incremental_strategy": "microbatch", "on_schema_change": "ignore"},
    )
    with pytest.raises(RuntimeError, match="incremental_strategy 'microbatch'"):
        snowflake_setup_mock_ns["reject_unsupported_model"](model)


@pytest.mark.parametrize("on_schema_change", ["append_new_columns", "sync_all_columns", "fail"])
def test_reject_non_ignore_on_schema_change(snowflake_setup_mock_ns, on_schema_change):
    model = _model(
        "model.proj.osc",
        "incremental",
        {"incremental_strategy": "merge", "on_schema_change": on_schema_change},
    )
    with pytest.raises(RuntimeError, match="only supports on_schema_change='ignore'"):
        snowflake_setup_mock_ns["reject_unsupported_model"](model)


@pytest.mark.parametrize(
    "strategy",
    ["merge", "delete+insert", "append", "insert_overwrite", None, "default"],
)
def test_accept_supported_incremental_strategies(snowflake_setup_mock_ns, strategy):
    config: dict[str, Any] = {"on_schema_change": "ignore"}
    if strategy is not None:
        config["incremental_strategy"] = strategy
    model = _model("model.proj.ok", "incremental", config)
    snowflake_setup_mock_ns["reject_unsupported_model"](model)


def test_accept_table_and_view_materializations(snowflake_setup_mock_ns):
    for materialization in ("table", "view"):
        model = _model(f"model.proj.{materialization}", materialization)
        snowflake_setup_mock_ns["reject_unsupported_model"](model)


def _install_snowflake_mock_and_record():
    """Install the setup-async mock over a recording fake execute; return the recorded SQL list."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.task.run import RunTask

    recorded: list[str] = []

    def fake_execute(self, sql, auto_begin=False, fetch=None, limit=None):
        recorded.append(str(sql))
        return ("real_response", "real_table")

    original = SnowflakeConnectionManager.execute
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_execute
    try:
        _mock_snowflake_adapter()
        patched = SnowflakeConnectionManager.execute
    finally:
        SnowflakeConnectionManager.execute = original
        RunTask.run = original_run_task
    return patched, recorded


@pytest.mark.parametrize("sql", READ_ONLY_STATEMENTS)
def test_setup_mock_passes_metadata_reads_through(sql):
    patched, recorded = _install_snowflake_mock_and_record()
    result = patched(object(), sql, fetch=True)
    assert recorded == [sql]
    assert result == ("real_response", "real_table")


@pytest.mark.parametrize("sql", WRITE_STATEMENTS)
def test_setup_mock_does_not_execute_writes(sql):
    """Model writes under ModelRunner are mocked; they must not hit Snowflake."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.task.run import ModelRunner, RunTask

    recorded: list[str] = []
    result_holder: dict[str, Any] = {}

    def fake_connection_execute(self, sql_arg, auto_begin=False, fetch=None, limit=None):
        recorded.append(str(sql_arg))
        return ("real_response", "real_table")

    def fake_model_runner_execute(self, model, adapter):
        # Attribution comes from the install() wrapper around ModelRunner.execute.
        result_holder["result"] = SnowflakeConnectionManager.execute(self, sql)

    namespace = _load_snowflake_setup_async_mock_namespace()
    original_execute = SnowflakeConnectionManager.execute
    original_model_runner = ModelRunner.execute
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_connection_execute
    ModelRunner.execute = fake_model_runner_execute
    try:
        namespace["install"]()
        ModelRunner.execute(MagicMock(), _model("model.test.events", "table"), MagicMock())
    finally:
        SnowflakeConnectionManager.execute = original_execute
        ModelRunner.execute = original_model_runner
        RunTask.run = original_run_task

    response, table = result_holder["result"]
    assert recorded == []
    assert response._message == "mock_snowflake_adapter_response" or "mock" in str(response)
    assert len(table) == 0


def test_setup_mock_prepends_schema_ddl_to_run_sql(tmp_path):
    """CREATE SCHEMA mocked during setup is prepended to each model run file on flush."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.contracts.graph.nodes import ParsedNode
    from dbt.task.run import ModelRunner, RunTask

    run_sql = tmp_path / "run" / "events.sql"
    run_sql.parent.mkdir(parents=True)
    run_sql.write_text("create or replace table events as select 1 as id;\n", encoding="utf-8")

    namespace = _load_snowflake_setup_async_mock_namespace()

    def fake_connection_execute(self, sql, auto_begin=False, fetch=None, limit=None):
        return ("real_response", "real_table")

    def fake_model_runner_execute(self, model, adapter):
        # Runs under the install() wrapper, so model unique_id is on the thread-local.
        SnowflakeConnectionManager.execute(self, "create or replace table events as select 1 as id")

    def fake_write_node(self, project_root, compiled_path, compiled_code):
        return None

    original_execute = SnowflakeConnectionManager.execute
    original_model_runner = ModelRunner.execute
    original_write_node = ParsedNode.write_node
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_connection_execute
    ModelRunner.execute = fake_model_runner_execute
    ParsedNode.write_node = fake_write_node
    try:
        namespace["install"]()

        # Outside ModelRunner: still capture schema DDL for later prepend.
        SnowflakeConnectionManager.execute(object(), "create schema if not exists ANALYTICS.COSMOS")

        model = MagicMock()
        model.unique_id = "model.snowflake_async.events"
        model.get_materialization.return_value = "table"
        model.config = {}
        ModelRunner.execute(MagicMock(), model, MagicMock())

        node = MagicMock()
        node.unique_id = "model.snowflake_async.events"
        ParsedNode.write_node(node, str(tmp_path), "run/events.sql", "unused")

        namespace["_flush_run_sql"]()
    finally:
        SnowflakeConnectionManager.execute = original_execute
        ModelRunner.execute = original_model_runner
        ParsedNode.write_node = original_write_node
        RunTask.run = original_run_task

    rewritten = run_sql.read_text(encoding="utf-8").lower()
    assert "create schema if not exists analytics.cosmos" in rewritten
    assert "create or replace table events" in rewritten
    assert rewritten.index("create schema") < rewritten.index("create or replace table")


def test_setup_mock_rejects_unattributed_writes(tmp_path):
    """Project hooks (on-run-start/end) that write outside ModelRunner must fail clearly."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.contracts.graph.nodes import ParsedNode
    from dbt.task.run import ModelRunner, RunTask

    namespace = _load_snowflake_setup_async_mock_namespace()

    def fake_connection_execute(self, sql, auto_begin=False, fetch=None, limit=None):
        return ("real_response", "real_table")

    original_execute = SnowflakeConnectionManager.execute
    original_model_runner = ModelRunner.execute
    original_write_node = ParsedNode.write_node
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_connection_execute
    try:
        namespace["install"]()
        with pytest.raises(RuntimeError, match="on-run-start / on-run-end"):
            SnowflakeConnectionManager.execute(object(), "grant select on table events to role analyst")
    finally:
        SnowflakeConnectionManager.execute = original_execute
        ModelRunner.execute = original_model_runner
        ParsedNode.write_node = original_write_node
        RunTask.run = original_run_task


def test_setup_mock_flush_skips_missing_parent(tmp_path):
    """flush() must not raise FileNotFoundError when the temp project is already gone."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.contracts.graph.nodes import ParsedNode
    from dbt.task.run import ModelRunner, RunTask

    run_dir = tmp_path / "run"
    run_dir.mkdir()
    run_sql = run_dir / "events.sql"
    run_sql.write_text("select 1;\n", encoding="utf-8")

    namespace = _load_snowflake_setup_async_mock_namespace()

    def fake_connection_execute(self, sql, auto_begin=False, fetch=None, limit=None):
        return ("real_response", "real_table")

    def fake_model_runner_execute(self, model, adapter):
        SnowflakeConnectionManager.execute(self, "create or replace table events as select 1 as id")
        SnowflakeConnectionManager.execute(self, "grant select on table events to role analyst")

    original_execute = SnowflakeConnectionManager.execute
    original_model_runner = ModelRunner.execute
    original_write_node = ParsedNode.write_node
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_connection_execute
    ModelRunner.execute = fake_model_runner_execute
    ParsedNode.write_node = lambda *args, **kwargs: None
    try:
        namespace["install"]()
        model = MagicMock()
        model.unique_id = "model.snowflake_async.events"
        model.get_materialization.return_value = "table"
        model.config = {}
        ModelRunner.execute(MagicMock(), model, MagicMock())

        node = MagicMock()
        node.unique_id = "model.snowflake_async.events"
        ParsedNode.write_node(node, str(tmp_path), "run/events.sql", "unused")

        # Simulate TemporaryDirectory cleanup before atexit flush.
        import shutil

        shutil.rmtree(tmp_path)
        namespace["_flush_run_sql"]()  # must not raise
    finally:
        SnowflakeConnectionManager.execute = original_execute
        ModelRunner.execute = original_model_runner
        ParsedNode.write_node = original_write_node
        RunTask.run = original_run_task


def test_setup_mock_captures_session_directives_under_model(tmp_path):
    """USE WAREHOUSE / ALTER SESSION under ModelRunner are mocked and recorded for SQL API."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.contracts.graph.nodes import ParsedNode
    from dbt.task.run import ModelRunner, RunTask

    run_sql = tmp_path / "run" / "events.sql"
    run_sql.parent.mkdir(parents=True)
    run_sql.write_text("create or replace table events as select 1 as id;\n", encoding="utf-8")

    namespace = _load_snowflake_setup_async_mock_namespace()
    recorded: list[str] = []

    def fake_connection_execute(self, sql, auto_begin=False, fetch=None, limit=None):
        recorded.append(str(sql))
        return ("real_response", "real_table")

    def fake_model_runner_execute(self, model, adapter):
        SnowflakeConnectionManager.execute(self, "use warehouse SNOWFLAKE_LEARNING_WH")
        SnowflakeConnectionManager.execute(self, "alter session set query_tag = 'model_tag'")
        SnowflakeConnectionManager.execute(self, "create or replace table events as select 1 as id")
        SnowflakeConnectionManager.execute(self, "use warehouse COMPUTE_WH")

    original_execute = SnowflakeConnectionManager.execute
    original_model_runner = ModelRunner.execute
    original_write_node = ParsedNode.write_node
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_connection_execute
    ModelRunner.execute = fake_model_runner_execute
    ParsedNode.write_node = lambda *args, **kwargs: None
    try:
        namespace["install"]()
        model = _model("model.snowflake_async.events", "table")
        model.database = "COSMOS_ASYNC_TEST"
        model.schema = "analytics_custom_sub"
        model.alias = "m_custom"
        ModelRunner.execute(MagicMock(), model, MagicMock())
        node = MagicMock()
        node.unique_id = "model.snowflake_async.events"
        ParsedNode.write_node(node, str(tmp_path), "run/events.sql", "unused")
        namespace["_flush_run_sql"]()
    finally:
        SnowflakeConnectionManager.execute = original_execute
        ModelRunner.execute = original_model_runner
        ParsedNode.write_node = original_write_node
        RunTask.run = original_run_task

    assert recorded == []  # session + writes mocked under ModelRunner
    rewritten = run_sql.read_text(encoding="utf-8")
    rewritten_lower = rewritten.lower()
    assert "-- cosmos_async_relation:" in rewritten
    assert '"database": "COSMOS_ASYNC_TEST"' in rewritten
    assert '"schema": "analytics_custom_sub"' in rewritten
    assert '"alias": "m_custom"' in rewritten
    assert "use warehouse snowflake_learning_wh" in rewritten_lower
    assert "alter session set query_tag = 'model_tag'" in rewritten_lower
    assert "create or replace table events" in rewritten_lower
    assert rewritten_lower.index("use warehouse snowflake_learning_wh") < rewritten_lower.index(
        "create or replace table"
    )


def test_extract_query_tag_from_sql():
    from cosmos.operators._asynchronous.snowflake import _extract_query_tag_from_sql

    sql = "alter session set query_tag = 'first';\nalter session set query_tag = 'second';\nselect 1;"
    assert _extract_query_tag_from_sql(sql) == "second"
    assert _extract_query_tag_from_sql("select 1") is None


def test_extract_query_tag_prefers_tag_in_effect_during_model_work():
    """dbt sets the model tag, runs work, then restores the profile tag via unset_query_tag."""
    from cosmos.operators._asynchronous.snowflake import _extract_query_tag_from_sql

    # Statement order captured from dbt-snowflake when both profile and model query_tag are set.
    sql = """
alter session set query_tag = 'model_tag';
use warehouse COMPUTE_WH;
create or replace table analytics.cosmos.m_tag as (
    select 1 as id
);
alter session set query_tag = 'profile_tag';
"""
    assert _extract_query_tag_from_sql(sql) == "model_tag"


def test_extract_query_tag_custom_macro_retag_before_more_work():
    """A custom set_query_tag that retags before more work should use the later work tag."""
    from cosmos.operators._asynchronous.snowflake import _extract_query_tag_from_sql

    sql = """
alter session set query_tag = 'phase_a';
insert into audit values ('a');
alter session set query_tag = 'phase_b';
create or replace table m as select 1 as id;
alter session set query_tag = 'profile_tag';
"""
    assert _extract_query_tag_from_sql(sql) == "phase_b"


def test_setup_mock_flush_rewrites_single_captured_statement(tmp_path):
    """A single captured write that differs from dbt's stored run SQL must be kept."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.contracts.graph.nodes import ParsedNode
    from dbt.task.run import ModelRunner, RunTask

    run_sql = tmp_path / "run" / "events.sql"
    run_sql.parent.mkdir(parents=True)
    run_sql.write_text("select 1 as id;\n", encoding="utf-8")  # what dbt stored

    namespace = _load_snowflake_setup_async_mock_namespace()

    def fake_connection_execute(self, sql, auto_begin=False, fetch=None, limit=None):
        return ("real_response", "real_table")

    def fake_model_runner_execute(self, model, adapter):
        SnowflakeConnectionManager.execute(self, "insert into side_audit values (99)")

    original_execute = SnowflakeConnectionManager.execute
    original_model_runner = ModelRunner.execute
    original_write_node = ParsedNode.write_node
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_connection_execute
    ModelRunner.execute = fake_model_runner_execute
    ParsedNode.write_node = lambda *args, **kwargs: None
    try:
        namespace["install"]()
        ModelRunner.execute(MagicMock(), _model("model.snowflake_async.events", "table"), MagicMock())
        node = MagicMock()
        node.unique_id = "model.snowflake_async.events"
        ParsedNode.write_node(node, str(tmp_path), "run/events.sql", "unused")
        namespace["_flush_run_sql"]()
    finally:
        SnowflakeConnectionManager.execute = original_execute
        ModelRunner.execute = original_model_runner
        ParsedNode.write_node = original_write_node
        RunTask.run = original_run_task

    assert "insert into side_audit values (99)" in run_sql.read_text(encoding="utf-8").lower()


def test_setup_mock_does_not_execute_multi_statement_hook_writes():
    """Leading session/metadata statements must not make later writes hit Snowflake during setup."""
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.task.run import ModelRunner, RunTask

    recorded: list[str] = []
    result_holder: dict[str, Any] = {}
    hook_sql = "USE WAREHOUSE COMPUTE_WH; DELETE FROM side_audit"

    def fake_connection_execute(self, sql_arg, auto_begin=False, fetch=None, limit=None):
        recorded.append(str(sql_arg))
        return ("real_response", "real_table")

    def fake_model_runner_execute(self, model, adapter):
        result_holder["result"] = SnowflakeConnectionManager.execute(self, hook_sql)

    namespace = _load_snowflake_setup_async_mock_namespace()
    original_execute = SnowflakeConnectionManager.execute
    original_model_runner = ModelRunner.execute
    original_run_task = RunTask.run
    SnowflakeConnectionManager.execute = fake_connection_execute
    ModelRunner.execute = fake_model_runner_execute
    try:
        namespace["install"]()
        ModelRunner.execute(MagicMock(), _model("model.test.events", "table"), MagicMock())
    finally:
        SnowflakeConnectionManager.execute = original_execute
        ModelRunner.execute = original_model_runner
        RunTask.run = original_run_task

    assert recorded == []
    response, table = result_holder["result"]
    assert response._message == "mock_snowflake_adapter_response" or "mock" in str(response)
    assert len(table) == 0


def _run_setup_mock(tmp_path, models, before_models=()):
    """Run SQL through the installed setup mock.

    ``models`` maps a model name to its ``(sql, fetch)`` calls. Returns the SQL that reached
    Snowflake during setup and the flushed run SQL of each model.
    """
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
    from dbt.contracts.graph.nodes import ParsedNode
    from dbt.task.run import ModelRunner, RunTask

    sent: list[str] = []

    def fake_connection_execute(self, sql, auto_begin=False, fetch=None, limit=None):
        sent.append(str(sql))
        return ("real_response", "real_table")

    def fake_model_runner_execute(self, model, adapter):
        for sql, fetch in models[model.unique_id.split(".")[-1]]:
            SnowflakeConnectionManager.execute(self, sql, fetch=fetch)

    (tmp_path / "run").mkdir()
    namespace = _load_snowflake_setup_async_mock_namespace()
    with (
        patch.object(SnowflakeConnectionManager, "execute", fake_connection_execute),
        patch.object(ModelRunner, "execute", fake_model_runner_execute),
        patch.object(ParsedNode, "write_node", lambda *args, **kwargs: None),
        patch.object(RunTask, "run", RunTask.run),
        patch("atexit.register"),
    ):
        namespace["install"]()
        for sql in before_models:
            SnowflakeConnectionManager.execute(object(), sql)
        for name in models:
            model = _model(f"model.proj.{name}", "table")
            ModelRunner.execute(MagicMock(), model, MagicMock())
            ParsedNode.write_node(model, str(tmp_path), f"run/{name}.sql", "unused")
        namespace["_flush_run_sql"]()
    return sent, {name: (tmp_path / "run" / f"{name}.sql").read_text(encoding="utf-8") for name in models}


def test_setup_mock_records_hook_selects_and_runs_dbt_introspection(tmp_path):
    """dbt fetches its own introspection queries; hooks are not fetched and must run with the model."""
    sent, run_sql = _run_setup_mock(
        tmp_path,
        {
            "events": [
                ("show objects in schema x", True),
                ("create table events as select 1 as id", False),
                ("select my_fn_with_side_effects()", False),
            ]
        },
    )
    assert sent == ["show objects in schema x"]
    assert run_sql["events"].index("create table events") < run_sql["events"].index("my_fn_with_side_effects")


def test_setup_mock_does_not_run_write_after_backslash_escape(tmp_path):
    hook = r"select 'it\'s'; delete from audit"
    sent, run_sql = _run_setup_mock(tmp_path, {"events": [(hook, True)]})
    assert sent == []
    assert hook in run_sql["events"]


def test_setup_mock_keeps_statement_after_trailing_comment(tmp_path):
    split_statements = pytest.importorskip("snowflake.connector.util_text").split_statements

    _, run_sql = _run_setup_mock(
        tmp_path,
        {"events": [("delete from t where d < current_date -- cleanup", False), ("insert into t select 1", False)]},
    )
    assert len(list(split_statements(StringIO(run_sql["events"])))) == 2


def test_setup_mock_keeps_hook_schema_ddl_with_its_model(tmp_path):
    hook = "create schema if not exists x; insert into x.log values (1)"
    _, run_sql = _run_setup_mock(
        tmp_path,
        {
            "first": [(hook, False), ("create table first as select 1 as id", False)],
            "second": [("create table second as select 1 as id", False)],
        },
        before_models=["create schema if not exists ANALYTICS.COSMOS"],
    )
    assert hook in run_sql["first"]
    assert "x.log" not in run_sql["second"]
    assert all("ANALYTICS.COSMOS" in sql for sql in run_sql.values())


def test_setup_mock_rejects_project_hook_that_creates_schema_and_writes(tmp_path):
    with pytest.raises(RuntimeError, match="cannot attribute mocked SQL"):
        _run_setup_mock(tmp_path, {}, before_models=["create schema if not exists x; insert into x.log values (1)"])


def test_setup_mock_does_not_widen_columns():
    """Setup does not create the temporary relation, so dbt sees no columns to widen the target to.

    Documented as a limitation: ExecutionMode.LOCAL alters the target column before the MERGE.
    """
    pytest.importorskip("dbt.adapters.snowflake")
    from dbt.adapters.snowflake import SnowflakeAdapter
    from dbt.adapters.snowflake.column import SnowflakeColumn

    target = [SnowflakeColumn("NAME", "VARCHAR", 10)]
    wider = [SnowflakeColumn("NAME", "VARCHAR", 50)]

    def widen(temporary_relation_columns):
        adapter = MagicMock()
        adapter.Column = SnowflakeColumn
        columns = {"tmp": temporary_relation_columns, "target": target}
        adapter.get_columns_in_relation.side_effect = lambda relation: columns[relation]
        with (
            patch("dbt.adapters.snowflake.impl.fire_event"),
            patch("dbt.adapters.snowflake.impl.ColTypeChange"),
            patch("dbt.adapters.snowflake.impl._make_ref_key_dict"),
        ):
            SnowflakeAdapter.expand_column_types(adapter, "tmp", "target")
        return adapter.alter_column_type.called

    assert widen(wider) is True  # ExecutionMode.LOCAL
    assert widen([]) is False  # setup async: DESCRIBE finds no temporary relation
