from __future__ import annotations

import io
import json
import logging
import re
import shutil
import subprocess
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import ANY, MagicMock, Mock, patch

import pytest
from airflow.exceptions import AirflowException, AirflowSkipException, TaskDeferred
from airflow.utils.state import DagRunState

try:
    from airflow.sdk.definitions._internal.abstractoperator import DEFAULT_QUEUE
except ImportError:  # pragma: no cover
    from airflow.models.abstractoperator import DEFAULT_QUEUE  # type: ignore[no-redef]

from packaging.version import Version

from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig, TestBehavior
from cosmos.config import InvocationMode
from cosmos.constants import (
    _DBT_STARTUP_EVENTS_XCOM_KEY,
    _PRODUCER_CMD_FLAGS_XCOM_KEY,
    PRODUCER_WATCHER_DEFAULT_PRIORITY_WEIGHT,
    ExecutionMode,
    SourceRenderingBehavior,
)
from cosmos.dbt.graph import DbtNode
from cosmos.dbt.runner import is_dbt_v2
from cosmos.exceptions import CosmosValueError
from cosmos.operators._watcher.aggregation import TestResultSummary
from cosmos.operators._watcher.base import store_compiled_sql_for_model
from cosmos.operators._watcher.state import (
    DbtTestStatus,
    ProducerTaskState,
    build_producer_state_fetcher,
    get_unfinished_dbt_events,
    safe_xcom_push,
)
from cosmos.operators._watcher.triggerer import WatcherEventReason, WatcherTrigger
from cosmos.operators.watcher import (
    DbtBuildWatcherOperator,
    DbtConsumerWatcherSensor,
    DbtProducerWatcherOperator,
    DbtRunWatcherOperator,
    DbtSeedWatcherOperator,
    DbtSourceWatcherOperator,
    DbtTestWatcherOperator,
    _default_freshness_callback,
    _StdoutFilter,
    store_dbt_resource_status_from_log,
)
from cosmos.profiles import PostgresUserPasswordProfileMapping, get_automatic_profile_mapping
from tests.utils import AIRFLOW_VERSION, clear_tasks_and_resume_dag_run, new_test_dag

DBT_PROJECT_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt/jaffle_shop"
DBT_PROFILES_YAML_FILEPATH = DBT_PROJECT_PATH / "profiles.yml"
MULTI_FOLDER_DBT_PROJ_DIR = Path(__file__).parent.parent.parent / "dev/dags/dbt/multi_folder"
DBT_WATCHER_FAILING_TESTS_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt/watcher_failing_tests"
ALTERED_JAFFLE_SHOP_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt/altered_jaffle_shop"
DBT_WATCHER_DOWNSTREAM_NOT_SKIPPED_PATH = (
    Path(__file__).parent.parent.parent / "dev/dags/dbt/watcher_downstream_not_skipped"
)
DBT_WATCHER_UPSTREAM_FAILURE_RECOVERY_PATH = (
    Path(__file__).parent.parent.parent / "dev/dags/dbt/watcher_upstream_failure_recovery"
)

DBT_EXECUTABLE_PATH = Path(__file__).parent.parent.parent / "venv-subprocess/bin/dbt"
DBT_PROJECT_WITH_EMPTY_MODEL_PATH = Path(__file__).parent.parent / "sample/dbt_project_with_empty_model"


project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
)

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="example_conn",
        profile_args={"schema": "public"},
        disable_event_tracking=True,
    ),
)


class _MockTI:
    def __init__(self) -> None:
        self.store: dict[str, Any] = {}
        self.try_number = 1
        self.dag_id = "test_dag"
        self.task_id = "test_task"

    def xcom_push(self, key: str, value: Any, **_):
        self.store[key] = value


class _MockContext(dict):
    pass


@pytest.fixture
def fresh_fail_once_state(monkeypatch):
    """Give a watcher retry-recovery integration test its own fail-once state.

    The watcher integration projects use the ``fail_once`` macro (in each project's ``macros`` folder) in a model
    ``pre_hook``. It counts its runs in a table of the target schema, named after ``COSMOS_FAIL_ONCE_TOKEN``, and
    fails the first run of the flaky model, so any subsequent run succeeds -- the minimal recipe for exercising the
    consumer-fallback retry path. A token that is new for each test starts it from a clean state, so re-runs and CI
    parallelism don't leak state, on any warehouse.
    """
    monkeypatch.setenv("COSMOS_FAIL_ONCE_TOKEN", uuid.uuid4().hex[:10])


def test_dbt_producer_watcher_operator_priority_weight_default():
    """Test that DbtProducerWatcherOperator uses default priority_weight of 9999."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    assert op.priority_weight == PRODUCER_WATCHER_DEFAULT_PRIORITY_WEIGHT


@pytest.mark.parametrize(
    "queue_override, kwarg_queue, expected_queue",
    [
        ("custom_watcher_queue", None, "custom_watcher_queue"),
        (None, None, DEFAULT_QUEUE),
        ("custom_watcher_queue", "explicit_kwarg_queue", "custom_watcher_queue"),
        (None, "explicit_kwarg_queue", "explicit_kwarg_queue"),
    ],
)
def test_dbt_producer_watcher_operator_queue(queue_override, kwarg_queue, expected_queue):
    with patch("cosmos.operators.watcher.watcher_dbt_producer_queue", queue_override):
        op = DbtProducerWatcherOperator(project_dir=".", profile_config=None, queue=kwarg_queue)

        assert op.queue == expected_queue


@pytest.mark.parametrize(
    "queue_override, kwarg_queue, expected_queue",
    [
        ("custom_watcher_queue", None, "custom_watcher_queue"),
        (None, None, DEFAULT_QUEUE),
        ("custom_watcher_queue", "explicit_kwarg_queue", "custom_watcher_queue"),
        (None, "explicit_kwarg_queue", "explicit_kwarg_queue"),
    ],
)
def test_dbt_consumer_watcher_sensor_queue(queue_override, kwarg_queue, expected_queue):
    with patch("cosmos.operators.watcher.watcher_dbt_consumer_queue", queue_override):
        sensor = DbtConsumerWatcherSensor(
            project_dir=".",
            profiles_dir=".",
            profile_config=profile_config,
            model_unique_id="model.pkg.my_model",
            poke_interval=1,
            producer_task_id="dbt_producer_watcher_operator",
            task_id="consumer_sensor",
            queue=kwarg_queue,
        )

        assert sensor.queue == expected_queue


@pytest.mark.integration
def test_producer_queue_from_setup_operator_args_when_both_set():
    """
    When both setup_operator_args queue and watcher_dbt_producer_queue are set,
    producer should use queue from watcher_dbt_producer_queue.
    """
    with patch("cosmos.operators.watcher.watcher_dbt_producer_queue", "watcher_queue"):
        watcher_dag = DbtDag(
            project_config=project_config,
            profile_config=profile_config,
            start_date=datetime(2023, 1, 1),
            dag_id="watcher_dag_setup_queue",
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.WATCHER,
                setup_operator_args={"queue": "dbt_producer_task_queue"},
            ),
            render_config=RenderConfig(emit_datasets=False),
        )
    producer = watcher_dag.task_dict["dbt_producer_watcher"]
    assert producer.queue == "watcher_queue"


@pytest.mark.integration
def test_producer_queue_from_setup_operator_args():
    """
    When only setup_operator_args is set (no queue in watcher_dbt_producer_queue),
    producer should use queue from setup_operator_args.
    """
    with patch("cosmos.operators.watcher.watcher_dbt_producer_queue", None):
        watcher_dag = DbtDag(
            project_config=project_config,
            profile_config=profile_config,
            start_date=datetime(2023, 1, 1),
            dag_id="watcher_dag_watcher_queue_only",
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.WATCHER,
                setup_operator_args={"queue": "dbt_producer_task_queue"},
            ),
            render_config=RenderConfig(emit_datasets=False),
        )
    producer = watcher_dag.task_dict["dbt_producer_watcher"]
    assert producer.queue == "dbt_producer_task_queue"


def test_dbt_producer_watcher_operator_priority_weight_override():
    """Test that DbtProducerWatcherOperator allows overriding priority_weight."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None, priority_weight=100)
    assert op.priority_weight == 100


def test_dbt_producer_log_format_always_json():
    """WATCHER always uses --log-format json regardless of any invocation_mode hint passed."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    assert op.log_format == "json"


@patch("cosmos.operators._watcher.xcom.delete_variable")
@patch("cosmos.operators._watcher.xcom._persist_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_pushes_completion_status_on_success(
    mock_execute, mock_persist, mock_delete_variable
):
    """Test that operator pushes 'completed' status to XCom on success."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "test_run"}

    op.execute(context=context)

    assert mock_ti.store.get("task_status") == "completed"
    mock_execute.assert_called_once()


@patch("cosmos.operators._watcher.xcom.delete_variable")
@patch("cosmos.operators._watcher.xcom._persist_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_pushes_completion_status_on_failure(
    mock_execute, mock_persist, mock_delete_variable
):
    """Test that operator pushes 'completed' status to XCom even when execution fails."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "test_run"}

    mock_execute.side_effect = RuntimeError("dbt build failed")

    with pytest.raises(RuntimeError):
        op.execute(context=context)

    assert mock_ti.store.get("task_status") == "completed"
    mock_execute.assert_called_once()


@patch("cosmos.operators._watcher.xcom.delete_variable")
@patch("cosmos.operators._watcher.xcom._persist_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_publishes_own_cmd_flags_to_xcom(
    mock_execute, mock_persist, mock_delete_variable
):
    """The producer must publish its own rendered ``add_cmd_flags()`` so consumer fallback runs can
    reuse it (see BaseConsumerSensor._fallback_to_non_watcher_run) instead of re-deriving flags from
    a possibly different consumer operator_args -- e.g. a full_refresh set only via setup_operator_args.
    """
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None, full_refresh=True)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "test_run"}

    op.execute(context=context)

    assert mock_ti.store.get(_PRODUCER_CMD_FLAGS_XCOM_KEY) == ["--full-refresh", "--log-format", "json"]


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._watcher.xcom._persist_backup")
@patch("cosmos.operators.watcher._delete_xcom_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_deletes_backup_on_success(mock_execute, mock_delete, mock_persist):
    """Test that the XCom backup Variable is deleted after a successful execution."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "test_run"}

    op.execute(context=context)

    mock_delete.assert_called_once_with(context)


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._watcher.xcom._persist_backup")
@patch("cosmos.operators.watcher._delete_xcom_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_keeps_backup_on_failure(mock_execute, mock_delete, mock_persist):
    """On failure the backup Variable is kept (not deleted) for the retry; the on-failure callback does the flush."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "test_run"}

    mock_execute.side_effect = RuntimeError("dbt build failed")

    with pytest.raises(RuntimeError):
        op.execute(context=context)

    mock_delete.assert_not_called()


@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_requires_task_instance(mock_execute):
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    context: dict[str, object] = {}

    with pytest.raises(AirflowException, match="expects a task instance"):
        op.execute(context=context)

    mock_execute.assert_not_called()


def test_dbt_consumer_watcher_sensor_execute_complete_model_not_run_logs_message(caplog):
    """Test that execute_complete logs an info message when model was skipped (node_not_run)."""
    sensor = DbtConsumerWatcherSensor(
        project_dir=".",
        profiles_dir=".",
        profile_config=profile_config,
        model_unique_id="model.pkg.skipped_model",
        poke_interval=1,
        producer_task_id="dbt_producer_watcher_operator",
        task_id="consumer_sensor",
    )
    sensor.model_unique_id = "model.pkg.skipped_model"

    context = {"dag_run": MagicMock(), "ti": MagicMock()}
    event = {"status": "success", "reason": WatcherEventReason.NODE_NOT_RUN}

    with caplog.at_level(logging.INFO):
        sensor.execute_complete(context, event)

    assert any(
        "Model 'model.pkg.skipped_model' was skipped by the dbt command" in message for message in caplog.messages
    )
    assert any("ephemeral model or if the model sql file is empty" in message for message in caplog.messages)


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators.watcher._restore_xcom_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_skips_retry_attempt(mock_execute, mock_restore):
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    ti = _MockTI()
    ti.try_number = 2
    context = {"ti": ti, "run_id": "test_run"}

    with pytest.raises(AirflowSkipException, match="does not support Airflow retries"):
        op.execute(context=context)

    mock_restore.assert_called_once_with(context, read_task_state_store=True)
    mock_execute.assert_not_called()


@patch("cosmos.settings.enable_watcher_reliable_retry", False)
@patch("cosmos.operators._watcher.xcom._persist_backup")
@patch("cosmos.operators.watcher._delete_xcom_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_in_memory_skips_variable_backup_on_success(
    mock_execute, mock_delete, mock_persist
):
    """With enable_watcher_reliable_retry=False, statuses stay in memory: no Variable persist or delete (#2776)."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "test_run"}

    op.execute(context=context)

    assert mock_ti.store.get("task_status") == "completed"
    assert mock_ti._cosmos_xcom_persist_incrementally is False
    mock_persist.assert_not_called()
    mock_delete.assert_not_called()


class _FakeTaskStateStore:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def get(self, key, default=None):
        return self.values.get(key, default)

    def set(self, key, value):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_restores_from_the_task_state_store_on_retry(mock_execute):
    """A failed first attempt leaves its statuses in the task store; the retry restores them and skips (#2771)."""
    task_state_store = _FakeTaskStateStore()
    first_ti = _MockTI()
    first_context = {"ti": first_ti, "run_id": "test_run", "task_state_store": task_state_store}

    def push_then_fail(context, **_):
        safe_xcom_push(context["ti"], "model__a_status", "success")
        raise RuntimeError("dbt build failed")

    mock_execute.side_effect = push_then_fail
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    with pytest.raises(RuntimeError):
        op.execute(context=first_context)
    assert "cosmos_xcom_backup_0" in task_state_store.values

    retry_ti = _MockTI()
    retry_ti.try_number = 2
    retry_context = {"ti": retry_ti, "run_id": "test_run", "task_state_store": task_state_store}
    with pytest.raises(AirflowSkipException, match="does not support Airflow retries"):
        op.execute(context=retry_context)

    assert retry_ti.store["model__a_status"] == "success"
    assert task_state_store.values == {}


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_deletes_the_task_state_store_backup_on_success(mock_execute):
    task_state_store = _FakeTaskStateStore()
    context = {"ti": _MockTI(), "run_id": "test_run", "task_state_store": task_state_store}
    mock_execute.side_effect = lambda context, **_: safe_xcom_push(context["ti"], "model__a_status", "success")
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)

    op.execute(context=context)

    assert task_state_store.values == {}


@patch("cosmos.settings.enable_watcher_reliable_retry", False)
@patch("cosmos.operators._watcher.xcom.set_variable")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_not_reliable_leaves_the_task_state_store_alone(mock_execute, mock_set_variable):
    """With enable_watcher_reliable_retry=False the task store is not used; the retry callback flushes a Variable (#2771)."""
    task_state_store = _FakeTaskStateStore()
    ti = _MockTI()
    context = {"ti": ti, "run_id": "test_run", "task_state_store": task_state_store}
    mock_execute.side_effect = lambda context, **_: safe_xcom_push(context["ti"], "model__a_status", "success")
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)

    op.execute(context=context)

    assert task_state_store.values == {}
    assert ti._cosmos_xcom_persist_incrementally is False
    mock_set_variable.assert_not_called()


@pytest.mark.parametrize(
    "task_state_store,expected_level",
    [(MagicMock(), logging.WARNING), (None, logging.INFO)],
    ids=["task-store-in-use", "variable-only"],
)
@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators.watcher._restore_xcom_backup", return_value=False)
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_logs_when_no_backup_is_found_on_retry(
    mock_execute, mock_restore, caplog, task_state_store, expected_level
):
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    ti = _MockTI()
    ti.try_number = 2
    context = {"ti": ti, "run_id": "test_run"}
    if task_state_store is not None:
        context["task_state_store"] = task_state_store

    with caplog.at_level(logging.INFO), pytest.raises(AirflowSkipException):
        op.execute(context=context)

    record = next(r for r in caplog.records if "No XCom backup found for attempt #2" in r.getMessage())
    assert record.levelno == expected_level


@patch("cosmos.settings.enable_watcher_reliable_retry", False)
@patch("cosmos.operators._watcher.xcom._persist_backup")
@patch("cosmos.operators.watcher._delete_xcom_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_in_memory_skips_variable_backup_on_failure(
    mock_execute, mock_delete, mock_persist
):
    """In-memory mode: a producer failure persists nothing inline and deletes nothing; the on-failure callback flushes the backup (#2776)."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "test_run"}

    mock_execute.side_effect = RuntimeError("dbt build failed")

    with pytest.raises(RuntimeError):
        op.execute(context=context)

    assert mock_ti.store.get("task_status") == "completed"
    mock_delete.assert_not_called()
    mock_persist.assert_not_called()


@patch("cosmos.settings.enable_watcher_reliable_retry", False)
@patch("cosmos.operators.watcher._restore_xcom_backup")
@patch("cosmos.operators.local.DbtLocalBaseOperator.execute")
def test_dbt_producer_watcher_operator_in_memory_restores_on_retry(mock_execute, mock_restore):
    """In-memory mode still restores on retry: a graceful attempt-1 failure flushes via the on-failure callback (#2776)."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    ti = _MockTI()
    ti.try_number = 2
    context = {"ti": ti, "run_id": "test_run"}

    with pytest.raises(AirflowSkipException, match="does not support Airflow retries"):
        op.execute(context=context)

    mock_restore.assert_called_once_with(context, read_task_state_store=False)
    mock_execute.assert_not_called()


def test_dbt_producer_watcher_operator_registers_backup_callbacks():
    """The producer flushes its in-memory backup on both on_retry_callback (the retry path) and on_failure_callback, composed with any user callbacks (#2776)."""
    from cosmos.operators._watcher.xcom import _backup_xcom_to_variable

    def _norm(cb):
        return list(cb) if isinstance(cb, (list, tuple)) else [cb]

    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    assert _backup_xcom_to_variable in _norm(op.on_retry_callback)
    assert _backup_xcom_to_variable in _norm(op.on_failure_callback)

    def _user_cb(context):
        pass

    op2 = DbtProducerWatcherOperator(project_dir=".", profile_config=None, on_retry_callback=_user_cb)
    composed = _norm(op2.on_retry_callback)
    assert _user_cb in composed and _backup_xcom_to_variable in composed


def test_dbt_producer_watcher_operator_preserves_default_args_failure_callback():
    """A DAG-level default_args on_failure_callback is preserved (composed, not overridden) (#2776)."""
    from airflow import DAG

    from cosmos.operators._watcher.xcom import _backup_xcom_to_variable

    def _user_cb(context):
        pass

    with DAG(
        dag_id="watcher_default_args_cb",
        start_date=datetime(2023, 1, 1),
        default_args={"on_failure_callback": _user_cb},
    ):
        op = DbtProducerWatcherOperator(task_id="producer", project_dir=".", profile_config=None)

    composed = op.on_failure_callback
    composed = list(composed) if isinstance(composed, (list, tuple)) else [composed]
    assert _user_cb in composed and _backup_xcom_to_variable in composed


@pytest.mark.parametrize(
    "event, expected_message",
    [
        ({"status": "success"}, None),
        ({"status": "success", "reason": WatcherEventReason.NODE_NOT_RUN}, None),
        ({"status": "failed", "reason": WatcherEventReason.PRODUCER_SKIPPED}, None),
        (
            {"status": "failed", "reason": WatcherEventReason.NODE_FAILED},
            "dbt model 'model.pkg.m' failed. Review the producer task 'dbt_producer_watcher_operator' logs for details.",
        ),
        (
            {"status": "failed", "reason": WatcherEventReason.PRODUCER_FAILED},
            "Watcher producer task 'dbt_producer_watcher_operator' failed before reporting results for model 'model.pkg.m'. Check its logs for the underlying error.",
        ),
    ],
)
@patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
def test_dbt_consumer_watcher_sensor_execute_complete(mock_fallback, event, expected_message):
    sensor = DbtConsumerWatcherSensor(
        project_dir=".",
        profiles_dir=".",
        profile_config=profile_config,
        model_unique_id="model.pkg.m",
        poke_interval=1,
        producer_task_id="dbt_producer_watcher_operator",
        task_id="consumer_sensor",
    )
    sensor.model_unique_id = "model.pkg.m"

    ti = MagicMock()
    ti.try_number = 1
    ti.xcom_pull.return_value = None
    context = {"dag_run": MagicMock(), "ti": ti}

    if expected_message is None:
        sensor.execute_complete(context, event)
        return

    with pytest.raises(AirflowException) as excinfo:
        sensor.execute_complete(context, event)

    assert str(excinfo.value) == expected_message


class TestConsumerEmitDatasets:
    """Tests for DbtConsumerWatcherSensor._emit_datasets."""

    def _make_sensor(self, emit_datasets=True):
        sensor = DbtConsumerWatcherSensor(
            project_dir=".",
            profile_config=profile_config,
            task_id="test_sensor",
            extra_context={"dbt_node_config": {"unique_id": "model.pkg.my_model"}},
            deferrable=False,
        )
        sensor.emit_datasets = emit_datasets
        return sensor

    def test_emit_datasets_skipped_when_disabled(self):
        sensor = self._make_sensor(emit_datasets=False)
        ctx = {"ti": _MockTI()}
        # Should not raise
        sensor._emit_datasets(ctx)

    @pytest.mark.parametrize(
        "emit_datasets, expected_emission",
        [
            (True, True),
            ("True", True),
            (" true ", True),
            (False, False),
            ("False", False),
            ("false", False),
            ("0", False),
            (" false ", False),
        ],
    )
    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_resolves_rendered_template_value(self, mock_register, emit_datasets, expected_emission):
        sensor = self._make_sensor(emit_datasets=emit_datasets)
        sensor._outlet_uris = ["postgres://host:5432/db/schema/table"]
        sensor._emit_datasets({"ti": _MockTI()})
        assert mock_register.called is expected_emission

    @pytest.mark.parametrize("rendered_value, expected_emission", [("True", True), ("False", False)])
    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_honours_rendering_on_deferred_resume(
        self, mock_register, mock_fallback, rendered_value, expected_emission
    ):
        """Goes through execute_complete so the URIs come from the trigger event, as on a real resume."""
        from airflow import DAG

        sensor = self._make_sensor(emit_datasets="{{ params.emit }}")
        sensor.dag = DAG("test_emit_datasets_render", start_date=datetime(2024, 1, 1))
        sensor.render_template_fields({"params": {"emit": rendered_value}})
        assert sensor.emit_datasets == rendered_value

        ti = MagicMock()
        ti.xcom_pull.return_value = None
        event = {"status": "success", "outlet_uris": ["postgres://host:5432/db/schema/table"]}
        sensor.execute_complete({"dag_run": MagicMock(), "ti": ti}, event)

        assert mock_register.called is expected_emission

    def test_emit_datasets_is_a_template_field_on_consumer(self):
        assert "emit_datasets" in DbtConsumerWatcherSensor.template_fields

    def test_emit_datasets_skipped_when_no_uris(self):
        sensor = self._make_sensor()
        sensor._outlet_uris = []
        ctx = {"ti": _MockTI()}
        sensor._emit_datasets(ctx)

    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_calls_register(self, mock_register):
        sensor = self._make_sensor()
        sensor._outlet_uris = ["postgres://host:5432/db/schema/table"]
        ti = _MockTI()
        ctx = {"ti": ti}
        sensor._emit_datasets(ctx)
        mock_register.assert_called_once()
        # register_dataset_on_task(task, new_inlets, new_outlets, context): outlets is the 3rd arg.
        args = mock_register.call_args
        assert args[0][0] is sensor
        assert len(args[0][2]) == 1  # one outlet

    @patch("cosmos.settings.enable_uri_xcom", True)
    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_pushes_xcom_when_enabled(self, mock_register):
        sensor = self._make_sensor()
        sensor._outlet_uris = ["postgres://host:5432/db/schema/table"]
        ti = _MockTI()
        ctx = {"ti": ti}
        sensor._emit_datasets(ctx)
        assert ti.store.get("uri") == ["postgres://host:5432/db/schema/table"]


class TestStoreDbtStatusFromLog:
    """Tests for store_dbt_resource_status_from_log and _process_log_line_callable."""

    @staticmethod
    def _node_log_line(unique_id: str, node_status: str, event_name: str = "NodeFinished") -> str:
        return json.dumps(
            {
                "info": {"name": event_name},
                "data": {
                    "node_info": {
                        "node_status": node_status,
                        "unique_id": unique_id,
                    }
                },
            }
        )

    def test_store_dbt_resource_status_from_log_prefers_run_result_warning_message(self):
        """LogTestResult's progress line is replaced by NodeFinished.run_result.message."""
        ti = _MockTI()
        ctx = {"ti": ti}
        tests_per_model = {"model.pkg.orders": ["test.pkg.not_null_orders_id"]}
        test_results_per_model: dict[str, dict[str, str]] = {}
        test_warnings_per_model: dict[str, dict[str, tuple[str, str, bool]]] = {}
        progress = json.dumps(
            {
                "info": {"name": "LogTestResult", "msg": "1 of 1 WARN 1 not_null_orders_id [WARN in 0.05s]"},
                "data": {
                    "status": "warn",
                    "node_info": {
                        "node_status": "warn",
                        "node_name": "not_null_orders_id",
                        "unique_id": "test.pkg.not_null_orders_id",
                        "resource_type": "test",
                    },
                },
            }
        )
        finished = json.dumps(
            {
                "info": {"name": "NodeFinished", "msg": "Finished running node test.pkg.not_null_orders_id"},
                "data": {
                    "node_info": {
                        "node_status": "warn",
                        "node_name": "not_null_orders_id",
                        "unique_id": "test.pkg.not_null_orders_id",
                        "resource_type": "test",
                    },
                    "run_result": {"status": "warn", "message": "Got 1 result, configured to warn if != 0"},
                },
            }
        )
        for line in (progress, finished):
            store_dbt_resource_status_from_log(
                line,
                {"context": ctx},
                tests_per_model=tests_per_model,
                test_results_per_model=test_results_per_model,
                test_warnings_per_model=test_warnings_per_model,
            )

        aggregated = ti.store["model__pkg__orders_tests_status"]
        assert aggregated["status"] == "pass"
        assert aggregated["warned_tests"] == ["not_null_orders_id"]
        assert aggregated["warned_results"] == ["Got 1 result, configured to warn if != 0"]

    def test_store_dbt_resource_status_from_log_uses_log_test_result_line_without_node_finished(self):
        """Subprocess and Kubernetes stdout omit debug NodeFinished, so the progress line is the result."""
        ti = _MockTI()
        ctx = {"ti": ti}
        line = json.dumps(
            {
                "info": {
                    "name": "LogTestResult",
                    "msg": "\u001b[33mWarned test not_null_orders_id (models/schema.yml)\u001b[0m",
                },
                "data": {
                    "status": "Warn",
                    "node_info": {
                        "node_status": "Warn",
                        "node_name": "not_null_orders_id",
                        "unique_id": "test.pkg.not_null_orders_id",
                        "resource_type": "test",
                    },
                },
            }
        )
        store_dbt_resource_status_from_log(
            line,
            {"context": ctx},
            tests_per_model={"model.pkg.orders": ["test.pkg.not_null_orders_id"]},
            test_results_per_model={},
            test_warnings_per_model={},
        )

        aggregated = ti.store["model__pkg__orders_tests_status"]
        assert aggregated["status"] == "pass"
        assert aggregated["warned_tests"] == ["not_null_orders_id"]
        assert aggregated["warned_results"] == ["Warned test not_null_orders_id (models/schema.yml)"]

    def test_store_dbt_resource_status_from_log_success(self):
        """Test that success status is correctly parsed and stored in XCom."""
        ti = _MockTI()
        ctx = {"ti": ti}

        log_line = json.dumps({"data": {"node_info": {"node_status": "success", "unique_id": "model.pkg.my_model"}}})

        store_dbt_resource_status_from_log(log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={})

        assert ti.store.get("model__pkg__my_model_status") == {"status": "success", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_failed(self):
        """Test that failed status is correctly parsed and stored in XCom."""
        ti = _MockTI()
        ctx = {"ti": ti}

        log_line = json.dumps({"data": {"node_info": {"node_status": "failed", "unique_id": "model.pkg.failed_model"}}})

        store_dbt_resource_status_from_log(log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={})

        assert ti.store.get("model__pkg__failed_model_status") == {"status": "failed", "outlet_uris": []}

    @pytest.mark.parametrize(
        "first_event_name, second_event_name",
        [
            ("SkippingDetails", "NodeFinished"),
            ("NodeFinished", "SkippingDetails"),
            ("LogSkipBecauseError", "NodeFinished"),
            ("NodeFinished", "LogSkipBecauseError"),
        ],
    )
    def test_store_dbt_resource_status_from_log_rewrites_upstream_failure_skips(
        self, first_event_name, second_event_name
    ):
        """Upstream-failure skip events are stored as failed so Airflow can retry the consumer."""
        ti = _MockTI()
        ctx = {"ti": ti}
        upstream_failure_skipped_ids: set[str] = set()

        store_dbt_resource_status_from_log(
            self._node_log_line("model.pkg.downstream_model", "skipped", first_event_name),
            {"context": ctx},
            tests_per_model={},
            test_results_per_model={},
            upstream_failure_skipped_ids=upstream_failure_skipped_ids,
        )
        store_dbt_resource_status_from_log(
            self._node_log_line("model.pkg.downstream_model", "skipped", second_event_name),
            {"context": ctx},
            tests_per_model={},
            test_results_per_model={},
            upstream_failure_skipped_ids=upstream_failure_skipped_ids,
        )

        assert upstream_failure_skipped_ids == {"model.pkg.downstream_model"}
        # The consumer tells an upstream-failure skip from a real failure by this flag (#3023).
        assert ti.store.get("model__pkg__downstream_model_status") == {
            "status": "failed",
            "outlet_uris": [],
            "upstream_failure_skip": True,
        }

    @staticmethod
    def _mark_skipped_children_line(unique_id: str, status: str) -> str:
        """The dbt 2 (dbt-oss) event every failed or skipped node emits for itself, before its ``NodeFinished``."""
        return json.dumps({"info": {"name": "MarkSkippedChildren"}, "data": {"unique_id": unique_id, "status": status}})

    # The events of dbt-oss 2.0.8 for ``dbt build`` where the model ``a`` fails, ``b`` and ``c`` are below it, and ``a``
    # has a test.
    _DBT_V2_MODEL_FAILED = (
        ("MarkSkippedChildren", "model.pkg.a", "error"),
        ("NodeFinished", "model.pkg.a", "error"),
        ("MarkSkippedChildren", "test.pkg.not_null_a_id", "skipped"),
        ("NodeFinished", "test.pkg.not_null_a_id", "skipped"),
        ("MarkSkippedChildren", "model.pkg.b", "skipped"),
        ("NodeFinished", "model.pkg.b", "skipped"),
        ("MarkSkippedChildren", "model.pkg.c", "skipped"),
        ("NodeFinished", "model.pkg.c", "skipped"),
    )
    # The same project where ``a`` builds and its test fails: dbt skips ``b``, the direct child of the tested model.
    _DBT_V2_TEST_FAILED = (
        ("NodeFinished", "model.pkg.a", "success"),
        ("MarkSkippedChildren", "test.pkg.not_null_a_id", "fail"),
        ("NodeFinished", "test.pkg.not_null_a_id", "fail"),
        ("MarkSkippedChildren", "model.pkg.b", "skipped"),
        ("NodeFinished", "model.pkg.b", "skipped"),
        ("MarkSkippedChildren", "model.pkg.c", "skipped"),
        ("NodeFinished", "model.pkg.c", "skipped"),
    )
    # ``dbt build --exclude b`` where ``a`` fails: dbt skips ``c`` and never reports ``b``.
    _DBT_V2_MODEL_FAILED_WITH_EXCLUDED_NODE = (
        ("MarkSkippedChildren", "model.pkg.a", "error"),
        ("NodeFinished", "model.pkg.a", "error"),
        ("MarkSkippedChildren", "model.pkg.c", "skipped"),
        ("NodeFinished", "model.pkg.c", "skipped"),
    )

    def _replay_dbt_v2_events(self, events: tuple[tuple[str, str, str], ...]) -> tuple[_MockTI, set[str]]:
        ti = _MockTI()
        upstream_failure_skipped_ids: set[str] = set()
        for event_name, unique_id, status in events:
            line = (
                self._mark_skipped_children_line(unique_id, status)
                if event_name == "MarkSkippedChildren"
                else self._node_log_line(unique_id, status)
            )
            store_dbt_resource_status_from_log(
                line,
                {"context": {"ti": ti}},
                tests_per_model={},
                test_results_per_model={},
                upstream_failure_skipped_ids=upstream_failure_skipped_ids,
            )
        return ti, upstream_failure_skipped_ids

    @pytest.mark.parametrize(
        "events, failed_or_ok, rewritten",
        [
            pytest.param(
                _DBT_V2_MODEL_FAILED,
                {"model__pkg__a": "error"},
                ["test__pkg__not_null_a_id", "model__pkg__b", "model__pkg__c"],
                id="model-failed",
            ),
            pytest.param(
                _DBT_V2_TEST_FAILED,
                {"model__pkg__a": "success", "test__pkg__not_null_a_id": "fail"},
                ["model__pkg__b", "model__pkg__c"],
                id="test-failed-direct-child-is-skipped",
            ),
            pytest.param(
                _DBT_V2_MODEL_FAILED_WITH_EXCLUDED_NODE,
                {"model__pkg__a": "error"},
                ["model__pkg__c"],
                id="excluded-node-between-failed-and-skipped",
            ),
        ],
    )
    def test_store_dbt_resource_status_from_log_rewrites_nodes_skipped_by_dbt_v2(self, events, failed_or_ok, rewritten):
        """dbt 2 reports each node it skipped through ``MarkSkippedChildren``, so no dbt graph is needed to find them."""
        ti, _ = self._replay_dbt_v2_events(events)

        for key, status in failed_or_ok.items():
            assert ti.store.get(f"{key}_status") == {"status": status, "outlet_uris": []}
        for key in rewritten:
            assert ti.store.get(f"{key}_status") == {
                "status": "failed",
                "outlet_uris": [],
                "upstream_failure_skip": True,
            }

    def test_store_dbt_resource_status_from_log_keeps_other_dbt_v2_statuses_unchanged(self):
        """Only a ``skipped`` ``MarkSkippedChildren`` marks a node: a failed, passed or warned one is not rewritten."""
        _, upstream_failure_skipped_ids = self._replay_dbt_v2_events(
            (
                ("MarkSkippedChildren", "model.pkg.a", "error"),
                ("MarkSkippedChildren", "test.pkg.t", "fail"),
                ("MarkSkippedChildren", "test.pkg.w", "warn"),
                ("MarkSkippedChildren", "model.pkg.ok", "success"),
            )
        )

        assert upstream_failure_skipped_ids == set()

    def test_store_dbt_resource_status_from_log_keeps_skip_without_dbt_v2_event_as_skipped(self):
        """A ``skipped`` node dbt 2 did not announce through ``MarkSkippedChildren`` stays ``skipped``."""
        ti, upstream_failure_skipped_ids = self._replay_dbt_v2_events((("NodeFinished", "model.pkg.other", "skipped"),))

        assert upstream_failure_skipped_ids == set()
        assert ti.store.get("model__pkg__other_status") == {"status": "skipped", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_ignores_skipped_status_of_other_dbt_v2_events(self):
        """Only the ``MarkSkippedChildren`` event announces an upstream-failure skip, whatever else carries a status."""
        upstream_failure_skipped_ids: set[str] = set()

        store_dbt_resource_status_from_log(
            json.dumps({"info": {"name": "LogModelResult"}, "data": {"unique_id": "model.pkg.a", "status": "skipped"}}),
            {"context": {"ti": _MockTI()}},
            tests_per_model={},
            test_results_per_model={},
            upstream_failure_skipped_ids=upstream_failure_skipped_ids,
        )

        assert upstream_failure_skipped_ids == set()

    def test_store_dbt_resource_status_from_log_ignores_malformed_mark_skipped_children(self):
        """An event without a ``unique_id`` or a ``status`` adds nothing and does not raise."""
        upstream_failure_skipped_ids: set[str] = set()

        for data in ({"status": "skipped"}, {"unique_id": "model.pkg.a"}, {}):
            store_dbt_resource_status_from_log(
                json.dumps({"info": {"name": "MarkSkippedChildren"}, "data": data}),
                {"context": {"ti": _MockTI()}},
                tests_per_model={},
                test_results_per_model={},
                upstream_failure_skipped_ids=upstream_failure_skipped_ids,
            )

        assert upstream_failure_skipped_ids == set()

    def test_store_dbt_resource_status_from_log_dbt_v2_event_without_tracking_set_is_ignored(self):
        """Without ``upstream_failure_skipped_ids`` the event changes nothing."""
        ti = _MockTI()

        for line in (
            self._mark_skipped_children_line("model.pkg.b", "skipped"),
            self._node_log_line("model.pkg.b", "skipped"),
        ):
            store_dbt_resource_status_from_log(
                line, {"context": {"ti": ti}}, tests_per_model={}, test_results_per_model={}
            )

        assert ti.store.get("model__pkg__b_status") == {"status": "skipped", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_marks_upstream_failure_skip_without_node_finished(self):
        """Subprocess and Kubernetes producers print no ``NodeFinished`` at dbt's default log level (#3023).

        The status XCom alone carries the mark, so the producer writes no extra XCom for it.
        """
        ti = _MockTI()

        store_dbt_resource_status_from_log(
            self._node_log_line("model.pkg.downstream_model", "skipped", "SkippingDetails"),
            {"context": {"ti": ti}},
            tests_per_model={},
            test_results_per_model={},
            upstream_failure_skipped_ids=set(),
        )

        assert ti.store == {
            "model__pkg__downstream_model_status": {
                "status": "failed",
                "outlet_uris": [],
                "upstream_failure_skip": True,
            }
        }

    def test_store_dbt_resource_status_from_log_counts_upstream_failure_skipped_tests_as_skipped(self):
        ti = _MockTI()
        ctx = {"ti": ti}
        upstream_failure_skipped_ids: set[str] = set()
        test_results_per_model: dict[str, dict[str, str]] = {}

        for event_name in ("SkippingDetails", "NodeFinished"):
            log_line = json.dumps(
                {
                    "info": {"name": event_name},
                    "data": {
                        "node_info": {
                            "node_status": "skipped",
                            "resource_type": "test",
                            "unique_id": "test.pkg.not_null_downstream_id",
                        }
                    },
                }
            )
            store_dbt_resource_status_from_log(
                log_line,
                {"context": ctx},
                tests_per_model={"model.pkg.downstream_model": ["test.pkg.not_null_downstream_id"]},
                test_results_per_model=test_results_per_model,
                upstream_failure_skipped_ids=upstream_failure_skipped_ids,
            )

        assert ti.store.get("model__pkg__downstream_model_tests_status") == {
            "status": "fail",
            "passed_count": 0,
            "failed_count": 0,
            "skipped_count": 1,
            "total_count": 1,
            "failed_tests": [],
        }

    def test_store_dbt_resource_status_from_log_keeps_plain_skips_as_skipped(self):
        """Plain skips are unchanged, including when no rewrite accumulator is passed."""
        ti = _MockTI()
        ctx = {"ti": ti}
        upstream_failure_skipped_ids: set[str] = set()

        store_dbt_resource_status_from_log(
            self._node_log_line("model.pkg.with_accumulator", "skipped"),
            {"context": ctx},
            tests_per_model={},
            test_results_per_model={},
            upstream_failure_skipped_ids=upstream_failure_skipped_ids,
        )
        store_dbt_resource_status_from_log(
            self._node_log_line("model.pkg.without_accumulator", "skipped", "SkippingDetails"),
            {"context": ctx},
            tests_per_model={},
            test_results_per_model={},
        )

        assert ti.store.get("model__pkg__with_accumulator_status") == {"status": "skipped", "outlet_uris": []}
        assert ti.store.get("model__pkg__without_accumulator_status") == {"status": "skipped", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_ignores_other_statuses(self):
        """Test that statuses other than success/failed are ignored."""
        ti = _MockTI()
        ctx = {"ti": ti}

        log_line = json.dumps(
            {"data": {"node_info": {"node_status": "running", "unique_id": "model.pkg.running_model"}}}
        )

        store_dbt_resource_status_from_log(log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={})

        assert "model__pkg__running_model_status" not in ti.store

    @staticmethod
    def _emitting_model_log_line() -> str:
        return json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "success",
                        "unique_id": "model.pkg.my_model",
                        "resource_type": "model",
                    }
                }
            }
        )

    def test_store_dbt_resource_status_from_log_skips_uri_generation_when_disabled(self):
        """should_generate_model_uris=False skips outlet URI computation even with a namespace set."""
        ti = _MockTI()
        ctx = {"ti": ti}

        with patch("cosmos.operators._watcher.base._ensure_subprocess_model_outlet_uris") as mock_ensure:
            store_dbt_resource_status_from_log(
                self._emitting_model_log_line(),
                {"context": ctx, "project_dir": "/tmp/project"},
                dataset_namespace="postgres://host:5432",
                should_generate_model_uris=False,
            )

        mock_ensure.assert_not_called()
        assert ti.store.get("model__pkg__my_model_status") == {"status": "success", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_generates_uris_when_enabled(self):
        """should_generate_model_uris=True triggers outlet URI computation for emitting resources."""
        ti = _MockTI()
        ctx = {"ti": ti}

        with patch("cosmos.operators._watcher.base._ensure_subprocess_model_outlet_uris") as mock_ensure:
            store_dbt_resource_status_from_log(
                self._emitting_model_log_line(),
                {"context": ctx, "project_dir": "/tmp/project"},
                model_outlet_uris={},
                dataset_namespace="postgres://host:5432",
                should_generate_model_uris=True,
            )

        mock_ensure.assert_called_once_with({}, "postgres://host:5432", "/tmp/project")

    @staticmethod
    def _model_log_line_with_relation(relation: dict[str, str] | None, resource_type: str = "model") -> str:
        """A node event shaped like the ones of dbt-oss 2.0.8, whose ``node_info`` names the relation of the node."""
        node_info: dict[str, Any] = {
            "node_status": "success",
            "unique_id": "model.pkg.my_model",
            "resource_type": resource_type,
        }
        if relation is not None:
            node_info["node_relation"] = relation
        return json.dumps({"data": {"node_info": node_info}})

    _RELATION = {
        "database": "catalog",
        "schema": "analytics",
        "alias": "orders",
        "relation_name": "catalog.analytics.orders",
    }

    @staticmethod
    def _success_status(outlet_uris: list[str]) -> dict[str, Any]:
        """The status XCom value of ``_model_log_line_with_relation(_RELATION)``; Airflow 3 adds the asset event extra."""
        status: dict[str, Any] = {"status": "success", "outlet_uris": outlet_uris}
        if AIRFLOW_VERSION.major >= 3:
            status["asset_extra"] = {
                "dbt_unique_id": "model.pkg.my_model",
                "dbt_resource_type": "model",
                "dbt_relation_name": "catalog.analytics.orders",
            }
        return status

    def _store_with_empty_manifest(self, line: str, dataset_namespace: str | None, **kwargs: Any) -> dict[str, Any]:
        """Run the parser as the watcher producer does when the manifest holds no URIs, and return the stored status."""
        ti = _MockTI()
        with patch("cosmos.operators._watcher.base._ensure_subprocess_model_outlet_uris"):
            store_dbt_resource_status_from_log(
                line,
                {"context": {"ti": ti}, "project_dir": "/tmp/project"},
                model_outlet_uris=kwargs.pop("model_outlet_uris", {}),
                dataset_namespace=dataset_namespace,
                **kwargs,
            )
        return ti.store["model__pkg__my_model_status"]

    def test_store_dbt_resource_status_from_log_builds_uris_from_the_relation_when_the_manifest_has_none(self):
        """dbt-oss writes manifest.json when the run ends, so the URI comes from the relation of the node event."""
        from cosmos.dataset import construct_dataset_uri

        status = self._store_with_empty_manifest(
            self._model_log_line_with_relation(self._RELATION), "databricks://host", should_generate_model_uris=True
        )

        expected = construct_dataset_uri("databricks://host", "catalog.analytics.orders", warn_uri_migration=False)
        assert status == self._success_status([expected])

    @pytest.mark.skipif(AIRFLOW_VERSION.major < 3, reason="Asset event extra is only emitted on Airflow 3")
    def test_store_dbt_resource_status_from_log_has_no_asset_extra_for_a_skipped_node(self):
        line = json.loads(self._model_log_line_with_relation(self._RELATION))
        line["data"]["node_info"]["node_status"] = "skipped"

        status = self._store_with_empty_manifest(json.dumps(line), "databricks://host", should_generate_model_uris=True)

        assert status["status"] == "skipped"
        assert "asset_extra" not in status

    @pytest.mark.skipif(AIRFLOW_VERSION.major < 3, reason="Asset event extra is only emitted on Airflow 3")
    def test_store_dbt_resource_status_from_log_survives_an_error_in_the_asset_extra(self, caplog):
        with patch(
            "cosmos.operators._watcher.base.get_asset_event_extra_from_dbt_event", side_effect=TypeError("bad event")
        ):
            status = self._store_with_empty_manifest(
                self._model_log_line_with_relation(self._RELATION), "databricks://host", should_generate_model_uris=True
            )

        assert status["status"] == "success"
        assert "asset_extra" not in status
        assert "Unable to read dbt metadata for the asset event" in caplog.text

    @patch("cosmos.operators._watcher.base.AIRFLOW_VERSION", Version("2.11.0"))
    def test_store_dbt_resource_status_from_log_has_no_asset_extra_on_airflow_2(self):
        status = self._store_with_empty_manifest(
            self._model_log_line_with_relation(self._RELATION), "databricks://host", should_generate_model_uris=True
        )

        assert "asset_extra" not in status

    def test_store_dbt_resource_status_from_log_prefers_the_uris_of_the_manifest(self):
        status = self._store_with_empty_manifest(
            self._model_log_line_with_relation(self._RELATION),
            "databricks://host",
            model_outlet_uris={"model.pkg.my_model": ["databricks://host/from/manifest"]},
            should_generate_model_uris=True,
        )

        assert status == self._success_status(["databricks://host/from/manifest"])

    def test_store_dbt_resource_status_from_log_builds_uris_from_the_relation_when_the_project_has_no_manifest(
        self, tmp_path
    ):
        """The path of a dbt-oss run: nothing patched, and no ``target/manifest.json`` while the first node finishes."""
        from cosmos.dataset import construct_dataset_uri

        ti = _MockTI()
        store_dbt_resource_status_from_log(
            self._model_log_line_with_relation(self._RELATION),
            {"context": {"ti": ti}, "project_dir": str(tmp_path)},
            model_outlet_uris={},
            dataset_namespace="databricks://host",
            should_generate_model_uris=True,
        )

        expected = construct_dataset_uri("databricks://host", "catalog.analytics.orders", warn_uri_migration=False)
        assert ti.store["model__pkg__my_model_status"] == self._success_status([expected])

    def test_store_dbt_resource_status_from_log_prefers_the_uris_of_the_manifest_of_the_project(self, tmp_path):
        """With a ``target/manifest.json`` that names the node, its database, schema and alias win over the event."""
        from cosmos.dataset import construct_dataset_uri

        (tmp_path / "target").mkdir()
        manifest = {
            "nodes": {
                "model.pkg.my_model": {
                    "resource_type": "model",
                    "database": "manifest_db",
                    "schema": "manifest_schema",
                    "alias": "manifest_alias",
                }
            }
        }
        (tmp_path / "target" / "manifest.json").write_text(json.dumps(manifest))

        ti = _MockTI()
        store_dbt_resource_status_from_log(
            self._model_log_line_with_relation(self._RELATION),
            {"context": {"ti": ti}, "project_dir": str(tmp_path)},
            model_outlet_uris={},
            dataset_namespace="databricks://host",
            should_generate_model_uris=True,
        )

        expected = construct_dataset_uri(
            "databricks://host", "manifest_db.manifest_schema.manifest_alias", warn_uri_migration=False
        )
        assert ti.store["model__pkg__my_model_status"] == self._success_status([expected])

    @pytest.mark.parametrize(
        "relation, dataset_namespace, should_generate_model_uris",
        [
            pytest.param(None, "databricks://host", True, id="no-relation"),
            pytest.param({"database": "catalog", "schema": "analytics"}, "databricks://host", True, id="no-alias"),
            pytest.param(
                {"database": "", "schema": "analytics", "alias": "orders"},
                "databricks://host",
                True,
                id="empty-database",
            ),
            pytest.param(_RELATION, None, True, id="no-namespace"),
            pytest.param(_RELATION, "databricks://host", False, id="uris-disabled"),
        ],
    )
    def test_store_dbt_resource_status_from_log_builds_no_uri_without_a_full_relation_and_namespace(
        self, relation, dataset_namespace, should_generate_model_uris
    ):
        status = self._store_with_empty_manifest(
            self._model_log_line_with_relation(relation),
            dataset_namespace,
            should_generate_model_uris=should_generate_model_uris,
        )

        assert status == {"status": "success", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_builds_no_uri_for_resources_that_do_not_emit_datasets(self):
        ti = _MockTI()
        line = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "success",
                        "unique_id": "model.pkg.my_model",
                        "resource_type": "analysis",
                        "node_relation": self._RELATION,
                    }
                }
            }
        )

        store_dbt_resource_status_from_log(
            line, {"context": {"ti": ti}}, dataset_namespace="databricks://host", should_generate_model_uris=True
        )

        assert ti.store["model__pkg__my_model_status"] == {"status": "success", "outlet_uris": []}

    def test_store_dbt_resources_status_from_log_detects_passed_test_status(self):
        """Test that a passed test status is correctly parsed and stored in XCom."""
        ti = _MockTI()
        ctx = {"ti": ti}

        log_line = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "pass",
                        "unique_id": "test.pkg.my_test",
                    }
                }
            }
        )

        store_dbt_resource_status_from_log(log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={})

        assert ti.store.get("test__pkg__my_test_status") == {"status": "pass", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_detects_failed_test_status(self):
        """Test that a failed test status is correctly parsed and stored in XCom."""
        ti = _MockTI()
        ctx = {"ti": ti}

        log_line = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "fail",
                        "unique_id": "test.pkg.my_test",
                    }
                }
            }
        )

        store_dbt_resource_status_from_log(log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={})

        assert ti.store.get("test__pkg__my_test_status") == {"status": "fail", "outlet_uris": []}

    def test_store_dbt_resource_status_from_log_aggregates_test_results_when_tests_per_model_provided(self):
        """When tests_per_model is non-empty and a test node finishes, the function should
        accumulate results and push a single aggregated *_tests_status XCom once all tests
        for the model have reported — instead of pushing individual *_status keys per test.
        """
        ti = _MockTI()
        ctx = {"ti": ti}

        tests_per_model = {
            "model.pkg.orders": ["test.pkg.not_null_orders_id", "test.pkg.unique_orders_id"],
        }
        test_results_per_model: dict[str, dict[str, str]] = {}

        # First test passes — not all tests reported yet, no XCom push
        log_line_1 = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "pass",
                        "unique_id": "test.pkg.not_null_orders_id",
                        "resource_type": "test",
                    }
                }
            }
        )
        store_dbt_resource_status_from_log(
            log_line_1,
            {"context": ctx},
            tests_per_model=tests_per_model,
            test_results_per_model=test_results_per_model,
        )
        assert "test__pkg__not_null_orders_id_status" not in ti.store  # no per-test key
        assert "model__pkg__orders_tests_status" not in ti.store  # not yet aggregated

        # Second test passes — all tests reported, aggregated XCom should be pushed
        log_line_2 = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "pass",
                        "unique_id": "test.pkg.unique_orders_id",
                        "resource_type": "test",
                    }
                }
            }
        )
        store_dbt_resource_status_from_log(
            log_line_2,
            {"context": ctx},
            tests_per_model=tests_per_model,
            test_results_per_model=test_results_per_model,
        )
        assert "test__pkg__unique_orders_id_status" not in ti.store  # no per-test key
        aggregated = ti.store.get("model__pkg__orders_tests_status")
        assert aggregated["status"] == "pass"
        assert aggregated["passed_count"] == 2
        assert aggregated["failed_count"] == 0

    def test_store_dbt_resource_status_from_log_aggregates_fail_when_any_test_fails(self):
        """When at least one test fails, the aggregated status should be 'fail'."""
        ti = _MockTI()
        ctx = {"ti": ti}

        tests_per_model = {
            "model.pkg.orders": ["test.pkg.not_null_orders_id", "test.pkg.unique_orders_id"],
        }
        test_results_per_model: dict[str, dict[str, str]] = {}

        for uid, status in [
            ("test.pkg.not_null_orders_id", "pass"),
            ("test.pkg.unique_orders_id", "fail"),
        ]:
            log_line = json.dumps(
                {"data": {"node_info": {"node_status": status, "unique_id": uid, "resource_type": "test"}}}
            )
            store_dbt_resource_status_from_log(
                log_line,
                {"context": ctx},
                tests_per_model=tests_per_model,
                test_results_per_model=test_results_per_model,
            )

        aggregated = ti.store.get("model__pkg__orders_tests_status")
        assert aggregated["status"] == "fail"
        assert aggregated["passed_count"] == 1
        assert aggregated["failed_count"] == 1
        assert aggregated["failed_tests"] == ["test.pkg.unique_orders_id"]
        # No per-test status keys should exist
        assert "test__pkg__not_null_orders_id_status" not in ti.store
        assert "test__pkg__unique_orders_id_status" not in ti.store
        """Test that invalid JSON doesn't raise an exception."""
        ti = _MockTI()
        ctx = {"ti": ti}

        # Should not raise an exception
        store_dbt_resource_status_from_log(
            "not valid json {{{", {"context": ctx}, tests_per_model={}, test_results_per_model={}
        )

        # No status should be stored
        assert len(ti.store) == 0

    def test_store_dbt_resource_status_from_log_handles_missing_node_info(self):
        """Test that missing node_info doesn't raise an exception."""
        ti = _MockTI()
        ctx = {"ti": ti}

        log_line = json.dumps({"data": {"other_key": "value"}})

        # Should not raise an exception
        store_dbt_resource_status_from_log(log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={})

        # No status should be stored
        assert len(ti.store) == 0

    @pytest.mark.parametrize(
        "msg, level",
        [
            ("Running with dbt=1.10.11", "info"),
            ("This is a warning", "warning"),
            ("An error occurred", "error"),
            ("Debugging info", "debug"),
            ("Unknown level defaults to INFO", "unknown"),  # just to ensure it defaults
        ],
    )
    def test_store_dbt_resource_status_from_log_outputs_dbt_info(self, caplog, msg, level):
        """Test that dbt info messages are logged correctly."""
        ti = _MockTI()
        ctx = {"ti": ti}

        log_line = json.dumps({"info": {"msg": msg, "level": level}})
        dynamic_level = getattr(logging, level.upper(), logging.INFO)
        with caplog.at_level(dynamic_level):
            store_dbt_resource_status_from_log(
                log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={}
            )

        assert msg in caplog.text
        assert any(record.levelname == logging.getLevelName(dynamic_level) for record in caplog.records)

    def test_store_dbt_resource_status_from_log_logs_message_only_once(self, caplog):
        """Test that dbt log messages are logged exactly once (no duplicates)."""
        ti = _MockTI()
        ctx = {"ti": ti}

        test_msg = "1 of 5 START sql view model release_17.stg_customers"
        log_line = json.dumps({"info": {"msg": test_msg, "level": "info", "ts": "2025-01-29T13:16:05.123456Z"}})

        with caplog.at_level(logging.INFO):
            store_dbt_resource_status_from_log(
                log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={}
            )

        # Count how many times the message appears in log records
        message_count = sum(1 for record in caplog.records if test_msg in record.message)
        assert message_count == 1, f"Expected message to be logged exactly once, but found {message_count} times"

    def test_store_dbt_resource_status_from_log_formats_timestamp(self, caplog):
        """Test that the timestamp is formatted as HH:MM:SS to match dbt runner format."""
        ti = _MockTI()
        ctx = {"ti": ti}

        test_msg = "Running with dbt=1.10.11"
        log_line = json.dumps({"info": {"msg": test_msg, "level": "info", "ts": "2025-01-29T13:16:05.123456Z"}})

        with caplog.at_level(logging.INFO):
            store_dbt_resource_status_from_log(
                log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={}
            )

        # Verify the timestamp is formatted as HH:MM:SS
        assert any("13:16:05" in record.message and test_msg in record.message for record in caplog.records)

    def test_store_dbt_resource_status_from_log_invalid_timestamp_falls_back_to_raw(self, caplog):
        """Test that invalid timestamps fall back to raw value instead of raising an error."""
        ti = _MockTI()
        ctx = {"ti": ti}

        test_msg = "Running with dbt=1.10.11"
        # Looks like a valid ISO timestamp but has invalid month (13) - triggers ValueError in fromisoformat()
        invalid_ts = "2025-13-29T13:16:05.123456Z"
        log_line = json.dumps({"info": {"msg": test_msg, "level": "info", "ts": invalid_ts}})

        with caplog.at_level(logging.INFO):
            store_dbt_resource_status_from_log(
                log_line, {"context": ctx}, tests_per_model={}, test_results_per_model={}
            )

        # Verify the raw timestamp is used when parsing fails
        assert any(invalid_ts in record.message and test_msg in record.message for record in caplog.records)

    def test_process_log_line_callable_integration_with_subprocess_pattern(self):
        """Test the exact pattern used in subprocess.py: process_log_line(line, kwargs).

        The production code uses functools.partial to bind tests_per_model,
        so the subprocess hook can still call process_log_line(line, kwargs) with 2 positional args.
        """
        import functools

        op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
        op._process_log_line_callable = functools.partial(
            store_dbt_resource_status_from_log, tests_per_model={}, test_results_per_model={}
        )

        ti = _MockTI()
        ctx = {"ti": ti}

        # Simulate the kwargs dict that subprocess.py passes
        kwargs = {"context": ctx, "other_param": "value"}

        log_lines = [
            json.dumps({"data": {"node_info": {"node_status": "success", "unique_id": "model.pkg.model_a"}}}),
            json.dumps({"data": {"node_info": {"node_status": "failed", "unique_id": "model.pkg.model_b"}}}),
            json.dumps({"info": {"msg": "Running with dbt=1.10.11"}}),  # Non-node log line
        ]

        # Simulate the subprocess.py pattern
        for line in log_lines:
            op._process_log_line_callable(line, kwargs)

        assert ti.store.get("model__pkg__model_a_status") == {"status": "success", "outlet_uris": []}
        assert ti.store.get("model__pkg__model_b_status") == {"status": "failed", "outlet_uris": []}
        assert len(ti.store) == 2  # Only success and failed statuses are stored

    def test_store_dbt_resource_status_from_log_pushes_compiled_sql_for_models(self, tmp_path):
        """Test that compiled_sql is pushed to XCom for successful model nodes."""
        ti = _MockTI()
        ctx = {"ti": ti}

        # Create a fake compiled SQL file
        compiled_dir = tmp_path / "target" / "compiled" / "pkg" / "models"
        compiled_dir.mkdir(parents=True)
        compiled_sql_file = compiled_dir / "my_model.sql"
        compiled_sql_file.write_text("SELECT * FROM orders WHERE status = 'completed'")

        # JSON log with node_path and resource_type
        log_line = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "success",
                        "unique_id": "model.pkg.my_model",
                        "node_path": "my_model.sql",
                        "resource_type": "model",
                    }
                }
            }
        )

        store_dbt_resource_status_from_log(log_line, {"context": ctx, "project_dir": str(tmp_path)})

        assert ti.store.get("model__pkg__my_model_status") == {"status": "success", "outlet_uris": []}
        assert ti.store.get("model__pkg__my_model_compiled_sql") == "SELECT * FROM orders WHERE status = 'completed'"

    def test_store_dbt_resource_status_from_log_no_compiled_sql_for_non_models(self, tmp_path):
        """Test that compiled_sql is not pushed for non-model resources like seeds or tests."""
        ti = _MockTI()
        ctx = {"ti": ti}

        # JSON log for a seed (not a model)
        log_line = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "success",
                        "unique_id": "seed.pkg.my_seed",
                        "node_path": "my_seed.csv",
                        "resource_type": "seed",
                    }
                }
            }
        )

        store_dbt_resource_status_from_log(log_line, {"context": ctx, "project_dir": str(tmp_path)})

        assert ti.store.get("seed__pkg__my_seed_status") == {"status": "success", "outlet_uris": []}
        assert "seed__pkg__my_seed_compiled_sql" not in ti.store

    def test_store_dbt_resource_status_from_log_pushes_compiled_sql_on_failure(self, tmp_path):
        """Test that compiled_sql is pushed for failed models too (useful for debugging)."""
        ti = _MockTI()
        ctx = {"ti": ti}

        # Create a fake compiled SQL file (compilation happens before execution, so it exists even if model fails)
        compiled_dir = tmp_path / "target" / "compiled" / "pkg" / "models"
        compiled_dir.mkdir(parents=True)
        compiled_sql_file = compiled_dir / "failed_model.sql"
        compiled_sql_file.write_text("SELECT * FROM orders WHERE invalid_column = 1")

        log_line = json.dumps(
            {
                "data": {
                    "node_info": {
                        "node_status": "failed",
                        "unique_id": "model.pkg.failed_model",
                        "node_path": "failed_model.sql",
                        "resource_type": "model",
                    }
                }
            }
        )

        store_dbt_resource_status_from_log(log_line, {"context": ctx, "project_dir": str(tmp_path)})

        assert ti.store.get("model__pkg__failed_model_status") == {"status": "failed", "outlet_uris": []}
        assert ti.store.get("model__pkg__failed_model_compiled_sql") == "SELECT * FROM orders WHERE invalid_column = 1"


class TestStoreCompiledSqlForModelPathHandling:
    """Tests for store_compiled_sql_for_model (node_path is relative to target/compiled/<package>/models/)."""

    def test_missing_node_path_does_not_push(self, tmp_path):
        """When node_path is None or empty, no compiled_sql is extracted or pushed."""
        ti = _MockTI()
        store_compiled_sql_for_model(ti, str(tmp_path), "model.pkg.m", None, "model")
        assert "model__pkg__m_compiled_sql" not in ti.store

        ti2 = _MockTI()
        store_compiled_sql_for_model(ti2, str(tmp_path), "model.pkg.m", "", "model")
        assert "model__pkg__m_compiled_sql" not in ti2.store

    def test_nonexistent_path_does_not_push(self, tmp_path):
        """When compiled SQL path does not exist, we do not push."""
        ti = _MockTI()
        store_compiled_sql_for_model(ti, str(tmp_path), "model.pkg.my_model", "nonexistent.sql", "model")
        assert "model__pkg__my_model_compiled_sql" not in ti.store

    def test_path_traversal_outside_project_does_not_push(self, tmp_path):
        """node_path with .. that resolves outside compiled root: file does not exist, so we do not push."""
        compiled_dir = tmp_path / "target" / "compiled" / "pkg" / "models"
        compiled_dir.mkdir(parents=True)
        (compiled_dir / "legit.sql").write_text("SELECT 1")
        ti = _MockTI()
        store_compiled_sql_for_model(ti, str(tmp_path), "model.pkg.m", "../../../etc/passwd", "model")
        assert "model__pkg__m_compiled_sql" not in ti.store

    def test_compiled_sql_under_models_pushed(self, tmp_path):
        """node_path relative to models/ (e.g. staging/foo.sql) is read and pushed."""
        compiled_dir = tmp_path / "target" / "compiled" / "pkg" / "models" / "staging"
        compiled_dir.mkdir(parents=True)
        (compiled_dir / "stg_orders.sql").write_text("SELECT * FROM staging.orders")
        ti = _MockTI()
        store_compiled_sql_for_model(ti, str(tmp_path), "model.pkg.stg_orders", "staging/stg_orders.sql", "model")
        assert ti.store.get("model__pkg__stg_orders_compiled_sql") == "SELECT * FROM staging.orders"

    def test_compiled_sql_with_dbt_2_node_path_pushed(self, tmp_path):
        """dbt 2 reports node_path relative to the project (models/staging/foo.sql): the file is in the same place."""
        compiled_dir = tmp_path / "target" / "compiled" / "pkg" / "models" / "staging"
        compiled_dir.mkdir(parents=True)
        (compiled_dir / "stg_orders.sql").write_text("SELECT * FROM staging.orders")
        ti = _MockTI()
        store_compiled_sql_for_model(
            ti, str(tmp_path), "model.pkg.stg_orders", "models/staging/stg_orders.sql", "model"
        )
        assert ti.store.get("model__pkg__stg_orders_compiled_sql") == "SELECT * FROM staging.orders"

    def test_compiled_sql_dbt_1_layout_wins_when_both_paths_exist(self, tmp_path):
        """The dbt 1 layout is tried first: a file under models/models/ does not shadow models/<node_path>."""
        compiled_root = tmp_path / "target" / "compiled" / "pkg" / "models"
        (compiled_root / "models").mkdir(parents=True)
        (compiled_root / "foo.sql").write_text("SELECT 'top level'")
        (compiled_root / "models" / "foo.sql").write_text("SELECT 'nested folder named models'")
        ti = _MockTI()
        store_compiled_sql_for_model(ti, str(tmp_path), "model.pkg.foo", "models/foo.sql", "model")
        assert ti.store.get("model__pkg__foo_compiled_sql") == "SELECT 'nested folder named models'"

    def test_compiled_sql_missing_logs_every_path_tried(self, tmp_path, caplog):
        """When neither layout has the file, one warning names the paths that were looked at."""
        ti = _MockTI()
        with caplog.at_level(logging.WARNING):
            store_compiled_sql_for_model(ti, str(tmp_path), "model.pkg.foo", "models/foo.sql", "model")
        assert "model__pkg__foo_compiled_sql" not in ti.store
        assert caplog.text.count("Compiled sql path") == 1
        assert "compiled/pkg/models/models/foo.sql or" in caplog.text
        assert "compiled/pkg/models/foo.sql" in caplog.text

    def test_compiled_sql_flat_path_pushed(self, tmp_path):
        """node_path as single file under models/ (e.g. foo.sql) is read and pushed."""
        compiled_dir = tmp_path / "target" / "compiled" / "pkg" / "models"
        compiled_dir.mkdir(parents=True)
        (compiled_dir / "foo.sql").write_text("SELECT 1")
        ti = _MockTI()
        store_compiled_sql_for_model(ti, str(tmp_path), "model.pkg.foo", "foo.sql", "model")
        assert ti.store.get("model__pkg__foo_compiled_sql") == "SELECT 1"


def test_producer_does_not_force_invocation_mode():
    """DbtProducerWatcherOperator does not force an invocation_mode; auto-discovery runs at runtime."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    assert op.invocation_mode is None  # resolved lazily by _discover_invocation_mode()


def test_producer_respects_explicit_invocation_mode():
    """An explicit invocation_mode passed by the caller is preserved unchanged."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None, invocation_mode=InvocationMode.SUBPROCESS)
    assert op.invocation_mode == InvocationMode.SUBPROCESS

    op2 = DbtProducerWatcherOperator(project_dir=".", profile_config=None, invocation_mode=InvocationMode.DBT_RUNNER)
    assert op2.invocation_mode == InvocationMode.DBT_RUNNER


@pytest.mark.parametrize(
    "is_dbt_v2, expected_mode", [(True, InvocationMode.SUBPROCESS), (False, InvocationMode.DBT_RUNNER)]
)
@patch("cosmos.dbt.runner.is_available", return_value=True)
def test_producer_discovery_falls_back_to_subprocess_on_dbt_v2(mock_is_available, is_dbt_v2, expected_mode):
    """dbt-core 2.x's dbtRunner has no event callbacks, so discovery picks subprocess for the producer (#2993)."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    with patch("cosmos.dbt.runner.is_dbt_v2", return_value=is_dbt_v2):
        op._discover_invocation_mode()
    assert op.invocation_mode == expected_mode


@patch("cosmos.dbt.runner.is_dbt_v2", return_value=True)
def test_run_dbt_runner_rejects_dbt_v2(mock_is_dbt_v2):
    """An explicit InvocationMode.DBT_RUNNER on dbt-core 2.x fails before dbt is invoked."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None, invocation_mode=InvocationMode.DBT_RUNNER)
    context = {"ti": _MockTI(), "run_id": "run-1"}

    with (
        patch("cosmos.operators.local.DbtLocalBaseOperator.run_dbt_runner") as mock_run,
        pytest.raises(CosmosValueError, match="Use InvocationMode.SUBPROCESS"),
    ):
        op.run_dbt_runner(command=["dbt", "build"], env={}, cwd="/tmp/proj", context=context)

    mock_run.assert_not_called()
    assert not op._dbt_runner_callbacks


@pytest.mark.parametrize(
    "should_generate_model_uris, expected_namespace_calls",
    [
        (True, 1),
        (False, 0),
    ],
)
def test_producer_resolves_namespace_only_when_generating_model_uris(
    should_generate_model_uris, expected_namespace_calls
):
    """With datasets disabled the producer does no dataset work: it must not resolve the namespace
    (no profile parsing) and leaves _dataset_namespace as None. URI generation itself is gated by
    the explicit should_generate_model_uris flag in the log parser (covered by the parser tests)."""
    op = DbtProducerWatcherOperator(
        project_dir=".",
        profile_config=profile_config,
        _should_generate_model_uris=should_generate_model_uris,
    )
    context = {"ti": _MockTI(), "run_id": "run-1"}

    with (
        patch("cosmos.operators.watcher.get_dataset_namespace", return_value="postgres://host:5432") as mock_namespace,
        patch("cosmos.operators.local.DbtLocalBaseOperator.execute", return_value=None),
        patch("cosmos.operators.watcher.safe_xcom_push"),
        patch("cosmos.operators.watcher._delete_xcom_backup"),
    ):
        op.execute(context)

    assert mock_namespace.call_count == expected_namespace_calls
    expected_namespace = "postgres://host:5432" if should_generate_model_uris else None
    assert op._dataset_namespace == expected_namespace


def test_make_parse_callable_forwards_should_generate_model_uris():
    """The parser callable forwards the producer's _should_generate_model_uris control flag."""
    op = DbtProducerWatcherOperator(
        project_dir=".",
        profile_config=profile_config,
        _should_generate_model_uris=False,
    )

    callable_ = op._make_parse_callable()

    assert callable_.keywords["should_generate_model_uris"] is False


def test_run_subprocess_sets_process_log_line_callable():
    """run_subprocess wires up _process_log_line_callable before executing the subprocess."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    assert op._process_log_line_callable is None

    with patch("cosmos.operators.local.DbtLocalBaseOperator.run_subprocess", return_value=MagicMock()):
        op.run_subprocess(command=["dbt", "build"], env={}, cwd="/tmp/proj")

    assert op._process_log_line_callable is not None


@pytest.fixture
def dbt_v1():
    """Pretend dbt-core 1.x is installed: ``run_dbt_runner`` rejects dbt 2.x, which these tests do not exercise."""
    with patch("cosmos.dbt.runner.is_dbt_v2", return_value=False):
        yield


@pytest.mark.usefixtures("dbt_v1")
def test_run_dbt_runner_registers_event_callback():
    """run_dbt_runner appends an EventMsg→JSON→parse callback to _dbt_runner_callbacks."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    assert not op._dbt_runner_callbacks

    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "run-1"}

    with patch("cosmos.operators.local.DbtLocalBaseOperator.run_dbt_runner", return_value=MagicMock()):
        op.run_dbt_runner(command=["dbt", "build"], env={}, cwd="/tmp/proj", context=context)

    assert len(op._dbt_runner_callbacks) == 1


@pytest.mark.usefixtures("dbt_v1")
def test_run_dbt_runner_event_callback_calls_store_from_log():
    """The registered callback converts an EventMsg to JSON and passes it to store_dbt_resource_status_from_log."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    mock_ti = _MockTI()
    context = {"ti": mock_ti, "run_id": "run-1"}

    fake_json = '{"info": {"name": "NodeFinished"}, "data": {}}'
    fake_event = MagicMock()

    # Patch store_dbt_resource_status_from_log *before* run_dbt_runner so that _make_parse_callable
    # captures the mock through functools.partial, not the real function.
    with (
        patch("cosmos.operators.local.DbtLocalBaseOperator.run_dbt_runner", return_value=MagicMock()),
        patch("cosmos.operators.watcher.store_dbt_resource_status_from_log") as mock_parse,
        patch("google.protobuf.json_format.MessageToJson", return_value=fake_json) as mock_to_json,
    ):
        op.run_dbt_runner(command=["dbt", "build"], env={}, cwd="/tmp/proj", context=context)
        callback = op._dbt_runner_callbacks[0]
        callback(fake_event)

    mock_to_json.assert_called_once_with(fake_event, preserving_proto_field_name=True)
    mock_parse.assert_called_once()
    call_args = mock_parse.call_args
    assert call_args[0][0] == fake_json  # first positional arg is the JSON string
    assert call_args[0][1]["project_dir"] == "/tmp/proj"
    assert call_args[0][1]["context"] is context


@pytest.mark.usefixtures("dbt_v1")
def test_run_dbt_runner_callback_error_fails_producer_after_run(caplog):
    """A callback error must not surface as GenericExceptionOnRun inside dbt; instead it must be
    re-raised after the dbt run so it propagates through execute() and triggers the task_status
    XCom push that signals consumer sensors to check the producer task state."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    context = {"ti": _MockTI(), "run_id": "run-1"}

    def fake_run_dbt_runner(self_inner, command, env, cwd, **kw):
        # Simulate dbt calling the registered callback for one event, as the real runner would.
        for cb in op._dbt_runner_callbacks or []:
            cb(MagicMock())

    with (
        patch("cosmos.operators.local.DbtLocalBaseOperator.run_dbt_runner", fake_run_dbt_runner),
        patch("google.protobuf.json_format.MessageToJson", side_effect=RuntimeError("serialisation error")),
        caplog.at_level(logging.ERROR),
        pytest.raises(RuntimeError, match="serialisation error"),
    ):
        op.run_dbt_runner(command=["dbt", "build"], env={}, cwd="/tmp/proj", context=context)

    assert "Error in dbt event callback" in caplog.text


def _warned_test_event(name: str, with_run_result: bool) -> str:
    node_info = {
        "node_status": "warn",
        "node_name": "not_null_orders_id",
        "unique_id": "test.pkg.not_null_orders_id",
        "resource_type": "test",
    }
    data: dict[str, Any] = {"node_info": node_info}
    if with_run_result:
        data["run_result"] = {"status": "warn", "message": "Got 1 result, configured to warn if != 0"}
        msg = "Finished running node test.pkg.not_null_orders_id"
    else:
        data["status"] = "warn"
        msg = "1 of 1 WARN 1 not_null_orders_id [WARN in 0.05s]"
    return json.dumps({"info": {"name": name, "msg": msg}, "data": data})


@pytest.mark.usefixtures("dbt_v1")
def test_run_dbt_runner_pushes_test_aggregate_only_with_the_run_result_message():
    """DBT_RUNNER emits LogTestResult then NodeFinished for a warned test. No consumer may read the
    progress line from LogTestResult: the aggregate is pushed once, with NodeFinished's message."""
    op = DbtProducerWatcherOperator(
        project_dir=".",
        profile_config=None,
        tests_per_model={"model.pkg.orders": ["test.pkg.not_null_orders_id"]},
    )
    ti = _MockTI()
    context = {"ti": ti, "run_id": "run-1"}
    key = "model__pkg__orders_tests_status"
    seen_after_progress_line: list[Any] = []

    def fake_run_dbt_runner(self_inner, command, env, cwd, **kw):
        callback = op._dbt_runner_callbacks[-1]
        callback(MagicMock())  # LogTestResult
        seen_after_progress_line.append(ti.store.get(key))
        callback(MagicMock())  # NodeFinished

    events = [_warned_test_event("LogTestResult", False), _warned_test_event("NodeFinished", True)]
    with (
        patch("cosmos.operators.local.DbtLocalBaseOperator.run_dbt_runner", fake_run_dbt_runner),
        patch("google.protobuf.json_format.MessageToJson", side_effect=events),
    ):
        op.run_dbt_runner(command=["dbt", "build"], env={}, cwd="/tmp/proj", context=context)

    assert seen_after_progress_line == [None]
    assert ti.store[key]["warned_results"] == ["Got 1 result, configured to warn if != 0"]
    assert op._pending_run_result_models == set()


@pytest.mark.usefixtures("dbt_v1")
def test_run_dbt_runner_flushes_deferred_test_aggregate_when_no_run_result_arrives():
    """If dbt ends without a NodeFinished message, the deferred aggregate is still pushed."""
    op = DbtProducerWatcherOperator(
        project_dir=".",
        profile_config=None,
        tests_per_model={"model.pkg.orders": ["test.pkg.not_null_orders_id"]},
    )
    ti = _MockTI()
    context = {"ti": ti, "run_id": "run-1"}

    def fake_run_dbt_runner(self_inner, command, env, cwd, **kw):
        op._dbt_runner_callbacks[-1](MagicMock())

    with (
        patch("cosmos.operators.local.DbtLocalBaseOperator.run_dbt_runner", fake_run_dbt_runner),
        patch("google.protobuf.json_format.MessageToJson", return_value=_warned_test_event("LogTestResult", False)),
    ):
        op.run_dbt_runner(command=["dbt", "build"], env={}, cwd="/tmp/proj", context=context)

    aggregated = ti.store["model__pkg__orders_tests_status"]
    assert aggregated["status"] == "pass"
    assert aggregated["warned_results"] == ["1 of 1 WARN 1 not_null_orders_id [WARN in 0.05s]"]


def test_make_parse_callable_defers_warned_test_aggregates_only_when_asked():
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)

    assert op._make_parse_callable().keywords["pending_run_result_models"] is None
    deferred = op._make_parse_callable(defer_warned_test_aggregates=True)
    assert deferred.keywords["pending_run_result_models"] is op._pending_run_result_models


MODEL_UNIQUE_ID = "model.jaffle_shop.stg_orders"


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestDbtConsumerWatcherSensor:
    def make_sensor(self, **kwargs):
        extra_context = {"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}}
        kwargs["extra_context"] = extra_context
        sensor = DbtConsumerWatcherSensor(
            task_id="model.my_model",
            project_dir="/tmp/project",
            profile_config=None,
            deferrable=kwargs.pop("deferrable", True),
            **kwargs,
        )

        sensor._get_producer_task_status = MagicMock(return_value=None)
        return sensor

    def make_context(self, ti_mock, *, run_id: str = "test-run", map_index: int = 0):
        return {
            "ti": ti_mock,
            "run_id": run_id,
            "task_instance": MagicMock(map_index=map_index),
        }

    @pytest.mark.skipif(AIRFLOW_VERSION >= Version("3.0.0"), reason="RuntimeTaskInstance path in Airflow >= 3.0")
    @patch("cosmos.operators._watcher.base.AIRFLOW_VERSION", new=Version("2.9.0"))
    def test_get_producer_task_status_airflow2(self):
        sensor = self.make_sensor()
        sensor._get_producer_task_status = DbtConsumerWatcherSensor._get_producer_task_status.__get__(
            sensor, DbtConsumerWatcherSensor
        )
        ti = MagicMock()
        ti.dag_id = "example_dag"
        context = self.make_context(ti, run_id="run_1")

        fetcher = MagicMock(return_value="success")

        with patch("cosmos.operators._watcher.base.build_producer_state_fetcher", return_value=fetcher) as mock_builder:
            status = sensor._get_producer_task_status(context)

        mock_builder.assert_called_once_with(
            airflow_version=Version("2.9.0"),
            dag_id="example_dag",
            run_id="run_1",
            producer_task_id=sensor.producer_task_id,
            logger=ANY,
        )
        fetcher.assert_called_once_with()
        assert status == "success"

    @pytest.mark.skipif(AIRFLOW_VERSION >= Version("3.0.0"), reason="RuntimeTaskInstance path in Airflow >= 3.0")
    @patch("cosmos.operators._watcher.base.AIRFLOW_VERSION", new=Version("2.9.0"))
    def test_get_producer_task_status_airflow2_missing_instance(self):
        sensor = self.make_sensor()
        sensor._get_producer_task_status = DbtConsumerWatcherSensor._get_producer_task_status.__get__(
            sensor, DbtConsumerWatcherSensor
        )
        ti = MagicMock()
        ti.dag_id = "example_dag"
        context = self.make_context(ti, run_id="run_2")

        fetcher = MagicMock(return_value=None)

        with patch("cosmos.operators._watcher.base.build_producer_state_fetcher", return_value=fetcher):
            status = sensor._get_producer_task_status(context)

        fetcher.assert_called_once_with()
        assert status is None

    @pytest.mark.skipif(AIRFLOW_VERSION < Version("3.0.0"), reason="Database lookup path in Airflow < 3.0")
    @patch("cosmos.operators._watcher.base.AIRFLOW_VERSION", new=Version("3.0.0"))
    @patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states")
    def test_get_producer_task_status_airflow3(self, mock_get_task_states):
        sensor = self.make_sensor()
        sensor._get_producer_task_status = DbtConsumerWatcherSensor._get_producer_task_status.__get__(
            sensor, DbtConsumerWatcherSensor
        )
        ti = MagicMock()
        ti.dag_id = "example_dag"
        context = self.make_context(ti, run_id="run_3")

        mock_get_task_states.return_value = {"run_3": {sensor.producer_task_id: "running"}}

        status = sensor._get_producer_task_status(context)

        assert status == "running"
        mock_get_task_states.assert_called_once_with(
            dag_id="example_dag", task_ids=[sensor.producer_task_id], run_ids=["run_3"]
        )

    @pytest.mark.skipif(AIRFLOW_VERSION < Version("3.0.0"), reason="Database lookup path in Airflow < 3.0")
    @patch("cosmos.operators._watcher.base.AIRFLOW_VERSION", new=Version("3.0.0"))
    @patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states")
    def test_get_producer_task_status_airflow3_missing_state(self, mock_get_task_states):
        sensor = self.make_sensor()
        sensor._get_producer_task_status = DbtConsumerWatcherSensor._get_producer_task_status.__get__(
            sensor, DbtConsumerWatcherSensor
        )
        ti = MagicMock()
        ti.dag_id = "example_dag"
        context = self.make_context(ti, run_id="run_3_missing")

        mock_get_task_states.return_value = {"run_3_missing": {}}

        status = sensor._get_producer_task_status(context)

        assert status is None
        mock_get_task_states.assert_called_once_with(
            dag_id="example_dag", task_ids=[sensor.producer_task_id], run_ids=["run_3_missing"]
        )

    @pytest.mark.skipif(AIRFLOW_VERSION < Version("3.0.0"), reason="Database lookup path in Airflow < 3.0")
    @patch("cosmos.operators._watcher.base.AIRFLOW_VERSION", new=Version("3.0.0"))
    def test_get_producer_task_status_airflow3_import_error(self):
        sensor = self.make_sensor()
        sensor._get_producer_task_status = DbtConsumerWatcherSensor._get_producer_task_status.__get__(
            sensor, DbtConsumerWatcherSensor
        )
        ti = MagicMock()
        ti.dag_id = "example_dag"
        context = self.make_context(ti, run_id="run_4")

        with patch("cosmos.operators._watcher.base.build_producer_state_fetcher", return_value=None) as mock_builder:
            status = sensor._get_producer_task_status(context)

        mock_builder.assert_called_once_with(
            airflow_version=Version("3.0.0"),
            dag_id="example_dag",
            run_id="run_4",
            producer_task_id=sensor.producer_task_id,
            logger=ANY,
        )
        assert status is None

    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._log_startup_events")
    def test_poke_status_none(self, mock_startup_events):
        """poke returns False when no status has been written to XCom yet."""
        sensor = self.make_sensor()

        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.return_value = None
        context = self.make_context(ti)

        result = sensor.poke(context)
        assert result is False

    def test_poke_success(self):
        sensor = self.make_sensor()

        ti = MagicMock()
        ti.try_number = 1
        # xcom_pull calls: _log_startup_events=None, _get_node_status=dict, compiled_sql=None, _dbt_event=None
        ti.xcom_pull.side_effect = [None, {"status": "success", "outlet_uris": []}, None, None]
        context = self.make_context(ti)

        result = sensor.poke(context)
        assert result is True

    @patch("cosmos.operators.local.AbstractDbtLocalBase._override_rtif")
    def test_poke_subprocess_mode_extracts_compiled_sql_from_xcom(self, mock_override_rtif):
        """Test that in subprocess mode, poke extracts compiled_sql from per-model XCom key when status is success."""
        sensor = self.make_sensor()
        sensor.invocation_mode = "SUBPROCESS"
        sensor.model_unique_id = MODEL_UNIQUE_ID

        ti = MagicMock()
        ti.try_number = 1
        # xcom_pull calls: _log_startup_events=None, _get_node_status=dict, compiled_sql="SELECT * FROM orders", _dbt_event=None
        ti.xcom_pull.side_effect = [None, {"status": "success", "outlet_uris": []}, "SELECT * FROM orders", None]
        context = self.make_context(ti)

        assert sensor.compiled_sql == ""  # Initially empty
        result = sensor.poke(context)
        assert result is True
        assert sensor.compiled_sql == "SELECT * FROM orders"
        mock_override_rtif.assert_called_once_with(context)

    def test_poke_failure(self):
        """poke raises AirflowException when model status is a failure value."""
        sensor = self.make_sensor()

        ti = MagicMock()
        ti.try_number = 1
        # xcom_pull calls: _log_startup_events=None, _get_node_status=dict, compiled_sql=None, _dbt_event=None
        ti.xcom_pull.side_effect = [None, {"status": "failed", "outlet_uris": []}, None, None]
        context = self.make_context(ti)

        with pytest.raises(AirflowException):
            sensor.poke(context)

    @patch("cosmos.operators.local.AbstractDbtLocalBase.build_and_run_cmd")
    def test_task_retry_fallback_when_producer_terminated(self, mock_build_and_run_cmd):
        """On retry, if the producer has already finished, fall back to running the model locally."""
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "success"
        ti = MagicMock()
        ti.try_number = 2
        ti.xcom_pull.return_value = None
        context = self.make_context(ti)

        sensor.poke(context)
        mock_build_and_run_cmd.assert_called_once()

    @patch("cosmos.operators._watcher.base.get_xcom_val")
    def test_task_retry_keeps_polling_when_producer_still_running(self, mock_get_xcom_val):
        """On retry, if the producer is still running, keep polling instead of launching a duplicate dbt run."""
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "running"
        ti = MagicMock()
        ti.try_number = 2
        # _log_startup_events=None, _get_node_status=None, compiled_sql (skipped), _dbt_event=None
        ti.xcom_pull.return_value = None
        mock_get_xcom_val.return_value = None
        context = self.make_context(ti)

        result = sensor.poke(context)
        assert result is False
        assert sensor.poke_retry_number == 1

    @patch("cosmos.operators._watcher.base._log_dbt_event")
    def test_poke_keeps_polling_when_node_failed_but_producer_running(self, mock_log_dbt_event):
        """#2947: a failed node must not raise (burning a retry) while the producer is still running.
        poke returns False to keep polling, does not fall back yet, and does not re-log the failure
        event (poke runs every interval, so logging here would repeat the ERROR line on each poke)."""
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "running"
        sensor._fallback_to_non_watcher_run = MagicMock()
        ti = MagicMock()
        ti.try_number = 2
        # xcom_pull: _log_startup_events=None, _get_node_status=error dict, compiled_sql=None
        ti.xcom_pull.side_effect = [None, {"status": "error", "outlet_uris": []}, None]
        context = self.make_context(ti)

        result = sensor.poke(context)
        assert result is False
        sensor._fallback_to_non_watcher_run.assert_not_called()
        mock_log_dbt_event.assert_not_called()

    UPSTREAM_SKIP_XCOMS = {
        "model__jaffle_shop__stg_orders_status": {"status": "failed", "outlet_uris": [], "upstream_failure_skip": True},
    }
    REAL_FAILURE_XCOMS = {
        "model__jaffle_shop__stg_orders_status": {"status": "failed", "outlet_uris": []},
        "model__jaffle_shop__stg_orders_dbt_event": {"status": "error"},
    }

    @staticmethod
    def make_xcom_ti(xcoms: dict, try_number: int = 1) -> MagicMock:
        ti = MagicMock()
        ti.try_number = try_number
        ti.xcom_pull.side_effect = lambda *args, key=None, **kwargs: xcoms.get(key)
        return ti

    @pytest.mark.parametrize("producer_state", ["success", "up_for_retry"])
    def test_poke_falls_back_on_first_try_for_upstream_failure_skip(self, producer_state):
        """#3023: dbt never ran a node it skipped for an upstream failure, so build it on try 1 instead of
        raising and waiting one retry_delay for try 2 to fall back."""
        sensor = self.make_sensor(retries=1)
        sensor._get_producer_task_status.return_value = producer_state
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        assert sensor.poke(context) is True
        sensor._fallback_to_non_watcher_run.assert_called_once_with(1, context)
        sensor._get_producer_task_status.assert_called_once()

    @pytest.mark.parametrize("producer_state", ["success", "failed", "skipped"])
    def test_poke_falls_back_on_first_try_for_upstream_failure_skip_without_retries(self, producer_state):
        """#3206: clearing a failed consumer with its downstream tasks starts the downstream tasks on try 1, and
        the producer will not run again. Without retries, building the never-run node now is the only way it runs."""
        sensor = self.make_sensor(retries=0)
        sensor._get_producer_task_status.return_value = producer_state
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        assert sensor.poke(context) is True
        sensor._fallback_to_non_watcher_run.assert_called_once_with(1, context)

    @pytest.mark.parametrize(
        "retries, xcoms, producer_state",
        [
            # dbt ran the node and it failed.
            (0, REAL_FAILURE_XCOMS, "success"),
            (1, REAL_FAILURE_XCOMS, "success"),
            (1, REAL_FAILURE_XCOMS, "up_for_retry"),
            # Only the status XCom marks an upstream-failure skip, not the dbt event.
            (
                1,
                {
                    "model__jaffle_shop__stg_orders_status": {"status": "failed", "outlet_uris": []},
                    "model__jaffle_shop__stg_orders_dbt_event": {"status": "skipped"},
                },
                "success",
            ),
            # The producer state is unknown, so it may still write XComs.
            (1, UPSTREAM_SKIP_XCOMS, None),
        ],
    )
    def test_poke_raises_on_first_try_without_upstream_failure_skip_fallback(self, retries, xcoms, producer_state):
        sensor = self.make_sensor(retries=retries)
        sensor._get_producer_task_status.return_value = producer_state
        sensor._fallback_to_non_watcher_run = MagicMock()
        context = self.make_context(self.make_xcom_ti(xcoms))

        with pytest.raises(AirflowException, match="finished with status 'failed'"):
            sensor.poke(context)
        sensor._fallback_to_non_watcher_run.assert_not_called()

    def test_poke_keeps_polling_upstream_failure_skip_while_producer_running(self):
        sensor = self.make_sensor(retries=1)
        sensor._get_producer_task_status.return_value = "running"
        sensor._fallback_to_non_watcher_run = MagicMock()
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        assert sensor.poke(context) is False
        sensor._fallback_to_non_watcher_run.assert_not_called()

    @patch("cosmos.settings.watcher_dbt_retry_queue", "dbt_retry")
    @pytest.mark.parametrize("producer_state", ["success", "up_for_retry"])
    def test_poke_leaves_upstream_failure_skip_to_the_retry_queue(self, producer_state):
        """The cluster policy moves only retries to watcher_dbt_retry_queue, so try 1 must not run dbt elsewhere."""
        sensor = self.make_sensor(retries=1, queue="dbt_consumer")
        sensor._get_producer_task_status.return_value = producer_state
        sensor._fallback_to_non_watcher_run = MagicMock()
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        with pytest.raises(AirflowException, match="finished with status 'failed'"):
            sensor.poke(context)
        sensor._fallback_to_non_watcher_run.assert_not_called()

    @patch("cosmos.settings.watcher_dbt_retry_queue", "dbt_retry")
    @pytest.mark.parametrize("retries, try_number", [(0, 1), (1, 2)])
    def test_falls_back_off_the_retry_queue_when_no_retry_is_left(self, retries, try_number):
        """#3206: with no retry left to move the task to watcher_dbt_retry_queue, build the never-run node now
        instead of failing it."""
        sensor = self.make_sensor(retries=retries, queue="dbt_consumer")
        ti = self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS, try_number=try_number)

        assert sensor._should_fall_back_for_upstream_failure_skip(ti, upstream_failure_skip=True) is True

    @pytest.mark.skipif(AIRFLOW_VERSION >= Version("3.0.0"), reason="Airflow 3 stores retries=None as 0")
    @patch("cosmos.settings.watcher_dbt_retry_queue", "dbt_retry")
    def test_falls_back_off_the_retry_queue_when_retries_is_none(self):
        """Airflow 2 keeps a None assigned to ``retries`` after construction, for example by a cluster policy."""
        sensor = self.make_sensor(queue="dbt_consumer")
        sensor.retries = None
        ti = self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS, try_number=1)

        assert sensor._should_fall_back_for_upstream_failure_skip(ti, upstream_failure_skip=True) is True

    @patch("cosmos.settings.watcher_dbt_retry_queue", "dbt_retry")
    @pytest.mark.parametrize("producer_state", ["success", "up_for_retry"])
    def test_poke_falls_back_on_first_try_when_already_on_the_retry_queue(self, producer_state):
        sensor = self.make_sensor(retries=1, queue="dbt_retry")
        sensor._get_producer_task_status.return_value = producer_state
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        assert sensor.poke(context) is True
        sensor._fallback_to_non_watcher_run.assert_called_once_with(1, context)

    def test_fallback_to_non_watcher_run(self):
        """When the producer hasn't published its flags to XCom, fall back to this consumer's own."""
        sensor = self.make_sensor()
        sensor.add_cmd_flags = MagicMock(return_value=["--full-refresh"])
        ti = MagicMock()
        ti.xcom_pull.return_value = None
        context = self.make_context(ti)
        sensor.build_and_run_cmd = MagicMock()

        result = sensor._fallback_to_non_watcher_run(2, context)

        assert result is True
        sensor.build_and_run_cmd.assert_called_once()
        args, kwargs = sensor.build_and_run_cmd.call_args
        assert "--full-refresh" in kwargs["cmd_flags"]
        assert DbtNode.get_resource_name_from_unique_id(MODEL_UNIQUE_ID) in kwargs["cmd_flags"]

    @patch("cosmos.operators._watcher.base.get_xcom_val")
    def test_fallback_prefers_producer_published_flags(self, mock_get_xcom_val):
        """Regression for #2908 / setup_operator_args: the producer's own rendered flags (published to
        XCom as it starts) must win over this consumer's own ``add_cmd_flags()`` -- e.g. when the
        producer is given ``full_refresh=True`` only via ``ExecutionConfig.setup_operator_args`` while
        the consumer's own ``full_refresh`` is left at its default of ``False``.
        """
        sensor = self.make_sensor(full_refresh=False)
        sensor.add_cmd_flags = MagicMock(return_value=[])
        mock_get_xcom_val.return_value = ["--full-refresh"]
        context = self.make_context(MagicMock())
        sensor.build_and_run_cmd = MagicMock()

        sensor._fallback_to_non_watcher_run(2, context)

        cmd_flags = sensor.build_and_run_cmd.call_args.kwargs["cmd_flags"]
        assert "--full-refresh" in cmd_flags
        mock_get_xcom_val.assert_called_once_with(context["ti"], sensor.producer_task_id, _PRODUCER_CMD_FLAGS_XCOM_KEY)

    def test_fallback_uses_own_rendered_full_refresh_when_producer_xcom_missing(self):
        """Regression for #2908: when the producer never published its flags (e.g. it errored before
        reaching that point), fall back to this consumer's own (already-rendered) ``add_cmd_flags()``
        instead of silently dropping a templated ``full_refresh`` (e.g. ``"{{ params.full_refresh }}"``).
        """
        sensor = self.make_sensor(full_refresh=True)
        ti = MagicMock()
        ti.xcom_pull.return_value = None
        context = self.make_context(ti)
        sensor.build_and_run_cmd = MagicMock()

        sensor._fallback_to_non_watcher_run(2, context)

        cmd_flags = sensor.build_and_run_cmd.call_args.kwargs["cmd_flags"]
        assert "--full-refresh" in cmd_flags

    def test_fallback_strips_producer_log_format_by_default(self):
        """Producer's ``--log-format json`` (internal, used for event-stream parsing) must not leak into
        the consumer's user-facing retry dbt command when the user hasn't asked for JSON.
        """
        sensor = self.make_sensor()
        ti = MagicMock()
        ti.xcom_pull.return_value = ["--log-format", "json"]
        context = self.make_context(ti)
        sensor.build_and_run_cmd = MagicMock()

        sensor._fallback_to_non_watcher_run(2, context)

        cmd_flags = sensor.build_and_run_cmd.call_args.kwargs["cmd_flags"]
        assert "--log-format" not in cmd_flags
        assert "json" not in cmd_flags

    def test_fallback_preserves_user_dbt_cmd_flags_opt_in_to_json(self):
        """User opt-in path: ``operator_args={"dbt_cmd_flags": ["--log-format", "json"]}`` reaches the
        consumer as ``self.dbt_cmd_flags``. ``build_cmd`` (inside ``build_and_run_cmd``) auto-appends
        ``self.dbt_cmd_flags`` to whatever ``cmd_flags`` we pass, so this path keeps working through
        normal extension — no special handling in ``_fallback_to_non_watcher_run`` needed. The fallback's
        ``cmd_flags`` payload itself should remain free of ``--log-format`` because that's stripped from
        the producer's flags; ``self.dbt_cmd_flags`` is preserved for ``build_cmd`` to pick up.
        """
        sensor = self.make_sensor(dbt_cmd_flags=["--log-format", "json"])
        ti = MagicMock()
        ti.xcom_pull.return_value = ["--log-format", "json"]
        context = self.make_context(ti)
        sensor.build_and_run_cmd = MagicMock()

        sensor._fallback_to_non_watcher_run(2, context)

        cmd_flags = sensor.build_and_run_cmd.call_args.kwargs["cmd_flags"]
        assert "--log-format" not in cmd_flags  # appended later by build_cmd from self.dbt_cmd_flags
        assert sensor.dbt_cmd_flags == ["--log-format", "json"]

    def test_fallback_selector_preserves_version_suffix(self):
        """For versioned dbt models (e.g. ``model.pkg.my_model.v1``) the selector must keep the version suffix."""
        sensor = self.make_sensor()
        sensor.model_unique_id = "model.jaffle_shop.stg_orders.v1"
        ti = MagicMock()
        ti.xcom_pull.return_value = []
        context = self.make_context(ti)
        sensor.build_and_run_cmd = MagicMock()

        sensor._fallback_to_non_watcher_run(2, context)

        kwargs = sensor.build_and_run_cmd.call_args.kwargs
        assert kwargs["cmd_flags"] == ["--select", "stg_orders.v1"]

    def test_filter_flags(self):
        flags = ["--select", "model", "--exclude", "other", "--log-format", "json", "--threads", "2"]
        expected = ["--threads", "2"]

        result = DbtConsumerWatcherSensor._filter_flags(flags)

        assert result == expected

    def test_filter_flags_strips_log_format_when_first(self):
        """--log-format at the start of the producer's flags is stripped along with its value."""
        flags = ["--log-format", "json", "--threads", "2"]
        result = DbtConsumerWatcherSensor._filter_flags(flags)
        assert result == ["--threads", "2"]

    @patch("cosmos.operators._watcher.base.get_xcom_val")
    def test_producer_state_failed(self, mock_get_xcom_val):
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "failed"
        ti = MagicMock()
        ti.try_number = 1
        sensor.poke_retry_number = 1
        mock_get_xcom_val.return_value = None
        # _log_startup_events still calls ti.xcom_pull directly
        ti.xcom_pull.return_value = None

        context = self.make_context(ti)

        with pytest.raises(
            AirflowException,
            match="The dbt build command failed in producer task. Please check the log of task dbt_producer_watcher for details.",
        ):
            sensor.poke(context)

    @patch("cosmos.operators.watcher.DbtConsumerWatcherSensor._fallback_to_non_watcher_run")
    @patch("cosmos.operators._watcher.base.get_xcom_val")
    def test_producer_state_does_not_fail_if_previously_upstream_failed(
        self, mock_get_xcom_val, mock_fallback_to_non_watcher_run
    ):
        """
        Attempt to run the task using ExecutionMode.LOCAL if State.UPSTREAM_FAILED happens.
        More details: https://github.com/astronomer/astronomer-cosmos/pull/2062
        """
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "failed"
        ti = MagicMock()
        ti.try_number = 1
        sensor.poke_retry_number = 0
        mock_get_xcom_val.return_value = None
        # _log_startup_events still calls ti.xcom_pull directly
        ti.xcom_pull.return_value = None

        context = self.make_context(ti)

        sensor.poke(context)
        mock_fallback_to_non_watcher_run.assert_called_once()

    @patch("cosmos.operators.watcher.DbtConsumerWatcherSensor.poke")
    def test_sensor_deferred(self, mock_poke):
        mock_poke.return_value = False
        sensor = self.make_sensor()
        context = {"run_id": "run_id", "task_instance": Mock()}
        with pytest.raises(TaskDeferred) as exc:
            sensor.execute(context)

        assert isinstance(exc.value.trigger, WatcherTrigger), "Trigger is not a WatcherTrigger"

    @patch("cosmos.operators.watcher.DbtConsumerWatcherSensor.poke")
    def test_sensor_not_deferred(self, mock_poke):
        sensor = self.make_sensor()
        sensor.deferrable = False
        context = {"run_id": "run_id", "task_instance": Mock()}
        sensor.execute(context=context)
        mock_poke.assert_called_once()

    @patch("cosmos.operators.watcher.DbtConsumerWatcherSensor.poke")
    def test_deferrable_false_via_constructor_does_not_defer(self, mock_poke):
        """operator_args={'deferrable': False} is respected: sensor created with deferrable=False does not defer."""
        mock_poke.return_value = True
        sensor = self.make_sensor(deferrable=False)
        assert sensor.deferrable is False
        context = {"run_id": "run_id", "task_instance": Mock()}
        sensor.execute(context=context)
        mock_poke.assert_called_once()
        # No TaskDeferred raised: sensor ran synchronously and completed

    @pytest.mark.parametrize(
        "mock_event",
        [
            {"status": "failed", "reason": WatcherEventReason.NODE_FAILED},
            {"status": "failed", "reason": WatcherEventReason.PRODUCER_FAILED},
            {"status": "success"},
        ],
    )
    def test_execute_complete(self, mock_event):
        sensor = self.make_sensor()
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.return_value = None
        context = self.make_context(ti)
        if mock_event.get("status") == "failed":
            with pytest.raises(AirflowException):
                sensor.execute_complete(context=context, event=mock_event)
        else:
            assert sensor.execute_complete(context=context, event=mock_event) is None

    @pytest.mark.parametrize("producer_state", ["success", "up_for_retry"])
    def test_execute_complete_falls_back_for_upstream_failure_skip(self, producer_state):
        """#3023: a deferred consumer of a node dbt skipped for an upstream failure builds it instead of raising."""
        sensor = self.make_sensor(retries=1)
        sensor._get_producer_task_status.return_value = producer_state
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.REAL_FAILURE_XCOMS))

        sensor.execute_complete(
            context=context,
            event={"status": "failed", "reason": WatcherEventReason.NODE_FAILED, "upstream_failure_skip": True},
        )

        sensor._fallback_to_non_watcher_run.assert_called_once_with(1, context)

    def test_execute_complete_falls_back_for_upstream_failure_skip_without_retries(self):
        """#3206: a cleared, deferred downstream consumer without retries builds the never-run node instead of raising."""
        sensor = self.make_sensor(retries=0)
        sensor._get_producer_task_status.return_value = "failed"
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        sensor.execute_complete(
            context=context,
            event={"status": "failed", "reason": WatcherEventReason.NODE_FAILED, "upstream_failure_skip": True},
        )

        sensor._fallback_to_non_watcher_run.assert_called_once_with(1, context)

    @pytest.mark.parametrize("producer_state_at_resume", ["scheduled", "queued", "running"])
    def test_execute_complete_falls_back_when_producer_retry_starts_before_resume(self, producer_state_at_resume):
        """The trigger saw the producer awaiting retry, so its retry starting before the consumer resumes changes nothing."""
        sensor = self.make_sensor(retries=0)
        sensor._get_producer_task_status.return_value = producer_state_at_resume
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        sensor.execute_complete(
            context=context,
            event={
                "status": "failed",
                "reason": WatcherEventReason.NODE_FAILED,
                "upstream_failure_skip": True,
                "producer_state": "up_for_retry",
            },
        )

        sensor._fallback_to_non_watcher_run.assert_called_once_with(1, context)

    @pytest.mark.parametrize("producer_state", ["failed", "success", "skipped", "up_for_retry"])
    def test_execute_complete_runs_dbt_on_a_retry_when_the_node_failed(self, producer_state):
        """A retry that deferred while the producer was running runs dbt once the producer stops, as poke does."""
        sensor = self.make_sensor(retries=1)
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.REAL_FAILURE_XCOMS, try_number=2))

        sensor.execute_complete(
            context=context,
            event={"status": "failed", "reason": WatcherEventReason.NODE_FAILED, "producer_state": producer_state},
        )

        sensor._fallback_to_non_watcher_run.assert_called_once_with(2, context)

    def test_execute_complete_raises_on_a_retry_when_the_producer_is_still_running(self):
        sensor = self.make_sensor(retries=1)
        sensor._get_producer_task_status.return_value = "running"
        sensor._fallback_to_non_watcher_run = MagicMock()
        context = self.make_context(self.make_xcom_ti(self.REAL_FAILURE_XCOMS, try_number=2))

        with pytest.raises(AirflowException, match="failed. Review the producer task"):
            sensor.execute_complete(
                context=context, event={"status": "failed", "reason": WatcherEventReason.NODE_FAILED}
            )
        sensor._fallback_to_non_watcher_run.assert_not_called()

    @pytest.mark.parametrize("producer_state", ["failed", "up_for_retry"])
    def test_execute_complete_runs_dbt_on_a_retry_when_the_event_has_no_producer_state(self, producer_state):
        sensor = self.make_sensor(retries=1)
        sensor._get_producer_task_status.return_value = producer_state
        sensor._fallback_to_non_watcher_run = MagicMock(return_value=True)
        context = self.make_context(self.make_xcom_ti(self.REAL_FAILURE_XCOMS, try_number=2))

        sensor.execute_complete(context=context, event={"status": "failed", "reason": WatcherEventReason.NODE_FAILED})

        sensor._fallback_to_non_watcher_run.assert_called_once_with(2, context)

    @pytest.mark.parametrize(
        "retries, event",
        [
            (0, {"status": "failed", "reason": WatcherEventReason.NODE_FAILED}),
            (1, {"status": "failed", "reason": WatcherEventReason.NODE_FAILED}),
        ],
    )
    def test_execute_complete_raises_node_failed_without_upstream_failure_skip_fallback(self, retries, event):
        sensor = self.make_sensor(retries=retries)
        sensor._get_producer_task_status.return_value = "success"
        sensor._fallback_to_non_watcher_run = MagicMock()
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))

        with pytest.raises(AirflowException, match="failed. Review the producer task"):
            sensor.execute_complete(context=context, event=event)
        sensor._fallback_to_non_watcher_run.assert_not_called()
        sensor._get_producer_task_status.assert_not_called()

    def test_execute_complete_upstream_skip_respects_retries_and_queue(self):
        sensor = self.make_sensor(retries=1, queue="dbt_consumer")
        sensor._get_producer_task_status.return_value = "up_for_retry"
        sensor._fallback_to_non_watcher_run = MagicMock()
        context = self.make_context(self.make_xcom_ti(self.UPSTREAM_SKIP_XCOMS))
        event = {"status": "failed", "reason": WatcherEventReason.NODE_FAILED, "upstream_failure_skip": True}

        with patch("cosmos.settings.watcher_dbt_retry_queue", "dbt_retry"):
            with pytest.raises(AirflowException, match="failed. Review the producer task"):
                sensor.execute_complete(context=context, event=event)
        sensor._fallback_to_non_watcher_run.assert_not_called()

    @patch("cosmos.operators.local.AbstractDbtLocalBase._override_rtif")
    def test_execute_complete_extracts_compiled_sql(self, mock_override_rtif):
        """Test that execute_complete extracts compiled_sql from the event and sets it on the sensor."""
        sensor = self.make_sensor()
        context = {"ti": MagicMock()}

        assert sensor.compiled_sql == ""  # Initially empty

        event = {"status": "success", "compiled_sql": "SELECT * FROM orders WHERE status = 'active'"}
        sensor.execute_complete(context=context, event=event)

        assert sensor.compiled_sql == "SELECT * FROM orders WHERE status = 'active'"
        mock_override_rtif.assert_called_once_with(context)

    def test_execute_complete_handles_missing_compiled_sql(self):
        """Test that execute_complete handles events without compiled_sql gracefully."""
        sensor = self.make_sensor()
        context = {"ti": MagicMock()}

        assert sensor.compiled_sql == ""  # Initially empty

        event = {"status": "success"}  # No compiled_sql in event
        sensor.execute_complete(context=context, event=event)

        assert sensor.compiled_sql == ""  # Should remain empty

    @patch("cosmos.operators._watcher.base.settings")
    def test_execute_debug_mode_tracks_memory_on_success(self, mock_settings):
        """Memory tracking is started and stopped when poke() returns True (task completes without deferral)."""
        mock_settings.enable_debug_mode = True
        sensor = self.make_sensor()
        ti = MagicMock()
        context = self.make_context(ti)

        with (
            patch("cosmos.debug.start_memory_tracking") as mock_start,
            patch("cosmos.debug.stop_memory_tracking") as mock_stop,
            patch.object(sensor, "poke", return_value=True),
        ):
            sensor.execute(context=context)

        mock_start.assert_called_once_with(context)
        mock_stop.assert_called_once_with(context)

    @patch("cosmos.operators._watcher.base.settings")
    def test_execute_debug_mode_tracks_memory_on_defer(self, mock_settings):
        """Memory tracking is started and stopped even when the task defers (TaskDeferred is BaseException)."""
        mock_settings.enable_debug_mode = True
        sensor = self.make_sensor(deferrable=True)
        ti = MagicMock()
        context = self.make_context(ti)

        with (
            patch("cosmos.debug.start_memory_tracking") as mock_start,
            patch("cosmos.debug.stop_memory_tracking") as mock_stop,
            patch.object(sensor, "poke", return_value=False),
            pytest.raises(TaskDeferred),
        ):
            sensor.execute(context=context)

        mock_start.assert_called_once_with(context)
        mock_stop.assert_called_once_with(context)

    @patch("cosmos.operators._watcher.base.settings")
    def test_execute_debug_mode_tracks_memory_non_deferrable(self, mock_settings):
        """Memory tracking is started and stopped on the non-deferrable path (super().execute() loop)."""
        mock_settings.enable_debug_mode = True
        sensor = self.make_sensor(deferrable=False)
        ti = MagicMock()
        context = self.make_context(ti)

        with (
            patch("cosmos.debug.start_memory_tracking") as mock_start,
            patch("cosmos.debug.stop_memory_tracking") as mock_stop,
            patch("cosmos.operators._watcher.base.BaseSensorOperator.execute") as mock_super_execute,
        ):
            sensor.execute(context=context)

        mock_super_execute.assert_called_once_with(context)
        mock_start.assert_called_once_with(context)
        mock_stop.assert_called_once_with(context)


class TestDbtBuildWatcherOperator:
    def test_dbt_build_watcher_operator_raises_not_implemented_error(self):
        expected_message = (
            "`ExecutionMode.WATCHER` does not expose a DbtBuild operator, "
            "since the build command is executed by the producer task."
        )

        with pytest.raises(NotImplementedError, match=expected_message):
            DbtBuildWatcherOperator()


class TestWatcherTrigger:
    """Tests for WatcherTrigger compiled_sql extraction."""

    def make_trigger(self):
        return WatcherTrigger(
            model_unique_id="model.pkg.my_model",
            producer_task_id="dbt_producer_watcher",
            dag_id="test_dag",
            run_id="test_run",
            map_index=None,
            poke_interval=1.0,
        )

    @pytest.mark.asyncio
    async def test_parse_dbt_node_status_and_compiled_sql_subprocess_mode(self):
        """Test that compiled_sql is extracted from XCom in subprocess mode."""
        trigger = self.make_trigger()

        async def mock_get_xcom_val(key):
            if key == "model__pkg__my_model_status":
                return {"status": "success", "outlet_uris": []}
            elif key == "model__pkg__my_model_compiled_sql":
                return "SELECT * FROM orders"
            return None

        trigger.get_xcom_val = mock_get_xcom_val

        status, compiled_sql = await trigger._parse_dbt_node_status_and_compiled_sql()

        assert status == "success"
        assert compiled_sql == "SELECT * FROM orders"

    @pytest.mark.asyncio
    async def test_parse_dbt_node_status_and_compiled_sql_subprocess_no_compiled_sql(self):
        """Test that missing compiled_sql is handled gracefully in subprocess mode."""
        trigger = self.make_trigger()

        async def mock_get_xcom_val(key):
            if key == "model__pkg__my_model_status":
                return {"status": "success", "outlet_uris": []}
            return None

        trigger.get_xcom_val = mock_get_xcom_val

        status, compiled_sql = await trigger._parse_dbt_node_status_and_compiled_sql()

        assert status == "success"
        assert compiled_sql is None

    @pytest.mark.asyncio
    async def test_log_startup_events_returns_when_events_available(self, caplog):
        """Test that _log_startup_events returns once dbt_startup_events is available and logs."""
        trigger = self.make_trigger()
        events = [
            {"name": "MainReportVersion", "msg": "Running with dbt=1.10.0", "ts": "2025-01-01T12:00:00Z"},
            {"name": "AdapterRegistered", "msg": "Registered adapter: postgres=1.10.0", "ts": "2025-01-01T12:00:01Z"},
        ]
        call_count = 0

        async def mock_get_xcom_val(key):
            nonlocal call_count
            call_count += 1
            if key == _DBT_STARTUP_EVENTS_XCOM_KEY:
                return events
            return None

        async def mock_producer_running():
            return None  # not failed

        trigger.get_xcom_val = mock_get_xcom_val
        trigger._get_producer_task_status = mock_producer_running

        with caplog.at_level(logging.INFO):
            await trigger._log_startup_events()

        assert "Running with dbt=1.10.0" in caplog.text
        assert "Registered adapter: postgres=1.10.0" in caplog.text
        assert call_count >= 1

    @pytest.mark.asyncio
    async def test_wait_and_log_startup_events_returns_when_producer_failed(self):
        """Test that _log_startup_events returns without blocking when producer task failed."""
        trigger = self.make_trigger()
        call_count = 0

        async def mock_get_xcom_val(key):
            nonlocal call_count
            call_count += 1
            return None  # no events yet

        async def mock_producer_failed():
            return "failed"

        trigger.get_xcom_val = mock_get_xcom_val
        trigger._get_producer_task_status = mock_producer_failed

        await trigger._log_startup_events()

        assert call_count >= 1


@pytest.mark.integration
def test_dbt_dag_with_watcher(caplog):
    """
    Run a DbtDag using `ExecutionMode.WATCHER`.
    Confirm the right amount of tasks is created and that tasks are in the expected topological order.
    Confirm that the producer watcher task is created and that it is the parent of the root dbt nodes.
    """
    caplog.set_level(logging.INFO, logger="cosmos.operators._watcher.base")

    watcher_dag = DbtDag(
        project_config=project_config,
        profile_config=profile_config,
        start_date=datetime(2023, 1, 1),
        dag_id="watcher_dag",
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER,
        ),
        render_config=RenderConfig(emit_datasets=False),
        operator_args={"trigger_rule": "all_success", "execution_timeout": timedelta(seconds=120)},
    )
    outcome = new_test_dag(watcher_dag)
    assert outcome.state == DagRunState.SUCCESS

    assert len(watcher_dag.dbt_graph.filtered_nodes) == 23

    assert len(watcher_dag.task_dict) == 14
    tasks_names = [task.task_id for task in watcher_dag.topological_sort()]
    expected_task_names = [
        "dbt_producer_watcher",
        "raw_customers_seed",
        "raw_orders_seed",
        "raw_payments_seed",
        "stg_customers.run",
        "stg_customers.test",
        "stg_orders.run",
        "stg_orders.test",
        "stg_payments.run",
        "stg_payments.test",
        "customers.run",
        "customers.test",
        "orders.run",
        "orders.test",
    ]
    assert tasks_names == expected_task_names

    assert isinstance(watcher_dag.task_dict["dbt_producer_watcher"], DbtProducerWatcherOperator)
    assert isinstance(watcher_dag.task_dict["raw_customers_seed"], DbtSeedWatcherOperator)
    assert isinstance(watcher_dag.task_dict["raw_orders_seed"], DbtSeedWatcherOperator)
    assert isinstance(watcher_dag.task_dict["raw_payments_seed"], DbtSeedWatcherOperator)
    assert isinstance(watcher_dag.task_dict["stg_customers.run"], DbtRunWatcherOperator)
    assert isinstance(watcher_dag.task_dict["stg_orders.run"], DbtRunWatcherOperator)
    assert isinstance(watcher_dag.task_dict["stg_payments.run"], DbtRunWatcherOperator)
    assert isinstance(watcher_dag.task_dict["customers.run"], DbtRunWatcherOperator)
    assert isinstance(watcher_dag.task_dict["orders.run"], DbtRunWatcherOperator)
    assert isinstance(watcher_dag.task_dict["stg_customers.test"], DbtTestWatcherOperator)
    assert isinstance(watcher_dag.task_dict["stg_orders.test"], DbtTestWatcherOperator)
    assert isinstance(watcher_dag.task_dict["stg_payments.test"], DbtTestWatcherOperator)
    assert isinstance(watcher_dag.task_dict["customers.test"], DbtTestWatcherOperator)
    assert isinstance(watcher_dag.task_dict["orders.test"], DbtTestWatcherOperator)

    assert watcher_dag.task_dict["dbt_producer_watcher"].downstream_task_ids == {
        "raw_payments_seed",
        "raw_orders_seed",
        "raw_customers_seed",
    }

    assert (
        '''"node_status": "success", "resource_type": "seed", "unique_id": "seed.jaffle_shop.raw_orders"'''
        not in caplog.text
    )

    # dbt 2 (dbt-oss) prints plain text such as "Succeeded seed <dataset>.raw_orders (table)" to stdout and does not
    # produce the "OK loaded seed file" event that Cosmos re-logs for dbt 1.x, so each dbt version has its own message.
    # dbt prints the schema before the table: "public" on Postgres, the dataset on BigQuery.
    if is_dbt_v2():
        log_message = re.compile(r"Succeeded seed\s+\S+\.raw_orders")
    else:
        log_message = re.compile(r"OK loaded seed file \S+\.raw_orders")
    assert log_message.search(caplog.text)

    # Verify that log messages are not duplicated (each dbt message should appear only once)
    message_count = sum(1 for record in caplog.records if log_message.search(record.message))
    assert (
        message_count == 1
    ), f"Expected '{log_message.pattern}' to be logged exactly once, but found {message_count} times"


@pytest.mark.integration
def test_dbt_dag_with_watcher_and_group_nodes_by_folder(capsys):
    """
    Run a DbtDag using ExecutionMode.WATCHER with RenderConfig(group_nodes_by_folder=True)
    and TestBehavior.AFTER_ALL (mirrors multi_folder_grouped_watcher_dag from dev/dags).
    """
    watcher_dag = DbtDag(
        project_config=ProjectConfig(dbt_project_path=MULTI_FOLDER_DBT_PROJ_DIR),
        profile_config=profile_config,
        execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
        render_config=RenderConfig(
            group_nodes_by_folder=True,
            test_behavior=TestBehavior.AFTER_ALL,
            emit_datasets=False,
        ),
        operator_args={
            "install_deps": True,
            "trigger_rule": "all_success",
            "execution_timeout": timedelta(seconds=120),
        },
        start_date=datetime(2024, 1, 1),
        dag_id="multi_folder_grouped_watcher_dag",
        default_args={"retries": 0},
    )
    outcome = new_test_dag(watcher_dag)
    assert outcome.state == DagRunState.SUCCESS

    assert len(watcher_dag.dbt_graph.filtered_nodes) == 6  # 3 seeds + 3 models
    task_ids = set(watcher_dag.task_dict)
    # 1 producer + 3 seeds + 3 model runs + 1 after_all test = 8
    assert len(task_ids) == 8
    assert "dbt_producer_watcher" in task_ids
    assert "seeds.seeds_a.products_seed" in task_ids
    assert "seeds.seeds_b.regions_seed" in task_ids
    assert "seeds.seeds_b.region_managers_seed" in task_ids
    assert "models.models_a.stg_products_run" in task_ids
    assert "models.models_a.dim_products_run" in task_ids
    assert "models.models_b.stg_regions_run" in task_ids
    assert "multi_folder_test" in task_ids

    assert isinstance(watcher_dag.task_dict["dbt_producer_watcher"], DbtProducerWatcherOperator)
    assert isinstance(watcher_dag.task_dict["seeds.seeds_a.products_seed"], DbtSeedWatcherOperator)
    assert isinstance(watcher_dag.task_dict["models.models_a.stg_products_run"], DbtRunWatcherOperator)

    # AFTER_ALL test task is rendered as DbtTestLocalOperator, not DbtTestWatcherOperator
    from cosmos.operators.local import DbtTestLocalOperator

    assert isinstance(watcher_dag.task_dict["multi_folder_test"], DbtTestLocalOperator)

    # Check dependencies
    assert watcher_dag.task_dict["dbt_producer_watcher"].downstream_task_ids == {
        "seeds.seeds_b.regions_seed",
        "seeds.seeds_a.products_seed",
        "seeds.seeds_b.region_managers_seed",
    }
    assert watcher_dag.task_dict["seeds.seeds_a.products_seed"].downstream_task_ids == {
        "models.models_a.stg_products_run"
    }
    assert watcher_dag.task_dict["seeds.seeds_b.regions_seed"].downstream_task_ids == {
        "models.models_b.stg_regions_run"
    }
    assert watcher_dag.task_dict["seeds.seeds_b.region_managers_seed"].downstream_task_ids == {
        "models.models_b.stg_regions_run"
    }


@pytest.mark.skipif(AIRFLOW_VERSION < Version("2.7"), reason="Airflow did not have dag.test() until the 2.6 release")
@pytest.mark.integration
def test_dbt_dag_with_watcher_and_subprocess(caplog):
    """
    Run a DbtDag using `ExecutionMode.WATCHER`.
    Confirm the right amount of tasks is created and that tasks are in the expected topological order.
    Confirm that the producer watcher task is created and that it is the parent of the root dbt nodes.
    """
    watcher_dag = DbtDag(
        project_config=project_config,
        profile_config=profile_config,
        start_date=datetime(2023, 1, 1),
        dag_id="watcher_dag_with_subprocess",
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_executable_path=DBT_EXECUTABLE_PATH,
        ),
        render_config=RenderConfig(emit_datasets=False, select=["raw_orders"], test_behavior=TestBehavior.AFTER_ALL),
        operator_args={"trigger_rule": "all_success", "execution_timeout": timedelta(seconds=120)},
    )
    dag_run = new_test_dag(watcher_dag)
    assert dag_run.state == DagRunState.SUCCESS

    assert len(watcher_dag.dbt_graph.filtered_nodes) == 1

    assert len(watcher_dag.task_dict) == 3
    tasks_names = [task.task_id for task in watcher_dag.topological_sort()]
    expected_task_names = ["dbt_producer_watcher", "raw_orders_seed", "jaffle_shop_test"]
    assert tasks_names == expected_task_names
    # Confirm that the dbt command was successfully run using the given dbt executable path:
    assert "venv-subprocess/bin/dbt'), 'build'" in caplog.text
    # Confirm that the seed was successfully run and the log output was JSON:
    assert (
        '''"node_status": "success", "resource_type": "seed", "unique_id": "seed.jaffle_shop.raw_orders"'''
        not in caplog.text
    )

    # dbt prints the schema before the table: "public" on Postgres, the dataset on BigQuery.
    log_message = re.compile(r"OK loaded seed file \S+\.raw_orders")
    assert log_message.search(caplog.text)

    # Verify that log messages are not duplicated (each dbt message should appear only once)
    message_count = sum(1 for record in caplog.records if log_message.search(record.message))
    assert (
        message_count == 1
    ), f"Expected '{log_message.pattern}' to be logged exactly once, but found {message_count} times"


# Airflow 3.0.0 hangs indefinitely, while Airflow 3.0.6 fails due to this Airflow bug:
# https://github.com/apache/airflow/issues/51816
@pytest.mark.skipif(
    AIRFLOW_VERSION == Version("3.0"),
    reason="Airflow hangs in these versions when trying to fetch XCom from the triggerer when using dags.test()",
)
@pytest.mark.integration
def test_dbt_dag_with_watcher_and_empty_model(caplog):
    """
    Run a DbtDag using `ExecutionMode.WATCHER` and a dbt project with an empty model. This was a situation observed by an Astronomer customer.
    Confirm the right amount of tasks is created and that tasks are in the expected topological order.
    Confirm that the producer watcher task is created and that it is the parent of the root dbt nodes.
    """
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECT_WITH_EMPTY_MODEL_PATH,
    )
    # There are two dbt projects defined in this folder.
    # When we run `dbt ls`, we can see this:
    #
    # 10:32:30  Found 2 models, 464 macros
    # micro_dbt_project.add_row
    # micro_dbt_project.empty_model
    #
    # However, during `dbt build`, dbt skips running the empty model, and only runs the add_row model:
    # (the output below is from dbt 1.11; dbt 2 lists only add_row, so Cosmos renders no task for the empty model)
    #
    # 10:29:03  Running with dbt=1.11.2
    # 10:29:03  Registered adapter: postgres=1.10.0
    # 10:29:03  Found 2 models, 464 macros
    # 10:29:03
    # 10:29:03  Concurrency: 4 threads (target='dev')
    # 10:29:03
    # 10:29:03  1 of 1 START sql view model public.add_row ..................................... [RUN]
    # 10:29:03  1 of 1 OK created sql view model public.add_row ................................ [CREATE VIEW in 0.06s]
    # 10:29:03
    # 10:29:03  Finished running 1 view model in 0 hours 0 minutes and 0.19 seconds (0.19s).
    # 10:29:03
    # 10:29:03  Completed successfully
    # 10:29:03
    # 10:29:03  Done. PASS=1 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=1

    caplog.set_level(logging.DEBUG, logger="cosmos.operators._watcher.base")

    watcher_dag = DbtDag(
        project_config=project_config,
        profile_config=profile_config,
        start_date=datetime(2023, 1, 1),
        dag_id="watcher_dag_empty_model",
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER,
        ),
        render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.NONE),
        operator_args={
            "trigger_rule": "all_success",
            "execution_timeout": timedelta(seconds=10),
        },
        dagrun_timeout=timedelta(seconds=30),
    )
    outcome = new_test_dag(watcher_dag)
    assert outcome.state == DagRunState.SUCCESS

    # dbt 2 does not list the empty model in `dbt ls` (nor can it be selected), so Cosmos renders only add_row.
    # The dbt build runs add_row in both cases and never reports the empty model.
    expected_task_names = ["dbt_producer_watcher", "add_row_run"]
    if not is_dbt_v2():
        expected_task_names.append("empty_model_run")
    expected_models = len(expected_task_names) - 1

    assert len(watcher_dag.dbt_graph.filtered_nodes) == expected_models

    assert len(watcher_dag.task_dict) == len(expected_task_names)
    tasks_names = [task.task_id for task in watcher_dag.topological_sort()]
    assert tasks_names == expected_task_names

    assert isinstance(watcher_dag.task_dict["dbt_producer_watcher"], DbtProducerWatcherOperator)
    assert isinstance(watcher_dag.task_dict["add_row_run"], DbtRunWatcherOperator)
    assert watcher_dag.task_dict["dbt_producer_watcher"].downstream_task_ids == set(expected_task_names[1:])

    assert f"Total filtered nodes: {expected_models}" in caplog.text
    assert "Finished running node model.micro_dbt_project.add_row" in caplog.text
    assert "Finished running node model.micro_dbt_project.empty_model_run" not in caplog.text
    if is_dbt_v2():
        assert "was skipped by the dbt command" not in caplog.text
    else:
        assert isinstance(watcher_dag.task_dict["empty_model_run"], DbtRunWatcherOperator)
        assert "Model 'model.micro_dbt_project.empty_model' was skipped by the dbt command" in caplog.text


@pytest.mark.integration
def test_dbt_task_group_with_watcher():
    """
    Create an Airflow DAG that uses a DbtTaskGroup with `ExecutionMode.WATCHER`.
    Confirm the right amount of tasks is created and that tasks are in the expected topological order.
    Confirm that the producer watcher task is created and that it is the parent of the root dbt nodes.
    """
    from airflow import DAG

    try:
        from airflow.providers.standard.operators.empty import EmptyOperator
    except ImportError:
        from airflow.operators.empty import EmptyOperator

    from cosmos import DbtTaskGroup, ExecutionConfig
    from cosmos.config import RenderConfig
    from cosmos.constants import ExecutionMode, TestBehavior

    operator_args = {
        "install_deps": True,  # install any necessary dependencies before running any dbt command
        "execution_timeout": timedelta(seconds=120),
    }

    with DAG(
        dag_id="example_watcher_taskgroup",
        start_date=datetime(2025, 1, 1),
    ) as dag_dbt_task_group_watcher:
        """
        The simplest example of using Cosmos to render a dbt project as a TaskGroup.
        """
        pre_dbt = EmptyOperator(task_id="pre_dbt")

        dbt_task_group = DbtTaskGroup(
            group_id="dbt_task_group",
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.WATCHER,
            ),
            profile_config=profile_config,
            project_config=project_config,
            render_config=RenderConfig(test_behavior=TestBehavior.NONE),
            operator_args=operator_args,
        )

        pre_dbt
        dbt_task_group

    # Unfortunately, due to a bug in Airflow, we are not being able to set the producer task as an upstream task of the other TaskGroup tasks:
    # https://github.com/apache/airflow/issues/56723
    # When we run dag.test(), non-producer tasks are being executed before the producer task was scheduled.
    # For this reason, we are commenting out these two lines for now:
    # outcome = dag_dbt_task_group_watcher.test()
    # assert outcome.state == DagRunState.SUCCESS
    # Fortunately, when we trigger the DAG run manually, the weight is being respected and the producer task is being picked up in advance.

    assert len(dag_dbt_task_group_watcher.task_dict) == 11
    tasks_names = [task.task_id for task in dag_dbt_task_group_watcher.topological_sort()]

    expected_task_names = [
        "pre_dbt",
        "dbt_task_group.dbt_producer_watcher",
        "dbt_task_group.dbt_producer_watcher_done",
        "dbt_task_group.raw_customers_seed",
        "dbt_task_group.raw_orders_seed",
        "dbt_task_group.raw_payments_seed",
        "dbt_task_group.stg_customers_run",
        "dbt_task_group.stg_orders_run",
        "dbt_task_group.stg_payments_run",
        "dbt_task_group.customers_run",
        "dbt_task_group.orders_run",
    ]
    assert tasks_names == expected_task_names

    assert isinstance(
        dag_dbt_task_group_watcher.task_dict["dbt_task_group.dbt_producer_watcher"], DbtProducerWatcherOperator
    )
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.raw_customers_seed"], DbtSeedWatcherOperator)
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.raw_orders_seed"], DbtSeedWatcherOperator)
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.raw_payments_seed"], DbtSeedWatcherOperator)
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.stg_customers_run"], DbtRunWatcherOperator)
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.stg_orders_run"], DbtRunWatcherOperator)
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.stg_payments_run"], DbtRunWatcherOperator)
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.customers_run"], DbtRunWatcherOperator)
    assert isinstance(dag_dbt_task_group_watcher.task_dict["dbt_task_group.orders_run"], DbtRunWatcherOperator)

    assert dag_dbt_task_group_watcher.task_dict["dbt_task_group.dbt_producer_watcher"].downstream_task_ids == {
        "dbt_task_group.dbt_producer_watcher_done",
    }

    done_task = dag_dbt_task_group_watcher.task_dict["dbt_task_group.dbt_producer_watcher_done"]
    assert done_task.__class__.__name__ == "EmptyOperator"
    try:
        from airflow.task.trigger_rule import TriggerRule
    except ImportError:
        from airflow.utils.trigger_rule import TriggerRule  # type: ignore[no-redef]

    assert done_task.trigger_rule == TriggerRule.NONE_FAILED


@pytest.mark.integration
def test_dbt_task_groups_with_watcher_produce_distinct_xcom_backup_keys():
    """
    Two DbtTaskGroups using ExecutionMode.WATCHER in the same DAG must compute
    distinct XCom backup Variable keys for their producer tasks.

    Regression for https://github.com/astronomer/astronomer-cosmos/issues/2625.
    Before the fix, ``_get_task_group_id`` in ``cosmos/operators/_watcher/xcom.py``
    read ``task.task_group_id`` -- an attribute that does not exist on Airflow
    operators in either Airflow 2 or 3. The helper returned None, the task-group
    segment was dropped from the key, and both producers shared
    ``cosmos_xcom_backup__{dag_id}__{run_id}``. On Airflow 2 the second producer
    raised ``UniqueViolation`` on ``variable_key_uq``; on Airflow 3 ``Variable.set``
    is an upsert so the backup row was silently overwritten by whichever
    producer wrote last.
    """
    from airflow import DAG

    from cosmos import DbtTaskGroup, ExecutionConfig
    from cosmos.config import RenderConfig
    from cosmos.constants import ExecutionMode, TestBehavior
    from cosmos.operators._watcher.xcom import _init_xcom_backup

    operator_args = {
        "install_deps": True,
        "execution_timeout": timedelta(seconds=120),
    }

    with DAG(
        dag_id="watcher_xcom_collision_dag",
        start_date=datetime(2025, 1, 1),
    ) as dag:
        DbtTaskGroup(
            group_id="group_a",
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
            profile_config=profile_config,
            project_config=project_config,
            render_config=RenderConfig(select=["+customers"], test_behavior=TestBehavior.NONE),
            operator_args=operator_args,
        )
        DbtTaskGroup(
            group_id="group_b",
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
            profile_config=profile_config,
            project_config=project_config,
            render_config=RenderConfig(select=["+orders"], test_behavior=TestBehavior.NONE),
            operator_args=operator_args,
        )

    # As in ``test_dbt_task_group_with_watcher`` above, we do not invoke
    # ``new_test_dag`` here because ``dag.test()`` does not respect the producer's
    # priority weight (apache/airflow#56723) and would schedule the consumer
    # tasks before the producers. The structural assertion below is what guards
    # against the #2625 regression -- it goes through the real
    # ``_get_task_group_id`` helper that the bug lived in.
    producer_a = dag.task_dict["group_a.dbt_producer_watcher"]
    producer_b = dag.task_dict["group_b.dbt_producer_watcher"]

    run_id = "manual__2026-01-01T00:00:00+00:00"

    def _compute_backup_key(producer):
        ti = _MockTI()
        ti.dag_id = dag.dag_id
        ti.task = producer
        _init_xcom_backup({"ti": ti, "run_id": run_id})
        return ti._cosmos_xcom_backup_var_key

    key_a = _compute_backup_key(producer_a)
    key_b = _compute_backup_key(producer_b)

    assert key_a != key_b, (
        "Watcher producers in different task groups share the same XCom backup "
        f"Variable key {key_a!r}. See https://github.com/astronomer/astronomer-cosmos/issues/2625."
    )
    assert "group_a" in key_a
    assert "group_b" in key_b


@pytest.mark.integration
def test_dbt_task_group_with_watcher_has_correct_dbt_cmd():
    """
    Create an Airflow DAG that uses a DbtTaskGroup with `ExecutionMode.WATCHER`.
    Confirm that the dbt command flags include the expected flags.
    """
    from airflow import DAG

    from cosmos import DbtTaskGroup, ExecutionConfig
    from cosmos.config import RenderConfig
    from cosmos.constants import ExecutionMode, TestBehavior

    context = {"ti": MagicMock(), "run_id": "test_run_id"}

    operator_args = {
        "install_deps": True,  # install any necessary dependencies before running any dbt command
        "execution_timeout": timedelta(seconds=120),
        "full_refresh": True,
    }

    with DAG(
        dag_id="example_watcher_taskgroup_flags",
        start_date=datetime(2025, 1, 1),
    ) as dag_dbt_task_group_watcher_flags:
        """
        The simplest example of using Cosmos to render a dbt project as a TaskGroup.
        """
        DbtTaskGroup(
            group_id="dbt_task_group",
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.WATCHER,
            ),
            profile_config=profile_config,
            project_config=project_config,
            render_config=RenderConfig(test_behavior=TestBehavior.NONE),
            operator_args=operator_args,
        )

    producer_operator = dag_dbt_task_group_watcher_flags.task_dict["dbt_task_group.dbt_producer_watcher"]
    assert producer_operator.base_cmd == ["build"]

    cmd_flags = producer_operator.add_cmd_flags()

    # Build the command without executing it
    full_cmd, env = producer_operator.build_cmd(context=context, cmd_flags=cmd_flags)

    # Verify the command was built correctly
    assert full_cmd[1] == "build"  # dbt build command
    assert "--full-refresh" in full_cmd


@pytest.mark.integration
def test_dbt_task_group_with_watcher_has_correct_templated_dbt_cmd():
    """
    Create an Airflow DAG that uses a DbtTaskGroup with `ExecutionMode.WATCHER`.
    Confirm that the dbt commands for both producer and sensor tasks include the expected templated flags.
    """
    from airflow import DAG

    from cosmos import DbtTaskGroup, ExecutionConfig
    from cosmos.config import RenderConfig
    from cosmos.constants import ExecutionMode, TestBehavior

    context = {"ti": MagicMock(try_number=1), "run_id": "test_run_id"}

    operator_args = {
        "install_deps": True,  # install any necessary dependencies before running any dbt command
        "execution_timeout": timedelta(seconds=120),
        "full_refresh": True,
        "dbt_cmd_flags": ["--threads", "{{ 1 if ti.try_number > 1 else 'x' }}"],
    }

    with DAG(
        dag_id="example_watcher_taskgroup_flags",
        start_date=datetime(2025, 1, 1),
    ) as dag_dbt_task_group_watcher_flags:
        """
        Example DAG using a DbtTaskGroup with ExecutionMode.WATCHER, validating that templated dbt command
        flags are rendered and passed correctly to both producer and sensor tasks.
        """
        DbtTaskGroup(
            group_id="dbt_task_group",
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.WATCHER,
            ),
            profile_config=profile_config,
            project_config=project_config,
            render_config=RenderConfig(test_behavior=TestBehavior.NONE),
            operator_args=operator_args,
        )

    # Basic check for producer task
    producer_operator = dag_dbt_task_group_watcher_flags.task_dict["dbt_task_group.dbt_producer_watcher"]
    producer_operator.render_template_fields(context=context)  # Render the templated fields
    assert producer_operator.base_cmd == ["build"]

    # Build the command without executing it and verify it was built correctly
    cmd_flags = producer_operator.add_cmd_flags()
    full_cmd, _ = producer_operator.build_cmd(context=context, cmd_flags=cmd_flags)
    assert full_cmd[1] == "build"  # dbt build command

    cmd = " ".join(full_cmd)
    assert "--full-refresh" in full_cmd
    assert "--threads x" in cmd

    # Setup for checking the sensor task, which has templated command flags
    context["ti"].task.dag.get_task.return_value = producer_operator
    context["ti"].try_number = 2
    sensor_operator = dag_dbt_task_group_watcher_flags.task_dict["dbt_task_group.stg_customers_run"]
    sensor_operator.render_template_fields(context=context)  # Render the templated fields
    assert sensor_operator.base_cmd == ["run"]

    # Build the command without executing it and verify it was built correctly
    cmd_flags = sensor_operator.add_cmd_flags()
    full_cmd, _ = sensor_operator.build_cmd(context=context, cmd_flags=cmd_flags)
    assert full_cmd[1] == "run"  # dbt run command

    cmd = " ".join(full_cmd)
    assert "--select fqn:jaffle_shop.staging.stg_customers" in cmd
    assert "--threads 1" in cmd


@pytest.mark.integration
def test_sensor_and_producer_different_param_values(mock_bigquery_conn):
    profile_mapping = get_automatic_profile_mapping(mock_bigquery_conn.conn_id, {})
    _profile_config = ProfileConfig(
        profile_name="airflow_db",
        target_name="bq",
        profile_mapping=profile_mapping,
    )
    dbt_project_path = Path(__file__).parent.parent.parent / "dev/dags/dbt"

    dag = DbtDag(
        project_config=ProjectConfig(dbt_project_path=dbt_project_path / "jaffle_shop"),
        profile_config=_profile_config,
        operator_args={
            "install_deps": True,
            "full_refresh": True,
            "deferrable": False,
            "execution_timeout": timedelta(seconds=1),
        },
        render_config=RenderConfig(test_behavior=TestBehavior.NONE),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER, setup_operator_args={"execution_timeout": timedelta(seconds=2)}
        ),
        schedule="@daily",
        start_date=datetime(2025, 1, 1),
        catchup=False,
        dag_id="test_sensor_args_import",
    )

    for task in dag.tasks_map.values():
        if isinstance(task, DbtProducerWatcherOperator):
            assert task.execution_timeout == timedelta(seconds=2)
        else:
            assert task.execution_timeout == timedelta(seconds=1)


@pytest.mark.integration
def test_dbt_dag_with_watcher_and_failing_model(caplog):
    """
    Run a DbtDag using `ExecutionMode.WATCHER` with a project where one model fails.
    model_a succeeds, model_f fails (references nonexistent column).
    The producer task fails, retries are skipped, and the DAG completes without hanging.
    Reproduces https://github.com/astronomer/astronomer-cosmos/issues/2430
    """
    caplog.set_level(logging.DEBUG, logger="cosmos.operators._watcher.base")

    watcher_dag = DbtDag(
        project_config=ProjectConfig(dbt_project_path=DBT_WATCHER_FAILING_TESTS_PATH),
        profile_config=profile_config,
        start_date=datetime(2023, 1, 1),
        dag_id="watcher_failing_tests",
        execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
        render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.NONE),
        default_args={"retries": 2, "retry_delay": timedelta(seconds=0)},
        operator_args={"trigger_rule": "none_failed", "execution_timeout": timedelta(seconds=120)},
        dagrun_timeout=timedelta(seconds=120),
    )
    outcome = new_test_dag(watcher_dag, expected_dag_state=DagRunState.FAILED)

    assert len(watcher_dag.dbt_graph.filtered_nodes) == 2
    assert len(watcher_dag.task_dict) == 3
    tasks_names = [task.task_id for task in watcher_dag.topological_sort()]
    assert tasks_names == ["dbt_producer_watcher", "model_a_run", "model_f_run"]

    assert isinstance(watcher_dag.task_dict["dbt_producer_watcher"], DbtProducerWatcherOperator)
    assert isinstance(watcher_dag.task_dict["model_a_run"], DbtRunWatcherOperator)
    assert isinstance(watcher_dag.task_dict["model_f_run"], DbtRunWatcherOperator)

    # The DAG should complete (not hang) even though model_f fails
    assert outcome.state == DagRunState.FAILED
    tis = {ti.task_id: ti for ti in outcome.get_task_instances()}
    assert tis["dbt_producer_watcher"].try_number == 2

    assert tis["dbt_producer_watcher"].state == "skipped"
    assert tis["model_a_run"].state == "success"
    assert tis["model_f_run"].state == "failed"

    if is_dbt_v2():
        # dbt 2 words the error differently from dbt 1 (the model path is
        # target/run/<project>/models/model_f.sql and the text is the warehouse's own),
        # so only the parts that do not depend on either are checked.
        assert "Database Error in model model_f" in caplog.text
        assert "this_column_does_not_exist_at_all" in caplog.text
    else:
        dbt_error_message = """Database Error in model model_f (models/model_f.sql)\n  column "this_column_does_not_exist_at_all" does not exist\n  LINE 1"""
        assert dbt_error_message in caplog.text


@pytest.mark.integration
def test_process_dbt_log_event_surfaces_dbt_runner_error_from_real_event(tmp_path, monkeypatch):
    """Functional check against the real dbt interface: a failed dbt-runner node carries its error only in
    ``NodeFinished.run_result.message`` (``data.msg``/``info.msg`` do not), so ``_process_dbt_log_event`` must
    read it for the WATCHER consumer to log the failure. Runs real dbt-runner against Postgres so the assertion
    cannot drift from dbt's event shape the way a hand-built mock can. Regression for #2456."""
    from dbt.cli.main import dbtRunner
    from google.protobuf.json_format import MessageToJson

    from cosmos.operators._watcher.base import _process_dbt_log_event

    project_dir = tmp_path / "watcher_failing_tests"
    shutil.copytree(DBT_WATCHER_FAILING_TESTS_PATH, project_dir)

    events: list[str] = []
    runner = dbtRunner(callbacks=[lambda event: events.append(MessageToJson(event, preserving_proto_field_name=True))])
    # Generate profiles.yml from the same example_conn-based ProfileConfig the other watcher integration tests use,
    # so connection details are not duplicated/hardcoded in the test.
    with profile_config.ensure_profile() as (profiles_yml_path, env_vars):
        for key, value in env_vars.items():
            monkeypatch.setenv(key, value)
        runner.invoke(
            [
                "run",
                "--project-dir",
                str(project_dir),
                "--profiles-dir",
                str(profiles_yml_path.parent),
                "--profile",
                profile_config.profile_name,
                "--target",
                profile_config.target_name,
            ]
        )

    node_finished = next(
        (
            log
            for event in events
            if (log := json.loads(event)).get("info", {}).get("name") == "NodeFinished"
            and "model_f" in (log.get("data", {}).get("node_info", {}).get("unique_id") or "")
        ),
        None,
    )
    assert node_finished is not None, "did not capture a NodeFinished event for the failing model"
    # Premise of the fix: the error is absent from data.msg/info.msg and present only in run_result.message.
    assert not node_finished["data"].get("msg")

    with patch("cosmos.operators._watcher.base.safe_xcom_push") as mock_push:
        _process_dbt_log_event(Mock(), node_finished)

    pushed = mock_push.call_args.kwargs["value"]
    assert pushed["status"] == "error"
    assert "this_column_does_not_exist_at_all" in pushed["msg"]


@pytest.mark.integration
def test_dbt_dag_with_watcher_freshness_callback_excludes_model():
    """
    When freshness_callback returns a model with "skipped" state, the producer task:
    - pre-sets a "skipped" XCom for that model
    - adds it to dbt build's --exclude list so dbt never runs it

    The consumer sensor for the excluded model reads the pre-set XCom and raises
    AirflowSkipException. All other models run normally.

    Pre-loads seeds via a local DbtDag first so that dbt source freshness can query
    raw_orders (which has a freshness block in altered_jaffle_shop).
    """
    # Pre-load seeds and models so dbt source freshness has a table to check
    preload_dag = DbtDag(
        project_config=ProjectConfig(dbt_project_path=ALTERED_JAFFLE_SHOP_PATH),
        profile_config=profile_config,
        start_date=datetime(2023, 1, 1),
        dag_id="altered_jaffle_shop_preload",
        render_config=RenderConfig(
            source_rendering_behavior=SourceRenderingBehavior.NONE,
            test_behavior=TestBehavior.NONE,
            emit_datasets=False,
        ),
        operator_args={"install_deps": True, "full_refresh": True, "execution_timeout": timedelta(seconds=180)},
    )
    new_test_dag(preload_dag)

    def skip_orders(context, dag, task_group, nodes, sources_json):
        return [("model.altered_jaffle_shop.orders", "skipped")]

    watcher_dag = DbtDag(
        project_config=ProjectConfig(dbt_project_path=ALTERED_JAFFLE_SHOP_PATH),
        profile_config=profile_config,
        start_date=datetime(2023, 1, 1),
        dag_id="watcher_freshness_callback_exclude",
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER,
            invocation_mode=InvocationMode.DBT_RUNNER,
            setup_operator_args={"freshness_callback": skip_orders},
        ),
        render_config=RenderConfig(
            source_rendering_behavior=SourceRenderingBehavior.ALL,
            test_behavior=TestBehavior.NONE,
            emit_datasets=False,
        ),
        operator_args={"trigger_rule": "all_success", "execution_timeout": timedelta(seconds=120)},
        default_args={"retries": 0},
    )
    outcome = new_test_dag(watcher_dag)
    assert outcome.state == DagRunState.SUCCESS

    tis = {ti.task_id: ti for ti in outcome.get_task_instances()}
    # orders was returned by the callback → excluded from dbt build → sensor reads "skipped" XCom
    assert tis["orders_run"].state == "skipped"
    # other models are unaffected and succeed
    assert tis["customers_run"].state == "success"
    # source sensor for raw_orders (has freshness block) must also complete successfully
    # task ID derives from unique_id split: "postgres_db.raw_orders" → "postgres_db_raw_orders"
    assert tis["postgres_db_raw_orders_source"].state == "success"


@pytest.mark.skipif(
    Version("3.0.0") <= AIRFLOW_VERSION < Version("3.2.0"),
    reason=(
        "Airflow 3.0 runs tasks inline via _run_raw_task without the task SDK supervisor, "
        "so RuntimeTaskInstance.get_task_states raises NameError for SUPERVISOR_COMMS and "
        "the watcher sensor cannot detect producer termination on retry. "
        "Airflow 3.1.x crashes during task finalization (SetRenderedFields) when retrying "
        "tasks inside a DbtTaskGroup via dag.test()."
    ),
)
@pytest.mark.integration
def test_dbt_task_group_watcher_gateway_prevents_downstream_skip(caplog, fresh_fail_once_state):
    """
    Verify that the dbt_producer_watcher_done gateway task prevents the producer's skip
    from propagating to tasks downstream of the DbtTaskGroup.
    """
    from airflow import DAG

    from cosmos import DbtTaskGroup

    try:
        from airflow.providers.standard.operators.empty import EmptyOperator
    except ImportError:
        from airflow.operators.empty import EmptyOperator

    caplog.set_level(logging.DEBUG, logger="cosmos.operators._watcher.base")

    with DAG(
        dag_id="watcher_taskgroup_gateway_test",
        start_date=datetime(2023, 1, 1),
        default_args={"retries": 2, "retry_delay": timedelta(seconds=0)},
        dagrun_timeout=timedelta(seconds=120),
    ) as dag:
        dbt_group = DbtTaskGroup(
            group_id="watcher_downstream_not_skipped",
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
            project_config=ProjectConfig(dbt_project_path=DBT_WATCHER_DOWNSTREAM_NOT_SKIPPED_PATH),
            profile_config=profile_config,
            render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.NONE),
            operator_args={"trigger_rule": "none_failed", "execution_timeout": timedelta(seconds=120)},
        )

        # Force gateway >> root consumers so dag.test() respects execution order.
        # Using the gateway (not the producer) as upstream ensures consumers see a
        # successful upstream even when the producer is skipped.
        # This workaround is only needed for dag.test() — the real scheduler uses priority_weight.
        # See https://github.com/apache/airflow/issues/56723
        gateway = dag.task_dict["watcher_downstream_not_skipped.dbt_producer_watcher_done"]
        for root_task in dbt_group.get_roots():
            if root_task.task_id.endswith("_done") or root_task.task_id.endswith("dbt_producer_watcher"):
                continue
            gateway >> root_task

        post_dbt = EmptyOperator(task_id="post_dbt")
        dbt_group >> post_dbt

    outcome = new_test_dag(dag, expected_dag_state=DagRunState.SUCCESS)

    tis = {ti.task_id: ti for ti in outcome.get_task_instances()}
    # The gateway task absorbs the producer skip — post_dbt runs successfully
    assert tis["post_dbt"].state == "success"
    assert tis["watcher_downstream_not_skipped.dbt_producer_watcher_done"].state == "success"


@pytest.mark.skipif(
    Version("3.0.0") <= AIRFLOW_VERSION < Version("3.2.0"),
    reason=(
        "Airflow 3.0 runs tasks inline via _run_raw_task without the task SDK supervisor, "
        "so RuntimeTaskInstance.get_task_states raises NameError for SUPERVISOR_COMMS and "
        "the watcher sensor cannot detect producer termination on retry. "
        "Airflow 3.1.x crashes during task finalization (SetRenderedFields) when retrying "
        "tasks inside a DbtTaskGroup via dag.test()."
    ),
)
@pytest.mark.integration
@pytest.mark.parametrize(
    "downstream_task_id",
    [
        # Level-1 downstream of the flaky model.
        "watcher_upstream_failure_recovery.model_downstream_run",
        # Level-2 downstream -- confirms the fix handles arbitrary chain depth,
        # since dbt emits SkippingDetails for each transitively-skipped node.
        "watcher_upstream_failure_recovery.model_downstream_2_run",
    ],
)
def test_dbt_task_group_watcher_retry_recovers_skipped_downstream(caplog, fresh_fail_once_state, downstream_task_id):
    """Regression for upstream-failure skips that previously left downstream models skipped (#2698).

    When a dbt model fails on the producer's first attempt, dbt emits
    ``SkippingDetails`` (and/or ``LogSkipBecauseError`` for ephemeral upstreams)
    plus a later ``NodeFinished`` event with ``node_status="skipped"`` for each
    downstream node. Before the fix that "skipped" status went straight to XCom,
    the consumer sensor raised ``AirflowSkipException``, and the task ended
    SKIPPED. Airflow does not retry SKIPPED tasks, so even after the failing
    upstream recovered on its own consumer retry, the downstream model was never
    re-run -- the DAG ended in a "false green" outcome with un-materialized
    downstream tables.

    The fix (``store_dbt_resource_status_from_log`` in
    ``cosmos/operators/_watcher/base.py``) tracks unique_ids that dbt skipped
    due to upstream-node failure (the only path that fires
    ``SkippingDetails``/``LogSkipBecauseError``, since both come from
    ``on_skip()`` which is only reached via ``do_skip(cause=...)``). Subsequent
    "skipped" terminal events for those unique_ids are rewritten to "failed" so
    the consumer does not end SKIPPED. Since #3023 their status XCom also
    carries ``upstream_failure_skip``, so their consumers run the existing
    ``_fallback_to_non_watcher_run`` path on attempt 1 once the upstream has
    recovered, instead of raising and waiting one ``retry_delay`` for attempt 2.
    """
    from airflow import DAG

    from cosmos import DbtTaskGroup

    try:
        from airflow.providers.standard.operators.empty import EmptyOperator
    except ImportError:
        from airflow.operators.empty import EmptyOperator

    caplog.set_level(logging.DEBUG, logger="cosmos.operators._watcher.base")

    with DAG(
        dag_id="watcher_upstream_failure_recovery_test",
        start_date=datetime(2023, 1, 1),
        default_args={"retries": 2, "retry_delay": timedelta(seconds=0)},
        dagrun_timeout=timedelta(seconds=180),
    ) as dag:
        dbt_group = DbtTaskGroup(
            group_id="watcher_upstream_failure_recovery",
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
            project_config=ProjectConfig(dbt_project_path=DBT_WATCHER_UPSTREAM_FAILURE_RECOVERY_PATH),
            profile_config=profile_config,
            render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.NONE),
            operator_args={"trigger_rule": "none_failed", "execution_timeout": timedelta(seconds=180)},
        )

        # Force gateway >> root consumers so dag.test() respects execution order
        # (see test_dbt_task_group_watcher_gateway_prevents_downstream_skip for the
        # apache/airflow#56723 context).
        gateway = dag.task_dict["watcher_upstream_failure_recovery.dbt_producer_watcher_done"]
        for root_task in dbt_group.get_roots():
            if root_task.task_id.endswith("_done") or root_task.task_id.endswith("dbt_producer_watcher"):
                continue
            gateway >> root_task

        post_dbt = EmptyOperator(task_id="post_dbt")
        dbt_group >> post_dbt

    outcome = new_test_dag(dag, expected_dag_state=DagRunState.SUCCESS)

    tis = {ti.task_id: ti for ti in outcome.get_task_instances()}

    # Core #2698 assertion: the parametrized downstream model must end SUCCESS, not SKIPPED.
    assert tis[downstream_task_id].state == "success"
    # #3023: dbt never ran the downstream model, so its consumer builds it on attempt 1.
    assert tis[downstream_task_id].try_number == 1

    # The flaky upstream failed for real, so it still recovers through an Airflow retry.
    assert tis["watcher_upstream_failure_recovery.model_flaky_run"].state == "success"
    assert tis["watcher_upstream_failure_recovery.model_flaky_run"].try_number > 1
    assert tis["watcher_upstream_failure_recovery.model_a_run"].state == "success"

    # Producer/gateway/post_dbt sanity (matches the gateway-prevents-skip test).
    assert tis["watcher_upstream_failure_recovery.dbt_producer_watcher_done"].state == "success"
    assert tis["post_dbt"].state == "success"


@pytest.mark.skipif(
    Version("3.0.0") <= AIRFLOW_VERSION < Version("3.2.0"),
    reason=(
        "Airflow 3.0 runs tasks inline via _run_raw_task without the task SDK supervisor, "
        "so RuntimeTaskInstance.get_task_states raises NameError for SUPERVISOR_COMMS and "
        "the watcher sensor cannot detect producer termination on retry. "
        "Airflow 3.1.x crashes during task finalization (SetRenderedFields) when retrying "
        "tasks inside a DbtTaskGroup via dag.test()."
    ),
)
@pytest.mark.integration
@pytest.mark.parametrize(
    "execution_args",
    [
        {"invocation_mode": InvocationMode.DBT_RUNNER},
        # Prints only info-level dbt events, like the Kubernetes producers.
        {"invocation_mode": InvocationMode.SUBPROCESS, "dbt_executable_path": DBT_EXECUTABLE_PATH},
    ],
    ids=["dbt_runner", "subprocess"],
)
def test_dbt_task_group_watcher_after_each_recovers_skipped_nodes_on_first_try(fresh_fail_once_state, execution_args):
    """With ``AFTER_EACH``, every run and test that dbt skipped below a failed model ends on attempt 1 (#3023).

    Before, each of them failed on attempt 1 and waited one ``retry_delay``, so every level added a delay.
    """
    from airflow import DAG

    from cosmos import DbtTaskGroup

    with DAG(
        dag_id="watcher_upstream_failure_recovery_after_each_test",
        start_date=datetime(2023, 1, 1),
        default_args={"retries": 2, "retry_delay": timedelta(seconds=0)},
        dagrun_timeout=timedelta(seconds=180),
    ) as dag:
        dbt_group = DbtTaskGroup(
            group_id="watcher_upstream_failure_recovery",
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER, **execution_args),
            project_config=ProjectConfig(dbt_project_path=DBT_WATCHER_UPSTREAM_FAILURE_RECOVERY_PATH),
            profile_config=profile_config,
            render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.AFTER_EACH),
            operator_args={"trigger_rule": "none_failed", "execution_timeout": timedelta(seconds=180)},
        )

        # Same dag.test() ordering workaround as test_dbt_task_group_watcher_retry_recovers_skipped_downstream.
        gateway = dag.task_dict["watcher_upstream_failure_recovery.dbt_producer_watcher_done"]
        for root_task in dbt_group.get_roots():
            if root_task.task_id.endswith("_done") or root_task.task_id.endswith("dbt_producer_watcher"):
                continue
            gateway >> root_task

    outcome = new_test_dag(dag, expected_dag_state=DagRunState.SUCCESS)

    tis = {ti.task_id: ti for ti in outcome.get_task_instances()}
    group = "watcher_upstream_failure_recovery"

    # model_flaky failed for real inside the producer, so it still recovers through an Airflow retry.
    assert tis[f"{group}.model_flaky.run"].state == "success"
    assert tis[f"{group}.model_flaky.run"].try_number > 1
    for task_id in (
        "model_flaky.test",
        "model_downstream.run",
        "model_downstream.test",
        "model_downstream_2.run",
        "model_downstream_2.test",
    ):
        assert (tis[f"{group}.{task_id}"].state, tis[f"{group}.{task_id}"].try_number) == ("success", 1), task_id


@pytest.mark.skipif(
    AIRFLOW_VERSION < Version("3.2.0"),
    reason="clear_tasks_and_resume_dag_run only supports the dag.test() internals of Airflow 3.2 and newer.",
)
@pytest.mark.integration
def test_dbt_task_group_watcher_clear_with_downstream_builds_skipped_nodes_without_retries(
    caplog, fresh_fail_once_state
):
    """Without ``retries``, clearing a failed model with Downstream builds the nodes dbt skipped below it (#3206).

    The cleared model is on attempt 2 and builds locally. The tasks below it are on attempt 1 and the producer does
    not run again, so they have to build their node instead of failing on the status the producer saved.
    """
    from airflow import DAG

    from cosmos import DbtTaskGroup

    caplog.set_level(logging.INFO, logger="cosmos.operators.base")

    group = "watcher_upstream_failure_recovery"
    task_ids_dbt_skipped = {
        f"{group}.model_flaky.test",
        f"{group}.model_downstream.run",
        f"{group}.model_downstream.test",
        f"{group}.model_downstream_2.run",
        f"{group}.model_downstream_2.test",
    }

    with DAG(
        dag_id="watcher_upstream_failure_recovery_clear_without_retries_test",
        start_date=datetime(2023, 1, 1),
        default_args={"retries": 0},
        dagrun_timeout=timedelta(seconds=180),
    ) as dag:
        dbt_group = DbtTaskGroup(
            group_id=group,
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
            project_config=ProjectConfig(dbt_project_path=DBT_WATCHER_UPSTREAM_FAILURE_RECOVERY_PATH),
            profile_config=profile_config,
            render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.AFTER_EACH),
            operator_args={"execution_timeout": timedelta(seconds=180)},
        )

        # Same dag.test() ordering workaround as test_dbt_task_group_watcher_retry_recovers_skipped_downstream. The
        # producer fails for good without retries, so the root consumers must run whatever the gateway's state.
        gateway = dag.task_dict[f"{group}.dbt_producer_watcher_done"]
        for root_task in dbt_group.get_roots():
            if root_task.task_id.endswith("_done") or root_task.task_id.endswith("dbt_producer_watcher"):
                continue
            root_task.trigger_rule = "all_done"
            gateway >> root_task

    dag_run = new_test_dag(dag, expected_dag_state=DagRunState.FAILED)

    tis = {ti.task_id: ti for ti in dag_run.get_task_instances()}
    assert (tis[f"{group}.model_flaky.run"].state, tis[f"{group}.model_flaky.run"].try_number) == ("failed", 1)
    for task_id in task_ids_dbt_skipped:
        assert tis[task_id].state == "upstream_failed", task_id
    producer_end_date_before_clear = tis[f"{group}.dbt_producer_watcher"].end_date

    model_flaky_run = dag.task_dict[f"{group}.model_flaky.run"]
    task_ids_to_clear = {model_flaky_run.task_id, *model_flaky_run.get_flat_relative_ids(upstream=False)}
    assert task_ids_to_clear == {model_flaky_run.task_id, *task_ids_dbt_skipped}

    resumed_dag_run = clear_tasks_and_resume_dag_run(dag, dag_run, task_ids_to_clear)

    assert resumed_dag_run.state == DagRunState.SUCCESS
    tis = {ti.task_id: ti for ti in resumed_dag_run.get_task_instances()}
    assert (tis[f"{group}.model_flaky.run"].state, tis[f"{group}.model_flaky.run"].try_number) == ("success", 2)
    for task_id in task_ids_dbt_skipped:
        assert (tis[task_id].state, tis[task_id].try_number) == ("success", 1), task_id
    fallback_messages = [
        message for message in caplog.messages if "for an upstream failure, so it never ran. Running it now." in message
    ]
    assert len(fallback_messages) == len(task_ids_dbt_skipped)
    producer = tis[f"{group}.dbt_producer_watcher"]
    assert (producer.state, producer.try_number) == ("failed", 1)
    assert producer.end_date == producer_end_date_before_clear


@pytest.mark.skipif(
    Version("3.0.0") <= AIRFLOW_VERSION < Version("3.2.0"),
    reason="dag.test() cannot run watcher retries on Airflow 3.0 and 3.1, as explained above.",
)
@pytest.mark.skipif(
    Version(AIRFLOW_VERSION.base_version) >= Version("3.4.0"),
    reason="Airflow 3.4 hides the XComs of the failed producer attempt, so consumers wait for the producer's retry.",
)
@pytest.mark.integration
def test_dbt_task_group_watcher_builds_nodes_while_producer_awaits_retry(fresh_fail_once_state):
    """While the producer waits for its own retry, the consumers build what it left failed or skipped (#3001)."""
    from airflow import DAG

    from cosmos import DbtTaskGroup

    try:
        from airflow.providers.standard.sensors.python import PythonSensor
    except ImportError:
        from airflow.sensors.python import PythonSensor

    group = "watcher_upstream_failure_recovery"
    producer_task_id = f"{group}.dbt_producer_watcher"
    consumer_task_ids_dbt_skipped = (f"{group}.model_downstream_run", f"{group}.model_downstream_2_run")

    def is_producer_awaiting_retry(**context):
        fetch_producer_state = build_producer_state_fetcher(
            airflow_version=AIRFLOW_VERSION,
            dag_id=context["ti"].dag_id,
            run_id=context["run_id"],
            producer_task_id=producer_task_id,
            logger=logging.getLogger(__name__),
        )
        return fetch_producer_state() == "up_for_retry"

    with DAG(
        dag_id="watcher_producer_awaiting_retry_test",
        start_date=datetime(2023, 1, 1),
        default_args={"retries": 2, "retry_delay": timedelta(seconds=0)},
        dagrun_timeout=timedelta(seconds=180),
    ) as dag:
        dbt_group = DbtTaskGroup(
            group_id=group,
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.WATCHER,
                setup_operator_args={"retries": 1, "retry_delay": timedelta(seconds=60)},
            ),
            project_config=ProjectConfig(dbt_project_path=DBT_WATCHER_UPSTREAM_FAILURE_RECOVERY_PATH),
            profile_config=profile_config,
            render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.NONE),
            # A waiting consumer would block dag.test(), so let it time out.
            operator_args={"deferrable": False, "poke_interval": 1, "timeout": 30},
        )

        # dag.test() has no task order (apache/airflow#56723), so hold the consumers until the producer has failed.
        producer_awaiting_retry = PythonSensor(
            task_id="producer_awaiting_retry",
            python_callable=is_producer_awaiting_retry,
            mode="reschedule",
            poke_interval=1,
        )
        for root_task in dbt_group.get_roots():
            if root_task.task_id.endswith("_done") or root_task.task_id.endswith("dbt_producer_watcher"):
                continue
            producer_awaiting_retry >> root_task

    dag_run = new_test_dag(dag, expected_dag_state=DagRunState.SUCCESS)

    tis = {ti.task_id: ti for ti in dag_run.get_task_instances()}
    producer = tis[producer_task_id]
    assert (producer.state, producer.try_number) == ("skipped", 2)

    # model_flaky really failed, so it recovers on its own retry.
    assert (tis[f"{group}.model_flaky_run"].state, tis[f"{group}.model_flaky_run"].try_number) == ("success", 2)
    for task_id in consumer_task_ids_dbt_skipped:
        assert (tis[task_id].state, tis[task_id].try_number) == ("success", 1), task_id

    # On Airflow 2, dag.test() sets no start_date on the producer's retry.
    for task_id in (f"{group}.model_flaky_run", *consumer_task_ids_dbt_skipped):
        assert tis[task_id].end_date < producer.end_date, f"{task_id} waited for the producer's retry"


@pytest.mark.skipif(
    Version("3.0.0") <= AIRFLOW_VERSION < Version("3.2.0"),
    reason=(
        "Airflow 3.0 runs tasks inline via _run_raw_task without the task SDK supervisor, "
        "so RuntimeTaskInstance.get_task_states raises NameError for SUPERVISOR_COMMS and "
        "the watcher sensor cannot detect producer termination on retry. "
        "Airflow 3.1.x crashes during task finalization (SetRenderedFields) when retrying "
        "tasks inside a DbtTaskGroup via dag.test()."
    ),
)
@pytest.mark.integration
def test_dbt_task_group_watcher_in_memory_retry_recovers_skipped_downstream(caplog, fresh_fail_once_state, monkeypatch):
    """In-memory mode (enable_watcher_reliable_retry=False): after a producer retry, consumers fall back to local dbt runs and the DAG still ends SUCCESS (#2776)."""
    from airflow import DAG

    from cosmos import DbtTaskGroup

    try:
        from airflow.providers.standard.operators.empty import EmptyOperator
    except ImportError:
        from airflow.operators.empty import EmptyOperator

    monkeypatch.setattr("cosmos.settings.enable_watcher_reliable_retry", False)

    caplog.set_level(logging.DEBUG, logger="cosmos.operators._watcher.base")

    with DAG(
        dag_id="watcher_in_memory_recovery_test",
        start_date=datetime(2023, 1, 1),
        default_args={"retries": 2, "retry_delay": timedelta(seconds=0)},
        dagrun_timeout=timedelta(seconds=180),
    ) as dag:
        dbt_group = DbtTaskGroup(
            group_id="watcher_upstream_failure_recovery",
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.WATCHER),
            project_config=ProjectConfig(dbt_project_path=DBT_WATCHER_UPSTREAM_FAILURE_RECOVERY_PATH),
            profile_config=profile_config,
            render_config=RenderConfig(emit_datasets=False, test_behavior=TestBehavior.NONE),
            operator_args={"trigger_rule": "none_failed", "execution_timeout": timedelta(seconds=180)},
        )

        gateway = dag.task_dict["watcher_upstream_failure_recovery.dbt_producer_watcher_done"]
        for root_task in dbt_group.get_roots():
            if root_task.task_id.endswith("_done") or root_task.task_id.endswith("dbt_producer_watcher"):
                continue
            gateway >> root_task

        post_dbt = EmptyOperator(task_id="post_dbt")
        dbt_group >> post_dbt

    outcome = new_test_dag(dag, expected_dag_state=DagRunState.SUCCESS)

    tis = {ti.task_id: ti for ti in outcome.get_task_instances()}

    # Even without the durable Variable backup, the consumer-fallback path recovers every model.
    assert tis["watcher_upstream_failure_recovery.model_downstream_run"].state == "success"
    assert tis["watcher_upstream_failure_recovery.model_flaky_run"].state == "success"
    assert tis["watcher_upstream_failure_recovery.model_a_run"].state == "success"
    # Distinguishes a real restore from full fallback: model_a succeeded on the producer's first
    # attempt, so its consumer reads the status flushed by the retry callback and completes as a
    # sensor (try_number == 1) instead of re-running dbt. In the full-fallback path it would be > 1.
    assert tis["watcher_upstream_failure_recovery.model_a_run"].try_number == 1
    assert tis["watcher_upstream_failure_recovery.dbt_producer_watcher_done"].state == "success"
    assert tis["post_dbt"].state == "success"


def test_dbt_source_watcher_operator_template_fields():
    """Test that DbtSourceWatcherOperator includes model_unique_id as a consumer sensor."""
    from cosmos.operators._watcher.base import BaseConsumerSensor
    from cosmos.operators.local import DbtSourceLocalOperator
    from cosmos.operators.watcher import DbtSourceWatcherOperator

    # DbtSourceWatcherOperator is now a consumer sensor, so it should have model_unique_id
    assert "model_unique_id" in DbtSourceWatcherOperator.template_fields

    # It should combine template_fields from both BaseConsumerSensor and DbtSourceLocalOperator
    for field in BaseConsumerSensor.template_fields:
        assert field in DbtSourceWatcherOperator.template_fields
    for field in DbtSourceLocalOperator.template_fields:
        assert field in DbtSourceWatcherOperator.template_fields


def test_push_source_freshness_results_attaches_warning_payload():
    """A warn freshness result carries the callback payload; pass does not. dbt 2 uses ``Warn``."""
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    ti = _MockTI()
    op._sources_json = {
        "results": [
            {"unique_id": "source.pkg.raw.orders", "status": "warn"},
            {"unique_id": "source.pkg.raw.customers", "status": "pass"},
            {"unique_id": "source.pkg.raw.payments", "status": "Warn", "message": "stale by 2 hours"},
        ]
    }

    op._push_source_freshness_results({"ti": ti})  # type: ignore[typeddict-item]

    warned = ti.store["source__pkg__raw__orders_status"]
    assert warned["status"] == "warn"
    assert warned["warning"] == {
        "test_names": ["raw.orders"],
        "test_results": ["WARN freshness of raw.orders"],
    }
    assert "warning" not in ti.store["source__pkg__raw__customers_status"]
    payments = ti.store["source__pkg__raw__payments_status"]
    assert payments["warning"]["test_names"] == ["raw.payments"]
    assert payments["warning"]["test_results"] == ["stale by 2 hours"]


def test_dbt_source_watcher_operator_invokes_on_warning_callback():
    """The source sensor succeeds on warn and calls on_warning_callback on poke and on resume."""
    source_uid = "source.jaffle_shop.raw.orders"
    callback = MagicMock()
    sensor = DbtSourceWatcherOperator(
        task_id="raw_orders.source",
        project_dir="/tmp/project",
        profile_config=None,
        extra_context={"dbt_node_config": {"unique_id": source_uid}},
        on_warning_callback=callback,
    )
    sensor._get_producer_task_status = MagicMock(return_value="success")
    status_key = "source__jaffle_shop__raw__orders_status"
    status = {
        "status": "warn",
        "outlet_uris": [],
        "warning": {"test_names": ["raw.orders"], "test_results": ["WARN freshness of raw.orders"]},
    }
    ti = MagicMock()
    ti.try_number = 1
    ti.xcom_pull.side_effect = lambda *_, key=None, **__: status if key == status_key else None
    context = {"ti": ti, "run_id": "test-run", "task_instance": MagicMock(map_index=0)}

    assert sensor.poke(context) is True
    callback.assert_called_once()
    assert callback.call_args.args[0]["test_names"] == ["raw.orders"]
    assert callback.call_args.args[0]["test_results"] == ["WARN freshness of raw.orders"]

    callback.reset_mock()
    sensor.execute_complete(
        context,
        {
            "status": "success",
            "warning": {"test_names": ["raw.orders"], "test_results": ["WARN freshness of raw.orders"]},
        },
    )
    callback.assert_called_once()
    assert callback.call_args.args[0]["test_results"] == ["WARN freshness of raw.orders"]


def test_dbt_source_watcher_operator_fallback_runs_source_freshness():
    """On retry the source sensor should run ``dbt source freshness --select source:<resource_name>``
    locally for its specific source.
    """
    from cosmos.operators.watcher import DbtSourceWatcherOperator

    source_uid = "source.jaffle_shop.raw.orders"
    extra_context = {"dbt_node_config": {"unique_id": source_uid}}
    sensor = DbtSourceWatcherOperator(
        task_id="raw_orders.source",
        project_dir="/tmp/project",
        profile_config=None,
        extra_context=extra_context,
    )
    sensor.build_and_run_cmd = MagicMock()
    context = MagicMock()

    result = sensor._fallback_to_non_watcher_run(2, context)

    assert result is True
    sensor.build_and_run_cmd.assert_called_once()
    _, kwargs = sensor.build_and_run_cmd.call_args
    assert kwargs["cmd_flags"] == ["--select", "source:raw.orders"]


@pytest.mark.parametrize(
    "full_output, expected_names",
    [
        (["10:00:00  1 of 1 WARN freshness of raw.orders ... [WARN in 0.50s]"], ["raw.orders"]),
        (["10:00:00  1 of 1 PASS freshness of raw.orders ... [PASS in 0.50s]"], None),
    ],
)
def test_dbt_source_watcher_operator_fallback_invokes_on_warning_callback(full_output, expected_names):
    """A warning that only shows up when the source task reruns dbt on retry or clear still calls the callback."""
    from cosmos.hooks.subprocess import FullOutputSubprocessResult

    callback = MagicMock()
    sensor = DbtSourceWatcherOperator(
        task_id="raw_orders.source",
        project_dir="/tmp/project",
        profile_config=None,
        extra_context={"dbt_node_config": {"unique_id": "source.jaffle_shop.raw.orders"}},
        on_warning_callback=callback,
        invocation_mode=InvocationMode.SUBPROCESS,
    )
    sensor.build_and_run_cmd = MagicMock(return_value=FullOutputSubprocessResult(0, full_output[-1], full_output))
    context = {"ti": MagicMock(), "run_id": "test-run"}

    assert sensor._fallback_to_non_watcher_run(2, context) is True

    if expected_names is None:
        callback.assert_not_called()
    else:
        callback.assert_called_once()
        assert callback.call_args.args[0]["test_names"] == expected_names
        assert callback.call_args.args[0]["test_results"] == full_output


class TestDbtTestWatcherOperator:
    """Tests for DbtTestWatcherOperator — the sensor that watches aggregated test results."""

    MODEL_UID = "model.jaffle_shop.stg_orders"
    TESTS_STATUS_XCOM_KEY = "model__jaffle_shop__stg_orders_tests_status"

    def make_sensor(self, **overrides):
        extra_context = {"dbt_node_config": {"unique_id": self.MODEL_UID}}
        sensor = DbtTestWatcherOperator(
            task_id="stg_orders.test",
            project_dir="/tmp/project",
            profile_config=None,
            deferrable=overrides.pop("deferrable", True),
            extra_context=extra_context,
            **overrides,
        )
        sensor._get_producer_task_status = MagicMock(return_value=None)
        return sensor

    def make_context(self, ti_mock, *, run_id="test-run", map_index=0):
        return {
            "ti": ti_mock,
            "run_id": run_id,
            "task_instance": MagicMock(map_index=map_index),
        }

    def test_is_test_sensor_returns_true(self):
        sensor = self.make_sensor()
        assert sensor.is_test_sensor is True

    def test_poke_returns_true_when_tests_pass(self):
        """When the aggregated test status is 'pass', poke should return True."""
        sensor = self.make_sensor()
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.return_value = "pass"
        context = self.make_context(ti)

        assert sensor.poke(context) is True

    def test_poke_invokes_on_warning_callback_and_still_succeeds(self):
        callback = MagicMock()
        sensor = self.make_sensor(on_warning_callback=callback)
        summary = {
            "status": "pass",
            "passed_count": 2,
            "failed_count": 0,
            "total_count": 2,
            "failed_tests": [],
            "warned_tests": ["not_null_orders_id"],
            "warned_results": ["Got 1 result, configured to warn if != 0"],
        }
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.side_effect = lambda *_, key=None, **__: summary if key == self.TESTS_STATUS_XCOM_KEY else None
        context = self.make_context(ti)

        assert sensor.poke(context) is True
        callback.assert_called_once()
        warning_context = callback.call_args.args[0]
        assert warning_context["test_names"] == ["not_null_orders_id"]
        assert warning_context["test_results"] == ["Got 1 result, configured to warn if != 0"]
        assert warning_context["ti"] is ti

    def test_poke_does_not_invoke_on_warning_callback_without_warnings(self):
        callback = MagicMock()
        sensor = self.make_sensor(on_warning_callback=callback)
        summary = {"status": "pass", "passed_count": 1, "failed_count": 0, "total_count": 1, "failed_tests": []}
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.side_effect = lambda *_, key=None, **__: summary if key == self.TESTS_STATUS_XCOM_KEY else None
        context = self.make_context(ti)

        assert sensor.poke(context) is True
        callback.assert_not_called()

    def test_execute_complete_invokes_on_warning_callback(self):
        callback = MagicMock()
        sensor = self.make_sensor(on_warning_callback=callback)
        ti = MagicMock()
        ti.xcom_pull.return_value = None
        event = {
            "status": "success",
            "test_result_summary": {
                "status": "pass",
                "passed_count": 1,
                "failed_count": 0,
                "total_count": 1,
                "failed_tests": [],
                "warned_tests": ["unique_orders_id"],
                "warned_results": ["Got 1 result, configured to warn if != 0"],
            },
        }

        sensor.execute_complete({"dag_run": MagicMock(), "ti": ti}, event)

        callback.assert_called_once()
        assert callback.call_args.args[0]["test_names"] == ["unique_orders_id"]
        assert callback.call_args.args[0]["test_results"] == ["Got 1 result, configured to warn if != 0"]

    def test_poke_raises_when_tests_fail(self):
        """When the aggregated test status is 'fail', poke should raise AirflowException."""
        sensor = self.make_sensor()
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.return_value = "fail"
        context = self.make_context(ti)

        with pytest.raises(AirflowException, match="Tests for model"):
            sensor.poke(context)

    def test_poke_reads_summary_dict_and_logs_it(self, caplog):
        sensor = self.make_sensor()
        summary = {"status": "pass", "passed_count": 2, "failed_count": 0, "total_count": 2, "failed_tests": []}
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.side_effect = lambda *_, key=None, **__: summary if key == self.TESTS_STATUS_XCOM_KEY else None
        context = self.make_context(ti)

        with caplog.at_level(logging.INFO):
            assert sensor.poke(context) is True

        assert f"2 out of 2 tests passed for '{self.MODEL_UID}'." in caplog.messages

    def test_poke_raises_and_logs_failed_tests_from_summary_dict(self, caplog):
        sensor = self.make_sensor()
        summary = {
            "status": "fail",
            "passed_count": 1,
            "failed_count": 1,
            "total_count": 2,
            "failed_tests": ["test.pkg.unique_orders_id"],
        }
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.side_effect = lambda *_, key=None, **__: summary if key == self.TESTS_STATUS_XCOM_KEY else None
        context = self.make_context(ti)

        with caplog.at_level(logging.INFO), pytest.raises(AirflowException, match="finished with status 'fail'"):
            sensor.poke(context)

        assert any(
            "1 out of 2 tests passed, 1 failed" in message and "test.pkg.unique_orders_id" in message
            for message in caplog.messages
        )

    def test_execute_complete_logs_summary_from_event(self, caplog):
        sensor = self.make_sensor()
        ti = MagicMock()
        ti.xcom_pull.return_value = None
        event = {
            "status": "success",
            "test_result_summary": {
                "status": "pass",
                "passed_count": 3,
                "failed_count": 0,
                "total_count": 3,
                "failed_tests": [],
            },
        }

        with caplog.at_level(logging.INFO):
            sensor.execute_complete({"dag_run": MagicMock(), "ti": ti}, event)

        assert f"3 out of 3 tests passed for '{self.MODEL_UID}'." in caplog.messages

    def test_log_test_result_summary_notes_truncation(self, caplog):
        sensor = self.make_sensor()
        summary = TestResultSummary(
            status=DbtTestStatus.FAIL,
            passed_count=0,
            failed_count=7,
            total_count=7,
            failed_tests=tuple(f"test.pkg.test_{index}" for index in range(5)),
        )

        with caplog.at_level(logging.INFO):
            sensor._log_test_result_summary(summary)

        assert any("(showing first 5 of 7)" in message for message in caplog.messages)

    def test_log_test_result_summary_reports_skipped_tests(self, caplog):
        sensor = self.make_sensor()
        summary = TestResultSummary(
            status=DbtTestStatus.FAIL,
            passed_count=1,
            failed_count=1,
            total_count=3,
            failed_tests=("test.pkg.unique_orders_id",),
            skipped_count=1,
        )

        with caplog.at_level(logging.INFO):
            sensor._log_test_result_summary(summary)

        assert any(
            f"1 out of 3 tests passed, 1 failed, 1 skipped for '{self.MODEL_UID}'" in message
            for message in caplog.messages
        )

    def test_poke_returns_false_when_no_status_yet(self):
        """When the aggregated test status has not been pushed yet, poke should return False."""
        sensor = self.make_sensor()
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.return_value = None
        context = self.make_context(ti)

        assert sensor.poke(context) is False

    def test_poke_reads_correct_xcom_key(self):
        """Poke should pull from the _tests_status XCom key, not the regular _status key."""
        sensor = self.make_sensor()
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.return_value = "pass"
        context = self.make_context(ti)

        sensor.poke(context)

        # Verify xcom_pull was called with the aggregated tests_status key
        calls = ti.xcom_pull.call_args_list
        xcom_keys_used = [call.kwargs.get("key") or call[1].get("key") for call in calls]
        assert self.TESTS_STATUS_XCOM_KEY in xcom_keys_used

    def test_fallback_runs_dbt_test_on_retry(self):
        """On retry (try_number > 1) with a terminated producer, ``poke`` should
        invoke ``_fallback_to_non_watcher_run``, which runs ``dbt test --select <model>``
        locally for this model.
        """
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "success"
        sensor.build_and_run_cmd = MagicMock()
        mock_fallback_to_non_watcher_run = MagicMock(side_effect=sensor._fallback_to_non_watcher_run)
        sensor._fallback_to_non_watcher_run = mock_fallback_to_non_watcher_run
        ti = MagicMock()
        ti.try_number = 2
        context = self.make_context(ti)

        result = sensor.poke(context)

        assert result is True
        mock_fallback_to_non_watcher_run.assert_called_once()
        sensor.build_and_run_cmd.assert_called_once()
        _, kwargs = sensor.build_and_run_cmd.call_args
        assert kwargs["cmd_flags"] == ["--select", DbtNode.get_resource_name_from_unique_id(self.MODEL_UID)]

    def test_fallback_invokes_on_warning_callback_subprocess(self):
        """A warning that only shows up when the test task reruns dbt on retry or clear still calls the callback."""
        from cosmos.hooks.subprocess import FullOutputSubprocessResult

        callback = MagicMock()
        sensor = self.make_sensor(on_warning_callback=callback, invocation_mode=InvocationMode.SUBPROCESS)
        full_output = [
            "20:30:02  Warning in test not_null_orders_id (models/schema.yml)",
            "20:30:02  Got 1 result, configured to warn if != 0",
            "20:30:03  Done. PASS=1 WARN=1 ERROR=0 SKIP=0 TOTAL=2",
        ]
        sensor.build_and_run_cmd = MagicMock(return_value=FullOutputSubprocessResult(0, full_output[-1], full_output))
        context = self.make_context(MagicMock(try_number=2))

        assert sensor._fallback_to_non_watcher_run(2, context) is True

        callback.assert_called_once()
        warning_context = callback.call_args.args[0]
        assert warning_context["test_names"] == ["not_null_orders_id"]
        assert warning_context["test_results"] == ["Got 1 result, configured to warn if != 0"]

    def test_fallback_invokes_on_warning_callback_dbt_runner(self):
        callback = MagicMock()
        sensor = self.make_sensor(on_warning_callback=callback, invocation_mode=InvocationMode.DBT_RUNNER)
        warned = MagicMock(status="warn", message="Got 1 result, configured to warn if != 0")
        warned.node.name = "not_null_orders_id"
        passed = MagicMock(status="pass", message=None)
        sensor.build_and_run_cmd = MagicMock(return_value=MagicMock(result=MagicMock(results=[warned, passed])))
        context = self.make_context(MagicMock(try_number=2))

        assert sensor._fallback_to_non_watcher_run(2, context) is True

        callback.assert_called_once()
        assert callback.call_args.args[0]["test_names"] == ["not_null_orders_id"]
        assert callback.call_args.args[0]["test_results"] == ["Got 1 result, configured to warn if != 0"]

    def test_fallback_does_not_invoke_on_warning_callback_without_warnings(self):
        from cosmos.hooks.subprocess import FullOutputSubprocessResult

        callback = MagicMock()
        sensor = self.make_sensor(on_warning_callback=callback, invocation_mode=InvocationMode.SUBPROCESS)
        full_output = ["20:30:03  Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2"]
        sensor.build_and_run_cmd = MagicMock(return_value=FullOutputSubprocessResult(0, full_output[-1], full_output))

        assert sensor._fallback_to_non_watcher_run(2, self.make_context(MagicMock(try_number=2))) is True
        callback.assert_not_called()

    def test_on_warning_callback_error_fails_the_task_as_in_local_mode(self):
        """The callback error is not swallowed: the task fails, as DbtTestLocalOperator does."""
        callback = MagicMock(side_effect=RuntimeError("alerting is down"))
        sensor = self.make_sensor(on_warning_callback=callback)
        summary = {
            "status": "pass",
            "passed_count": 1,
            "failed_count": 0,
            "total_count": 1,
            "failed_tests": [],
            "warned_tests": ["not_null_orders_id"],
            "warned_results": ["Got 1 result, configured to warn if != 0"],
        }
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.side_effect = lambda *_, key=None, **__: summary if key == self.TESTS_STATUS_XCOM_KEY else None

        with pytest.raises(RuntimeError, match="alerting is down"):
            sensor.poke(self.make_context(ti))

    def make_xcom_ti(self, model_status: str | None) -> MagicMock:
        xcoms: dict = {self.TESTS_STATUS_XCOM_KEY: "fail"}
        if model_status is not None:
            xcoms["model__jaffle_shop__stg_orders_status"] = {"status": model_status, "outlet_uris": []}
        ti = MagicMock()
        ti.try_number = 1
        ti.xcom_pull.side_effect = lambda *args, key=None, **kwargs: xcoms.get(key)
        return ti

    @pytest.mark.parametrize("retries", [0, 1])
    def test_poke_runs_tests_on_first_try_when_model_did_not_succeed(self, retries):
        """#3023: dbt never runs a model's tests when the model did not succeed, so run them on try 1.
        #3206: also without retries, e.g. a test task cleared together with its failed model."""
        sensor = self.make_sensor(retries=retries)
        sensor._get_producer_task_status.return_value = "success"
        sensor.build_and_run_cmd = MagicMock()
        context = self.make_context(self.make_xcom_ti("failed"))

        assert sensor.poke(context) is True
        _, kwargs = sensor.build_and_run_cmd.call_args
        assert kwargs["cmd_flags"] == ["--select", DbtNode.get_resource_name_from_unique_id(self.MODEL_UID)]

    @pytest.mark.parametrize(
        "model_status",
        [
            # dbt ran the tests and at least one failed.
            "success",
            # The producer reported no status for the model.
            None,
        ],
    )
    @pytest.mark.parametrize("retries", [0, 1])
    def test_poke_raises_on_first_try_when_tests_may_have_run(self, model_status, retries):
        sensor = self.make_sensor(retries=retries)
        sensor._get_producer_task_status.return_value = "success"
        sensor.build_and_run_cmd = MagicMock()
        context = self.make_context(self.make_xcom_ti(model_status))

        with pytest.raises(AirflowException, match="finished with status 'fail'"):
            sensor.poke(context)
        sensor.build_and_run_cmd.assert_not_called()

    def test_fallback_via_poke_does_not_forward_producer_flags(self):
        """Driving through ``poke`` on retry, the fallback should issue ``dbt test`` with
        a ``--select <model>`` selector only. Producer flags must not be forwarded since
        some (e.g. ``--full-refresh``) are invalid for ``dbt test``.
        """
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "success"
        sensor.build_and_run_cmd = MagicMock()
        mock_fallback_to_non_watcher_run = MagicMock(side_effect=sensor._fallback_to_non_watcher_run)
        sensor._fallback_to_non_watcher_run = mock_fallback_to_non_watcher_run
        ti = MagicMock()
        ti.try_number = 2
        # If producer flags were forwarded, this would leak into cmd_flags.
        ti.task.dag.get_task.return_value.add_cmd_flags.return_value = ["--full-refresh"]
        context = self.make_context(ti)

        assert sensor.poke(context) is True

        mock_fallback_to_non_watcher_run.assert_called_once()
        _, kwargs = sensor.build_and_run_cmd.call_args
        assert kwargs["cmd_flags"] == ["--select", DbtNode.get_resource_name_from_unique_id(self.MODEL_UID)]
        assert "--full-refresh" not in kwargs["cmd_flags"]
        assert sensor.base_cmd == ["test"]

    def test_fallback_via_poke_preserves_version_suffix(self):
        """Versioned dbt models (e.g. ``model.pkg.my_model.v1``) must select the full
        ``my_model.v1`` resource name, not just the trailing ``v1`` segment.
        """
        versioned_uid = "model.jaffle_shop.stg_orders.v1"
        extra_context = {"dbt_node_config": {"unique_id": versioned_uid}}
        sensor = DbtTestWatcherOperator(
            task_id="stg_orders_v1.test",
            project_dir="/tmp/project",
            profile_config=None,
            deferrable=True,
            extra_context=extra_context,
        )
        sensor._get_producer_task_status = MagicMock(return_value="success")
        sensor.build_and_run_cmd = MagicMock()
        mock_fallback_to_non_watcher_run = MagicMock(side_effect=sensor._fallback_to_non_watcher_run)
        sensor._fallback_to_non_watcher_run = mock_fallback_to_non_watcher_run
        ti = MagicMock()
        ti.try_number = 2
        context = self.make_context(ti)

        assert sensor.poke(context) is True

        mock_fallback_to_non_watcher_run.assert_called_once()
        _, kwargs = sensor.build_and_run_cmd.call_args
        assert kwargs["cmd_flags"] == ["--select", "stg_orders.v1"]

    def test_retry_keeps_polling_when_producer_still_running(self):
        """On retry, if the producer is still running, the test sensor should keep polling instead of raising."""
        sensor = self.make_sensor()
        sensor._get_producer_task_status.return_value = "running"
        ti = MagicMock()
        ti.try_number = 2
        ti.xcom_pull.return_value = None
        context = self.make_context(ti)

        result = sensor.poke(context)
        assert result is False


class TestDefaultFreshnessCallback:
    """Tests for the _default_freshness_callback function."""

    def test_returns_empty_when_no_nodes(self):
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=None, sources_json=None
        )
        assert result == []

    def test_returns_empty_when_no_stale_sources(self):
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "model.pkg.m1": DbtNode(
                unique_id="model.pkg.m1",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.src1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
        }
        sources_json = {"results": [{"unique_id": "source.pkg.src1", "status": "pass"}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        assert result == []

    @pytest.mark.parametrize("status", ["warn", "error", "Warn", "Error"])
    def test_stale_source_status_is_case_insensitive(self, status):
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "model.pkg.m1": DbtNode(
                unique_id="model.pkg.m1",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.src1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
        }
        sources_json = {"results": [{"unique_id": "source.pkg.src1", "status": status}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        assert [unique_id for unique_id, _state in result] == ["model.pkg.m1"]

    def test_returns_transitive_dependents_of_stale_source(self):
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "source.pkg.src1": DbtNode(
                unique_id="source.pkg.src1",
                resource_type=DbtResourceType.SOURCE,
                depends_on=[],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
            "model.pkg.m1": DbtNode(
                unique_id="model.pkg.m1",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.src1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
            "model.pkg.m2": DbtNode(
                unique_id="model.pkg.m2",
                resource_type=DbtResourceType.MODEL,
                depends_on=["model.pkg.m1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
        }
        sources_json = {"results": [{"unique_id": "source.pkg.src1", "status": "error"}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        assert {uid for uid, _ in result} == {"model.pkg.m1", "model.pkg.m2"}
        assert all(state == "skipped" for _, state in result)

    def test_excludes_test_nodes(self):
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "source.pkg.src1": DbtNode(
                unique_id="source.pkg.src1",
                resource_type=DbtResourceType.SOURCE,
                depends_on=[],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
            "model.pkg.m1": DbtNode(
                unique_id="model.pkg.m1",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.src1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
            "test.pkg.t1": DbtNode(
                unique_id="test.pkg.t1",
                resource_type=DbtResourceType.TEST,
                depends_on=["model.pkg.m1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
        }
        sources_json = {"results": [{"unique_id": "source.pkg.src1", "status": "warn"}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        # Only model nodes, not test nodes
        assert result == [("model.pkg.m1", "skipped")]

    def test_includes_semantic_metric_view_nodes(self):
        """Semantic metric view nodes (Databricks metric views, Snowflake semantic views) downstream of a
        stale source must be skipped/excluded like any other model — regression test for
        DbtResourceType.SEMANTIC_METRIC_VIEW previously being omitted from _excludable_resource_types,
        which would have let dbt build them against stale upstream data in WATCHER mode."""
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "source.pkg.src1": DbtNode(
                unique_id="source.pkg.src1",
                resource_type=DbtResourceType.SOURCE,
                depends_on=[],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
            ),
            "model.pkg.m1": DbtNode(
                unique_id="model.pkg.m1",
                resource_type=DbtResourceType.SEMANTIC_METRIC_VIEW,
                depends_on=["source.pkg.src1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/m.sql"),
                config={"materialized": "metric_view"},
            ),
        }
        sources_json = {"results": [{"unique_id": "source.pkg.src1", "status": "error"}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        assert result == [("model.pkg.m1", "skipped")]

    def test_node_with_clean_upstream_not_skipped(self):
        """A node that depends on both a stale source and a clean model should not be skipped.

        Graph:  stale_src → A ← clean_model
                              ↓
                              C

        A has a clean path via clean_model so A (and therefore C) should run.
        """
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "model.pkg.clean_model": DbtNode(
                unique_id="model.pkg.clean_model",
                resource_type=DbtResourceType.MODEL,
                depends_on=[],
                path_base=Path("/tmp"),
                original_file_path=Path("models/clean.sql"),
            ),
            "model.pkg.A": DbtNode(
                unique_id="model.pkg.A",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.stale_src", "model.pkg.clean_model"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/a.sql"),
            ),
            "model.pkg.C": DbtNode(
                unique_id="model.pkg.C",
                resource_type=DbtResourceType.MODEL,
                depends_on=["model.pkg.A"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/c.sql"),
            ),
        }
        sources_json = {"results": [{"unique_id": "source.pkg.stale_src", "status": "warn"}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        # A has a clean path via clean_model → neither A nor C should be skipped
        assert result == []

    def test_node_skipped_only_when_all_upstreams_stale(self):
        """A node whose every upstream is stale or already skipped must be skipped.

        Graph:  stale_src1 → A
                stale_src2 → B
                             A, B → C   (both parents stale → C must be skipped)
                             A    → D   (only A stale, but A has no clean path → D skipped)
        """
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "model.pkg.A": DbtNode(
                unique_id="model.pkg.A",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.stale_src1"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/a.sql"),
            ),
            "model.pkg.B": DbtNode(
                unique_id="model.pkg.B",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.stale_src2"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/b.sql"),
            ),
            "model.pkg.C": DbtNode(
                unique_id="model.pkg.C",
                resource_type=DbtResourceType.MODEL,
                depends_on=["model.pkg.A", "model.pkg.B"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/c.sql"),
            ),
            "model.pkg.D": DbtNode(
                unique_id="model.pkg.D",
                resource_type=DbtResourceType.MODEL,
                depends_on=["model.pkg.A"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/d.sql"),
            ),
        }
        sources_json = {
            "results": [
                {"unique_id": "source.pkg.stale_src1", "status": "error"},
                {"unique_id": "source.pkg.stale_src2", "status": "error"},
            ]
        }
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        assert {uid for uid, _ in result} == {"model.pkg.A", "model.pkg.B", "model.pkg.C", "model.pkg.D"}
        assert all(state == "skipped" for _, state in result)

    def test_already_visited_dependent_not_processed_twice(self):
        """A dependent reachable via two stale paths is only processed once.

        Graph:  stale_src → A
                stale_src → B
                A, B → C

        A and B are both direct dependents of stale_src.  C depends on both A and B.
        When A is processed, C is added to visited.  When B is then processed, C is
        already in visited → the ``if dependent_id in visited: continue`` branch fires.
        All three (A, B, C) must still appear in the skip set.
        """
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        nodes = {
            "model.pkg.A": DbtNode(
                unique_id="model.pkg.A",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.stale_src"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/a.sql"),
            ),
            "model.pkg.B": DbtNode(
                unique_id="model.pkg.B",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.stale_src"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/b.sql"),
            ),
            "model.pkg.C": DbtNode(
                unique_id="model.pkg.C",
                resource_type=DbtResourceType.MODEL,
                depends_on=["model.pkg.A", "model.pkg.B"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/c.sql"),
            ),
        }
        sources_json = {"results": [{"unique_id": "source.pkg.stale_src", "status": "error"}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        assert {uid for uid, _ in result} == {"model.pkg.A", "model.pkg.B", "model.pkg.C"}
        assert all(state == "skipped" for _, state in result)

    def test_dependent_node_missing_from_nodes_is_skipped(self):
        """A dependent_id whose node cannot be resolved via ``nodes.get`` is silently ignored.

        This covers the ``if dependent_node is None: continue`` guard.  In normal operation the
        dependents reverse-map is built from ``nodes.items()`` so every id is present; this test
        simulates a lookup returning ``None`` (e.g. a corrupt or trimmed nodes dict) by using a
        dict subclass that overrides ``get`` to return ``None`` for the nominated key.
        """
        from cosmos.constants import DbtResourceType
        from cosmos.dbt.graph import DbtNode

        class _NullOnGet(dict):  # type: ignore[type-arg]
            """dict that returns None for keys listed in ``_null_keys``."""

            def __init__(self, null_keys: set, *args, **kwargs):  # type: ignore[type-arg]
                super().__init__(*args, **kwargs)
                self._null_keys = null_keys

            def get(self, key, default=None):  # type: ignore[override]
                if key in self._null_keys:
                    return None
                return super().get(key, default)

        raw_nodes = {
            "model.pkg.A": DbtNode(
                unique_id="model.pkg.A",
                resource_type=DbtResourceType.MODEL,
                depends_on=["source.pkg.stale_src"],
                path_base=Path("/tmp"),
                original_file_path=Path("models/a.sql"),
            ),
        }
        # nodes.get("model.pkg.A") will return None → the node is silently skipped
        nodes = _NullOnGet({"model.pkg.A"}, raw_nodes)
        sources_json = {"results": [{"unique_id": "source.pkg.stale_src", "status": "error"}]}
        result = _default_freshness_callback(
            context=MagicMock(), dag=None, task_group=None, nodes=nodes, sources_json=sources_json
        )
        assert result == []


class TestProducerSourceFreshness:
    """Tests for source freshness methods on DbtProducerWatcherOperator."""

    def _make_producer(self, **kwargs):
        from airflow import DAG

        with DAG(dag_id="test_freshness_dag", start_date=datetime(2023, 1, 1)):
            producer = DbtProducerWatcherOperator(
                project_dir=str(DBT_PROJECT_PATH),
                profile_config=profile_config,
                **kwargs,
            )
        return producer

    def test_init_check_source_freshness_defaults_to_false(self):
        producer = self._make_producer()
        assert producer._check_source_freshness is False

    def test_init_stores_check_source_freshness_flag(self):
        producer = self._make_producer(_check_source_freshness=True)
        assert producer._check_source_freshness is True

    def test_push_node_state_xcom(self):
        producer = self._make_producer()
        ti = MagicMock()
        producer._push_node_state_xcom(ti, "model.pkg.my_model", "skipped")
        ti.xcom_push.assert_called_once_with(
            key="model__pkg__my_model_status", value={"status": "skipped", "outlet_uris": []}
        )

    def test_apply_node_state_tokens_updates_exclude(self):
        producer = self._make_producer()
        producer.exclude = None
        ti = MagicMock()
        context = {"ti": ti}
        producer._apply_node_state_tokens(context, [("model.pkg.m1", "skipped"), ("model.pkg.m2", "skipped")])
        # Both models should be pushed with their state
        assert ti.xcom_push.call_count == 2
        # Exclude should contain the model short names
        assert "m1" in producer.exclude
        assert "m2" in producer.exclude

    def test_apply_node_state_tokens_appends_to_existing_exclude(self):
        producer = self._make_producer()
        producer.exclude = "existing_model"
        ti = MagicMock()
        context = {"ti": ti}
        producer._apply_node_state_tokens(context, [("model.pkg.m1", "skipped")])
        assert "existing_model" in producer.exclude
        assert "m1" in producer.exclude

    def test_apply_node_state_tokens_skips_malformed_unique_id(self):
        producer = self._make_producer()
        producer.exclude = None
        ti = MagicMock()
        context = {"ti": ti}
        producer._apply_node_state_tokens(context, [("malformed_uid", "skipped"), ("model.pkg.m1", "skipped")])
        # The malformed id is skipped while the valid one still makes it into exclude.
        assert producer.exclude == "m1"

    def test_apply_node_state_tokens_noop_when_empty(self):
        producer = self._make_producer()
        producer.exclude = None
        ti = MagicMock()
        context = {"ti": ti}
        producer._apply_node_state_tokens(context, [])
        ti.xcom_push.assert_not_called()
        assert producer.exclude is None

    def test_apply_node_state_tokens_failed_state_updates_exclude(self):
        producer = self._make_producer()
        producer.exclude = None
        ti = MagicMock()
        context = {"ti": ti}
        producer._apply_node_state_tokens(context, [("model.pkg.m1", "failed")])
        ti.xcom_push.assert_called_once_with(key="model__pkg__m1_status", value={"status": "failed", "outlet_uris": []})
        assert "m1" in producer.exclude

    @pytest.mark.parametrize("state", ["success", "Success", "warn", "Warn"])
    def test_apply_node_state_tokens_success_state_does_not_update_exclude(self, state):
        producer = self._make_producer()
        producer.exclude = None
        ti = MagicMock()
        context = {"ti": ti}
        producer._apply_node_state_tokens(context, [("model.pkg.m1", state)])
        ti.xcom_push.assert_called_once_with(key="model__pkg__m1_status", value={"status": state, "outlet_uris": []})
        assert producer.exclude is None

    def test_run_dbt_runner_skips_callback_during_source_freshness(self):
        """run_dbt_runner must not register the XCom-pushing callback during the source freshness
        pre-check.  Registering it would leave a stale entry in _dbt_runner_callbacks that fires
        again for every event during the subsequent dbt build, producing duplicate log lines.
        """
        producer = self._make_producer(_check_source_freshness=True)
        producer._dbt_runner_callbacks = None

        context = MagicMock()
        context.get.side_effect = lambda key, default=None: True if key == "_check_source_freshness" else default

        from cosmos.operators.local import DbtLocalBaseOperator

        with patch.object(
            DbtLocalBaseOperator,
            "run_dbt_runner",
            return_value=MagicMock(),
        ) as mock_super:
            producer.run_dbt_runner(command=["dbt", "source", "freshness"], env={}, cwd="/tmp", context=context)

        # The callback list must remain untouched — no watcher callback appended
        assert producer._dbt_runner_callbacks is None
        mock_super.assert_called_once()


class TestStdoutFilter:
    """Tests for ``_StdoutFilter``, the stdout proxy used during DBT_RUNNER execution.

    Regression coverage for issue #2649: non-JSON stdout written by third-party libraries
    (e.g. the Snowflake connector's externalbrowser auth URL) must surface to the task log
    instead of being silently discarded.

    The filter forwards non-JSON lines to the pre-redirect ``sys.stdout`` (captured at
    construction). These tests substitute a ``StringIO`` for that target and assert what
    lands there.
    """

    @staticmethod
    def _make_filter() -> tuple[_StdoutFilter, io.StringIO]:
        target = io.StringIO()
        f = _StdoutFilter()
        f._target = target  # type: ignore[attr-defined]
        return f, target

    def test_json_line_is_dropped(self):
        f, target = self._make_filter()
        f.write('{"info": {"msg": "raw dbt json"}}\n')
        assert target.getvalue() == ""

    def test_non_json_line_is_forwarded_to_target(self):
        f, target = self._make_filter()
        snowflake_prompt = "Going to open: https://login.snowflakecomputing.com/oauth/authorize?... to authenticate..."
        f.write(snowflake_prompt + "\n")
        assert snowflake_prompt in target.getvalue()

    def test_partial_writes_buffer_until_newline(self):
        f, target = self._make_filter()
        f.write("hello ")
        assert target.getvalue() == ""
        f.write("world\n")
        assert "hello world" in target.getvalue()

    def test_flush_emits_trailing_partial_line(self):
        f, target = self._make_filter()
        f.write("trailing line without newline")
        assert target.getvalue() == ""
        f.flush()
        assert "trailing line without newline" in target.getvalue()

    def test_mixed_json_and_plain_lines(self):
        f, target = self._make_filter()
        f.write('{"info": {"msg": "json line"}}\n')
        f.write("plain text from third-party lib\n")
        f.write('{"info": {"msg": "another json"}}\n')
        out = target.getvalue()
        assert "plain text from third-party lib" in out
        assert "json line" not in out
        assert "another json" not in out

    def test_no_recursion_when_log_handler_writes_back_to_filter(self, caplog):
        """Regression: if a log handler is bound to ``sys.stdout`` while the filter is
        active, the handler writes formatted log records back into the filter. The filter
        must not re-enter the logging framework (which would deadlock/recurse on
        ``StreamHandler.emit`` → ``stream.flush`` → ``_emit`` → ``logger.info``) and must
        not double-deliver the record to other handlers (which broke
        ``test_dbt_dag_with_watcher``'s ``message_count == 1`` assertion).
        """
        import contextlib

        f, target = self._make_filter()
        watcher_logger = logging.getLogger("cosmos.operators.watcher")
        handler = logging.StreamHandler(stream=f)
        handler.setLevel(logging.INFO)
        handler.setFormatter(logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s"))
        watcher_logger.addHandler(handler)
        try:
            with caplog.at_level(logging.INFO, logger="cosmos.operators.watcher"), contextlib.redirect_stdout(f):
                # Mirror cosmos.dbt.runner.run_command's log call: the embedded newlines
                # force the buffer to hold a partial line across the _emit boundary, which
                # is what triggered the flush-recursion path in production.
                watcher_logger.info("Trying to run dbtRunner with:\n %s\n in %s", ["build"], "/tmp/x")
        finally:
            watcher_logger.removeHandler(handler)
        # Original record reaches caplog exactly once — _emit forwards the handler's
        # write to the captured target, not back through the logger.
        assert caplog.text.count("Trying to run dbtRunner with:") == 1
        assert "Trying to run dbtRunner with:" in target.getvalue()


class TestStoreDbtResourceStatusFromLogNonJson:
    """Regression coverage for issue #2649: in SUBPROCESS mode, non-JSON stdout lines
    (e.g. Snowflake externalbrowser auth URL) must surface to the task log instead of
    being silently demoted to DEBUG.
    """

    def test_non_json_line_is_logged_at_info(self, caplog):
        ti = _MockTI()
        ctx = {"ti": ti}
        snowflake_prompt = "Going to open: https://login.snowflakecomputing.com/oauth/authorize?... to authenticate..."
        with caplog.at_level(logging.INFO, logger="cosmos.operators._watcher.base"):
            store_dbt_resource_status_from_log(
                snowflake_prompt,
                {"context": ctx},
                tests_per_model={},
                test_results_per_model={},
            )
        assert snowflake_prompt in caplog.text
        assert len(ti.store) == 0  # parser must not push XCom for non-JSON lines

    def test_empty_line_is_not_logged(self, caplog):
        ti = _MockTI()
        ctx = {"ti": ti}
        with caplog.at_level(logging.INFO, logger="cosmos.operators._watcher.base"):
            store_dbt_resource_status_from_log("", {"context": ctx}, tests_per_model={}, test_results_per_model={})
        assert caplog.text == ""


@patch("cosmos.operators.local.DbtLocalBaseOperator.on_kill")
def test_producer_on_kill_pushes_unfinished_dbt_events(mock_parent_on_kill):
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    ti = MagicMock()
    get_unfinished_dbt_events(ti)["model.pkg.my_model"] = {"status": "started"}
    op._producer_context = {"ti": ti}

    op.on_kill()

    mock_parent_on_kill.assert_called_once_with()
    ti.xcom_push.assert_called_once_with(key="model__pkg__my_model_dbt_event", value={"status": "started"})


def test_producer_on_kill_pushes_unfinished_dbt_events_after_dbt_exited():
    op = DbtProducerWatcherOperator(project_dir=".", profile_config=None, invocation_mode=InvocationMode.SUBPROCESS)
    exited_dbt = subprocess.Popen([sys.executable, "-c", ""])
    exited_dbt.wait()
    op.subprocess_hook.sub_process = exited_dbt
    ti = MagicMock()
    get_unfinished_dbt_events(ti)["model.pkg.my_model"] = {"status": "started"}
    op._producer_context = {"ti": ti}

    with pytest.raises(ProcessLookupError):
        op.on_kill()

    ti.xcom_push.assert_called_once_with(key="model__pkg__my_model_dbt_event", value={"status": "started"})


def test_consumer_logs_started_model_when_producer_is_killed(caplog):
    xcoms: dict[str, Any] = {}
    producer_ti = MagicMock()
    producer_ti.xcom_push.side_effect = lambda key, value: xcoms.__setitem__(key, value)
    producer = DbtProducerWatcherOperator(project_dir=".", profile_config=None)
    producer._producer_context = {"ti": producer_ti}
    start_line = json.dumps(
        {
            "data": {
                "node_info": {
                    "unique_id": "model.pkg.my_model",
                    "node_status": "started",
                    "node_started_at": "2026-11-07T09:26:17",
                    "resource_type": "model",
                }
            },
            "info": {"name": "LogStartLine", "msg": "1 of 1 START sql view model public.my_model"},
        }
    )
    store_dbt_resource_status_from_log(start_line, {"context": producer._producer_context})
    with patch("cosmos.operators.local.DbtLocalBaseOperator.on_kill"):
        producer.on_kill()

    consumer = DbtConsumerWatcherSensor(
        task_id="my_model_run",
        project_dir=".",
        profiles_dir=".",
        profile_config=profile_config,
        extra_context={"dbt_node_config": {"unique_id": "model.pkg.my_model"}},
        producer_task_id="dbt_producer_watcher",
    )
    consumer_ti = MagicMock(try_number=1)
    consumer_ti.xcom_pull.side_effect = lambda task_ids, key: xcoms.get(key)
    with (
        patch.object(DbtConsumerWatcherSensor, "_get_producer_task_status", return_value=ProducerTaskState.FAILED),
        patch.object(DbtConsumerWatcherSensor, "_fallback_to_non_watcher_run", return_value=True),
        caplog.at_level(logging.INFO),
    ):
        consumer.poke({"ti": consumer_ti})

    assert "[STARTED] Start: 09:26:17, Finish: N/A" in caplog.text
    assert "Search the log of task 'dbt_producer_watcher' for 'model.pkg.my_model'" in caplog.text
