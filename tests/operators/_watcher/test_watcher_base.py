import json
from datetime import datetime
from unittest.mock import MagicMock, Mock, patch

import pytest
from airflow.exceptions import AirflowException, AirflowSkipException

from cosmos.listeners.dag_run_listener import EventStatus
from cosmos.operators._watcher.base import (
    BaseConsumerSensor,
    _process_dbt_log_event,
    store_dbt_resource_status_from_log,
)
from cosmos.operators._watcher.state import get_unfinished_dbt_events, push_unfinished_dbt_events
from cosmos.operators._watcher.triggerer import WatcherEventReason
from cosmos.operators.local import DbtRunLocalOperator
from tests.utils import AIRFLOW_VERSION

try:
    from airflow.sdk import DAG
    from airflow.sdk.definitions.asset import Asset, AssetAlias
except ImportError:  # Airflow 2, where the tests that use them are skipped
    from airflow import DAG


def make_consumer_sensor():
    class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
        something_to_be_implemented = True

    extra_context = {"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}}
    sensor = SubclassBaseConsumerSensor(
        task_id="test_sensor",
        producer_task_id="dbt_run_local",
        profile_config=None,
        project_dir="/tmp/sample_project",
        extra_context=extra_context,
    )
    return sensor


def make_consumer_sensor():
    class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
        something_to_be_implemented = True

    extra_context = {"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}}
    sensor = SubclassBaseConsumerSensor(
        task_id="test_sensor",
        producer_task_id="dbt_run_local",
        profile_config=None,
        project_dir="/tmp/sample_project",
        extra_context=extra_context,
    )
    return sensor


class TestBaseConsumerSensor:

    def test_extra_context_is_stored_on_instance(self):
        """Consumer sensor stores extra_context so it is available at runtime."""

        class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
            something_to_be_implemented = True

        extra_context = {"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}, "run_id": "run_123"}
        sensor = SubclassBaseConsumerSensor(
            task_id="test_sensor",
            producer_task_id="dbt_run_local",
            profile_config=None,
            project_dir="/tmp/sample_project",
            extra_context=extra_context,
        )
        assert sensor.extra_context == extra_context
        assert sensor.model_unique_id == "model.jaffle_shop.stg_orders"

    def test_extra_context_defaults_to_empty_dict_when_not_passed(self):
        """When extra_context is not in kwargs, sensor.extra_context is {}."""

        class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
            something_to_be_implemented = True

        sensor = SubclassBaseConsumerSensor(
            task_id="test_sensor",
            producer_task_id="dbt_run_local",
            profile_config=None,
            project_dir="/tmp/sample_project",
        )
        assert sensor.extra_context == {}

    @pytest.mark.parametrize(
        "event_name,should_push",
        [
            (None, False),
            ("LogStartLine", False),
            ("NodeFinished", True),
            ("NodeStart", True),
        ],
    )
    def test_process_dbt_log_event_only_pushes_when_event_in_allowlist(self, event_name, should_push):
        """Only dbt events whose names are in _DBT_EVENT_ALLOWLIST are pushed to XCom."""
        task_instance = Mock()

        dbt_log = {
            "data": {
                "node_info": {
                    "unique_id": "model.test.my_model",
                    "node_status": "success",
                    "node_started_at": "2024-01-01T00:00:00",
                    "node_finished_at": "2024-01-01T00:01:00",
                },
                "msg": "model finished",
            },
            "info": {"name": event_name} if event_name is not None else {},
        }

        with patch("cosmos.operators._watcher.base.safe_xcom_push") as mock_push:
            _process_dbt_log_event(task_instance, dbt_log)

            if should_push:
                mock_push.assert_called_once()
                call_kwargs = mock_push.call_args.kwargs
                assert call_kwargs["key"] == "model__test__my_model_dbt_event"
                assert call_kwargs["value"]["status"] == "success"
                assert call_kwargs["value"]["msg"] == "model finished"
            else:
                mock_push.assert_not_called()

    def test_process_dbt_log_event_skips_when_no_unique_id(self):
        """Events with no node_info.unique_id are not pushed."""
        task_instance = Mock()

        dbt_log = {
            "data": {"node_info": {}, "msg": "some log"},
            "info": {"name": "NodeFinished"},
        }

        with patch("cosmos.operators._watcher.base.safe_xcom_push") as mock_push:
            _process_dbt_log_event(task_instance, dbt_log)
            mock_push.assert_not_called()

    def test_process_dbt_log_event_captures_error_from_run_result_message(self):
        """dbt-runner mode: the error text lives in NodeFinished.data.run_result.message (data.msg/info.msg
        are empty there). It must reach the consumer's _dbt_event."""
        task_instance = Mock()
        dbt_log = {
            "data": {
                "node_info": {
                    "unique_id": "model.test.bad_model",
                    "node_status": "error",
                    "node_started_at": "2024-01-01T00:00:00",
                    "node_finished_at": "2024-01-01T00:01:00",
                },
                "run_result": {"status": "error", "message": "Runtime Error ... Catalog Error: Table does not exist!"},
                "msg": "",
            },
            "info": {"name": "NodeFinished", "msg": ""},
        }

        with patch("cosmos.operators._watcher.base.safe_xcom_push") as mock_push:
            _process_dbt_log_event(task_instance, dbt_log)

        value = mock_push.call_args.kwargs["value"]
        assert value["status"] == "error"
        assert value["msg"] == "Runtime Error ... Catalog Error: Table does not exist!"

    def test_execute_complete_raises_airflow_skip_exception_when_status_is_skipped(self):
        """execute_complete raises AirflowSkipException when the trigger sends status='skipped'."""

        class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
            something_to_be_implemented = True

        sensor = SubclassBaseConsumerSensor(
            task_id="test_sensor",
            producer_task_id="dbt_run_local",
            profile_config=None,
            project_dir="/tmp/sample_project",
            extra_context={"dbt_node_config": {"unique_id": "model.pkg.my_model"}},
        )
        context = {"ti": Mock()}
        with pytest.raises(AirflowSkipException, match="was skipped by the dbt command"):
            sensor.execute_complete(context, {"status": "skipped", "reason": "source_not_fresh"})

    def test_execute_complete_logs_dbt_event_on_success(self):
        """Deferrable path: execute_complete logs the per-node dbt event once on success, not only on failure.

        Regression for #2456 - removing the per-poll trigger log must not drop the single terminal log line."""

        class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
            something_to_be_implemented = True

        sensor = SubclassBaseConsumerSensor(
            task_id="test_sensor",
            producer_task_id="dbt_run_local",
            profile_config=None,
            project_dir="/tmp/sample_project",
            extra_context={"dbt_node_config": {"unique_id": "model.pkg.my_model"}},
        )
        context = {"ti": Mock()}
        with (
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value={"status": "success", "msg": "ok"}),
            patch("cosmos.operators._watcher.base._log_dbt_event") as mock_log,
        ):
            sensor.execute_complete(context, {"status": "success"})
        mock_log.assert_called_once()

    def test_poke_raises_airflow_skip_exception_when_status_is_skipped(self):
        """poke raises AirflowSkipException when node status is 'skipped'."""

        class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
            something_to_be_implemented = True

        sensor = SubclassBaseConsumerSensor(
            task_id="test_sensor",
            producer_task_id="dbt_run_local",
            profile_config=None,
            project_dir="/tmp/sample_project",
            extra_context={"dbt_node_config": {"unique_id": "model.pkg.my_model"}},
        )
        mock_ti = Mock()
        mock_ti.try_number = 1
        context = {"ti": mock_ti, "run_id": "run_123"}

        with (
            patch.object(sensor, "_get_producer_task_status", return_value="running"),
            patch.object(sensor, "_get_node_status", return_value="skipped"),
            patch.object(sensor, "_log_startup_events"),
        ):
            with pytest.raises(AirflowSkipException, match="was skipped by the dbt command"):
                sensor.poke(context)

    def test_poke_logs_dbt_event_only_at_terminal(self):
        """poke must not log the per-node dbt event while the node is still running (status None); it logs
        once the node is terminal. Regression for #2456 on the non-deferrable path."""

        class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
            something_to_be_implemented = True

        sensor = SubclassBaseConsumerSensor(
            task_id="test_sensor",
            producer_task_id="dbt_run_local",
            profile_config=None,
            project_dir="/tmp/sample_project",
            extra_context={"dbt_node_config": {"unique_id": "model.pkg.my_model"}},
        )
        mock_ti = Mock()
        mock_ti.try_number = 1
        context = {"ti": mock_ti, "run_id": "run_123"}

        with (
            patch.object(sensor, "_get_producer_task_status", return_value="running"),
            patch.object(sensor, "_log_startup_events"),
            patch.object(sensor, "_cache_compiled_sql"),
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value={"status": "success", "msg": "ok"}),
            patch("cosmos.operators._watcher.base._log_dbt_event") as mock_log,
        ):
            # Node still running: must not log (it would duplicate on each poke).
            with (
                patch.object(sensor, "_get_node_status", return_value=None),
                patch.object(sensor, "_handle_no_dbt_node_status", return_value=False),
            ):
                assert sensor.poke(context) is False
            mock_log.assert_not_called()

            # Node terminal: logs exactly once.
            with patch.object(sensor, "_get_node_status", return_value="success"):
                assert sensor.poke(context) is True
            mock_log.assert_called_once()


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestHandleNoDbtNodeStatus:
    """Tests for BaseConsumerSensor._handle_no_dbt_node_status."""

    def _make_sensor(self):
        sensor = make_consumer_sensor()
        sensor._get_producer_task_status = MagicMock(return_value=None)
        return sensor

    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    def test_producer_failed_with_no_poke_retries_falls_back(self, mock_fallback):
        sensor = self._make_sensor()
        sensor.poke_retry_number = 0
        context = MagicMock()

        result = sensor._handle_no_dbt_node_status("failed", try_number=1, context=context)

        assert result is True
        mock_fallback.assert_called_once_with(1, context)

    def test_producer_failed_with_poke_retries_raises(self):
        sensor = self._make_sensor()
        sensor.poke_retry_number = 1

        with pytest.raises(AirflowException, match="dbt build command failed"):
            sensor._handle_no_dbt_node_status("failed", try_number=1, context=MagicMock())

    @pytest.mark.parametrize("producer_state", ["skipped", "upstream_failed", "removed"])
    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    def test_producer_not_run_falls_back(self, mock_fallback, producer_state):
        sensor = self._make_sensor()
        context = MagicMock()

        result = sensor._handle_no_dbt_node_status(producer_state, try_number=1, context=context)

        assert result is True
        mock_fallback.assert_called_once_with(1, context)

    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    @patch("cosmos.operators._watcher.base.get_xcom_val")
    def test_producer_ended_logs_last_dbt_event_and_pointer(self, mock_get_xcom_val, mock_fallback, caplog):
        mock_get_xcom_val.return_value = {
            "status": "started",
            "start_time": "2026-11-16T10:00:00",
            "finish_time": None,
            "msg": "",
        }
        sensor = self._make_sensor()
        sensor.poke_retry_number = 0

        with caplog.at_level("INFO"):
            sensor._handle_no_dbt_node_status("failed", try_number=1, context=MagicMock())

        assert "[STARTED] Start: 10:00:00, Finish: N/A" in caplog.text
        assert "Search the log of task 'dbt_run_local' for 'model.jaffle_shop.stg_orders'" in caplog.text

    @patch("cosmos.operators._watcher.base.get_xcom_val")
    def test_producer_running_does_not_log_dbt_event(self, mock_get_xcom_val):
        sensor = self._make_sensor()

        sensor._handle_no_dbt_node_status("running", try_number=1, context=MagicMock())

        mock_get_xcom_val.assert_not_called()

    def test_no_status_increments_poke_retry(self):
        sensor = self._make_sensor()
        sensor.poke_retry_number = 0

        result = sensor._handle_no_dbt_node_status(None, try_number=1, context=MagicMock())

        assert result is False
        assert sensor.poke_retry_number == 1

    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    def test_producer_up_for_retry_keeps_waiting(self, mock_fallback):
        """The producer's retry_delay stays a pause before a node without a status is built."""
        sensor = self._make_sensor()
        sensor.poke_retry_number = 0

        result = sensor._handle_no_dbt_node_status("up_for_retry", try_number=1, context=MagicMock())

        assert result is False
        mock_fallback.assert_not_called()
        assert sensor.poke_retry_number == 1


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestHandleRetry:
    """Tests for BaseConsumerSensor._handle_retry (#3001)."""

    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    @pytest.mark.parametrize("node_status", [None, "failed", "skipped"])
    def test_producer_up_for_retry_falls_back(self, mock_fallback, node_status):
        """A producer waiting on its own retry will self-skip on that retry,
        so the sensor must fall back immediately instead of burning its own
        retries re-poking the producer's stale XCom."""
        sensor = make_consumer_sensor()
        context = MagicMock()

        with patch.object(sensor, "_get_node_status", return_value=node_status):
            result = sensor._handle_retry(try_number=2, producer_task_state="up_for_retry", context=context)

        assert result is True
        mock_fallback.assert_called_once_with(2, context)

    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    @pytest.mark.parametrize("state", ["success", "failed", "skipped", "upstream_failed", "removed"])
    def test_terminated_producer_falls_back(self, mock_fallback, state):
        sensor = make_consumer_sensor()
        context = MagicMock()

        result = sensor._handle_retry(try_number=2, producer_task_state=state, context=context)

        assert result is True
        mock_fallback.assert_called_once_with(2, context)

    @patch("cosmos.operators._watcher.base.BaseConsumerSensor._fallback_to_non_watcher_run", return_value=True)
    @pytest.mark.parametrize("state", ["running", "queued", "scheduled", "deferred", "up_for_reschedule", None])
    def test_active_producer_keeps_polling(self, mock_fallback, state):
        sensor = make_consumer_sensor()
        context = MagicMock()

        result = sensor._handle_retry(try_number=2, producer_task_state=state, context=context)

        assert result is None
        mock_fallback.assert_not_called()


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestPokeWithProducerUpForRetry:
    """Full poke() flow for #3001: while the producer waits on a retry that self-skips,
    the consumer raises for a failed node before falling back on its own retry."""

    def test_retry_poke_falls_back_instead_of_raising_the_stale_failure(self):
        sensor = make_consumer_sensor()
        mock_ti = Mock()
        mock_ti.try_number = 2
        context = {"ti": mock_ti, "run_id": "run_123"}

        with (
            patch.object(sensor, "_get_producer_task_status", return_value="up_for_retry"),
            patch.object(sensor, "_fallback_to_non_watcher_run", return_value=True) as mock_fallback,
            patch.object(sensor, "_get_node_status", return_value="failed"),
            patch.object(sensor, "_log_startup_events"),
        ):
            assert sensor.poke(context) is True

        mock_fallback.assert_called_once_with(2, context)

    @pytest.mark.parametrize("retries", [0, 1])
    @pytest.mark.parametrize("retry_queue", [None, "dbt_retry"])
    def test_failed_status_raises_before_consumer_retry(self, retries, retry_queue):
        """Do not run a failed model on try 1, even while the producer awaits its retry."""
        sensor = make_consumer_sensor()
        sensor.retries = retries
        sensor.queue = "dbt_consumer"
        mock_ti = Mock()
        mock_ti.try_number = 1
        context = {"ti": mock_ti, "run_id": "run_123"}

        with (
            patch("cosmos.settings.watcher_dbt_retry_queue", retry_queue),
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value=None),
            patch.object(sensor, "_get_producer_task_status", return_value="up_for_retry"),
            patch.object(sensor, "_get_node_status", return_value="failed"),
            patch.object(sensor, "_cache_compiled_sql"),
            patch.object(sensor, "_fallback_to_non_watcher_run", return_value=True) as mock_fallback,
            patch.object(sensor, "_log_startup_events"),
        ):
            with pytest.raises(AirflowException, match="finished with status 'failed'"):
                sensor.poke(context)
            mock_fallback.assert_not_called()
            if retries:
                mock_ti.try_number = 2
                assert sensor.poke(context) is True
                mock_fallback.assert_called_once_with(2, context)

    @pytest.mark.parametrize("try_number", [1, 2])
    def test_successful_node_still_resolves_while_producer_up_for_retry(self, try_number):
        """A node that succeeded before the producer failed keeps its result even
        while the producer sits up_for_retry."""
        sensor = make_consumer_sensor()
        mock_ti = Mock()
        mock_ti.try_number = try_number
        context = {"ti": mock_ti, "run_id": "run_123"}

        with (
            patch.object(sensor, "_get_producer_task_status", return_value="up_for_retry"),
            patch.object(sensor, "_get_node_status", return_value="success"),
            patch.object(sensor, "_cache_compiled_sql"),
            patch.object(sensor, "_fallback_to_non_watcher_run") as mock_fallback,
            patch.object(sensor, "_log_startup_events"),
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value=None),
        ):
            assert sensor.poke(context) is True

        mock_fallback.assert_not_called()


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestExecuteCompleteProducerUpForRetry:
    """execute_complete while the producer waits on a retry that self-skips (#3001)."""

    @pytest.mark.parametrize("retries", [0, 1])
    @pytest.mark.parametrize("retry_queue", [None, "dbt_retry"])
    def test_failed_node_event_raises_before_consumer_retry(self, retries, retry_queue):
        sensor = make_consumer_sensor()
        sensor.retries = retries
        sensor.queue = "dbt_consumer"
        mock_ti = Mock()
        mock_ti.try_number = 1
        context = {"ti": mock_ti, "run_id": "run_123"}
        event = {"status": "failed", "reason": WatcherEventReason.NODE_FAILED}

        with (
            patch("cosmos.settings.watcher_dbt_retry_queue", retry_queue),
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value=None),
            patch.object(sensor, "_get_producer_task_status", return_value="up_for_retry"),
            patch.object(sensor, "_fallback_to_non_watcher_run", return_value=True) as mock_fallback,
        ):
            with pytest.raises(AirflowException, match="failed. Review the producer task"):
                sensor.execute_complete(context, event)
            mock_fallback.assert_not_called()
            if retries:
                mock_ti.try_number = 2
                assert sensor.poke(context) is True
                mock_fallback.assert_called_once_with(2, context)


class TestBaseConsumerSensorEmitDatasets:
    """Tests for the dataset-emission logic hoisted into BaseConsumerSensor and shared by every
    ExecutionMode.WATCHER* consumer (SUBPROCESS, Kubernetes, GCP GKE)."""

    def _make_sensor(self, emit_datasets=True):
        class SubclassBaseConsumerSensor(BaseConsumerSensor, DbtRunLocalOperator):
            something_to_be_implemented = True

        sensor = SubclassBaseConsumerSensor(
            task_id="test_sensor",
            producer_task_id="dbt_run_local",
            profile_config=None,
            project_dir="/tmp/sample_project",
            extra_context={"dbt_node_config": {"unique_id": "model.pkg.my_model"}},
            deferrable=False,
        )
        sensor.emit_datasets = emit_datasets
        return sensor

    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_skipped_when_disabled(self, mock_register):
        sensor = self._make_sensor(emit_datasets=False)
        sensor._outlet_uris = ["postgres://host:5432/db/schema/table"]
        sensor._emit_datasets({"ti": MagicMock()})
        mock_register.assert_not_called()

    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_skipped_when_no_uris(self, mock_register):
        sensor = self._make_sensor()
        sensor._outlet_uris = []
        sensor._emit_datasets({"ti": MagicMock()})
        mock_register.assert_not_called()

    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_calls_register_dataset_on_task(self, mock_register):
        sensor = self._make_sensor()
        sensor._outlet_uris = ["postgres://host:5432/db/schema/table"]
        context = {"ti": MagicMock()}
        sensor._emit_datasets(context)

        mock_register.assert_called_once()
        task_arg, inlets, outlets, ctx, outlet_extras = mock_register.call_args[0]
        assert task_arg is sensor
        assert inlets == []
        assert [o.uri for o in outlets] == ["postgres://host:5432/db/schema/table"]
        assert ctx is context
        assert outlet_extras == {"postgres://host:5432/db/schema/table": {}}

    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_passes_asset_extra_of_each_outlet(self, mock_register):
        sensor = self._make_sensor()
        sensor._outlet_uris = ["postgres://host:5432/db/schema/table", "postgres://host:5432/db/other/table"]
        sensor._asset_extra = {"dbt_unique_id": "model.pkg.my_model"}

        sensor._emit_datasets({"ti": MagicMock()})

        assert mock_register.call_args[0][4] == {
            "postgres://host:5432/db/schema/table": {"dbt_unique_id": "model.pkg.my_model"},
            "postgres://host:5432/db/other/table": {"dbt_unique_id": "model.pkg.my_model"},
        }

    @pytest.mark.parametrize(
        "xcom_val, expected_asset_extra",
        [
            pytest.param(
                {"status": "success", "outlet_uris": [], "asset_extra": {"dbt_unique_id": "model.pkg.my_model"}},
                {"dbt_unique_id": "model.pkg.my_model"},
                id="with-extra",
            ),
            pytest.param({"status": "success", "outlet_uris": []}, {}, id="without-extra"),
        ],
    )
    def test_get_node_status_stores_asset_extra(self, xcom_val, expected_asset_extra):
        sensor = self._make_sensor()

        with patch("cosmos.operators._watcher.base.get_xcom_val", autospec=True, return_value=xcom_val):
            status = sensor._get_node_status(MagicMock(), {})

        assert status == "success"
        assert sensor._asset_extra == expected_asset_extra

    @patch("cosmos.settings.enable_uri_xcom", True)
    @patch("cosmos.dataset.register_dataset_on_task")
    def test_emit_datasets_pushes_uri_xcom_when_enabled(self, mock_register):
        sensor = self._make_sensor()
        sensor._outlet_uris = ["postgres://host:5432/db/schema/table"]
        ti = MagicMock()
        sensor._emit_datasets({"ti": ti})
        ti.xcom_push.assert_called_once_with(key="uri", value=["postgres://host:5432/db/schema/table"])

    @patch.object(BaseConsumerSensor, "_emit_datasets")
    @patch.object(BaseConsumerSensor, "_execute_core")
    def test_execute_emits_after_core_resolves(self, mock_core, mock_emit):
        """The non-deferred execute path emits datasets after the sensor loop resolves."""
        sensor = self._make_sensor()
        context = {"ti": MagicMock()}
        sensor.execute(context)
        mock_core.assert_called_once_with(context)
        mock_emit.assert_called_once_with(context)

    @patch.object(BaseConsumerSensor, "_emit_datasets")
    @patch.object(BaseConsumerSensor, "_execute_core")
    def test_execute_does_not_emit_when_deferred(self, mock_core, mock_emit):
        """When the sensor defers (TaskDeferred), datasets are emitted later in execute_complete."""
        from airflow.exceptions import TaskDeferred

        mock_core.side_effect = TaskDeferred(trigger=MagicMock(), method_name="execute_complete")
        sensor = self._make_sensor()
        with pytest.raises(TaskDeferred):
            sensor.execute({"ti": MagicMock()})
        mock_emit.assert_not_called()

    @patch.object(BaseConsumerSensor, "_emit_datasets")
    @patch.object(BaseConsumerSensor, "_process_completion_event")
    def test_execute_complete_extracts_outlets_and_emits(self, mock_process, mock_emit):
        sensor = self._make_sensor()
        context = {"ti": MagicMock()}
        event = {
            "status": "success",
            "outlet_uris": ["postgres://host:5432/db/schema/table"],
            "asset_extra": {"dbt_unique_id": "model.pkg.my_model"},
        }

        sensor.execute_complete(context, event)

        assert sensor._outlet_uris == ["postgres://host:5432/db/schema/table"]
        assert sensor._asset_extra == {"dbt_unique_id": "model.pkg.my_model"}
        mock_process.assert_called_once_with(context, event)
        mock_emit.assert_called_once_with(context)

    @patch.object(BaseConsumerSensor, "_emit_datasets")
    @patch.object(BaseConsumerSensor, "_process_completion_event")
    def test_execute_complete_does_not_emit_when_status_raises(self, mock_process, mock_emit):
        """A failed/skipped model raises during status handling, so no datasets are emitted."""
        mock_process.side_effect = AirflowException("model failed")
        sensor = self._make_sensor()
        with pytest.raises(AirflowException):
            sensor.execute_complete({"ti": MagicMock()}, {"status": "failed", "outlet_uris": ["x"]})
        mock_emit.assert_not_called()


_URI = "postgres://host:5432/db/schema/stg_orders"
_PRODUCER_EXTRA = {"dbt_unique_id": "model.jaffle_shop.stg_orders", "dbt_invocation_id": "producer-run"}
_FALLBACK_EXTRA = {"dbt_unique_id": "model.jaffle_shop.stg_orders", "dbt_invocation_id": "fallback-run"}


@pytest.mark.skipif(AIRFLOW_VERSION.major < 3, reason="Asset event extra is only emitted on Airflow 3")
class TestConsumerFallbackEmitsOneAssetEvent:
    """A consumer that builds its node itself emits one event per asset, with the metadata of its own build."""

    @pytest.fixture
    def context(self):
        outlet_events = pytest.importorskip("airflow.sdk.execution_time.context").OutletEventAccessors()
        ti = MagicMock(try_number=1)
        return {"ti": ti, "task_instance": ti, "outlet_events": outlet_events, "run_id": "run"}

    @staticmethod
    def _make_sensor():
        with DAG("watcher_dag", start_date=datetime(2026, 1, 1)):
            sensor = make_consumer_sensor()
        sensor.emit_datasets = True
        return sensor

    @staticmethod
    def _alias_events(context):
        return context["outlet_events"][AssetAlias("watcher_dag__test_sensor")].asset_alias_events

    @staticmethod
    def _local_build(sensor, context, tmp_path):
        """Make ``build_and_run_cmd`` emit like the local ``run_command`` does after dbt built the node."""

        def build(context, cmd_flags):
            with (
                patch.object(sensor, "get_datasets", side_effect=[[], [Asset(_URI)]]),
                patch.object(sensor, "_get_outlet_extras", return_value={_URI: _FALLBACK_EXTRA}),
            ):
                sensor._dbt_run_project_dir = tmp_path
                sensor._handle_datasets(context)

        return build

    def test_deferred_upstream_failure_skip(self, context, tmp_path):
        sensor = self._make_sensor()
        event = {
            "status": EventStatus.FAILED,
            "reason": WatcherEventReason.NODE_FAILED,
            "upstream_failure_skip": True,
            "producer_state": "failed",
            "outlet_uris": [_URI],
            "asset_extra": _PRODUCER_EXTRA,
        }

        with (
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value=None),
            patch.object(sensor, "_log_last_dbt_event"),
            patch.object(sensor, "build_and_run_cmd", side_effect=self._local_build(sensor, context, tmp_path)),
        ):
            sensor.execute_complete(context, event)

        assert [event.extra for event in self._alias_events(context)] == [_FALLBACK_EXTRA]

    def test_poke_upstream_failure_skip(self, context, tmp_path):
        sensor = self._make_sensor()
        status = {
            "status": "failed",
            "outlet_uris": [_URI],
            "asset_extra": _PRODUCER_EXTRA,
            "upstream_failure_skip": True,
        }

        def get_xcom_val(task_instance, task_ids, key):
            return status if key.endswith("_status") else None

        with (
            patch("cosmos.operators._watcher.base.get_xcom_val", side_effect=get_xcom_val),
            patch.object(sensor, "_get_producer_task_status", return_value="failed"),
            patch.object(sensor, "_log_last_dbt_event"),
            patch.object(sensor, "_execute_core", side_effect=sensor.poke),
            patch.object(sensor, "build_and_run_cmd", side_effect=self._local_build(sensor, context, tmp_path)),
        ):
            sensor.execute(context)

        assert [event.extra for event in self._alias_events(context)] == [_FALLBACK_EXTRA]

    def test_fallback_whose_register_dataset_emits_nothing_leaves_the_asset_to_the_sensor(self, context, tmp_path):
        """A subclass can override ``register_dataset``; an asset it did not register is still emitted."""
        sensor = self._make_sensor()
        sensor._outlet_uris = [_URI]
        sensor._asset_extra = _PRODUCER_EXTRA

        with (
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value=None),
            patch.object(sensor, "register_dataset"),
            patch.object(sensor, "build_and_run_cmd", side_effect=self._local_build(sensor, context, tmp_path)),
        ):
            sensor._fallback_to_non_watcher_run(2, context)
        sensor._emit_datasets(context)

        assert [event.extra for event in self._alias_events(context)] == [{}]

    def test_fallback_without_local_emission_drops_producer_metadata(self, context):
        """A Kubernetes or GKE consumer builds the node in a pod, which emits nothing, so the sensor emits it."""
        sensor = self._make_sensor()
        sensor._outlet_uris = [_URI]
        sensor._asset_extra = _PRODUCER_EXTRA

        with (
            patch("cosmos.operators._watcher.base.get_xcom_val", return_value=None),
            patch.object(sensor, "build_and_run_cmd"),
        ):
            sensor._fallback_to_non_watcher_run(2, context)
        sensor._emit_datasets(context)

        assert [event.extra for event in self._alias_events(context)] == [{}]


def test_store_dbt_resource_status_from_log_buffers_started_node_until_it_finishes():
    task_instance = MagicMock()
    extra_kwargs = {"context": {"ti": task_instance}}
    node_info = {
        "unique_id": "model.pkg.my_model",
        "node_status": "started",
        "node_started_at": "2026-11-16T10:00:00",
        "resource_type": "model",
    }
    start_line = json.dumps({"data": {"node_info": node_info}, "info": {"name": "LogStartLine", "msg": "1 of 1 START"}})
    finish_line = json.dumps(
        {
            "data": {"node_info": {**node_info, "node_status": "success"}},
            "info": {"name": "LogModelResult", "msg": "1 of 1 OK"},
        }
    )

    store_dbt_resource_status_from_log(start_line, extra_kwargs, should_generate_model_uris=False)

    assert get_unfinished_dbt_events(task_instance) == {
        "model.pkg.my_model": {
            "status": "started",
            "start_time": "10:00:00",
            "finish_time": None,
            "msg": "1 of 1 START",
        }
    }

    store_dbt_resource_status_from_log(finish_line, extra_kwargs, should_generate_model_uris=False)

    assert get_unfinished_dbt_events(task_instance) == {}


def _dbt_node_log(event_name: str, node_status: str) -> dict:
    node_info = {
        "unique_id": "model.pkg.my_model",
        "node_status": node_status,
        "node_started_at": "2026-11-16T10:00:00",
    }
    return {"data": {"node_info": node_info}, "info": {"name": event_name, "msg": event_name}}


def test_push_unfinished_dbt_events_keeps_a_later_pushed_dbt_event():
    xcoms = {}
    task_instance = MagicMock()
    task_instance.xcom_push.side_effect = lambda key, value: xcoms.__setitem__(key, value)
    _process_dbt_log_event(task_instance, _dbt_node_log("NodeStart", "started"))
    _process_dbt_log_event(task_instance, _dbt_node_log("LogStartLine", "started"))
    _process_dbt_log_event(task_instance, _dbt_node_log("NodeCompiling", "compiling"))
    _process_dbt_log_event(task_instance, _dbt_node_log("NodeExecuting", "executing"))

    push_unfinished_dbt_events({"ti": task_instance})

    assert xcoms["model__pkg__my_model_dbt_event"]["status"] == "executing"
