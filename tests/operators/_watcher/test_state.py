"""Unit tests for cosmos.operators._watcher.state module."""

from __future__ import annotations

import base64
import json
import logging
import os
import zlib
from unittest.mock import MagicMock, patch

import pytest
from packaging.version import Version

from cosmos.operators._watcher.state import (
    _log_dbt_event,
    build_producer_state_fetcher,
    get_compiled_sql_xcom_key,
    get_dbt_event_xcom_key,
    get_status_xcom_key,
    get_unfinished_dbt_events,
    is_dbt_node_status_failed,
    is_dbt_node_status_skipped,
    is_dbt_node_status_success,
    is_dbt_node_status_terminal,
    is_producer_task_awaiting_retry,
    is_producer_task_still_running,
    is_producer_task_terminated,
    normalize_dbt_node_status,
    push_unfinished_dbt_events,
    safe_xcom_push,
    xcom_set_lock,
)
from cosmos.operators._watcher.xcom import (
    _backup_xcom_to_variable,
    _decode_backup,
    _delete_xcom_backup,
    _init_xcom_backup,
    _persist_backup,
    _restore_xcom_backup,
    _xcom_backup_variable_key,
)


class TestNodeStatusHelpers:
    """Tests for node status helper functions."""

    @pytest.mark.parametrize("status", ["success", "pass", "warn", "Warn", "Success", "PASS"])
    def test_is_dbt_node_status_success_true(self, status: str):
        assert is_dbt_node_status_success(status) is True

    @pytest.mark.parametrize("status", ["failed", "fail", "error", "skipped", None, ""])
    def test_is_dbt_node_status_success_false(self, status: str | None):
        assert is_dbt_node_status_success(status) is False

    @pytest.mark.parametrize("status", ["failed", "fail", "error", "Error", "Fail", "Runtime Error"])
    def test_is_dbt_node_status_failed_true(self, status: str):
        assert is_dbt_node_status_failed(status) is True

    @pytest.mark.parametrize("status", ["success", "pass", "skipped", "warn", None, ""])
    def test_is_dbt_node_status_failed_false(self, status: str | None):
        assert is_dbt_node_status_failed(status) is False

    @pytest.mark.parametrize("status", ["skipped", "Skipped"])
    def test_is_dbt_node_status_skipped_true(self, status: str):
        assert is_dbt_node_status_skipped(status) is True

    @pytest.mark.parametrize("status", ["success", "pass", "failed", "fail", "error", "warn", None, ""])
    def test_is_dbt_node_status_skipped_false(self, status: str | None):
        assert is_dbt_node_status_skipped(status) is False

    @pytest.mark.parametrize(
        "status", ["success", "pass", "warn", "failed", "fail", "error", "skipped", "Warn", "Error"]
    )
    def test_is_dbt_node_status_terminal_true(self, status: str):
        assert is_dbt_node_status_terminal(status) is True

    @pytest.mark.parametrize("status", ["running", "Running", None, ""])
    def test_is_dbt_node_status_terminal_false(self, status: str | None):
        assert is_dbt_node_status_terminal(status) is False

    @pytest.mark.parametrize(
        "status, expected", [("Warn", "warn"), ("warn", "warn"), ("RUNTIME ERROR", "runtime error"), (None, None)]
    )
    def test_normalize_dbt_node_status(self, status: str | None, expected: str | None):
        assert normalize_dbt_node_status(status) == expected


class TestXcomKeyHelpers:
    """Tests for the watcher XCom-key builder helpers."""

    @pytest.mark.parametrize(
        "helper,suffix",
        [
            (get_status_xcom_key, "_status"),
            (get_dbt_event_xcom_key, "_dbt_event"),
            (get_compiled_sql_xcom_key, "_compiled_sql"),
        ],
    )
    def test_replaces_dots_and_appends_suffix(self, helper, suffix):
        assert helper("model.my_project.my_model") == f"model__my_project__my_model{suffix}"

    @pytest.mark.parametrize(
        "helper,suffix",
        [
            (get_status_xcom_key, "_status"),
            (get_dbt_event_xcom_key, "_dbt_event"),
            (get_compiled_sql_xcom_key, "_compiled_sql"),
        ],
    )
    def test_unique_id_without_dots(self, helper, suffix):
        assert helper("plain_id") == f"plain_id{suffix}"


class TestProducerTaskTerminated:
    """Tests for is_producer_task_terminated helper."""

    @pytest.mark.parametrize("state", ["success", "failed", "skipped", "upstream_failed", "removed"])
    def test_terminal_states(self, state: str):
        assert is_producer_task_terminated(state) is True

    @pytest.mark.parametrize(
        "state", ["running", "deferred", "queued", "scheduled", "up_for_reschedule", "up_for_retry", None, ""]
    )
    def test_non_terminal_states(self, state: str | None):
        assert is_producer_task_terminated(state) is False


class TestProducerTaskAwaitingRetry:
    """Tests for is_producer_task_awaiting_retry helper (#3001)."""

    @pytest.mark.parametrize("airflow_version", ["2.11.0", "3.3.0"])
    def test_up_for_retry(self, airflow_version: str):
        with patch("cosmos.operators._watcher.state.AIRFLOW_VERSION", Version(airflow_version)):
            assert is_producer_task_awaiting_retry("up_for_retry") is True

    @pytest.mark.parametrize("airflow_version", ["3.4.0", "3.4.1"])
    def test_up_for_retry_counts_as_running_when_xcoms_are_per_attempt(self, airflow_version: str):
        """Airflow 3.4 hides the XComs of the failed attempt, so consumers wait for the producer's retry."""
        with patch("cosmos.operators._watcher.state.AIRFLOW_VERSION", Version(airflow_version)):
            assert is_producer_task_awaiting_retry("up_for_retry") is False
            assert is_producer_task_still_running("up_for_retry") is True

    @pytest.mark.parametrize(
        "state",
        ["success", "failed", "skipped", "upstream_failed", "removed", "running", "queued", None, ""],
    )
    def test_other_states(self, state: str | None):
        assert is_producer_task_awaiting_retry(state) is False


@pytest.mark.usefixtures("producer_xcoms_readable_while_awaiting_retry")
class TestProducerTaskStillRunning:
    """Tests for is_producer_task_still_running helper (#2947)."""

    @pytest.mark.parametrize("state", ["running", "deferred", "queued", "scheduled", "up_for_reschedule"])
    def test_running_states(self, state: str):
        assert is_producer_task_still_running(state) is True

    @pytest.mark.parametrize(
        "state", ["success", "failed", "skipped", "upstream_failed", "removed", "up_for_retry", None, ""]
    )
    def test_terminated_or_unknown_states(self, state: str | None):
        # Terminal states and an unknown/unfetchable state (None or empty) are both "not still running".
        assert is_producer_task_still_running(state) is False


class TestBuildProducerStateFetcherAirflow2:
    """The Airflow 2 fetcher normalises a null TaskInstance.state to None, not the string "None" (#2947)."""

    @pytest.mark.parametrize("ti_state, expected", [("running", "running"), (None, None)])
    def test_null_state_normalised_to_none(self, ti_state, expected):
        mock_ti = MagicMock(state=ti_state)
        session = MagicMock()
        session.query.return_value.filter_by.return_value.one_or_none.return_value = mock_ti
        session_cm = MagicMock()
        session_cm.__enter__.return_value = session
        with patch("airflow.utils.session.create_session", return_value=session_cm):
            fetch_state = build_producer_state_fetcher(
                airflow_version=Version("2.9.0"),
                dag_id="d",
                run_id="r",
                producer_task_id="p",
                logger=logging.getLogger(__name__),
            )
            assert fetch_state() == expected


@pytest.mark.parametrize(
    "dbt_event,expect_error,status",
    [
        (None, False, None),
        ("not_a_dict", False, None),
        ({}, False, None),  # empty dict returns early
        ({"status": "success", "msg": "ok"}, False, "SUCCESS"),
        ({"status": "failed", "msg": "boom"}, True, "FAILED"),
        ({"status": "error", "msg": "boom"}, True, "ERROR"),
        ({"status": "Error", "msg": "boom"}, True, "ERROR"),
        ({"status": "Runtime Error", "msg": "boom"}, True, "RUNTIME ERROR"),
        ({"status": "Fail", "msg": "boom"}, True, "FAIL"),
        ({"status": None, "msg": "empty"}, True, "NONE"),
        ({"status": 123, "msg": "num"}, False, "123"),
    ],
)
def test_log_dbt_event(caplog, dbt_event, expect_error, status):
    caplog.set_level(logging.INFO)

    _log_dbt_event(dbt_event)

    # early return cases
    if not dbt_event or not isinstance(dbt_event, dict):
        assert len(caplog.records) == 0
        return

    messages = [record.getMessage() for record in caplog.records]

    assert any("Start:" in msg and "Finish:" in msg for msg in messages)

    error_logs = [r for r in caplog.records if r.levelno == logging.ERROR]

    if expect_error:
        assert len(error_logs) == 1
    else:
        assert len(error_logs) == 0

    if status:
        assert any(status in msg for msg in messages)


class _MockTI:
    def __init__(self):
        self.store = {}
        self.dag_id = "test_dag"
        self.task_id = "test_task"

    def xcom_push(self, key, value, **_):
        self.store[key] = value


class TestXcomBackupVariableKey:
    """Tests for ``_xcom_backup_variable_key`` covering secrets-backend
    compatibility (AWS Secrets Manager and similar reject ``:``, ``+`` etc.)."""

    AWS_ALLOWED = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"

    def test_period_replacement_preserved(self):
        key = _xcom_backup_variable_key("a.b", "g.h", "r.s")
        assert key == "cosmos_xcom_backup__a___b__g__h__r_s"

    def test_run_id_with_colon_and_plus_is_sanitized(self):
        key = _xcom_backup_variable_key(
            dag_id="dbt_daily",
            task_group_id=None,
            run_id="scheduled__2026-05-04T10:15:00+00:00",
        )
        assert key == "cosmos_xcom_backup__dbt_daily__scheduled__2026-05-04T10_15_00_00_00"
        assert ":" not in key and "+" not in key

    @pytest.mark.parametrize(
        "dag_id,task_group_id,run_id",
        [
            ("dbt_daily", None, "scheduled__2026-05-04T10:15:00+00:00"),
            ("dag.with.dots", "group.id", "manual__2026-01-01T00:00:00+00:00"),
            ("dag with spaces", None, "manual__2026-01-01"),
            ("dag(parens)", None, "run/with/slashes"),
            ("dag*star", "group:colon", "run+plus"),
        ],
    )
    def test_result_contains_only_safe_characters(self, dag_id, task_group_id, run_id):
        key = _xcom_backup_variable_key(dag_id, task_group_id, run_id)
        assert all(c in self.AWS_ALLOWED for c in key), key


class TestInitXcomBackup:
    def test_sets_var_key_and_buffer_on_ti(self):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "manual__2026-01-01"}

        _init_xcom_backup(context)

        assert isinstance(ti._cosmos_xcom_backup_var_key, str)
        assert "test_dag" in ti._cosmos_xcom_backup_var_key
        assert ti._cosmos_xcom_backup_buffer == {}
        assert ti._cosmos_xcom_persist_incrementally is True

    def test_includes_task_group_id_when_present(self):
        ti = _MockTI()
        # Airflow operators expose the enclosing group via task.task_group, and
        # the canonical id is TaskGroup.group_id -- not task.task_group_id,
        # which does not exist on operators. Regression for issue #2625.
        ti.task = MagicMock(task_group=MagicMock(group_id="my_group"))
        context = {"ti": ti, "run_id": "manual__2026-01-01"}

        _init_xcom_backup(context)

        assert "my_group" in ti._cosmos_xcom_backup_var_key

    def test_rejects_task_without_task_group_attribute(self):
        # Regression for issue #2625: the previous implementation read
        # ``task.task_group_id`` via ``getattr`` with a ``None`` default, an
        # attribute that does not exist on real operators -- so it silently
        # dropped the task-group discriminator and every concurrent watcher
        # producer in the same DAG run collided on one Variable key. The
        # fixed helper uses direct attribute access on ``task.task_group``,
        # so a task that lacks the canonical attribute raises loudly rather
        # than producing a colliding key.
        ti = _MockTI()
        task = MagicMock(spec=["task_group_id"])
        task.task_group_id = "my_group"
        ti.task = task
        context = {"ti": ti, "run_id": "manual__2026-01-01"}

        with pytest.raises(AttributeError, match="task_group"):
            _init_xcom_backup(context)

    def test_persist_false_sets_buffer_and_key_but_not_incremental(self):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "manual__2026-01-01"}

        _init_xcom_backup(context, persist=False)

        assert ti._cosmos_xcom_backup_buffer == {}
        assert isinstance(ti._cosmos_xcom_backup_var_key, str)
        assert ti._cosmos_xcom_persist_incrementally is False


def test_compose_backup_callback():
    from cosmos.operators._watcher.xcom import _backup_xcom_to_variable, _compose_backup_callback

    def _user(context):
        pass

    assert _compose_backup_callback(None) == [push_unfinished_dbt_events, _backup_xcom_to_variable]
    assert _compose_backup_callback(_user) == [_user, push_unfinished_dbt_events, _backup_xcom_to_variable]
    assert _compose_backup_callback([_user]) == [_user, push_unfinished_dbt_events, _backup_xcom_to_variable]
    # idempotent: does not double-add when already present
    assert _compose_backup_callback([_user, push_unfinished_dbt_events, _backup_xcom_to_variable]) == [
        _user,
        push_unfinished_dbt_events,
        _backup_xcom_to_variable,
    ]


def test_push_unfinished_dbt_events_pushes_each_buffered_event():
    task_instance = MagicMock()
    dbt_event = {"status": "started", "start_time": "10:00:00", "finish_time": None, "msg": "1 of 1 START"}
    get_unfinished_dbt_events(task_instance)["model.pkg.my_model"] = dbt_event

    push_unfinished_dbt_events({"ti": task_instance})

    task_instance.xcom_push.assert_called_once_with(key="model__pkg__my_model_dbt_event", value=dbt_event)
    assert get_unfinished_dbt_events(task_instance) == {}


def test_push_unfinished_dbt_events_adds_them_to_the_retry_backup():
    task_instance = MagicMock()
    task_instance._cosmos_xcom_backup_buffer = {}
    task_instance._cosmos_xcom_persist_incrementally = False
    get_unfinished_dbt_events(task_instance)["model.pkg.my_model"] = {"status": "started"}

    push_unfinished_dbt_events({"ti": task_instance})

    assert task_instance._cosmos_xcom_backup_buffer == {"model__pkg__my_model_dbt_event": {"status": "started"}}


def test_push_unfinished_dbt_events_backs_up_every_event_when_the_task_store_rejects_writes():
    task_instance = MagicMock()
    task_instance._cosmos_task_state_store.set.side_effect = RuntimeError("task store writes are rejected in callbacks")
    task_instance._cosmos_xcom_backup_buffer = {}
    task_instance._cosmos_xcom_backup_open_row = {}
    task_instance._cosmos_xcom_backup_open_row_persisted = True
    task_instance._cosmos_xcom_backup_var_key = "cosmos_xcom_backup__dag__run"
    get_unfinished_dbt_events(task_instance)["model.pkg.first_model"] = {"status": "started"}
    get_unfinished_dbt_events(task_instance)["model.pkg.second_model"] = {"status": "started"}

    push_unfinished_dbt_events({"ti": task_instance})
    with patch("cosmos.operators._watcher.xcom.set_variable") as mock_set_variable:
        _backup_xcom_to_variable({"ti": task_instance})

    assert task_instance.xcom_push.call_count == 2
    task_instance._cosmos_task_state_store.set.assert_not_called()
    var_key, compressed = mock_set_variable.call_args[0]
    assert var_key == "cosmos_xcom_backup__dag__run"
    assert _decode_backup(compressed) == {
        "model__pkg__first_model_dbt_event": {"status": "started"},
        "model__pkg__second_model_dbt_event": {"status": "started"},
    }


def test_push_unfinished_dbt_events_skips_when_the_xcom_lock_is_held():
    task_instance = MagicMock()
    get_unfinished_dbt_events(task_instance)["model.pkg.my_model"] = {"status": "started"}

    with xcom_set_lock:
        push_unfinished_dbt_events({"ti": task_instance})

    task_instance.xcom_push.assert_not_called()


def test_push_unfinished_dbt_events_keeps_going_after_a_failed_push(caplog):
    task_instance = MagicMock()
    task_instance.xcom_push.side_effect = [RuntimeError("API server unavailable"), None]
    task_instance._cosmos_xcom_backup_buffer = {}
    task_instance._cosmos_xcom_persist_incrementally = False
    get_unfinished_dbt_events(task_instance)["model.pkg.first_model"] = {"status": "started"}
    get_unfinished_dbt_events(task_instance)["model.pkg.second_model"] = {"status": "started"}

    with caplog.at_level(logging.WARNING):
        push_unfinished_dbt_events({"ti": task_instance})

    assert task_instance.xcom_push.call_count == 2
    assert task_instance._cosmos_xcom_backup_buffer == {
        "model__pkg__first_model_dbt_event": {"status": "started"},
        "model__pkg__second_model_dbt_event": {"status": "started"},
    }
    assert get_unfinished_dbt_events(task_instance) == {"model.pkg.first_model": {"status": "started"}}
    assert "Could not push the dbt event of model.pkg.first_model" in caplog.text


class TestPersistBackup:
    @patch("cosmos.operators._watcher.xcom.set_variable")
    def test_writes_compressed_data_to_variable(self, mock_set_variable):
        _persist_backup("my_var_key", {"key1": "value1", "key2": "value2"})

        mock_set_variable.assert_called_once()
        var_key, compressed = mock_set_variable.call_args[0]
        assert var_key == "my_var_key"
        data = json.loads(zlib.decompress(base64.b64decode(compressed.encode("utf-8"))).decode("utf-8"))
        assert data == {"key1": "value1", "key2": "value2"}

    @patch("cosmos.operators._watcher.xcom.set_variable")
    def test_skips_empty_buffer(self, mock_set_variable):
        _persist_backup("my_var_key", {})

        mock_set_variable.assert_not_called()


class TestSafeXcomPushBackup:
    @patch("cosmos.operators._watcher.xcom._persist_backup")
    def test_accumulates_in_backup_buffer_when_active(self, mock_persist):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run"}
        _init_xcom_backup(context)

        safe_xcom_push(ti, "status_key", "success")

        assert ti.store["status_key"] == "success"
        assert ti._cosmos_xcom_backup_buffer["status_key"] == "success"
        mock_persist.assert_called_once()

    @patch("cosmos.operators._watcher.xcom._persist_backup")
    def test_does_not_backup_without_init(self, mock_persist):
        ti = _MockTI()

        safe_xcom_push(ti, "key", "value")

        assert ti.store["key"] == "value"
        mock_persist.assert_not_called()

    @patch("cosmos.operators._watcher.xcom._persist_backup")
    def test_accumulates_in_buffer_without_persisting_when_not_reliable(self, mock_persist):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run"}
        _init_xcom_backup(context, persist=False)

        safe_xcom_push(ti, "status_key", "success")

        assert ti.store["status_key"] == "success"
        assert ti._cosmos_xcom_backup_buffer["status_key"] == "success"
        mock_persist.assert_not_called()


class TestBackupXcomToVariable:
    @patch("cosmos.operators._watcher.xcom._persist_backup")
    def test_flushes_buffer(self, mock_persist):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run"}
        _init_xcom_backup(context)
        ti._cosmos_xcom_backup_buffer = {"k": "v"}

        _backup_xcom_to_variable(context)

        mock_persist.assert_called_once_with(ti._cosmos_xcom_backup_var_key, {"k": "v"})

    @patch("cosmos.operators._watcher.xcom._persist_backup")
    def test_lazy_mode_callback_flushes_buffer_populated_by_safe_xcom_push(self, mock_persist):
        # In-memory (lazy) mode: safe_xcom_push only buffers (no per-push persist); the on-failure
        # callback (_backup_xcom_to_variable) then flushes the accumulated buffer to the Variable once.
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run"}
        _init_xcom_backup(context, persist=False)

        safe_xcom_push(ti, "model__a_status", {"status": "success"})
        mock_persist.assert_not_called()

        _backup_xcom_to_variable(context)

        mock_persist.assert_called_once_with(ti._cosmos_xcom_backup_var_key, {"model__a_status": {"status": "success"}})

    @patch("cosmos.operators._watcher.xcom._persist_backup")
    def test_noop_without_init(self, mock_persist):
        ti = _MockTI()
        context = {"ti": ti}

        _backup_xcom_to_variable(context)

        mock_persist.assert_not_called()


class TestDeleteXcomBackupVariable:
    @patch("cosmos.operators._watcher.xcom.delete_variable")
    def test_deletes_variable(self, mock_delete_variable):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run"}
        _init_xcom_backup(context)

        _delete_xcom_backup(context)

        mock_delete_variable.assert_called_once_with(ti._cosmos_xcom_backup_var_key)

    @patch("cosmos.operators._watcher.xcom.delete_variable")
    def test_noop_without_init(self, mock_delete_variable):
        ti = _MockTI()
        context = {"ti": ti}

        _delete_xcom_backup(context)

        mock_delete_variable.assert_not_called()

    @patch("cosmos.operators._watcher.xcom.delete_variable")
    def test_ignores_key_error(self, mock_delete_variable):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run"}
        _init_xcom_backup(context)
        mock_delete_variable.side_effect = KeyError("not found")

        _delete_xcom_backup(context)  # should not raise


class TestRestoreXcomFromVariable:
    @patch("cosmos.operators._watcher.xcom._persist_backup")
    @patch("cosmos.operators._watcher.xcom.get_variable")
    @patch("cosmos.operators._watcher.xcom.delete_variable")
    def test_restores_entries(self, mock_delete_variable, mock_get_variable, mock_persist):
        ti = _MockTI()
        backup = {"key1": "val1", "key2": "val2"}
        compressed = base64.b64encode(zlib.compress(json.dumps(backup).encode("utf-8"))).decode("utf-8")
        mock_get_variable.return_value = compressed
        context = {"ti": ti, "run_id": "test_run"}

        result = _restore_xcom_backup(context)

        assert result is True
        assert ti.store["key1"] == "val1"
        assert ti.store["key2"] == "val2"
        mock_delete_variable.assert_called_once()

    @patch("cosmos.operators._watcher.xcom.get_variable")
    def test_returns_false_when_no_backup(self, mock_get_variable):
        ti = _MockTI()
        mock_get_variable.return_value = None
        context = {"ti": ti, "run_id": "test_run"}

        result = _restore_xcom_backup(context)

        assert result is False


class _FakeTaskStateStore:
    def __init__(self):
        self.values = {}

    def get(self, key, default=None):
        return self.values.get(key, default)

    def set(self, key, value):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)


class TestXcomBackupWithTaskStateStore:
    @pytest.mark.parametrize("persist", [True, False])
    @patch("cosmos.operators._watcher.xcom.set_variable")
    def test_safe_xcom_push_writes_to_the_task_state_store_only_when_persisting(self, mock_set_variable, persist):
        ti = _MockTI()
        task_state_store = _FakeTaskStateStore()
        _init_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store}, persist=persist)

        safe_xcom_push(ti, "model__a_status", "success")

        if persist:
            stored = task_state_store.values["cosmos_xcom_backup_0"]
            assert json.loads(zlib.decompress(base64.b64decode(stored.encode("utf-8"))).decode("utf-8")) == {
                "model__a_status": "success"
            }
        else:
            assert task_state_store.values == {}
        mock_set_variable.assert_not_called()

    @patch("cosmos.operators._watcher.xcom.set_variable")
    def test_retry_callback_flushes_to_the_variable_when_not_persisting(self, mock_set_variable):
        ti = _MockTI()
        task_state_store = _FakeTaskStateStore()
        context = {"ti": ti, "run_id": "test_run", "task_state_store": task_state_store}
        _init_xcom_backup(context, persist=False)
        safe_xcom_push(ti, "model__a_status", "success")

        _backup_xcom_to_variable(context)

        assert task_state_store.values == {}
        mock_set_variable.assert_called_once()
        assert mock_set_variable.call_args.args[0] == ti._cosmos_xcom_backup_var_key

    @patch("cosmos.operators._watcher.xcom._persist_backup")
    def test_failure_callback_does_not_write_when_every_push_reached_the_task_state_store(self, mock_persist):
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run", "task_state_store": _FakeTaskStateStore()}
        _init_xcom_backup(context)
        safe_xcom_push(ti, "model__a_status", "success")

        _backup_xcom_to_variable(context)

        mock_persist.assert_not_called()

    @patch("cosmos.operators._watcher.xcom.delete_variable")
    @patch("cosmos.operators._watcher.xcom.get_variable")
    @patch("cosmos.operators._watcher.xcom.set_variable")
    def test_retry_callback_flushes_the_entries_the_task_state_store_missed(
        self, mock_set_variable, mock_get_variable, mock_delete_variable
    ):
        task_state_store = _FakeTaskStateStore()
        store_set = task_state_store.set

        def fail_the_last_push(key, value):
            if "model__c_status" in _decode_backup(value):
                raise RuntimeError("store unavailable")
            store_set(key, value)

        task_state_store.set = fail_the_last_push
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run", "task_state_store": task_state_store}
        _init_xcom_backup(context)
        safe_xcom_push(ti, "model__a_status", "success")
        safe_xcom_push(ti, "model__b_status", "success")
        with pytest.raises(RuntimeError, match="store unavailable"):
            safe_xcom_push(ti, "model__c_status", "success")

        _backup_xcom_to_variable(context)

        var_key, flushed = mock_set_variable.call_args.args
        assert var_key == ti._cosmos_xcom_backup_var_key
        assert "model__c_status" in _decode_backup(flushed)

        mock_get_variable.return_value = flushed
        restored_ti = _MockTI()
        assert _restore_xcom_backup({"ti": restored_ti, "run_id": "test_run", "task_state_store": task_state_store})
        assert restored_ti.store == {
            "model__a_status": "success",
            "model__b_status": "success",
            "model__c_status": "success",
        }
        assert task_state_store.values == {}
        mock_delete_variable.assert_called_once_with(var_key)

    @patch("cosmos.operators._watcher.xcom.get_variable")
    @patch("cosmos.operators._watcher.xcom.delete_variable")
    def test_restore_reads_and_deletes_task_state_store_backup(self, mock_delete_variable, mock_get_variable):
        mock_get_variable.return_value = None
        task_state_store = _FakeTaskStateStore()
        for row_index, row in enumerate(({"key1": "old", "key2": "val2"}, {"key1": "new"})):
            task_state_store.values[f"cosmos_xcom_backup_{row_index}"] = base64.b64encode(
                zlib.compress(json.dumps(row).encode("utf-8"))
            ).decode("utf-8")
        ti = _MockTI()

        result = _restore_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})

        assert result is True
        assert ti.store == {"key1": "new", "key2": "val2"}
        assert task_state_store.values == {}
        mock_delete_variable.assert_not_called()

    @patch("cosmos.operators._watcher.xcom.delete_variable")
    @patch("cosmos.operators._watcher.xcom.get_variable")
    def test_restore_falls_back_to_the_variable_when_the_task_state_store_is_empty(
        self, mock_get_variable, mock_delete_variable
    ):
        backup = {"key1": "val1"}
        mock_get_variable.return_value = base64.b64encode(zlib.compress(json.dumps(backup).encode("utf-8"))).decode(
            "utf-8"
        )
        ti = _MockTI()

        result = _restore_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": _FakeTaskStateStore()})

        assert result is True
        assert ti.store == backup
        mock_get_variable.assert_called_once()
        mock_delete_variable.assert_called_once()

    @patch("cosmos.operators._watcher.xcom.get_variable", return_value=None)
    def test_restore_returns_false_when_neither_backup_exists(self, mock_get_variable):
        ti = _MockTI()

        result = _restore_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": _FakeTaskStateStore()})

        assert result is False
        assert ti.store == {}
        mock_get_variable.assert_called_once()

    @patch("cosmos.operators._watcher.xcom.TASK_STATE_STORE_BACKUP_ROW_BYTES", 1)
    @patch("cosmos.operators._watcher.xcom.delete_variable")
    def test_delete_removes_every_task_state_store_row(self, mock_delete_variable):
        task_state_store = _FakeTaskStateStore()
        ti = _MockTI()
        context = {"ti": ti, "run_id": "test_run", "task_state_store": task_state_store}
        _init_xcom_backup(context)
        safe_xcom_push(ti, "model__a_status", "success")
        safe_xcom_push(ti, "model__b_status", "success")
        assert sorted(task_state_store.values) == ["cosmos_xcom_backup_0", "cosmos_xcom_backup_1"]

        _delete_xcom_backup(context)

        assert task_state_store.values == {}
        mock_delete_variable.assert_not_called()

    def test_row_rolls_over_before_the_write_that_would_exceed_the_bound(self):
        task_state_store = _FakeTaskStateStore()
        ti = _MockTI()
        _init_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})
        with patch("cosmos.operators._watcher.xcom.TASK_STATE_STORE_BACKUP_ROW_BYTES", 300):
            safe_xcom_push(ti, "model__a_compiled_sql", os.urandom(60).hex())
            safe_xcom_push(ti, "model__b_compiled_sql", os.urandom(90).hex())

        assert sorted(task_state_store.values) == ["cosmos_xcom_backup_0", "cosmos_xcom_backup_1"]
        for row_index, expected_keys in enumerate((["model__a_compiled_sql"], ["model__b_compiled_sql"])):
            stored = task_state_store.values[f"cosmos_xcom_backup_{row_index}"]
            assert len(stored) < 300
            assert (
                list(json.loads(zlib.decompress(base64.b64decode(stored.encode("utf-8"))).decode("utf-8")))
                == expected_keys
            )

    def test_oversized_entry_gets_a_row_of_its_own(self, caplog: pytest.LogCaptureFixture):
        task_state_store = _FakeTaskStateStore()
        ti = _MockTI()
        _init_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})
        with (
            patch("cosmos.operators._watcher.xcom.TASK_STATE_STORE_BACKUP_ROW_BYTES", 300),
            caplog.at_level(logging.WARNING),
        ):
            safe_xcom_push(ti, "model__a_status", "success")
            safe_xcom_push(ti, "model__big_compiled_sql", os.urandom(400).hex())
            safe_xcom_push(ti, "model__b_status", "success")

        rows = [
            list(
                json.loads(
                    zlib.decompress(
                        base64.b64decode(task_state_store.values[f"cosmos_xcom_backup_{index}"].encode("utf-8"))
                    ).decode("utf-8")
                )
            )
            for index in range(3)
        ]
        assert rows == [["model__a_status"], ["model__big_compiled_sql"], ["model__b_status"]]
        assert "model__big_compiled_sql" in caplog.text and "stored unsplit" in caplog.text

    @patch("cosmos.operators._watcher.xcom.get_variable", return_value=None)
    def test_rollover_rewrites_a_row_whose_last_write_failed(self, mock_get_variable):
        task_state_store = _FakeTaskStateStore()
        writes: list[str] = []
        store_set = task_state_store.set

        def flaky_set(key, value):
            writes.append(key)
            if writes.count("cosmos_xcom_backup_1") == 1 and key == "cosmos_xcom_backup_1":
                raise RuntimeError("store unavailable")
            store_set(key, value)

        task_state_store.set = flaky_set
        ti = _MockTI()
        _init_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})
        with patch("cosmos.operators._watcher.xcom.TASK_STATE_STORE_BACKUP_ROW_BYTES", 300):
            safe_xcom_push(ti, "model__a_compiled_sql", os.urandom(60).hex())
            with pytest.raises(RuntimeError, match="store unavailable"):
                safe_xcom_push(ti, "model__b_compiled_sql", os.urandom(90).hex())
            safe_xcom_push(ti, "model__c_compiled_sql", os.urandom(90).hex())

        assert sorted(task_state_store.values) == [f"cosmos_xcom_backup_{index}" for index in range(3)]
        restored_ti = _MockTI()
        assert _restore_xcom_backup({"ti": restored_ti, "run_id": "test_run", "task_state_store": task_state_store})
        assert sorted(restored_ti.store) == [
            "model__a_compiled_sql",
            "model__b_compiled_sql",
            "model__c_compiled_sql",
        ]

    @patch("cosmos.operators._watcher.xcom.get_variable", return_value=None)
    def test_delete_is_best_effort_and_leaves_no_readable_backup(
        self, mock_get_variable, caplog: pytest.LogCaptureFixture
    ):
        task_state_store = _FakeTaskStateStore()
        rows = (
            {"model__a_status": "fail", "model__b_status": "success"},
            {"model__c_status": "success"},
            {"model__a_status": "success"},
        )
        for row_index, entries in enumerate(rows):
            task_state_store.values[f"cosmos_xcom_backup_{row_index}"] = base64.b64encode(
                zlib.compress(json.dumps(entries).encode("utf-8"))
            ).decode("utf-8")
        deletes: list[str] = []

        def failing_delete(key):
            deletes.append(key)
            if len(deletes) == 2:
                raise RuntimeError("store unavailable")
            task_state_store.values.pop(key, None)

        task_state_store.delete = failing_delete
        ti = _MockTI()

        with caplog.at_level(logging.WARNING):
            result = _restore_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})

        assert result is True
        assert ti.store == {"model__a_status": "success", "model__b_status": "success", "model__c_status": "success"}
        assert deletes == ["cosmos_xcom_backup_0", "cosmos_xcom_backup_1"]
        assert sorted(task_state_store.values) == ["cosmos_xcom_backup_1", "cosmos_xcom_backup_2"]
        assert "Could not delete XCom backup row 1" in caplog.text

        second_ti = _MockTI()
        assert not _restore_xcom_backup({"ti": second_ti, "run_id": "test_run", "task_state_store": task_state_store})
        assert second_ti.store == {}

    @patch("cosmos.operators._watcher.xcom.delete_variable")
    @patch("cosmos.operators._watcher.xcom.get_variable")
    def test_restore_skips_the_task_state_store_when_not_persisting(self, mock_get_variable, mock_delete_variable):
        task_state_store = _FakeTaskStateStore()
        reads: list[str] = []

        def unavailable_get(key, default=None):
            reads.append(key)
            raise RuntimeError("store unavailable")

        task_state_store.get = unavailable_get
        mock_get_variable.return_value = base64.b64encode(
            zlib.compress(json.dumps({"model__a_status": "success"}).encode("utf-8"))
        ).decode("utf-8")
        ti = _MockTI()

        result = _restore_xcom_backup(
            {"ti": ti, "run_id": "test_run", "task_state_store": task_state_store}, read_task_state_store=False
        )

        assert result is True
        assert ti.store == {"model__a_status": "success"}
        assert reads == []
        mock_delete_variable.assert_called_once()

    @patch("cosmos.operators._watcher.xcom.delete_variable", side_effect=RuntimeError("backend unavailable"))
    @patch("cosmos.operators._watcher.xcom.get_variable")
    def test_restore_tolerates_a_failed_variable_delete(
        self, mock_get_variable, mock_delete_variable, caplog: pytest.LogCaptureFixture
    ):
        task_state_store = _FakeTaskStateStore()
        task_state_store.values["cosmos_xcom_backup_0"] = base64.b64encode(
            zlib.compress(json.dumps({"model__a_status": "success"}).encode("utf-8"))
        ).decode("utf-8")
        mock_get_variable.return_value = base64.b64encode(
            zlib.compress(json.dumps({"model__b_status": "success"}).encode("utf-8"))
        ).decode("utf-8")
        ti = _MockTI()

        with caplog.at_level(logging.WARNING):
            result = _restore_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})

        assert result is True
        assert ti.store == {"model__a_status": "success", "model__b_status": "success"}
        assert task_state_store.values == {}
        assert "Could not delete XCom backup Variable" in caplog.text

    @patch("cosmos.operators._watcher.xcom.delete_variable")
    @patch("cosmos.operators._watcher.xcom.get_variable")
    def test_restore_keeps_the_variable_until_every_row_is_deleted(
        self, mock_get_variable, mock_delete_variable, caplog: pytest.LogCaptureFixture
    ):
        task_state_store = _FakeTaskStateStore()
        task_state_store.values["cosmos_xcom_backup_0"] = base64.b64encode(
            zlib.compress(json.dumps({"model__a_status": "fail"}).encode("utf-8"))
        ).decode("utf-8")
        mock_get_variable.return_value = base64.b64encode(
            zlib.compress(json.dumps({"model__a_status": "success"}).encode("utf-8"))
        ).decode("utf-8")

        def failing_delete(key):
            raise RuntimeError("store unavailable")

        task_state_store.delete = failing_delete

        with caplog.at_level(logging.WARNING):
            first_ti = _MockTI()
            assert _restore_xcom_backup({"ti": first_ti, "run_id": "test_run", "task_state_store": task_state_store})
        second_ti = _MockTI()
        assert _restore_xcom_backup({"ti": second_ti, "run_id": "test_run", "task_state_store": task_state_store})

        assert first_ti.store == {"model__a_status": "success"}
        assert second_ti.store == {"model__a_status": "success"}
        mock_delete_variable.assert_not_called()
        assert "Keeping XCom backup Variable" in caplog.text

    @patch("cosmos.operators._watcher.xcom.get_variable", return_value=None)
    def test_entry_survives_a_failed_rewrite_of_the_pending_row(self, mock_get_variable):
        task_state_store = _FakeTaskStateStore()
        writes: list[str] = []
        store_set = task_state_store.set

        def flaky_set(key, value):
            writes.append(key)
            if key == "cosmos_xcom_backup_1" and writes.count(key) <= 2:
                raise RuntimeError("store unavailable")
            store_set(key, value)

        task_state_store.set = flaky_set
        ti = _MockTI()
        _init_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})
        with patch("cosmos.operators._watcher.xcom.TASK_STATE_STORE_BACKUP_ROW_BYTES", 300):
            safe_xcom_push(ti, "model__a_compiled_sql", os.urandom(60).hex())
            for model in ("b", "c"):
                with pytest.raises(RuntimeError, match="store unavailable"):
                    safe_xcom_push(ti, f"model__{model}_compiled_sql", os.urandom(90).hex())
            safe_xcom_push(ti, "model__d_compiled_sql", os.urandom(90).hex())

        restored_ti = _MockTI()
        assert _restore_xcom_backup({"ti": restored_ti, "run_id": "test_run", "task_state_store": task_state_store})
        assert sorted(restored_ti.store) == [f"model__{model}_compiled_sql" for model in "abcd"]

    def test_rows_close_at_the_size_limit_and_keep_every_entry(self):
        task_state_store = _FakeTaskStateStore()
        ti = _MockTI()
        _init_xcom_backup({"ti": ti, "run_id": "test_run", "task_state_store": task_state_store})
        with patch("cosmos.operators._watcher.xcom.TASK_STATE_STORE_BACKUP_ROW_BYTES", 300):
            for index in range(6):
                safe_xcom_push(ti, f"model__m{index}_compiled_sql", os.urandom(60).hex())

        assert 2 <= len(task_state_store.values) < 6
        restored = {}
        for row_index in range(len(task_state_store.values)):
            stored = task_state_store.values[f"cosmos_xcom_backup_{row_index}"]
            assert len(stored) < 300 + 200
            restored.update(json.loads(zlib.decompress(base64.b64decode(stored.encode("utf-8"))).decode("utf-8")))
        assert sorted(restored) == [f"model__m{index}_compiled_sql" for index in range(6)]
