from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from enum import Enum
from threading import Lock
from typing import Any

from cosmos.constants import AIRFLOW_VERSION  # noqa: F401
from cosmos.log import get_logger

logger = get_logger(__name__)

try:
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as TaskInstance
except ImportError:
    from airflow.models.taskinstance import TaskInstance  # type: ignore[assignment]

from packaging.version import Version

ProducerStateFetcher = Callable[[], str | None]


class DbtNodeStatus(str, Enum):
    """Raw dbt node status values the watcher inspects. dbt uses different values per node type
    (e.g. models report ``success``/``error``, tests ``pass``/``fail``/``warn``), so the watcher
    groups them into the ``DBT_*_STATUSES`` sets below rather than checking a single value."""

    SUCCESS = "success"
    PASS = "pass"
    WARN = "warn"
    FAILED = "failed"
    FAIL = "fail"
    ERROR = "error"
    RUNTIME_ERROR = "runtime error"
    SKIPPED = "skipped"

    def __str__(self) -> str:
        # Render as the raw dbt value (e.g. "skipped") in logs/XCom rather than "DbtNodeStatus.SKIPPED".
        return self.value


DBT_SUCCESS_STATUSES = frozenset({DbtNodeStatus.SUCCESS, DbtNodeStatus.PASS, DbtNodeStatus.WARN})
DBT_FAILED_STATUSES = frozenset(
    {DbtNodeStatus.FAILED, DbtNodeStatus.FAIL, DbtNodeStatus.ERROR, DbtNodeStatus.RUNTIME_ERROR}
)
DBT_SKIPPED_STATUSES = frozenset({DbtNodeStatus.SKIPPED})

# dbt event names that signal a node was skipped because an upstream node failed.
# dbt fires SkippingDetails (non-ephemeral upstream) or LogSkipBecauseError
# (ephemeral upstream) only from on_skip(), which is reached only when
# do_skip(cause=...) was called -- i.e. exclusively on upstream node failure.
# dbt 2 (dbt-oss) emits neither: it is covered by the MarkSkippedChildren event, see _track_node_skipped_by_dbt_v2.
DBT_UPSTREAM_FAILURE_SKIP_EVENT_NAMES = frozenset({"SkippingDetails", "LogSkipBecauseError"})

# dbt source freshness statuses that mark a source as stale and propagate skips downstream.
DBT_SOURCE_FRESHNESS_STALE_STATUSES = frozenset({"error", "warn"})


class ProducerTaskState(str, Enum):
    """Airflow producer task states the watcher inspects (mirrors ``TaskInstanceState`` values)."""

    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    UP_FOR_RETRY = "up_for_retry"
    UPSTREAM_FAILED = "upstream_failed"
    REMOVED = "removed"


# Airflow task states that indicate the producer has finished and will not deliver any more XCom updates.
# Used to decide whether a sensor retry should fall back to a non-watcher run or keep polling.
PRODUCER_TERMINAL_STATES = frozenset(
    {
        ProducerTaskState.SUCCESS,
        ProducerTaskState.FAILED,
        ProducerTaskState.SKIPPED,
        ProducerTaskState.UPSTREAM_FAILED,
        ProducerTaskState.REMOVED,
    }
)

# Airflow task states checked by the watcher trigger to know the producer task has reached its
# final outcome and the trigger can exit early. Subset of PRODUCER_TERMINAL_STATES.
PRODUCER_FINAL_STATES = frozenset(
    {
        ProducerTaskState.FAILED,
        ProducerTaskState.SUCCESS,
        ProducerTaskState.SKIPPED,
    }
)

# Producer task states in which no dbt node status will ever be published, so the consumer runs its node itself.
PRODUCER_NO_DBT_NODE_STATUS_STATES = frozenset(
    {
        ProducerTaskState.SKIPPED,
        ProducerTaskState.UPSTREAM_FAILED,
        ProducerTaskState.REMOVED,
    }
)


class DbtTestStatus(str, Enum):
    """Aggregated status of all tests for a given model."""

    __test__ = False

    PASS = "pass"
    FAIL = "fail"

    def __str__(self) -> str:
        # Render as the raw dbt value (e.g. "fail") in logs/XCom rather than "DbtTestStatus.FAIL".
        return str(self.value)


def normalize_dbt_node_status(status: str | None) -> str | None:
    """Lowercase a dbt status so ``"Warn"`` (dbt 2) and ``"warn"`` (dbt 1.x) match. ``None`` passes through.

    The ``DBT_*_STATUSES`` sets are lowercase only, so query them through the ``is_dbt_node_status_*`` helpers
    or this function.
    """
    return status.lower() if isinstance(status, str) else status


def is_dbt_node_status_success(status: str | None) -> bool:
    """Check if the dbt node status indicates success (works for both models and tests)."""
    return normalize_dbt_node_status(status) in DBT_SUCCESS_STATUSES


def is_dbt_node_status_failed(status: str | None) -> bool:
    """Check if the dbt node status indicates failure (works for both models and tests)."""
    return normalize_dbt_node_status(status) in DBT_FAILED_STATUSES


def is_dbt_node_status_skipped(status: str | None) -> bool:
    """Check if the dbt node status indicates it was skipped (e.g. stale upstream source, upstream failure)."""
    return normalize_dbt_node_status(status) in DBT_SKIPPED_STATUSES


def is_dbt_node_status_terminal(status: str | None) -> bool:
    """Check if the dbt node status is terminal (success, failed, or skipped)."""
    return is_dbt_node_status_success(status) or is_dbt_node_status_failed(status) or is_dbt_node_status_skipped(status)


def is_dbt_upstream_failure_skip_event(event_name: str | None) -> bool:
    """Check if the dbt event name indicates a node was skipped because an upstream node failed."""
    return event_name in DBT_UPSTREAM_FAILURE_SKIP_EVENT_NAMES


def is_producer_task_terminated(state: str | None) -> bool:
    """Return True when the producer task is in a terminal state."""
    return state in PRODUCER_TERMINAL_STATES


def is_producer_task_awaiting_retry(state: str | None) -> bool:
    """Return True when the producer is waiting on its own retry attempt.

    A producer retry always self-skips (see ``DbtProducerWatcherOperator.execute``),
    so in this state the producer is alive but will never deliver new node results.

    Always False on Airflow 3.4 and newer, which hides the failed attempt's XComs until the retry.
    """
    return state == ProducerTaskState.UP_FOR_RETRY


def is_producer_task_still_running(state: str | None) -> bool:
    """Return True when the producer task is still running and able to publish node results.

    Not the plain negation of ``is_producer_task_terminated``: an unknown/unfetchable state
    (``None`` or empty) is treated as *not* running, so a failed node with no known producer
    state still surfaces rather than polling forever. A producer awaiting retry is also
    inactive: its next attempt self-skips without running dbt.
    """
    return bool(state) and not is_producer_task_terminated(state) and not is_producer_task_awaiting_retry(state)


def get_status_xcom_key(unique_id: str) -> str:
    """Build the XCom key used to publish a dbt node's status, sanitising dots in ``unique_id`` to ``__``."""
    return f"{unique_id.replace('.', '__')}_status"


def get_dbt_event_xcom_key(unique_id: str) -> str:
    """Build the XCom key used to publish a dbt node's structured event, sanitising dots in ``unique_id`` to ``__``."""
    return f"{unique_id.replace('.', '__')}_dbt_event"


def get_compiled_sql_xcom_key(unique_id: str) -> str:
    """Build the XCom key used to publish a dbt node's compiled SQL, sanitising dots in ``unique_id`` to ``__``."""
    return f"{unique_id.replace('.', '__')}_compiled_sql"


xcom_set_lock = Lock()


def get_unfinished_dbt_events(task_instance: Any) -> dict[str, Any]:
    unfinished_dbt_events: dict[str, Any] = vars(task_instance).setdefault("_cosmos_unfinished_dbt_events", {})
    return unfinished_dbt_events


def push_unfinished_dbt_events(context: Any) -> None:
    task_instance = context["ti"]
    # on_kill runs in a SIGTERM handler, which can interrupt the thread that holds this non-reentrant lock.
    if not xcom_set_lock.acquire(timeout=1):
        return
    try:
        unfinished_dbt_events = get_unfinished_dbt_events(task_instance)
        for unique_id, dbt_event in list(unfinished_dbt_events.items()):
            key = get_dbt_event_xcom_key(unique_id)
            _add_to_xcom_backup_without_persisting(task_instance, key, dbt_event)
            try:
                task_instance.xcom_push(key=key, value=dbt_event)
            except Exception:
                logger.warning("Could not push the dbt event of %s", unique_id, exc_info=True)
            else:
                unfinished_dbt_events.pop(unique_id, None)
    finally:
        xcom_set_lock.release()


def _add_to_xcom_backup_without_persisting(task_instance: Any, key: str, value: Any) -> None:
    backup_buffer: dict[str, Any] | None = getattr(task_instance, "_cosmos_xcom_backup_buffer", None)
    if backup_buffer is None:
        return
    backup_buffer[key] = value
    from cosmos.operators._watcher.xcom import TASK_STATE_STORE_TI_ATTRIBUTE

    # Failure and retry callbacks cannot write the task store, so _backup_xcom_to_variable saves the open row instead.
    if getattr(task_instance, TASK_STATE_STORE_TI_ATTRIBUTE, None) is not None:
        task_instance._cosmos_xcom_backup_open_row[key] = value
        task_instance._cosmos_xcom_backup_open_row_persisted = False


def safe_xcom_push(task_instance: TaskInstance, key: str, value: Any) -> None:
    """
    Safely set an XCom value in a thread-safe manner in Airflow 3.0 and 3.1.
    We noticed that the combination of using dbt (multi-threaded) and Airflow 3.0 and 3.1 to set XCom lead to race conditions.
    This leads the producer task to get stuck while running the dbt build command.
    Unfortunately, since this is non-deterministic, and happens once every five runs, we were not able to have a proper test.
    However, we applied this fix and run over 20 times a pipeline that would fail every 5 runs and this allowed us to no longer face the issue.
    """
    with xcom_set_lock:
        task_instance.xcom_push(key=key, value=value)
        backup_buffer: dict[str, Any] | None = getattr(task_instance, "_cosmos_xcom_backup_buffer", None)
        if backup_buffer is not None:
            backup_buffer[key] = value
            if getattr(task_instance, "_cosmos_xcom_persist_incrementally", False):
                var_key = getattr(task_instance, "_cosmos_xcom_backup_var_key", None)
                if isinstance(var_key, str):
                    from cosmos.operators._watcher.xcom import (
                        TASK_STATE_STORE_TI_ATTRIBUTE,
                        _persist_backup,
                        _persist_backup_row,
                    )

                    if getattr(task_instance, TASK_STATE_STORE_TI_ATTRIBUTE, None) is not None:
                        _persist_backup_row(task_instance, key, value)
                    else:
                        _persist_backup(var_key, backup_buffer)


# TODO: Unify the Airflow call from cosmos/operators/_watcher/triggerer.py and cosmos/operators/watcher.py
def get_xcom_val(task_instance: TaskInstance, task_ids: str | list[str], key: str) -> Any:
    value = task_instance.xcom_pull(task_ids, key=key)
    if value is None:
        producer_backup_entries = getattr(task_instance, "_cosmos_producer_backup_entries", None)
        if isinstance(producer_backup_entries, dict):
            return producer_backup_entries.get(key)
    return value


def _load_airflow2_dependencies() -> tuple[Any, Callable[[], Any]]:
    from airflow.models import TaskInstance
    from airflow.utils.session import create_session

    return TaskInstance, create_session


def _load_airflow3_dependencies() -> Any:
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    return RuntimeTaskInstance


def build_producer_state_fetcher(
    *,
    airflow_version: Version,
    dag_id: str,
    run_id: str,
    producer_task_id: str,
    logger: logging.Logger,
) -> ProducerStateFetcher | None:
    """Return a callable that fetches the producer task state for the given Airflow version."""

    if airflow_version < Version("3.0.0"):
        try:
            TaskInstance, create_session = _load_airflow2_dependencies()
        except ImportError as exc:  # pragma: no cover - defensive guard for stripped test envs
            logger.warning("Could not import Airflow 2 state dependencies: %s", exc)
            return None

        def fetch_state_airflow2() -> str | None:
            with create_session() as session:
                ti = (
                    session.query(TaskInstance)
                    .filter_by(
                        dag_id=dag_id,
                        task_id=producer_task_id,
                        run_id=run_id,
                    )
                    .one_or_none()
                )
                if ti is not None:
                    # Normalise a null state to None (not the string "None") so callers such as
                    # is_producer_task_still_running treat an unknown producer state consistently
                    # with Airflow 3, where the fetcher already returns None. See #2947.
                    return str(ti.state) if ti.state is not None else None
                return None

        return fetch_state_airflow2

    try:
        RuntimeTaskInstance = _load_airflow3_dependencies()
    except (ImportError, NameError) as exc:  # pragma: no cover - Airflow 3 libs missing
        logger.warning("Could not load Airflow 3 RuntimeTaskInstance: %s", exc)
        return None

    def fetch_state_airflow3() -> str | None:
        try:
            task_states = RuntimeTaskInstance.get_task_states(
                dag_id=dag_id,
                task_ids=[producer_task_id],
                run_ids=[run_id],
            )
        except NameError as exc:  # pragma: no cover - Airflow 3.0 missing supervisor comms
            logger.warning("RuntimeTaskInstance.get_task_states unavailable due to NameError: %s", exc)
            return None
        state = task_states.get(run_id, {}).get(producer_task_id)
        if state is not None:
            return str(state)
        return None

    return fetch_state_airflow3


def _iso_to_string(ts: Any) -> str | None:
    if ts:
        # Format timestamp to match dbt runner format (HH:MM:SS)
        try:
            # Parse ISO format timestamp (e.g., "2025-01-29T13:16:05.123456Z")
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            formatted_ts = dt.strftime("%H:%M:%S")
        except (ValueError, AttributeError, TypeError):
            formatted_ts = str(ts)
        return formatted_ts
    return None


def _log_dbt_event(dbt_event: dict[str, Any] | None = None) -> None:
    if not dbt_event:
        return
    if not isinstance(dbt_event, dict):
        return

    raw_status = dbt_event.get("status")
    if isinstance(raw_status, str):
        status = raw_status
    elif raw_status is None:
        status = "None"
    else:
        status = str(raw_status)

    msg = dbt_event.get("msg", "")
    start_time = _iso_to_string(dbt_event.get("start_time"))
    finish_time = _iso_to_string(dbt_event.get("finish_time"))

    start_str = start_time if start_time else "N/A"
    finish_str = finish_time if finish_time else "N/A"
    if status == "None" or is_dbt_node_status_failed(status):
        logger.error("%s", msg)

    logger.info("[%s] Start: %s, Finish: %s", status.upper(), start_str, finish_str)
