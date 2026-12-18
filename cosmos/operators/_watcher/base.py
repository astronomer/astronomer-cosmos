from __future__ import annotations

import json
import logging
import re
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow.exceptions import AirflowException

from cosmos import settings
from cosmos.airflow.compatibility import AirflowSkipException
from cosmos.config import ProfileConfig
from cosmos.constants import (
    _DATASET_EMITTING_RESOURCE_TYPES,
    _DBT_STARTUP_EVENTS_XCOM_KEY,
    _PRODUCER_CMD_FLAGS_XCOM_KEY,
    AIRFLOW_VERSION,
    CONSUMER_WATCHER_DEFAULT_PRIORITY_WEIGHT,
    PRODUCER_WATCHER_TASK_ID,
    WATCHER_TASK_WEIGHT_RULE,
)
from cosmos.dataset import get_asset_event_extra_from_dbt_event
from cosmos.dbt.graph import DbtNode
from cosmos.listeners.dag_run_listener import EventStatus
from cosmos.log import get_logger
from cosmos.operators._watcher.aggregation import (
    MAX_FAILED_TESTS_IN_SUMMARY,
    ResultsTestsPerModel,
    TestResultSummary,
    TestsPerModel,
    TestWarningsPerModel,
    get_tests_status_xcom_key,
    push_test_result_or_aggregate,
)
from cosmos.operators._watcher.state import (
    PRODUCER_NO_DBT_NODE_STATUS_STATES,
    DbtNodeStatus,
    ProducerTaskState,
    _iso_to_string,
    _log_dbt_event,
    build_producer_state_fetcher,
    get_compiled_sql_xcom_key,
    get_dbt_event_xcom_key,
    get_status_xcom_key,
    get_unfinished_dbt_events,
    get_xcom_val,
    is_dbt_node_status_failed,
    is_dbt_node_status_skipped,
    is_dbt_node_status_success,
    is_dbt_node_status_terminal,
    is_dbt_upstream_failure_skip_event,
    is_producer_task_awaiting_retry,
    is_producer_task_still_running,
    is_producer_task_terminated,
    normalize_dbt_node_status,
    safe_xcom_push,
    xcom_set_lock,
)
from cosmos.operators._watcher.triggerer import WatcherEventReason, WatcherTrigger
from cosmos.operators.base import resolve_templated_bool

try:
    from airflow.sdk.bases.sensor import BaseSensorOperator
    from airflow.sdk.definitions.context import Context
except ImportError:  # pragma: no cover
    from airflow.sensors.base import BaseSensorOperator
    from airflow.utils.context import Context  # type: ignore[attr-defined]

if TYPE_CHECKING:
    try:
        from airflow.sdk import DAG
    except ImportError:
        from airflow.models.dag import DAG  # type: ignore[assignment]
    from cosmos.airflow.compatibility import EmptyOperator

    try:
        from airflow.sdk import TaskGroup
    except ImportError:
        from airflow.utils.task_group import TaskGroup

logger = get_logger(__name__)

# Subset of dbt event types that represent errors/failures.
# Used (together with node status lifecycle events like NodeStart/NodeCompiling/
# NodeExecuting/NodeFinished) to build _DBT_EVENT_ALLOWLIST, which controls which
# events are surfaced in consumer tasks.
# Source: https://github.com/dbt-labs/dbt-core/blob/main/core/dbt/events/types.py
_DBT_ERROR_EVENTS_TYPES = frozenset(
    {
        "InvalidOptionYAML",
        "LogDbtProjectError",
        "LogDbtProfileError",
        "InputFileDiffError",
        "PartialParsingErrorProcessingFile",
        "PartialParsingError",
        "ParsedFileLoadFailed",
        "ParseInlineNodeError",
        "RunningOperationCaughtError",
        "SQLRunnerException",
        "RunningOperationUncaughtError",
        "CatchableExceptionOnRun",
        "InternalErrorOnRun",
        "GenericExceptionOnRun",
        "NodeConnectionReleaseError",
        "MainEncounteredError",
        "RunResultFailure",
        "RunResultError",
        "CheckNodeTestFailure",
        "LogSkipBecauseError",
        "SendEventFailure",
        "FlushEventsFailure",
        "TrackingInitializeFailure",
        "ArtifactUploadError",
    }
)

_DBT_NODE_STATUS_EVENT_TYPES = frozenset({"NodeStart", "NodeCompiling", "NodeExecuting", "NodeFinished"})

_DBT_EVENT_ALLOWLIST = _DBT_ERROR_EVENTS_TYPES | _DBT_NODE_STATUS_EVENT_TYPES


def _process_dbt_log_event(task_instance: Any, dbt_log: dict[str, Any]) -> None:
    logger.debug("dbt_log: %s", dbt_log)
    data = dbt_log.get("data", {})
    info = dbt_log.get("info", {})

    event_name = info.get("name")
    if event_name not in _DBT_EVENT_ALLOWLIST and event_name != "LogStartLine":
        return None
    node_info = data.get("node_info") or {}
    status = node_info.get("node_status")
    unique_id = node_info.get("unique_id")
    start_time = node_info.get("node_started_at")
    finish_time = node_info.get("node_finished_at")
    # The error text lives in different places depending on the invocation mode: ``run_result.message`` on
    # ``NodeFinished`` (dbt-runner mode) and ``data.msg`` on ``RunResultError`` (subprocess mode).
    run_result = data.get("run_result") or {}
    msg = run_result.get("message") or data.get("msg") or info.get("msg")

    if unique_id:
        dbt_event = {
            "status": status,
            "start_time": _iso_to_string(start_time),
            "finish_time": _iso_to_string(finish_time),
            "msg": msg,
        }
        if event_name == "LogStartLine":
            get_unfinished_dbt_events(task_instance)[unique_id] = dbt_event
            return None

        safe_xcom_push(task_instance=task_instance, key=get_dbt_event_xcom_key(unique_id), value=dbt_event)
        get_unfinished_dbt_events(task_instance).pop(unique_id, None)


def _extract_compiled_sql(
    project_dir: str, unique_id: str, node_path: str | None, resource_type: str | None
) -> str | None:
    """
    Extract compiled SQL from the target directory for a given dbt node.

    Used by store_dbt_resource_status_from_log; reads from the target/compiled layout under project_dir.

    Assumes inputs come from dbt (relative node_path, unique_id like model.package.name).
    """
    if resource_type != "model" or not node_path:
        return None

    package = unique_id.split(".", 2)[1]
    compiled_root = Path(project_dir) / "target" / "compiled" / package
    # dbt 1 reports node_path relative to the models folder (``staging/m.sql``), dbt 2 relative to the project
    # (``models/staging/m.sql``). Both write the file to ``compiled/<package>/models/staging/m.sql``. The dbt 1 layout is
    # tried first, so it behaves as before.
    # Known limit: on dbt 1, if the own file is missing (for example with a custom ``model-paths``), the second candidate can
    # match another model's compiled file when ``node_path`` starts with a folder named ``models``.
    candidates = [compiled_root / "models" / node_path, compiled_root / node_path]
    compiled_sql_path = next((path for path in candidates if path.exists()), None)
    if compiled_sql_path is None:
        logger.warning(
            "Compiled sql path %s does not exist and hence the rendered template field compiled_sql for the model will not be populated",
            " or ".join(str(path) for path in candidates),
        )
        return None
    return compiled_sql_path.read_text(encoding="utf-8").strip() or None


def _push_compiled_sql_for_model(task_instance: Any, unique_id: str, compiled_sql: str) -> None:
    """
    Push compiled SQL for a model to XCom under the canonical key.

    Single place where both subprocess and node-event producer paths set compiled_sql.
    Consumers (sensor poke and trigger) always read from this key.
    """
    safe_xcom_push(
        task_instance=task_instance,
        key=get_compiled_sql_xcom_key(unique_id),
        value=compiled_sql,
    )


def store_compiled_sql_for_model(
    task_instance: Any,
    project_dir: str,
    unique_id: str,
    node_path: str | None,
    resource_type: str | None,
) -> None:
    """
    Read compiled SQL from the target directory and store to XCom if present.

    Single sequence used by both subprocess and node-event producer paths.
    """
    compiled_sql = _extract_compiled_sql(project_dir, unique_id, node_path, resource_type)
    if compiled_sql:
        _push_compiled_sql_for_model(task_instance, unique_id, compiled_sql)


def _store_startup_event_from_log(task_instance: Any, log_line: dict[str, Any]) -> None:
    """
    When dbt JSON log contains MainReportVersion or AdapterRegistered, append to
    dbt_startup_events XCom (same shape as runner path) for trigger to log versions.

    The pull+append+push is performed under ``xcom_set_lock`` to prevent a race
    condition: dbt runner callbacks are invoked from multiple threads, so two
    startup events arriving concurrently could both read the same stale list and
    one append would be silently lost.  Holding the same lock used by
    ``safe_xcom_push`` makes the entire read-modify-write atomic.
    """
    event_name = log_line.get("info", {}).get("name")
    if event_name not in ("MainReportVersion", "AdapterRegistered"):
        return
    info = log_line.get("info", {})
    msg = info.get("msg", "")
    ts = info.get("ts", "")
    # Hold the lock for the full read-modify-write cycle.  We call xcom_push
    # directly (bypassing safe_xcom_push) to avoid a deadlock: Lock is not
    # re-entrant, so acquiring it again inside safe_xcom_push would block forever.
    with xcom_set_lock:
        current = list(task_instance.xcom_pull(key=_DBT_STARTUP_EVENTS_XCOM_KEY) or [])
        current.append({"name": event_name, "msg": msg, "ts": ts})
        task_instance.xcom_push(key=_DBT_STARTUP_EVENTS_XCOM_KEY, value=current)


def _log_dbt_msg(log_line: dict[str, Any]) -> None:
    """Log the human-readable message from a parsed dbt JSON log line."""
    log_info = log_line.get("info", {})
    msg = log_info.get("msg")
    if msg is None:
        return
    level = log_info.get("level", "INFO").upper()
    ts = log_info.get("ts")
    formatted_ts = _iso_to_string(ts)
    if formatted_ts:
        logger.log(getattr(logging, level, logging.INFO), "%s  %s", formatted_ts, msg)
    else:
        logger.log(getattr(logging, level, logging.INFO), msg)


_model_outlet_uris_lock = threading.Lock()


_MODEL_OUTLET_URIS_ATTEMPTED_KEY = "__attempted__"


def _ensure_subprocess_model_outlet_uris(
    model_outlet_uris: dict[str, list[str]] | None,
    dataset_namespace: str | None,
    project_dir: str | None,
) -> None:
    """Lazily populate model_outlet_uris from the manifest when first needed.

    Thread-safe: in DBT_RUNNER mode the log parser callback can be invoked from
    multiple dbt threads. The lock prevents duplicate manifest reads and ensures
    the dict is fully populated before any reader accesses it.

    A sentinel key is set after the attempt completes so that an empty manifest
    result does not cause repeated filesystem reads.
    """
    if model_outlet_uris is None or not dataset_namespace or not project_dir:
        return
    with _model_outlet_uris_lock:
        if _MODEL_OUTLET_URIS_ATTEMPTED_KEY in model_outlet_uris:
            return
        from cosmos.dataset import compute_model_outlet_uris

        manifest_path = Path(project_dir) / "target" / "manifest.json"
        if manifest_path.exists():
            model_outlet_uris.update(compute_model_outlet_uris(manifest_path, dataset_namespace))
        model_outlet_uris[_MODEL_OUTLET_URIS_ATTEMPTED_KEY] = []


def _outlet_uris_from_node_relation(node_info: dict[str, Any], dataset_namespace: str | None) -> list[str]:
    """Outlet URIs of a node from the relation named by its dbt event.

    dbt 2 (dbt-oss) writes ``manifest.json`` only when the run ends, so it is missing while the nodes finish and the
    URIs cannot be read from it. The events of a node name its relation, with the database, schema and alias that the
    manifest has.
    """
    relation = node_info.get("node_relation") or {}
    database, schema, alias = relation.get("database"), relation.get("schema"), relation.get("alias")
    if not dataset_namespace or not all([database, schema, alias]):
        return []

    from cosmos.dataset import construct_dataset_uri

    return [construct_dataset_uri(dataset_namespace, f"{database}.{schema}.{alias}", warn_uri_migration=False)]


def _resolve_outlet_uris(
    unique_id: str | None,
    node_info: dict[str, Any],
    model_outlet_uris: dict[str, list[str]] | None,
    dataset_namespace: str | None,
    project_dir: str | None,
) -> list[str]:
    """Outlet URIs of a node: the ones of the manifest, or else the ones of the relation of its event."""
    _ensure_subprocess_model_outlet_uris(model_outlet_uris, dataset_namespace, project_dir)
    outlet_uris = model_outlet_uris.get(unique_id, []) if model_outlet_uris and unique_id else []
    return outlet_uris or _outlet_uris_from_node_relation(node_info, dataset_namespace)


def _rewrite_upstream_failure_skip_status(
    log_line: dict[str, Any],
    unique_id: str | None,
    dbt_node_status: Any,
    upstream_failure_skipped_ids: set[str] | None,
) -> Any:
    """Track upstream-failure-skipped nodes and rewrite their status from "skipped" to "failed".

    dbt emits two events for a node that it skipped because of an upstream
    failure: ``SkippingDetails``/``LogSkipBecauseError`` during ``on_skip()``,
    and a later ``NodeFinished`` from the runnable ``finally``-block -- both
    carry ``node_status="skipped"``. The first identifies the upstream-failure
    cause (those events are reached only via ``do_skip(cause=...)``, exclusively
    on upstream-node failure); the second would otherwise overwrite the
    rewritten XCom with the original ``"skipped"``. Tracking affected
    ``unique_id``\\ s in a per-execution set lets the parser rewrite both. See
    #2698.

    dbt 2 (dbt-oss) emits neither event: ``_track_node_skipped_by_dbt_v2`` adds the node of a skipped
    ``MarkSkippedChildren`` event to the same set, so the rewrite below covers it too.
    """
    if not unique_id or upstream_failure_skipped_ids is None:
        return dbt_node_status
    if is_dbt_upstream_failure_skip_event(log_line.get("info", {}).get("name")):
        upstream_failure_skipped_ids.add(unique_id)
    if is_dbt_node_status_skipped(dbt_node_status) and unique_id in upstream_failure_skipped_ids:
        return DbtNodeStatus.FAILED
    return dbt_node_status


# dbt 2 (dbt-oss) does not emit ``SkippingDetails`` or ``LogSkipBecauseError`` for a node it skipped because an upstream
# node failed. Every node it handles that way, a skipped one included, emits ``MarkSkippedChildren`` naming itself, with
# the ``status`` it ends with, before its own ``NodeFinished``. A node that failed reports ``error`` or ``fail``, and one
# dbt skipped reports ``skipped``.
_DBT_V2_MARK_SKIPPED_CHILDREN_EVENT = "MarkSkippedChildren"
_DBT_V2_SKIPPED_STATUS = "skipped"


def _track_node_skipped_by_dbt_v2(log_line: dict[str, Any], upstream_failure_skipped_ids: set[str] | None) -> None:
    """Add the node of a dbt 2 ``MarkSkippedChildren`` event to the upstream-failure skips when dbt skipped it.

    The event comes before the node's ``NodeFinished``, so ``_rewrite_upstream_failure_skip_status`` rewrites that
    ``skipped`` like the dbt 1 ones.
    """
    if upstream_failure_skipped_ids is None:
        return
    if log_line.get("info", {}).get("name") != _DBT_V2_MARK_SKIPPED_CHILDREN_EVENT:
        return
    data = log_line.get("data", {})
    if data.get("status") == _DBT_V2_SKIPPED_STATUS and data.get("unique_id"):
        upstream_failure_skipped_ids.add(data["unique_id"])


def _asset_extra_from_log_line(log_line: dict[str, Any]) -> dict[str, Any]:
    """Asset event ``extra`` of a node, or none: metadata must never fail the producer or hide a dbt error."""
    try:
        return get_asset_event_extra_from_dbt_event(log_line)
    except Exception:
        logger.warning("Unable to read dbt metadata for the asset event; emitting it without it.", exc_info=True)
        return {}


def _node_status_xcom_value(
    dbt_node_status: Any,
    outlet_uris: list[str],
    is_upstream_failure_skip: bool,
    asset_extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The ``<unique_id>_status`` XCom value. An upstream-failure skip is marked, since dbt never ran the node (#3023)."""
    status_value: dict[str, Any] = {"status": dbt_node_status, "outlet_uris": outlet_uris}
    if is_upstream_failure_skip:
        status_value["upstream_failure_skip"] = True
    if asset_extra:
        status_value["asset_extra"] = asset_extra
    return status_value


_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*m")


def _clean_log_text(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return _ANSI_ESCAPE_RE.sub("", value).strip()


def _test_warning_from_log(log_line: dict[str, Any]) -> tuple[str, str, bool] | None:
    """Return ``(test_name, message, from_run_result)`` for a test whose status is ``warn``.

    dbt 1.8–1.12 ``NodeFinished`` is debug-level. dbtRunner callbacks still receive it, and its
    ``data.run_result.message`` is the result text (``Got 1 result, configured to warn if != 0``).
    Subprocess and Kubernetes producers only see stdout, where that event is absent and
    ``LogTestResult`` (warn level) carries the progress line in ``info.msg``. dbt 2 reports the
    status as ``Warn``. ``NodeFinished`` without a ``run_result`` message is ignored so it does
    not replace the progress line with ``Finished running node ...``.
    """
    data = log_line.get("data")
    if not isinstance(data, dict):
        return None
    node_info = data.get("node_info")
    if not isinstance(node_info, dict) or node_info.get("resource_type") not in (None, "test"):
        return None

    status = normalize_dbt_node_status(node_info.get("node_status"))
    if status != "warn":
        status = normalize_dbt_node_status(data.get("status"))
    if status != "warn":
        return None

    raw_name = node_info.get("node_name") or data.get("name") or ""
    name = raw_name if isinstance(raw_name, str) else ""

    run_result = data.get("run_result")
    run_message = _clean_log_text(run_result.get("message")) if isinstance(run_result, dict) else ""
    if run_message:
        return name, run_message, True

    info = log_line.get("info")
    if isinstance(info, dict) and info.get("name") == "NodeFinished":
        return None
    message = _clean_log_text(info.get("msg")) if isinstance(info, dict) else ""
    if not name and not message:
        return None
    return name, message, False


def _surface_non_json_stdout(line: str) -> None:
    """Forward non-JSON stdout (e.g. Snowflake connector's "Going to open: <URL>" prompt
    during externalbrowser auth) to the task log instead of silently dropping it.
    """
    if line:
        logger.info("%s", line)


def store_dbt_resource_status_from_log(
    line: str,
    extra_kwargs: Any,
    *,
    tests_per_model: TestsPerModel | None = None,
    test_results_per_model: ResultsTestsPerModel | None = None,
    test_warnings_per_model: TestWarningsPerModel | None = None,
    pending_run_result_models: set[str] | None = None,
    model_outlet_uris: dict[str, list[str]] | None = None,
    dataset_namespace: str | None = None,
    should_generate_model_uris: bool = True,
    upstream_failure_skipped_ids: set[str] | None = None,
) -> None:
    """
    Parses a single line from dbt JSON logs and stores node status to Airflow XCom.

    This method parses each log line from dbt when --log-format json is used,
    extracts node status information, and pushes it to XCom for consumption
    by downstream watcher sensors.

    :param line: A single line from dbt JSON logs.
    :param extra_kwargs: Additional keywords arguments.
    :param tests_per_model: Mapping of model unique_id to list of test unique_ids
        associated with that model, as built by DbtGraph.update_node_dependency().
        Empty dict when no tests exist.
    :param test_results_per_model: Mutable accumulator dict. For each model that has
        tests, collects the terminal statuses of those tests as they finish.
        Keyed by model unique_id; values are dicts mapping each test's unique_id to its
        status (e.g. ``{"test.pkg.not_null_orders_id": "pass"}``), so a replayed log line
        for the same test is idempotent. Mutated in place by this function.
    :param test_warnings_per_model: Mutable accumulator of warning text for tests whose status is
        ``warn``. Folded into the aggregated test XCom. Mutated in place.
    :param pending_run_result_models: Passed only by the ``InvocationMode.DBT_RUNNER`` producer. Defers the
        aggregated test XCom of a model with a warned test until dbt reports the warning's ``run_result``
        message. See ``push_test_result_or_aggregate``.
    :param model_outlet_uris: Mutable dict mapping unique_id to outlet URIs.
        Populated lazily from the manifest on first terminal status detection.
    :param dataset_namespace: The OL-compatible dataset namespace for URI construction.
    :param should_generate_model_uris: Explicit control for whether per-model outlet URIs are
        computed from the manifest. When ``False`` (e.g. consumers won't emit datasets), URI
        generation is skipped regardless of ``dataset_namespace``.
    :param upstream_failure_skipped_ids: Mutable accumulator set of node unique_ids
        that dbt skipped because of an upstream-node failure. Populated when this
        function sees a ``SkippingDetails`` or ``LogSkipBecauseError`` event (dbt 1), or a ``MarkSkippedChildren`` event
        with ``status="skipped"`` (dbt 2); later
        ``NodeFinished`` events with ``node_status="skipped"`` for these unique_ids
        are rewritten to ``"failed"`` so the consumer sensor fails (and Airflow can
        retry it) rather than going SKIPPED. See #2698.
    """
    try:
        log_line = json.loads(line)
        context = extra_kwargs.get("context") if extra_kwargs else None
        ti = context.get("ti") if context else None

        if ti:
            _process_dbt_log_event(ti, log_line)
    except json.JSONDecodeError:
        _surface_non_json_stdout(line)
        log_line = {}
    else:
        _track_node_skipped_by_dbt_v2(log_line, upstream_failure_skipped_ids)
        context = extra_kwargs.get("context")
        if context is not None:
            _store_startup_event_from_log(context["ti"], log_line)
        node_info = log_line.get("data", {}).get("node_info", {})
        reported_dbt_node_status = node_info.get("node_status")
        dbt_node_resource_type = node_info.get("resource_type")
        unique_id = node_info.get("unique_id")

        # Rewrite "skipped" to "failed" when dbt skipped the node because an
        # upstream node failed (#2698). See _rewrite_upstream_failure_skip_status.
        dbt_node_status = _rewrite_upstream_failure_skip_status(
            log_line, unique_id, reported_dbt_node_status, upstream_failure_skipped_ids
        )
        is_upstream_failure_skip = dbt_node_status != reported_dbt_node_status

        logger.debug("Model: %s is in %s state", unique_id, dbt_node_status)

        if is_dbt_node_status_terminal(dbt_node_status):
            context = extra_kwargs.get("context")
            if context is None:
                logger.warning(
                    "context is None for terminal node '%s' — XCom status will not be pushed. "
                    "This is unexpected and should never happen; check the caller is passing context correctly.",
                    unique_id,
                )
                return
            get_unfinished_dbt_events(context["ti"]).pop(unique_id, None)
            if dbt_node_resource_type == "test" and tests_per_model and test_results_per_model is not None:
                logger.debug("Test '%s' finished with status '%s'", unique_id, reported_dbt_node_status)
                push_test_result_or_aggregate(
                    unique_id,
                    reported_dbt_node_status,
                    tests_per_model,
                    test_results_per_model,
                    context["ti"],
                    warning=_test_warning_from_log(log_line),
                    test_warnings_per_model=test_warnings_per_model,
                    pending_run_result_models=pending_run_result_models,
                )
            else:
                # Lazily populate per-model outlet URIs from the manifest, but only when the
                # producer is configured to generate them and the resource type can emit datasets
                # (models/seeds/snapshots).
                outlet_uris: list[str] = []
                if should_generate_model_uris and dbt_node_resource_type in _DATASET_EMITTING_RESOURCE_TYPES:
                    outlet_uris = _resolve_outlet_uris(
                        unique_id, node_info, model_outlet_uris, dataset_namespace, extra_kwargs.get("project_dir")
                    )
                asset_extra = (
                    _asset_extra_from_log_line(log_line) if outlet_uris and AIRFLOW_VERSION.major >= 3 else None
                )

                safe_xcom_push(
                    task_instance=context["ti"],
                    key=get_status_xcom_key(unique_id),
                    value=_node_status_xcom_value(dbt_node_status, outlet_uris, is_upstream_failure_skip, asset_extra),
                )

            # Extract and push compiled_sql for models (centralised for both subprocess and node-event)
            # compiled_sql is available for both success and failed models - it's compiled before execution
            project_dir = extra_kwargs.get("project_dir")
            if project_dir:
                store_compiled_sql_for_model(
                    context["ti"], project_dir, unique_id, node_info.get("node_path"), node_info.get("resource_type")
                )

    # Additionally, log the message from dbt logs
    _log_dbt_msg(log_line)


# dbt flags set by the producer that must not propagate into the consumer's
# retry command. ``--select`` / ``--exclude`` are dropped because the consumer
# targets a single model and re-applies its own selector; ``--log-format`` is
# dropped because the consumer's retry is a user-facing dbt run and should
# default to text. Each entry consumes the following token as its value (e.g.
# ``--log-format json``).
_PRODUCER_ONLY_FLAGS: tuple[str, ...] = ("--select", "--exclude", "--log-format")


class BaseConsumerSensor(BaseSensorOperator):
    template_fields: tuple[str, ...] = ("model_unique_id", "compiled_sql")
    poke_retry_number: int = 0

    def __init__(
        self,
        *,
        project_dir: str,
        profile_config: ProfileConfig | None = None,
        profiles_dir: str | None = None,
        producer_task_id: str = PRODUCER_WATCHER_TASK_ID,
        poke_interval: int = 10,
        deferrable: bool = True,
        **kwargs: Any,
    ) -> None:
        self.compiled_sql = ""
        kwargs.setdefault("priority_weight", CONSUMER_WATCHER_DEFAULT_PRIORITY_WEIGHT)
        kwargs.setdefault("weight_rule", WATCHER_TASK_WEIGHT_RULE)

        # We pop extra_context before super().__init__ because BaseSensorOperator does not accept it and
        # would raise on unknown kwargs; we assign after so subclasses and user customisations can use it
        # at runtime (e.g. in execute, poke, or callbacks).
        # Pop before super(): KubernetesPodOperator rejects this kwarg, and DbtLocalBaseOperator
        # drops it. DbtSourceLocalOperator would then set the attribute to None because the kwarg
        # is gone, so restore the caller's callback afterwards.
        on_warning_callback = kwargs.pop("on_warning_callback", None)
        extra_context = kwargs.pop("extra_context") if "extra_context" in kwargs else {}
        super().__init__(
            poke_interval=poke_interval,
            profile_config=profile_config,
            project_dir=project_dir,
            profiles_dir=profiles_dir,
            **kwargs,
        )
        self.extra_context = extra_context
        if on_warning_callback is not None or not hasattr(self, "on_warning_callback"):
            self.on_warning_callback = on_warning_callback

        self.project_dir = project_dir
        self.producer_task_id = producer_task_id
        self.deferrable = deferrable
        self.model_unique_id = extra_context.get("dbt_node_config", {}).get("unique_id")
        self._test_result_summary: TestResultSummary | None = None
        self._source_warning: dict[str, Any] | None = None

    @property
    def is_test_sensor(self) -> bool:
        """Whether this sensor watches aggregated test results instead of individual node results."""
        return False

    @property
    def _resource_label(self) -> str:
        """Human-readable label for log and error messages."""
        return "Tests for model" if self.is_test_sensor else "Model"

    @staticmethod
    def _filter_flags(flags: list[str]) -> list[str]:
        """Filter out dbt flags that should not propagate from the producer to the consumer's retry.

        The set of stripped flags is defined by ``_PRODUCER_ONLY_FLAGS`` at module
        scope; see that constant's docstring for the rationale per flag.
        """
        filtered = []
        skip_next = False
        for token in flags:
            if skip_next:
                if token.startswith("--"):
                    skip_next = False
                else:
                    continue  # skip value of previous flag
            if token in _PRODUCER_ONLY_FLAGS:
                skip_next = True
                continue
            filtered.append(token)
        return filtered

    def _fallback_to_non_watcher_run(self, try_number: int, context: Context) -> bool:
        """
        Handles logic for retrying a failed dbt model execution.
        Reconstructs the dbt command by cloning the project and re-running the model
        with appropriate flags, while ensuring flags like ``--select``, ``--exclude``,
        and ``--log-format`` (the producer-only JSON event stream) are excluded.

        Users who want JSON-formatted dbt output on retry can opt in by passing
        ``operator_args={"dbt_cmd_flags": ["--log-format", "json"]}`` to their
        ``DbtDag`` / ``DbtTaskGroup``; ``dbt_cmd_flags`` is appended automatically
        by ``build_cmd`` and is not filtered here.

        Subclasses may override to issue a different dbt subcommand (e.g. ``dbt test``
        for test sensors or ``dbt source freshness`` for source sensors).
        """
        if try_number > 1:
            logger.info(
                "Retry attempt #%s – Running model '%s' from project '%s' using %s",
                try_number - 1,
                self.model_unique_id,
                self.project_dir,
                self.__class__.__name__,
            )
        else:
            logger.info(
                "Falling back to running model '%s' from project '%s' using %s",
                self.model_unique_id,
                self.project_dir,
                self.__class__.__name__,
            )

        # Prefer the producer's own rendered flags (published to XCom as it starts) so
        # setup_operator_args overrides survive; fall back to this consumer's own flags.
        raw_flags = get_xcom_val(context["ti"], self.producer_task_id, _PRODUCER_CMD_FLAGS_XCOM_KEY)
        if raw_flags is None:
            add_cmd_flags = getattr(self, "add_cmd_flags", None)
            raw_flags = add_cmd_flags() if callable(add_cmd_flags) else []
        extra_flags = self._filter_flags(raw_flags)

        model_selector = DbtNode.get_resource_name_from_unique_id(self.model_unique_id)
        cmd_flags = extra_flags + ["--select", model_selector]

        # The producer's metadata describes its own run of the node, not the build below.
        self._asset_extra: dict[str, Any] = {}
        self.build_and_run_cmd(context, cmd_flags=cmd_flags)  # type: ignore[attr-defined]

        logger.info("dbt run completed successfully on retry for model '%s'", self.model_unique_id)
        return True

    def _get_producer_task_status(self, context: Context) -> str | None:
        """
        Get the task status of the producer task for both Airflow 2 and Airflow 3.

        Returns the state of the producer task instance, or None if not found.
        """
        ti = context["ti"]
        run_id = context["run_id"]
        dag_id = ti.dag_id

        fetch_state = build_producer_state_fetcher(
            airflow_version=AIRFLOW_VERSION,
            dag_id=dag_id,
            run_id=run_id,
            producer_task_id=self.producer_task_id,
            logger=logger,
        )
        if fetch_state is None:
            return None

        return fetch_state()

    def _execute_core(self, context: Context) -> None:
        """Run or defer the sensor. Extracted so execute() can wrap it with debug tracking."""
        if not self.deferrable:
            super().execute(context)
        elif not self.poke(context):
            xcom_key = (
                get_tests_status_xcom_key(self.model_unique_id)
                if self.is_test_sensor
                else get_status_xcom_key(self.model_unique_id)
            )
            logger.info(
                "Deferring %s '%s'. The trigger will poll XCom key '%s' from producer task '%s'.",
                self._resource_label.lower(),
                self.model_unique_id,
                xcom_key,
                self.producer_task_id,
            )
            self.defer(
                trigger=WatcherTrigger(
                    model_unique_id=self.model_unique_id,
                    producer_task_id=self.producer_task_id,
                    dag_id=self.dag_id,
                    run_id=context["run_id"],
                    map_index=context["task_instance"].map_index,
                    poke_interval=self.poke_interval,
                    is_test_sensor=self.is_test_sensor,
                ),
                timeout=self.execution_timeout,
                method_name=self.execute_complete.__name__,
            )

    def execute(self, context: Context, **kwargs: Any) -> None:
        if settings.enable_debug_mode:
            from cosmos.debug import start_memory_tracking, stop_memory_tracking

            start_memory_tracking(context)
            try:
                self._execute_core(context)
            finally:
                # Use finally (not except Exception) because self.defer() raises TaskDeferred,
                # a BaseException subclass, which would bypass an except-Exception block and
                # leave the tracker running. Deferring is normal execution, not an error.
                stop_memory_tracking(context)
        else:
            self._execute_core(context)
        # Reaching here means the sensor resolved without deferring (the deferred path emits in
        # execute_complete) and the model succeeded, so emit its datasets. _emit_datasets no-ops
        # when the sensor has no outlets or dataset emission is disabled.
        self._emit_datasets(context)

    def _emit_datasets(self, context: Context) -> None:
        """Emit one Airflow Asset per outlet URI resolved for this consumer's model.

        Shared by every ``ExecutionMode.WATCHER*`` consumer (SUBPROCESS, Kubernetes, GCP GKE).
        Delegates to ``cosmos.dataset.register_dataset_on_task`` rather than the local operator's
        ``register_dataset``, so it works for consumers that don't inherit from the local operator.

        No-ops when ``emit_datasets`` is False (user disabled emission) or when no outlet URIs were
        resolved for this model (e.g. no manifest available or the adapter has no OL namespace).
        """
        if not resolve_templated_bool(getattr(self, "emit_datasets", False)):
            return
        outlet_uris = getattr(self, "_outlet_uris", [])
        if not outlet_uris:
            return

        from cosmos.constants import AIRFLOW_VERSION
        from cosmos.dataset import register_dataset_on_task

        if AIRFLOW_VERSION.major >= 3:
            from airflow.sdk.definitions.asset import Asset
        else:
            from airflow.datasets import Dataset as Asset  # type: ignore[no-redef]

        # A fallback build in a local consumer already emitted its outlets, with the metadata of that build.
        emitted_uris: set[str] = getattr(self, "_emitted_outlet_uris", set())
        outlets = [outlet for outlet in (Asset(uri=uri) for uri in outlet_uris) if outlet.uri not in emitted_uris]
        if not outlets:
            return
        emitted = [outlet.uri for outlet in outlets]
        logger.info("Emitting %d dataset(s) for model '%s': %s", len(outlets), self.model_unique_id, emitted)
        asset_extra = getattr(self, "_asset_extra", {})
        register_dataset_on_task(self, [], outlets, context, {outlet.uri: asset_extra for outlet in outlets})

        if settings.enable_uri_xcom:
            context["ti"].xcom_push(key="uri", value=outlet_uris)

    def execute_complete(self, context: Context, event: dict[str, Any]) -> None:
        # Extract outlet URIs from the trigger event before handling status.
        self._outlet_uris = event.get("outlet_uris", [])
        self._asset_extra = event.get("asset_extra", {})
        self._process_completion_event(context, event)
        # Reaching here without raising means the model succeeded, so emit its datasets.
        self._emit_datasets(context)

    def _process_completion_event(self, context: Context, event: dict[str, Any]) -> None:
        status = event.get("status")
        reason = event.get("reason")

        # Log the node's dbt event once at terminal (poke() does the same for the non-deferrable path).
        self._log_last_dbt_event(context)

        test_result_summary = event.get("test_result_summary")
        if self.is_test_sensor and test_result_summary:
            self._test_result_summary = TestResultSummary.from_dict(test_result_summary)
            self._log_test_result_summary(self._test_result_summary)

        if status == EventStatus.SKIPPED:
            raise AirflowSkipException(
                f"{self._resource_label} '{self.model_unique_id}' was skipped by the dbt command."
            )

        if status == EventStatus.SUCCESS and reason == WatcherEventReason.NODE_NOT_RUN:
            logger.info(
                "%s '%s' was skipped by the dbt command. This may happen if it is an ephemeral model or if the model sql file is empty.",
                self._resource_label,
                self.model_unique_id,
            )

        # Extract and store compiled_sql from the event if available
        compiled_sql = event.get("compiled_sql")
        if compiled_sql:
            self.compiled_sql = compiled_sql
            if hasattr(self, "_override_rtif"):
                self._override_rtif(context)

        if status != EventStatus.FAILED:
            # A warning must not fail the task. Invoke only on success: a failed test run raises
            # before local mode would call the callback, and a mix of warn and fail is a failure.
            self._invoke_on_warning_callback(context, event)
            return

        self._handle_failed_completion_event(context, event, reason)

    def _handle_failed_completion_event(self, context: Context, event: dict[str, Any], reason: Any) -> None:
        """Handle a FAILED completion event based on its reason."""
        if reason == WatcherEventReason.NODE_FAILED:
            self._handle_node_failed_event(context, event)
            return

        if reason == WatcherEventReason.PRODUCER_FAILED:
            raise AirflowException(
                f"Watcher producer task '{self.producer_task_id}' failed before reporting results for {self._resource_label.lower()} '{self.model_unique_id}'. Check its logs for the underlying error."
            )

        if reason == WatcherEventReason.PRODUCER_SKIPPED:
            logger.info(
                "Watcher producer task '%s' ended in state '%s' without a dbt node status. "
                "Falling back to running dbt for %s '%s'.",
                self.producer_task_id,
                event.get("producer_state"),
                self._resource_label.lower(),
                self.model_unique_id,
            )
            self._fallback_to_non_watcher_run(try_number=context["ti"].try_number, context=context)
            return

    def _handle_node_failed_event(self, context: Context, event: dict[str, Any]) -> None:
        """Run dbt for a retry, or for a node that dbt skipped for an upstream failure (#3023), else raise."""
        ti = context["ti"]
        is_retry = ti.try_number > 1
        if is_retry or self._should_fall_back_for_upstream_failure_skip(ti, bool(event.get("upstream_failure_skip"))):
            # The producer's self-skipping retry may start before this task resumes, so use the trigger's view.
            producer_task_state = event.get("producer_state") or self._get_producer_task_status(context)
            if is_producer_task_terminated(producer_task_state) or is_producer_task_awaiting_retry(producer_task_state):
                if is_retry:
                    # A retry that deferred while the producer was running must not raise the saved failure again.
                    self._fallback_to_non_watcher_run(ti.try_number, context)
                else:
                    self._fall_back_for_upstream_failure_skip(context)
                return
        raise AirflowException(
            f"dbt {self._resource_label.lower()} '{self.model_unique_id}' failed. Review the producer task '{self.producer_task_id}' logs for details."
        )

    def _log_test_result_summary(self, summary: TestResultSummary) -> None:
        """Log a human-readable summary of test results for test sensors."""
        skipped_note = f", {summary.skipped_count} skipped" if summary.skipped_count else ""
        if summary.failed_count:
            truncation_note = (
                f" (showing first {MAX_FAILED_TESTS_IN_SUMMARY} of {summary.failed_count})"
                if summary.failed_count > MAX_FAILED_TESTS_IN_SUMMARY
                else ""
            )
            logger.info(
                "%s out of %s tests passed, %s failed%s for '%s'. Failed%s: %s",
                summary.passed_count,
                summary.total_count,
                summary.failed_count,
                skipped_note,
                self.model_unique_id,
                truncation_note,
                ", ".join(summary.failed_tests),
            )
        else:
            logger.info(
                "%s out of %s tests passed%s for '%s'.",
                summary.passed_count,
                summary.total_count,
                skipped_note,
                self.model_unique_id,
            )

    def _log_startup_events(self, ti: Any) -> None:
        dbt_startup_events: list[dict[str, Any]] = ti.xcom_pull(
            task_ids=self.producer_task_id, key=_DBT_STARTUP_EVENTS_XCOM_KEY
        )
        if isinstance(dbt_startup_events, list) and dbt_startup_events:  # pragma: no cover
            for event in dbt_startup_events:
                # Adding debug level to avoid redundant logs for non-deferrable mode
                logger.debug("%s", event.get("msg"))

    def _get_node_status(self, ti: Any, context: Context) -> Any:
        """Return the current status of the watched dbt node from XCom.

        For test sensors, reads the aggregated ``_tests_status`` key.
        For model sensors, reads the per-model ``*_status`` key (same for both
        SUBPROCESS and DBT_RUNNER invocation modes). The value is always a dict
        with ``status`` and ``outlet_uris`` keys, plus ``upstream_failure_skip``
        for a node that dbt skipped for an upstream failure.

        Side effect: stores outlet URIs on ``self._outlet_uris`` for later
        dataset emission, and the upstream-failure-skip mark on
        ``self._upstream_failure_skip``.
        """
        if self.is_test_sensor:
            xcom_val = get_xcom_val(ti, self.producer_task_id, get_tests_status_xcom_key(self.model_unique_id))
            if xcom_val is None:
                return None
            if isinstance(xcom_val, dict):
                self._test_result_summary = TestResultSummary.from_dict(xcom_val)
                return self._test_result_summary.status
            # Backward compatibility: plain string value
            return xcom_val
        xcom_val = get_xcom_val(ti, self.producer_task_id, get_status_xcom_key(self.model_unique_id))
        if xcom_val is None:
            return None
        self._outlet_uris = xcom_val.get("outlet_uris", [])
        self._asset_extra = xcom_val.get("asset_extra", {})
        self._upstream_failure_skip = bool(xcom_val.get("upstream_failure_skip"))
        warning = xcom_val.get("warning")
        self._source_warning = warning if isinstance(warning, dict) else None
        return xcom_val.get("status")

    def _cache_compiled_sql(self, ti: Any, context: Context) -> None:
        """Pull compiled_sql from XCom and cache it on the sensor instance."""
        compiled_sql = get_xcom_val(ti, self.producer_task_id, get_compiled_sql_xcom_key(self.model_unique_id))
        if compiled_sql:
            self.compiled_sql = compiled_sql
            if hasattr(self, "_override_rtif"):
                self._override_rtif(context)

    def _handle_retry(self, try_number: int, producer_task_state: str | None, context: Context) -> bool | None:
        """Handle sensor retry by checking whether the producer can still deliver a node result.

        Returns the fallback result if the producer has terminated or is only
        waiting on its own retry, or None if the sensor should continue polling
        (producer still active on its current attempt).
        """
        if is_producer_task_awaiting_retry(producer_task_state):
            if is_dbt_node_status_success(self._get_node_status(context["ti"], context)):
                # The node succeeded before the producer failed, so let poke resolve it instead of running it again.
                return None
            # The producer self-skips on retry, so its next attempt can never
            # publish a new node result. Fall back now instead of re-poking the
            # failed attempt's stale XCom until this sensor's retries run out.
            return self._fallback_to_non_watcher_run(try_number, context)
        if is_producer_task_terminated(producer_task_state):
            # Producer finished — this is either an automatic retry after
            # the producer completed or a manual task clear from the UI.
            # Fall back to a non-watcher run.
            return self._fallback_to_non_watcher_run(try_number, context)
        # Producer is still active — the sensor likely timed out while the
        # producer was still working.  Keep polling instead of launching a
        # duplicate dbt run.
        logger.info(
            "Try #%s but producer '%s' is still %s — continuing to poll instead of fallback.",
            try_number,
            self.producer_task_id,
            producer_task_state or "unknown",
        )
        return None

    def _should_fall_back_for_upstream_failure_skip(self, ti: Any, upstream_failure_skip: bool) -> bool:
        """Whether to build now a failed node that dbt skipped for an upstream failure, instead of on a retry.

        dbt never ran the node, so building it is its first run, not a retry. It is left to a retry only when
        ``watcher_dbt_retry_queue`` is set and a retry is left. The caller must also check that the producer
        has terminated or is awaiting its self-skipping retry. See #3023 and #3206.
        """
        # The cluster policy moves only retries to the retry queue, so leave the build to the retry, if one will come.
        retry_queue = settings.watcher_dbt_retry_queue
        # Airflow 2 keeps a None assigned to ``retries`` after construction, for example by a cluster policy.
        retries = self.retries or 0
        if retry_queue and self.queue != retry_queue and ti.try_number <= retries:
            return False
        if self.is_test_sensor:
            # dbt never runs a model's tests when the model did not succeed.
            model_status = get_xcom_val(ti, self.producer_task_id, get_status_xcom_key(self.model_unique_id)) or {}
            return bool(model_status) and not is_dbt_node_status_success(model_status.get("status"))
        return upstream_failure_skip

    def _fall_back_for_upstream_failure_skip(self, context: Context) -> bool:
        """Build the node that dbt skipped for an upstream failure now, instead of on a retry."""
        self.log.info(
            "dbt skipped %s '%s' for an upstream failure, so it never ran. Running it now.",
            self._resource_label.lower(),
            self.model_unique_id,
        )
        return self._fallback_to_non_watcher_run(context["ti"].try_number, context)

    def _log_last_dbt_event(self, context: Context) -> None:
        dbt_events = get_xcom_val(
            task_instance=context["ti"],
            key=get_dbt_event_xcom_key(self.model_unique_id),
            task_ids=self.producer_task_id,
        )
        _log_dbt_event(dbt_events)

    def _handle_no_dbt_node_status(self, producer_task_state: str | None, try_number: int, context: Context) -> bool:
        """Handle the case where no dbt node status has been reported yet."""
        if producer_task_state in (ProducerTaskState.FAILED, ProducerTaskState.SKIPPED):
            self._log_last_dbt_event(context)
            logger.info(
                "No final status for %s '%s'. Search the log of task '%s' for '%s'.",
                self._resource_label.lower(),
                self.model_unique_id,
                self.producer_task_id,
                self.model_unique_id,
            )

        if producer_task_state == ProducerTaskState.FAILED:
            if self.poke_retry_number > 0:
                raise AirflowException(
                    f"The dbt build command failed in producer task. Please check the log of task {self.producer_task_id} for details."
                )
            else:
                # Failed producer on the first poke: fall back to a non-watcher run instead of raising.
                return self._fallback_to_non_watcher_run(try_number, context)

        # No dbt node status will ever arrive (e.g. the producer is upstream_failed), so run the node instead of polling.
        if producer_task_state in PRODUCER_NO_DBT_NODE_STATUS_STATES:
            return self._fallback_to_non_watcher_run(try_number, context)

        self.poke_retry_number += 1
        return False

    def poke(self, context: Context) -> bool:
        """
        Checks the status of a dbt node (model or aggregated tests) by pulling relevant XComs from the producer task.
        Handles retries and checks for successful completion.
        """
        ti = context["ti"]
        try_number = ti.try_number

        xcom_key = (
            get_tests_status_xcom_key(self.model_unique_id)
            if self.is_test_sensor
            else get_status_xcom_key(self.model_unique_id)
        )
        logger.info(
            "Try number #%s, poke attempt #%s: Pulling status from task_id '%s' via XCom key '%s' for %s '%s'",
            try_number,
            self.poke_retry_number,
            self.producer_task_id,
            xcom_key,
            self._resource_label.lower(),
            self.model_unique_id,
        )

        producer_task_state = self._get_producer_task_status(context)

        if try_number > 1:
            retry_result = self._handle_retry(try_number, producer_task_state, context)
            if retry_result is not None:
                return retry_result

        if not self.is_test_sensor:
            self._log_startup_events(ti)
        status = self._get_node_status(ti, context)
        if status is None:
            return self._handle_no_dbt_node_status(producer_task_state, try_number, context)

        # compiled_sql is always in the canonical per-model XCom key (same for event and subprocess modes)
        self._cache_compiled_sql(ti, context)

        # A failed node while the producer is still building is not terminal for the sensor yet: keep
        # polling (in deferrable mode this defers back to the trigger) so the retry path can fall back
        # once the producer terminates, instead of burning a retry on an instant re-raise. Return before
        # logging so the ERROR dbt event is not repeated on every poke. See #2947.
        if is_dbt_node_status_failed(status) and is_producer_task_still_running(producer_task_state):
            return False

        # Log the dbt event only once the node is terminal; poke runs every interval, so logging before
        # this point would repeat the line on each poke.
        self._log_last_dbt_event(context)

        if (
            is_dbt_node_status_failed(status)
            and (
                is_producer_task_terminated(producer_task_state) or is_producer_task_awaiting_retry(producer_task_state)
            )
            and self._should_fall_back_for_upstream_failure_skip(ti, getattr(self, "_upstream_failure_skip", False))
            and self._fall_back_for_upstream_failure_skip(context)
        ):
            return True
        if is_dbt_node_status_skipped(status):
            raise AirflowSkipException(
                f"{self._resource_label} '{self.model_unique_id}' was skipped by the dbt command."
            )
        if self.is_test_sensor and self._test_result_summary:
            self._log_test_result_summary(self._test_result_summary)
        if is_dbt_node_status_success(status):
            self._invoke_on_warning_callback(context)
            return True
        raise AirflowException(f"{self._resource_label} '{self.model_unique_id}' finished with status '{status}'")

    def _warning_names_and_results(self, event: dict[str, Any] | None = None) -> tuple[list[str], list[str]]:
        """``test_names`` and ``test_results`` for ``on_warning_callback``, or two empty lists."""
        if self.is_test_sensor:
            summary = self._test_result_summary
            if summary is not None and summary.warned_tests:
                return list(summary.warned_tests), list(summary.warned_results)
            return [], []

        warning = event.get("warning") if event is not None else None
        if not isinstance(warning, dict):
            warning = self._source_warning
        if not isinstance(warning, dict):
            return [], []
        names = warning.get("test_names") or []
        results = warning.get("test_results") or []
        if not isinstance(names, list) or not isinstance(results, list):
            return [], []
        return [str(name) for name in names], [str(result) for result in results]

    def _invoke_on_warning_callback(self, context: Context, event: dict[str, Any] | None = None) -> None:
        """Call ``on_warning_callback`` with the warnings the producer reported for this node.

        No-op when no callback was set or the node has no warnings. The task still succeeds:
        a dbt warning is not a failure.
        """
        if getattr(self, "on_warning_callback", None) is None:
            return
        test_names, test_results = self._warning_names_and_results(event)
        self._call_on_warning_callback(context, test_names, test_results)

    def _call_on_warning_callback(self, context: Context, test_names: list[str], test_results: list[str]) -> None:
        """Call ``on_warning_callback`` with the same enriched context local mode provides.

        No-op when no callback was set or ``test_names`` is empty. Used both after the producer reported
        the node and after a retry or clear reran dbt for it (``_fallback_to_non_watcher_run``).

        An exception raised by the callback is not caught, as in ``ExecutionMode.LOCAL``: the task fails
        even though dbt succeeded, and an Airflow retry reruns dbt for the node and calls the callback again.
        """
        callback = getattr(self, "on_warning_callback", None)
        if callback is None or not test_names:
            return
        warning_context = dict(context)
        warning_context["test_names"] = test_names
        warning_context["test_results"] = test_results
        self.log.info(
            "Invoking on_warning_callback with %s warning(s) for %s '%s'.",
            len(test_names),
            self._resource_label.lower(),
            self.model_unique_id,
        )
        callback(warning_context)


def create_producer_done_task(dag: DAG, task_group: TaskGroup, task_id: str) -> EmptyOperator:
    """Create an EmptyOperator that absorbs the producer's skip state on retry.

    This task sits downstream of the producer inside the DbtTaskGroup. When the producer
    is skipped on retry, this task still succeeds (trigger_rule=NONE_FAILED), preventing
    the skip from propagating to tasks downstream of the group.
    """
    from cosmos.airflow.compatibility import EmptyOperator

    try:
        from airflow.task.trigger_rule import TriggerRule
    except ImportError:
        from airflow.utils.trigger_rule import TriggerRule

    return EmptyOperator(
        task_id=task_id,
        dag=dag,
        task_group=task_group,
        trigger_rule=TriggerRule.NONE_FAILED,
        doc_md=(
            "**Cosmos internal task.** Absorbs the producer's skip state on retry "
            "so it does not propagate to tasks downstream of this DbtTaskGroup."
        ),
    )
