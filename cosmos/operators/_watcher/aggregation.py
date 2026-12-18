from __future__ import annotations

from dataclasses import dataclass
from threading import Lock
from typing import Any, TypeAlias

from cosmos.log import get_logger
from cosmos.operators._watcher.state import (
    DbtNodeStatus,
    DbtTestStatus,
    is_dbt_node_status_skipped,
    is_dbt_node_status_success,
    normalize_dbt_node_status,
    safe_xcom_push,
)

logger = get_logger(__name__)

# Protects all mutations of ``test_results_per_model`` so that concurrent
# dbt threads cannot interleave ``setdefault`` / item assignment / ``len`` checks.
_test_results_lock = Lock()

#: Maximum number of failed test IDs included in the summary.
#: Keeps XCom/event payloads bounded for models with many tests.
MAX_FAILED_TESTS_IN_SUMMARY = 5


#: Mapping of model unique_id → list of test unique_ids associated with that model.
TestsPerModel: TypeAlias = dict[str, list[str]]

#: Mutable accumulator mapping model unique_id → {test unique_id → terminal status}.
#: Keying by test unique_id makes duplicated/replayed log lines idempotent.
ResultsTestsPerModel: TypeAlias = dict[str, dict[str, str]]

#: One recorded warning: display name, message, and whether the message came from ``run_result``.
TestWarningRecord: TypeAlias = tuple[str, str, bool]

#: Mutable accumulator mapping model unique_id → {test unique_id → warning text}.
#: Not pushed to XCom itself; folded into ``TestResultSummary`` when the model is complete.
TestWarningsPerModel: TypeAlias = dict[str, dict[str, TestWarningRecord]]


@dataclass(frozen=True)
class TestResultSummary:
    """Aggregated test result for a model, pushed as XCom and forwarded in TriggerEvents."""

    # Prevent pytest from collecting this class as a test suite.
    __test__ = False

    status: DbtTestStatus
    passed_count: int
    failed_count: int
    total_count: int
    failed_tests: tuple[str, ...]
    skipped_count: int = 0
    # Parallel lists, same index, matching ``on_warning_callback``'s test_names / test_results.
    # Empty when every test passed or failed. Omitted from XCom in that case so older consumers
    # keep reading the payload they already understand.
    warned_tests: tuple[str, ...] = ()
    warned_results: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        payload = {
            "status": self.status.value,
            "passed_count": self.passed_count,
            "failed_count": self.failed_count,
            "skipped_count": self.skipped_count,
            "total_count": self.total_count,
            "failed_tests": list(self.failed_tests),
        }
        if self.warned_tests:
            payload["warned_tests"] = list(self.warned_tests)
            payload["warned_results"] = list(self.warned_results)
        return payload

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TestResultSummary:
        status = data.get("status")
        if status not in (DbtTestStatus.PASS, DbtTestStatus.FAIL):
            raise ValueError(f"Invalid TestResultSummary status: {status!r}")
        return cls(
            status=DbtTestStatus(status),
            passed_count=data.get("passed_count", 0),
            failed_count=data.get("failed_count", 0),
            total_count=data.get("total_count", 0),
            failed_tests=tuple(data.get("failed_tests", ())),
            skipped_count=data.get("skipped_count", 0),
            warned_tests=tuple(data.get("warned_tests") or ()),
            warned_results=tuple(data.get("warned_results") or ()),
        )


def get_tests_status_xcom_key(model_uid: str) -> str:
    """Return the XCom key used to store the aggregated test status for a model."""
    return f"{model_uid.replace('.', '__')}_tests_status"


def _remember_test_warning(
    test_unique_id: str,
    warning: TestWarningRecord,
    model_uids: list[str],
    test_warnings_per_model: TestWarningsPerModel,
) -> None:
    """Keep the best warning text seen for a test, under every parent model.

    ``NodeFinished`` carries ``run_result.message`` (``Got 1 result, configured to warn if != 0``).
    ``LogTestResult``, which is what subprocess and Kubernetes stdout contain, only has the progress
    line. A later ``run_result`` message replaces the progress line. A later progress line never
    replaces a ``run_result`` message.
    """
    name, message, from_run_result = warning
    for model_uid in model_uids:
        recorded = test_warnings_per_model.setdefault(model_uid, {})
        previous = recorded.get(test_unique_id)
        if previous is None:
            recorded[test_unique_id] = (name, message, from_run_result)
        elif from_run_result and message and not previous[2]:
            recorded[test_unique_id] = (name or previous[0], message, True)


def _warned_names_and_results(
    collected: dict[str, str], warnings_for_model: dict[str, TestWarningRecord]
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Names and messages of tests whose terminal status is ``warn``, in report order."""
    names: list[str] = []
    results: list[str] = []
    for test_id, status in collected.items():
        if normalize_dbt_node_status(status) != DbtNodeStatus.WARN:
            continue
        recorded = warnings_for_model.get(test_id)
        if recorded and recorded[0]:
            names.append(recorded[0])
            results.append(recorded[1] or "warn")
        else:
            names.append(test_id)
            results.append(recorded[1] if recorded and recorded[1] else "warn")
    return tuple(names), tuple(results)


def accumulate_test_result(
    test_unique_id: str,
    status: str,
    tests_per_model: TestsPerModel,
    test_results_per_model: ResultsTestsPerModel,
) -> list[str]:
    """Record a test's terminal status into test_results_per_model for every parent model.

    A test can belong to more than one model (e.g. a ``relationships`` test depends on
    both the model it is defined on and the model it references), so it may appear under
    several keys in ``tests_per_model``; its status is recorded under each.

    Results are keyed by ``test_unique_id`` so that a duplicated or replayed log line for
    the same test (the Kubernetes log reader can replay recent lines after an interruption)
    updates its entry instead of being counted as another distinct test. When a test is
    reported more than once, the worst (most severe) status is kept: a later failure
    overrides an earlier pass, but a later pass never overrides an earlier failure.

    Returns the unique_ids of all parent models the test was recorded for (empty if none).
    """
    matched_model_uids: list[str] = []
    for model_uid, test_uids in tests_per_model.items():
        if test_unique_id in test_uids:
            collected = test_results_per_model.setdefault(model_uid, {})
            prev_status = collected.get(test_unique_id)
            if prev_status is None or (
                not is_dbt_node_status_success(status) and is_dbt_node_status_success(prev_status)
            ):
                collected[test_unique_id] = status
            matched_model_uids.append(model_uid)
    return matched_model_uids


def get_aggregated_test_status(
    model_uid: str,
    tests_per_model: TestsPerModel,
    test_results_per_model: ResultsTestsPerModel,
    test_warnings_per_model: TestWarningsPerModel | None = None,
) -> TestResultSummary | None:
    """
    Check if all tests for a model have finished and return aggregated status.

    Returns:
        A TestResultSummary with pass/fail breakdown if all tests have reported,
        or None if not all tests have reported yet.
    """
    expected = tests_per_model.get(model_uid)
    if not expected:
        return None
    collected = test_results_per_model.get(model_uid, {})
    if len(collected) < len(expected):
        logger.debug(
            "Model '%s' has %s tests, but only %s have reported results so far.",
            model_uid,
            len(expected),
            len(collected),
        )
        return None
    passed_count = sum(1 for s in collected.values() if is_dbt_node_status_success(s))
    skipped_count = sum(1 for s in collected.values() if is_dbt_node_status_skipped(s))
    failed_tests = [
        tid for tid, s in collected.items() if not is_dbt_node_status_success(s) and not is_dbt_node_status_skipped(s)
    ]
    aggregated_status = DbtTestStatus.PASS if passed_count == len(collected) else DbtTestStatus.FAIL
    logger.debug("Model '%s' has all tests reported. Aggregated result: %s", model_uid, aggregated_status)
    # ``warn`` is a success for the task (it must not fail the sensor) and is counted in
    # ``passed_count``. The names are carried alongside so the consumer can call
    # ``on_warning_callback`` without changing that outcome.
    warned_tests, warned_results = _warned_names_and_results(
        collected, (test_warnings_per_model or {}).get(model_uid, {})
    )
    return TestResultSummary(
        status=aggregated_status,
        passed_count=passed_count,
        failed_count=len(failed_tests),
        total_count=len(collected),
        failed_tests=tuple(failed_tests[:MAX_FAILED_TESTS_IN_SUMMARY]),
        skipped_count=skipped_count,
        warned_tests=warned_tests,
        warned_results=warned_results,
    )


def _awaiting_run_result_message(
    model_uid: str,
    test_results_per_model: ResultsTestsPerModel,
    test_warnings_per_model: TestWarningsPerModel | None,
) -> bool:
    """Whether a warned test of ``model_uid`` has no ``run_result`` message yet."""
    warnings_for_model = (test_warnings_per_model or {}).get(model_uid, {})
    for test_id, status in test_results_per_model.get(model_uid, {}).items():
        if normalize_dbt_node_status(status) != DbtNodeStatus.WARN:
            continue
        recorded = warnings_for_model.get(test_id)
        if recorded is None or not recorded[2]:
            return True
    return False


def _push_aggregate(model_uid: str, aggregated: TestResultSummary, task_instance: Any) -> None:
    safe_xcom_push(
        task_instance=task_instance,
        key=get_tests_status_xcom_key(model_uid),
        value=aggregated.to_dict(),
    )


def push_test_result_or_aggregate(
    test_unique_id: str,
    status: str,
    tests_per_model: TestsPerModel,
    test_results_per_model: ResultsTestsPerModel,
    task_instance: Any,
    *,
    warning: TestWarningRecord | None = None,
    test_warnings_per_model: TestWarningsPerModel | None = None,
    pending_run_result_models: set[str] | None = None,
) -> None:
    """Accumulate a test result and, when all tests for the parent model have reported, push aggregated XCom.

    :param test_unique_id: The unique_id of the finished test node.
    :param status: The terminal status of the test (e.g. "pass", "fail", "warn").
    :param tests_per_model: Mapping of model unique_id → list of test unique_ids.
    :param test_results_per_model: Mutable accumulator, mutated in place.
    :param task_instance: The Airflow task instance used for XCom push.
    :param warning: Display name, message and whether the message came from ``run_result``, for a warn.
    :param test_warnings_per_model: Mutable accumulator of warning text, mutated in place. A later event
        for a test that already completed its model pushes the aggregate again so the message is not lost.
    :param pending_run_result_models: Set only by the ``InvocationMode.DBT_RUNNER`` producer, where a warned
        test emits ``LogTestResult`` (progress line) and then ``NodeFinished`` (``run_result`` message). When
        given, a complete aggregate with a warned test that has no ``run_result`` message yet is not pushed;
        its model is added to this set and pushed by the later ``NodeFinished``, or by
        ``flush_pending_test_aggregates`` when dbt ends without one. Consumers never read the progress line.
    """
    with _test_results_lock:
        model_uids = accumulate_test_result(test_unique_id, status, tests_per_model, test_results_per_model)
        if warning is not None and test_warnings_per_model is not None:
            _remember_test_warning(test_unique_id, warning, model_uids, test_warnings_per_model)
        for model_uid in model_uids:
            aggregated = get_aggregated_test_status(
                model_uid, tests_per_model, test_results_per_model, test_warnings_per_model
            )
            if aggregated is None:
                continue
            if pending_run_result_models is not None:
                if _awaiting_run_result_message(model_uid, test_results_per_model, test_warnings_per_model):
                    logger.debug("Deferring test aggregate for '%s' until dbt reports the warning message", model_uid)
                    pending_run_result_models.add(model_uid)
                    continue
                pending_run_result_models.discard(model_uid)
            _push_aggregate(model_uid, aggregated, task_instance)


def flush_pending_test_aggregates(
    pending_run_result_models: set[str],
    tests_per_model: TestsPerModel,
    test_results_per_model: ResultsTestsPerModel,
    test_warnings_per_model: TestWarningsPerModel | None,
    task_instance: Any,
) -> None:
    """Push the aggregates still deferred by ``push_test_result_or_aggregate`` once dbt has finished.

    Only reached when dbt did not emit a ``NodeFinished`` with a ``run_result`` message for a warned
    test. The consumer then gets the progress line, as in subprocess mode, instead of no aggregate.
    """
    with _test_results_lock:
        for model_uid in sorted(pending_run_result_models):
            aggregated = get_aggregated_test_status(
                model_uid, tests_per_model, test_results_per_model, test_warnings_per_model
            )
            if aggregated is not None:
                _push_aggregate(model_uid, aggregated, task_instance)
        pending_run_result_models.clear()
