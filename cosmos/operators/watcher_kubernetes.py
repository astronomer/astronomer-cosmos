from __future__ import annotations

from functools import cached_property
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover
    try:
        from airflow.sdk.definitions.context import Context
    except ImportError:
        from airflow.utils.context import Context  # type: ignore[attr-defined]

from airflow.exceptions import AirflowException

import cosmos.operators._k8s_common as _k8s_common
from cosmos.airflow._override import CosmosKubernetesPodManager
from cosmos.dbt.graph import DbtNode
from cosmos.log import get_logger
from cosmos.operators._watcher.base import BaseConsumerSensor
from cosmos.operators.base import (
    DbtRunMixin,
    DbtSeedMixin,
    DbtSemanticMetricViewMixin,
    DbtSnapshotMixin,
)
from cosmos.operators.kubernetes import (
    DbtBuildKubernetesOperator,
    DbtRunKubernetesOperator,
    DbtSourceKubernetesOperator,
)

logger = get_logger(__name__)


class DbtProducerWatcherKubernetesOperator(DbtBuildKubernetesOperator):
    template_fields: tuple[str, ...] = tuple(DbtBuildKubernetesOperator.template_fields) + ("deferrable",)

    # Set by _write_logs during trigger_reentry; see replay_pod_logs_through_callbacks.
    _log_replay_failure: Exception | None = None
    _log_replay_ran: bool = False

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        task_id = _k8s_common.init_watcher_producer(self, kwargs)
        super().__init__(task_id=task_id, *args, **kwargs)
        _k8s_common.finalize_watcher_producer(self)

    @cached_property
    def pod_manager(self) -> CosmosKubernetesPodManager:
        return _k8s_common.build_watcher_pod_manager(self)

    def trigger_reentry(self, context: Context, event: dict[str, Any]) -> Any:
        """Resume after deferral on a fresh operator instance, where ``execute()`` has not run.

        ``execute()`` is what normally publishes the context and per-model outlet URIs that the log-parsing
        callback relies on, so restore them here before the provider replays the pod log.
        """
        self._log_replay_failure = None
        self._log_replay_ran = False
        _k8s_common.prepare_producer_for_reentry(self, context)
        result = super().trigger_reentry(context, event)
        # _write_logs stashes a log-read failure instead of raising it, so the provider can finish
        # its own handling first: on a failed/error/timeout event it raises the real pod error after
        # running on_pod_completion / on_pod_teardown, and that error must win. Only when the provider
        # returns normally (the pod succeeded, including an error event whose container succeeded)
        # does the stashed failure fail the task, before the XCom backup is deleted.
        event_status = event.get("status") if isinstance(event, dict) else None
        event_message = event.get("message") if isinstance(event, dict) else None
        detail = f" Pod event status: {event_status!r}."
        if event_message:
            detail += f" Pod event message: {event_message}"
        if self._log_replay_failure is not None:
            raise AirflowException(f"{self._log_replay_failure}{detail}") from self._log_replay_failure.__cause__
        if getattr(self, "get_logs", True) and not self._log_replay_ran:
            # From cncf-kubernetes 10.17.1, a pod that is already gone at re-entry (get_pod
            # returns 404) makes the provider return before calling _write_logs. The pod
            # succeeded but no per-model status was published, so finishing green would leave
            # the watcher state incomplete, the same outcome the stashed failure above prevents.
            # With get_logs off the provider skips _write_logs on purpose, so that stays green.
            # On a failed/error/timeout event the provider raises the real pod error before
            # reaching here, so that error still wins.
            raise AirflowException(
                "The producer pod's log was never replayed, so no per-model watcher status was "
                "published. The pod may have been deleted before the producer resumed." + detail
            )
        _k8s_common.finalize_producer_reentry(context)
        return result

    def _write_logs(self, pod: Any, follow: bool = False, since_time: Any = None) -> None:  # noqa: ARG002
        """Replace the provider's INFO-only replay (used by ``trigger_reentry`` in deferrable mode).

        See ``_k8s_common.replay_pod_logs_through_callbacks``. A log-read failure is stashed on
        ``self._log_replay_failure`` and raised by ``trigger_reentry`` only if the pod succeeded.
        """
        _k8s_common.replay_pod_logs_through_callbacks(self, pod, follow=follow)

    def execute(self, context: Context, **kwargs: Any) -> Any:
        # Bind before passing, because bare super() doesn't work inside lambdas or when called outside this method.
        parent_execute = super().execute
        return _k8s_common.execute_watcher_producer(self, context, parent_execute, **kwargs)

    def on_kill(self) -> None:
        try:
            super().on_kill()
        finally:
            _k8s_common.push_watcher_producer_unfinished_dbt_events(self)


class DbtConsumerWatcherKubernetesSensor(BaseConsumerSensor, DbtRunKubernetesOperator):
    """Consumer sensor for ``ExecutionMode.WATCHER_KUBERNETES``.

    Polls the producer's per-node status XCom and, on successful model completion, emits one
    Airflow Asset per outlet URI the producer computed from the manifest -- making dbt model
    lineage visible to downstream catalogs that read Airflow outlets (OpenLineage, OpenMetadata,
    etc.). Dataset emission (``_emit_datasets`` plus the ``execute`` / ``execute_complete`` hooks)
    is inherited from ``BaseConsumerSensor``.
    """

    template_fields: tuple[str, ...] = BaseConsumerSensor.template_fields + DbtRunKubernetesOperator.template_fields  # type: ignore[operator]


# This Operator does not seem to make sense for this particular execution mode, since build is executed by the producer task.
# That said, it is important to raise an exception if users attempt to use TestBehavior.BUILD, until we have a better experience.
class DbtBuildWatcherKubernetesOperator:
    def __init__(self, *args: Any, **kwargs: Any):
        raise NotImplementedError(
            "`ExecutionMode.WATCHER_KUBERNETES` does not expose a DbtBuild operator, since the build command is executed by the producer task."
        )


class DbtSeedWatcherKubernetesOperator(DbtSeedMixin, DbtConsumerWatcherKubernetesSensor):
    """
    Watches for the progress of dbt seed execution, run by the producer task (DbtProducerWatcherOperator).
    """

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesSensor.template_fields + DbtSeedMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtSnapshotWatcherKubernetesOperator(DbtSnapshotMixin, DbtConsumerWatcherKubernetesSensor):
    """
    Watches for the progress of dbt snapshot execution, run by the producer task (DbtProducerWatcherOperator).
    """

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesSensor.template_fields


class DbtSourceWatcherKubernetesOperator(DbtSourceKubernetesOperator):
    """
    Executes a dbt source freshness command, synchronously, as ExecutionMode.KUBERNETES.
    """

    template_fields: tuple[str, ...] = tuple(DbtSourceKubernetesOperator.template_fields)


class DbtRunWatcherKubernetesOperator(DbtConsumerWatcherKubernetesSensor):
    """
    Watches for the progress of dbt model execution, run by the producer task (DbtProducerWatcherOperator).
    """

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesSensor.template_fields + DbtRunMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtSemanticMetricViewWatcherKubernetesOperator(DbtSemanticMetricViewMixin, DbtConsumerWatcherKubernetesSensor):
    """
    Watches for the progress of an adapter-native semantic metric view, run by the producer task
    (DbtProducerWatcherOperator).
    """

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesSensor.template_fields + DbtSemanticMetricViewMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtTestWatcherKubernetesOperator(DbtConsumerWatcherKubernetesSensor):
    """Sensor that watches the aggregated test status for a dbt model in WATCHER_KUBERNETES execution mode.

    The producer task collects individual test results as they finish and,
    once every test for a given model has reported, pushes a single
    aggregated XCom under the key returned by ``get_tests_status_xcom_key(model_uid)``:
    a dict with ``status`` (``"pass"`` or ``"fail"``), ``passed_count``, ``failed_count``,
    ``skipped_count``, ``total_count`` and up to ``MAX_FAILED_TESTS_IN_SUMMARY`` ``failed_tests`` unique_ids.
    The key sanitizes the dbt
    model unique ID by replacing ``.`` with ``__`` before appending
    ``_tests_status`` (for example,
    ``model.jaffle_shop.stg_orders`` becomes
    ``model__jaffle_shop__stg_orders_tests_status``).

    This sensor polls that key, logs the summary and returns success when ``status``
    is ``"pass"`` or raises ``AirflowException`` when it is ``"fail"``.

    On manual clear from the Airflow UI or Airflow-level retry, the sensor falls
    back to launching a pod that runs ``dbt test --select <model>`` for this
    specific model.
    """

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesSensor.template_fields

    # See DbtTestWatcherOperator for the reasoning behind hardcoding base_cmd
    # rather than inheriting from DbtTestMixin.
    base_cmd = ["test"]

    @property
    def is_test_sensor(self) -> bool:
        return True

    def _fallback_to_non_watcher_run(self, try_number: int, context: Context) -> bool:
        """Launch a pod running ``dbt test --select <model>`` to retry tests for this model.

        Used when the test sensor is manually cleared from the Airflow UI or when
        Airflow-level retries fire. Producer flags are intentionally not forwarded
        because some of them (e.g. ``--full-refresh``) are not valid for ``dbt test``.
        """
        logger.info(
            "Running tests for model '%s' from project '%s' (try %s)",
            self.model_unique_id,
            self.project_dir,
            try_number,
        )

        model_selector = DbtNode.get_resource_name_from_unique_id(self.model_unique_id)
        cmd_flags = ["--select", model_selector]
        self.build_and_run_cmd(context, cmd_flags=cmd_flags)
        logger.info("dbt test completed successfully for model '%s'", self.model_unique_id)
        return True
