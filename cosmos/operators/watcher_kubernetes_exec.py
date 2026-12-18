"""Watcher execution mode over ``kubectl exec`` into an existing Kubernetes Pod.

``ExecutionMode.WATCHER_KUBERNETES_EXEC`` combines ``WATCHER_KUBERNETES`` and ``KUBERNETES_EXEC``. A single
producer task runs ``dbt build`` once per DAG run, by exec in a Pod whose lifecycle is managed outside
Airflow, and the per-node tasks are consumer sensors that follow its progress through XCom. The producer
feeds every line of dbt's JSON log, streamed over the exec connection, to the same parser the
``WATCHER_KUBERNETES`` producer uses for Pod logs. Fallbacks (a manual clear or an Airflow retry of a
consumer) run the single node by exec in the same Pod, never in a new one.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover
    try:
        from airflow.sdk.definitions.context import Context
    except ImportError:
        from airflow.utils.context import Context  # type: ignore[attr-defined]

import cosmos.operators._k8s_common as _k8s_common
from cosmos.dbt.graph import DbtNode
from cosmos.log import get_logger
from cosmos.operators._watcher.base import BaseConsumerSensor, store_dbt_resource_status_from_log
from cosmos.operators.base import (
    DbtRunMixin,
    DbtSeedMixin,
    DbtSnapshotMixin,
)
from cosmos.operators.kubernetes_exec import (
    DbtBuildKubernetesExecOperator,
    DbtRunKubernetesExecOperator,
    DbtSourceKubernetesExecOperator,
)

logger = get_logger(__name__)


class DbtProducerWatcherKubernetesExecOperator(DbtBuildKubernetesExecOperator):
    """Run ``dbt build`` by exec in an existing Pod and publish each node's status to XCom."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        task_id = _k8s_common.init_watcher_producer(self, kwargs)
        # init_watcher_producer adds a Pod-log callback for KubernetesPodOperator; exec has no Pod logs to read,
        # so this producer parses stdout in _log_lines instead.
        kwargs.pop("callbacks", None)
        # The producer's stdout is dbt's JSON log, which would exceed the XCom output limit on large projects.
        kwargs["do_xcom_push"] = False
        super().__init__(task_id=task_id, *args, **kwargs)
        _k8s_common.finalize_watcher_producer(self)

    def execute(self, context: Context, **kwargs: Any) -> Any:
        # Bind before passing, because bare super() doesn't work inside lambdas or when called outside this method.
        parent_execute = super().execute
        return _k8s_common.execute_watcher_producer(self, context, parent_execute, **kwargs)

    def _log_lines(self, lines: Sequence[str], *, stream_name: str) -> None:
        super()._log_lines(lines, stream_name=stream_name)
        if stream_name != "stdout":
            return
        context = self._context_holder.get(_k8s_common.CONTEXT_KEY)
        extra_kwargs = {"context": context} if context else {}
        for line in lines:
            store_dbt_resource_status_from_log(
                line.removesuffix("\r"),
                extra_kwargs,
                tests_per_model=self._tests_per_model,
                test_results_per_model=self._test_results_per_model,
                model_outlet_uris=self._model_outlet_uris,
                should_generate_model_uris=self._should_generate_model_uris,
                upstream_failure_skipped_ids=self._upstream_failure_skipped_ids,
            )


class _DropProfilesDir:
    """Drop ``profiles_dir``, which ``BaseConsumerSensor`` forwards but the exec operators don't accept.

    The Pod-based consumers silently ignore unknown kwargs (``_k8s_common.init_k8s_operator`` filters them);
    the exec base operator passes them on to ``BaseOperator``, which rejects them. In exec mode the profile lives
    in the container, so there is nothing to forward. Sits between ``BaseSensorOperator`` and the exec operator in
    the consumer's MRO.
    """

    def __init__(self, *args: Any, profiles_dir: str | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtConsumerWatcherKubernetesExecSensor(BaseConsumerSensor, _DropProfilesDir, DbtRunKubernetesExecOperator):
    """Consumer sensor for ``ExecutionMode.WATCHER_KUBERNETES_EXEC``.

    Polls the producer's per-node status XCom. Its fallback runs the node by exec in the same Pod.
    """

    template_fields: tuple[str, ...] = BaseConsumerSensor.template_fields + DbtRunKubernetesExecOperator.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


# The build command is executed by the producer task. Raise if users attempt TestBehavior.BUILD, as the other
# watcher modes do.
class DbtBuildWatcherKubernetesExecOperator:
    def __init__(self, *args: Any, **kwargs: Any):
        raise NotImplementedError(
            "`ExecutionMode.WATCHER_KUBERNETES_EXEC` does not expose a DbtBuild operator, "
            "since the build command is executed by the producer task."
        )


class DbtSeedWatcherKubernetesExecOperator(DbtSeedMixin, DbtConsumerWatcherKubernetesExecSensor):
    """Watches for the progress of dbt seed execution, run by the producer task."""

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesExecSensor.template_fields + DbtSeedMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtSnapshotWatcherKubernetesExecOperator(DbtSnapshotMixin, DbtConsumerWatcherKubernetesExecSensor):
    """Watches for the progress of dbt snapshot execution, run by the producer task."""

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesExecSensor.template_fields

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtSourceWatcherKubernetesExecOperator(DbtSourceKubernetesExecOperator):
    """Executes a dbt source freshness command, synchronously, as ExecutionMode.KUBERNETES_EXEC."""

    template_fields: tuple[str, ...] = tuple(DbtSourceKubernetesExecOperator.template_fields)

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtRunWatcherKubernetesExecOperator(DbtConsumerWatcherKubernetesExecSensor):
    """Watches for the progress of dbt model execution, run by the producer task."""

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesExecSensor.template_fields + DbtRunMixin.template_fields  # type: ignore[operator]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class DbtTestWatcherKubernetesExecOperator(DbtConsumerWatcherKubernetesExecSensor):
    """Sensor that watches the aggregated test status for a dbt model in WATCHER_KUBERNETES_EXEC execution mode.

    Polls the aggregated ``"pass"``/``"fail"`` XCom the producer pushes once every test of the model has
    reported (see ``DbtTestWatcherGcpGkeOperator`` for the key format). On a manual clear or an Airflow retry,
    falls back to running ``dbt test --select <model>`` by exec in the same Pod.
    """

    template_fields: tuple[str, ...] = DbtConsumerWatcherKubernetesExecSensor.template_fields

    # See DbtTestWatcherOperator for the reasoning behind hardcoding base_cmd rather than inheriting from
    # DbtTestMixin.
    base_cmd = ["test"]

    @property
    def is_test_sensor(self) -> bool:
        return True

    def _fallback_to_non_watcher_run(self, try_number: int, context: Context) -> bool:
        """Run ``dbt test --select <model>`` by exec to retry this model's tests.

        Producer flags are intentionally not forwarded because some of them (e.g. ``--full-refresh``) are not
        valid for ``dbt test``.
        """
        logger.info(
            "Running tests for model '%s' from project '%s' (try %s)",
            self.model_unique_id,
            self.project_dir,
            try_number,
        )
        model_selector = DbtNode.get_resource_name_from_unique_id(self.model_unique_id)
        self.build_and_run_cmd(context, cmd_flags=["--select", model_selector])
        logger.info("dbt test completed successfully for model '%s'", self.model_unique_id)
        return True
