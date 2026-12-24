import os
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.providers.cncf.kubernetes import __version__ as airflow_k8s_provider_version
from packaging.version import Version

from cosmos.constants import PRODUCER_WATCHER_TASK_ID, _K8s_WATCHER_MIN_K8S_PROVIDER_VERSION
from cosmos.operators._watcher.state import get_unfinished_dbt_events

if Version(airflow_k8s_provider_version) < _K8s_WATCHER_MIN_K8S_PROVIDER_VERSION:
    pytest.skip(
        f"Watcher GCP GKE depends on apache-airflow-providers-cncf-kubernetes >= {_K8s_WATCHER_MIN_K8S_PROVIDER_VERSION}. Current version: {airflow_k8s_provider_version} ",
        allow_module_level=True,
    )

try:
    from airflow.providers.google.cloud.operators.kubernetes_engine import GKEStartPodOperator  # noqa: F401
except ImportError:
    pytest.skip("Google Cloud provider not installed", allow_module_level=True)

from cosmos.operators._k8s_common import CONTEXT_HOLDER_KEY, CONTEXT_KEY, WatcherK8sCallback
from cosmos.operators.watcher_gcp_gke import (
    DbtBuildWatcherGcpGkeOperator,
    DbtConsumerWatcherGcpGkeSensor,
    DbtProducerWatcherGcpGkeOperator,
    DbtRunWatcherGcpGkeOperator,
    DbtSeedWatcherGcpGkeOperator,
    DbtTestWatcherGcpGkeOperator,
)

GKE_KWARGS = {
    "project_id": "my-gcp-project",
    "location": "us-central1",
    "cluster_name": "my-gke-cluster",
}


def test_emit_datasets_is_a_template_field_on_consumer():
    assert "emit_datasets" in DbtConsumerWatcherGcpGkeSensor.template_fields


def test_retries_not_forced_to_zero():
    """
    Test that the operator does not force retries to 0, allowing user-configured retries.
    The producer gracefully skips on retry (try_number > 1) instead.
    """
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        retries=5,
        **GKE_KWARGS,
    )
    assert op.retries == 5


@patch("cosmos.operators._k8s_common._restore_xcom_backup")
@patch("cosmos.operators.gcp_gke.DbtBuildGcpGkeOperator.execute")
def test_skips_retry_attempt(mock_execute, mock_restore):
    """Smoke-test that the GCP GKE producer delegates to ``execute_watcher_producer``.

    Full coverage of the producer's retry / XCom backup behaviour lives in
    ``test_k8s_common.py``; this just guards against a missing delegation.
    """
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        **GKE_KWARGS,
    )

    ti = MagicMock()
    ti.try_number = 2
    context = {"ti": ti, "run_id": "test_run"}

    with pytest.raises(AirflowSkipException, match="does not support Airflow retries"):
        op.execute(context=context)

    mock_restore.assert_called_once_with(context, read_task_state_store=True)
    mock_execute.assert_not_called()


def test_dbt_build_watcher_gcp_gke_operator_raises_not_implemented_error():
    expected_message = (
        "`ExecutionMode.WATCHER_GCP_GKE` does not expose a DbtBuild operator, "
        "since the build command is executed by the producer task."
    )

    with pytest.raises(NotImplementedError, match=expected_message):
        DbtBuildWatcherGcpGkeOperator()


def make_sensor(**kwargs):
    extra_context = {"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}}
    kwargs["extra_context"] = extra_context
    sensor = DbtConsumerWatcherGcpGkeSensor(
        task_id="model.my_model",
        project_dir="/tmp/project",
        profile_config=None,
        deferrable=False,
        image="dbt-image:latest",
        **GKE_KWARGS,
        **kwargs,
    )
    sensor._get_producer_task_status = MagicMock(return_value=None)
    return sensor


def make_context(ti_mock, *, run_id: str = "test-run", map_index: int = 0):
    return {
        "ti": ti_mock,
        "run_id": run_id,
        "task_instance": MagicMock(map_index=map_index),
    }


@patch("cosmos.operators._watcher.base.BaseConsumerSensor._log_startup_events")
def test_first_execution_behaves_as_base_consumer_sensor(mock_startup_events):
    """
    On the first execution (try_number == 1), the sensor should poke for status
    from XCom, behaving as BaseConsumerSensor.
    """
    sensor = make_sensor()

    ti = MagicMock()
    ti.try_number = 1
    ti.xcom_pull.return_value = {"status": "success", "outlet_uris": []}
    context = make_context(ti)

    result = sensor.poke(context)

    assert result is True
    ti.xcom_pull.assert_called()


@patch("cosmos.operators.gcp_gke.DbtGcpGkeBaseOperator.build_and_run_cmd")
def test_retry_executes_as_dbt_run_gcp_gke_operator(mock_build_and_run_cmd):
    """
    On retry (try_number > 1) with a terminated producer, the sensor should
    fall back to executing as DbtRunGcpGkeOperator by calling build_and_run_cmd.
    """
    sensor = make_sensor()
    sensor._get_producer_task_status.return_value = "success"

    ti = MagicMock()
    ti.try_number = 2
    ti.xcom_pull.return_value = None
    ti.task.dag.get_task.return_value.add_cmd_flags.return_value = ["--threads", "2"]
    context = make_context(ti)

    result = sensor.poke(context)

    assert result is True
    mock_build_and_run_cmd.assert_called_once()


def test_producer_uses_watcher_k8s_callback():
    """Test that the WatcherK8sCallback is included in the producer's callbacks."""
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        **GKE_KWARGS,
    )
    assert WatcherK8sCallback in op.callbacks


def test_producer_default_task_id_matches_watcher_task_id():
    """The GCP GKE producer must default its ``task_id`` to ``PRODUCER_WATCHER_TASK_ID``.

    Consumer sensors default ``producer_task_id`` to ``PRODUCER_WATCHER_TASK_ID``, so a
    directly-instantiated producer with a different default would make consumers poll the
    wrong task and hang. Mirrors DbtProducerWatcherKubernetesOperator.
    """
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        **GKE_KWARGS,
    )
    assert op.task_id == PRODUCER_WATCHER_TASK_ID


def test_producer_honours_explicit_task_id():
    """An explicitly-provided ``task_id`` is still respected."""
    op = DbtProducerWatcherGcpGkeOperator(
        task_id="custom_producer",
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        **GKE_KWARGS,
    )
    assert op.task_id == "custom_producer"


def test_producer_stores_tests_per_model():
    """tests_per_model kwarg is stored on the operator for later use in execute()."""
    tests_per_model = {"model.pkg.orders": ["test.pkg.t1", "test.pkg.t2"]}
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        tests_per_model=tests_per_model,
        **GKE_KWARGS,
    )
    assert op._tests_per_model is tests_per_model
    assert op._test_results_per_model == {}


@patch("cosmos.operators._k8s_common.CosmosKubernetesPodManager")
def test_producer_pod_manager_wires_callback_extra_kwargs(mock_manager_cls):
    """pod_manager forwards tests_per_model, test_results_per_model, and the context holder (by reference) to CosmosKubernetesPodManager."""
    tests_per_model = {"model.pkg.orders": ["test.pkg.t1"]}
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        tests_per_model=tests_per_model,
        **GKE_KWARGS,
    )
    op.client = MagicMock()

    op.pod_manager  # noqa: B018 — access triggers cached_property creation

    mock_manager_cls.assert_called_once()
    extra = mock_manager_cls.call_args.kwargs["callback_extra_kwargs"]
    assert extra["tests_per_model"] is tests_per_model
    assert extra["test_results_per_model"] is op._test_results_per_model
    assert extra[CONTEXT_HOLDER_KEY] is op._context_holder


@patch("cosmos.operators._k8s_common._delete_xcom_backup")
@patch("cosmos.operators._k8s_common._init_xcom_backup")
@patch("cosmos.operators.gcp_gke.DbtBuildGcpGkeOperator.execute")
def test_pod_manager_created_before_execute_sees_execution_context(mock_execute, mock_init, mock_delete):
    """pod_manager accessed before execute() must not hold a stale context=None (#2543 follow-up).

    callback_extra_kwargs captures the mutable context holder by reference,
    so the context set by execute() is visible to the manager no matter when
    it was created and the log callbacks can push model/test status XComs.
    """
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        tests_per_model={"model.pkg.orders": ["test.pkg.t1"]},
        **GKE_KWARGS,
    )
    op.client = MagicMock()

    manager = op.pod_manager  # created before execute(): context not yet known
    assert manager._callback_extra_kwargs[CONTEXT_HOLDER_KEY][CONTEXT_KEY] is None

    ti = MagicMock()
    ti.try_number = 1
    context = {"ti": ti}
    op.execute(context=context)

    assert op.pod_manager is manager  # still the same cached manager
    assert manager._callback_extra_kwargs[CONTEXT_HOLDER_KEY][CONTEXT_KEY] is context


def make_test_sensor(**kwargs):
    extra_context = {"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}}
    kwargs["extra_context"] = extra_context
    sensor = DbtTestWatcherGcpGkeOperator(
        task_id="test.stg_orders",
        project_dir="/tmp/project",
        profile_config=None,
        deferrable=False,
        image="dbt-image:latest",
        **GKE_KWARGS,
        **kwargs,
    )
    sensor._get_producer_task_status = MagicMock(return_value=None)
    return sensor


def test_test_sensor_is_test_sensor_property():
    """DbtTestWatcherGcpGkeOperator should report is_test_sensor=True."""
    sensor = make_test_sensor()
    assert sensor.is_test_sensor is True


@pytest.mark.parametrize(
    "xcom_return, expected",
    [
        pytest.param("pass", True, id="pass"),
        pytest.param("fail", AirflowException, id="fail"),
        pytest.param(None, False, id="waiting"),
    ],
)
def test_test_sensor_poke_status(xcom_return, expected):
    """Test that the test sensor correctly handles each aggregated test status."""
    from cosmos.operators._watcher.aggregation import get_tests_status_xcom_key

    sensor = make_test_sensor()
    model_uid = "model.jaffle_shop.stg_orders"
    tests_xcom_key = get_tests_status_xcom_key(model_uid)

    ti = MagicMock()
    ti.try_number = 1

    def xcom_side_effect(task_ids=None, key=None):
        if key == tests_xcom_key:
            return xcom_return
        return None

    ti.xcom_pull.side_effect = xcom_side_effect
    context = make_context(ti)

    if expected is AirflowException:
        with pytest.raises(AirflowException):
            sensor.poke(context)
    else:
        assert sensor.poke(context) is expected

    ti.xcom_pull.assert_any_call(sensor.producer_task_id, key=tests_xcom_key)


def test_test_sensor_runs_dbt_test_on_retry():
    """On retry (try_number > 1) with a terminated producer, ``poke`` should
    invoke ``_fallback_to_non_watcher_run``, which launches a GKE pod running
    ``dbt test --select <model>`` for this model.
    """
    sensor = make_test_sensor()
    sensor._get_producer_task_status.return_value = "success"
    sensor.build_and_run_cmd = MagicMock()
    mock_fallback = MagicMock(side_effect=sensor._fallback_to_non_watcher_run)
    sensor._fallback_to_non_watcher_run = mock_fallback

    ti = MagicMock()
    ti.try_number = 2
    ti.xcom_pull.return_value = None
    context = make_context(ti)

    assert sensor.poke(context) is True

    mock_fallback.assert_called_once()
    sensor.build_and_run_cmd.assert_called_once()
    _, kwargs = sensor.build_and_run_cmd.call_args
    assert kwargs["cmd_flags"] == ["--select", "stg_orders"]
    assert sensor.base_cmd == ["test"]


DEFAULT_DBT_ROOT_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt"
DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
AIRFLOW_DBT_PROJECT_DIR = DBT_ROOT_PATH / "jaffle_shop"


def test_dag_structure_with_watcher_gcp_gke():
    """
    Create a Cosmos DbtDag with ExecutionMode.WATCHER_GCP_GKE and verify the DAG structure
    (task count, task names, task types, dependencies) without executing the DAG.
    """
    from airflow.providers.cncf.kubernetes.secret import Secret

    from cosmos import DbtDag
    from cosmos.config import ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
    from cosmos.constants import ExecutionMode, LoadMode, TestBehavior

    K8S_PROJECT_DIR = "dags/dbt/jaffle_shop"

    operator_args = {
        "deferrable": False,
        "image": "dbt-jaffle-shop:1.0.0",
        "get_logs": True,
        "is_delete_operator_pod": False,
        "secrets": [
            Secret(deploy_type="env", deploy_target="POSTGRES_PASSWORD", secret="postgres-secrets", key="password"),
            Secret(deploy_type="env", deploy_target="POSTGRES_HOST", secret="postgres-secrets", key="host"),
        ],
        "project_id": "my-gcp-project",
        "location": "us-central1",
        "cluster_name": "my-gke-cluster",
    }

    dag = DbtDag(
        dag_id="watcher_gcp_gke_structure_test",
        start_date=datetime(2022, 11, 27),
        catchup=False,
        project_config=ProjectConfig(
            project_name="jaffle_shop",
            manifest_path=AIRFLOW_DBT_PROJECT_DIR / "target/manifest.json",
        ),
        profile_config=ProfileConfig(
            profile_name="postgres_profile",
            target_name="dev",
            profiles_yml_filepath=Path(K8S_PROJECT_DIR) / "profiles.yml",
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST, test_behavior=TestBehavior.NONE),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER_GCP_GKE,
            dbt_project_path=K8S_PROJECT_DIR,
        ),
        operator_args=operator_args,
    )

    assert len(dag.task_dict) == 9

    tasks_names = [task.task_id for task in dag.topological_sort()]
    expected_task_names = [
        "dbt_producer_watcher",
        "raw_customers_seed",
        "raw_orders_seed",
        "raw_payments_seed",
        "stg_customers_run",
        "stg_orders_run",
        "stg_payments_run",
        "customers_run",
        "orders_run",
    ]
    assert tasks_names == expected_task_names

    assert isinstance(dag.task_dict["dbt_producer_watcher"], DbtProducerWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["raw_customers_seed"], DbtSeedWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["raw_orders_seed"], DbtSeedWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["raw_payments_seed"], DbtSeedWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["stg_customers_run"], DbtRunWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["stg_orders_run"], DbtRunWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["stg_payments_run"], DbtRunWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["customers_run"], DbtRunWatcherGcpGkeOperator)
    assert isinstance(dag.task_dict["orders_run"], DbtRunWatcherGcpGkeOperator)

    expected_downstream_task_ids = {"raw_payments_seed", "raw_orders_seed", "raw_customers_seed"}
    assert dag.task_dict["dbt_producer_watcher"].downstream_task_ids == expected_downstream_task_ids


# ---------------------------------------------------------------------------
# Per-model outlet emission (ExecutionMode.WATCHER_GCP_GKE)
#
# Mirrors WATCHER_KUBERNETES: the producer builds an outlet URI map from the
# scheduler-side manifest and threads it (plus should_generate_model_uris) to the
# log-parsing callback via the shared cosmos.operators._k8s_common helpers; each
# consumer sensor emits one Airflow Asset per URI on success.
# ---------------------------------------------------------------------------


def test_producer_initialises_outlet_state():
    """The producer defaults ``_should_generate_model_uris`` to True and initialises
    the (empty, mutable) outlet map and unset namespace at construction time."""
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        **GKE_KWARGS,
    )
    assert op._should_generate_model_uris is True
    assert op._model_outlet_uris == {}
    assert op._dataset_namespace is None
    assert op.manifest_filepath == ""


def test_producer_respects_should_generate_model_uris_flag():
    """``_should_generate_model_uris`` is wired explicitly by ``_add_watcher_producer_task``
    and must be honoured over the operator-level ``emit_datasets`` default."""
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        _should_generate_model_uris=False,
        **GKE_KWARGS,
    )
    assert op._should_generate_model_uris is False


@patch("cosmos.operators._k8s_common.CosmosKubernetesPodManager")
def test_producer_pod_manager_forwards_outlet_state(mock_manager_cls):
    """pod_manager forwards the (by-reference) outlet map and the generation flag so the
    log-parsing callback can attach outlet URIs to each model's status XCom."""
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        **GKE_KWARGS,
    )
    op.client = MagicMock()

    op.pod_manager  # noqa: B018 — access triggers cached_property creation

    extra = mock_manager_cls.call_args.kwargs["callback_extra_kwargs"]
    assert extra["model_outlet_uris"] is op._model_outlet_uris
    assert extra["should_generate_model_uris"] is op._should_generate_model_uris


@patch("cosmos.dataset.register_dataset_on_task")
def test_consumer_emits_datasets_on_success(mock_register):
    """Smoke test that the GCP GKE consumer inherits BaseConsumerSensor dataset emission and that
    register_dataset_on_task works for this multiple-inheritance sensor (which does not inherit
    from the local operator). Full emit behaviour is covered in tests/operators/_watcher."""
    sensor = make_sensor()
    sensor.emit_datasets = True
    # Slash-delimited form so the URI is valid on both Airflow 2 and Airflow 3 (AIP-60).
    sensor._outlet_uris = ["postgres://h:5432/db/schema/stg_orders"]

    context = {"ti": MagicMock()}
    sensor._emit_datasets(context)

    mock_register.assert_called_once()
    args, _ = mock_register.call_args
    task_arg, inlets, outlets, ctx, outlet_extras = args
    assert task_arg is sensor
    assert inlets == []
    assert [o.uri for o in outlets] == ["postgres://h:5432/db/schema/stg_orders"]
    assert ctx is context
    assert outlet_extras == {"postgres://h:5432/db/schema/stg_orders": {}}


@patch("cosmos.operators.gcp_gke.DbtBuildGcpGkeOperator.on_kill")
def test_producer_on_kill_pushes_unfinished_dbt_events(mock_parent_on_kill):
    op = DbtProducerWatcherGcpGkeOperator(project_dir=".", profile_config=None, image="dbt-image:latest", **GKE_KWARGS)
    ti = MagicMock()
    get_unfinished_dbt_events(ti)["model.pkg.my_model"] = {"status": "started"}
    op._context_holder[CONTEXT_KEY] = {"ti": ti}

    op.on_kill()

    mock_parent_on_kill.assert_called_once_with()
    ti.xcom_push.assert_called_once_with(key="model__pkg__my_model_dbt_event", value={"status": "started"})


@patch("cosmos.operators.gcp_gke.DbtBuildGcpGkeOperator.on_kill", side_effect=RuntimeError("pod already deleted"))
def test_producer_on_kill_pushes_unfinished_dbt_events_when_parent_on_kill_raises(mock_parent_on_kill):
    op = DbtProducerWatcherGcpGkeOperator(project_dir=".", profile_config=None, image="dbt-image:latest", **GKE_KWARGS)
    ti = MagicMock()
    get_unfinished_dbt_events(ti)["model.pkg.my_model"] = {"status": "started"}
    op._context_holder[CONTEXT_KEY] = {"ti": ti}

    with pytest.raises(RuntimeError):
        op.on_kill()

    ti.xcom_push.assert_called_once_with(key="model__pkg__my_model_dbt_event", value={"status": "started"})


# --- Deferrable producer re-entry (#3254): mirrors the WATCHER_KUBERNETES re-entry tests from #3233 ---

_DBT_FAILED_MODEL_LINE = (
    '{"info": {"level": "error", "msg": "Database Error in model orders (models/orders.sql)", '
    '"name": "LogModelResult", "ts": "2026-11-18T16:00:00.000000Z"}, '
    '"data": {"node_info": {"unique_id": "model.pkg.orders", "node_status": "error", "resource_type": "model"}}}'
)

_DBT_PASSED_MODEL_LINE = (
    '{"info": {"level": "info", "msg": "1 of 2 OK created sql table model customers", '
    '"name": "LogModelResult", "ts": "2026-11-18T16:00:00.000000Z"}, '
    '"data": {"node_info": {"unique_id": "model.pkg.customers", "node_status": "success", "resource_type": "model"}}}'
)


@pytest.fixture
def variable_store():
    """In-memory stand-in for the Airflow Variables the XCom backup persists to (the unit-test DB has none)."""
    store: dict = {}
    with (
        patch("cosmos.operators._watcher.xcom.set_variable", side_effect=store.__setitem__),
        patch("cosmos.operators._watcher.xcom.get_variable", side_effect=lambda k, default=None: store.get(k, default)),
        patch("cosmos.operators._watcher.xcom.delete_variable", side_effect=lambda k: store.pop(k)),
    ):
        yield store


def _run_deferrable_trigger_reentry(
    log_lines,
    status="failed",
    configure=None,
    event_extra=None,
    return_client=False,
    log_read_error=None,
    return_outcome=False,
):
    """Drive ``trigger_reentry`` on a fresh deferrable GKE producer (``execute()`` never ran), with the pod log stubbed.

    The ``AirflowException`` a failed/error/timeout event raises is captured rather than propagated, so
    callers that only care about side effects stay terse; pass ``return_outcome=True`` to assert on it
    (and on the pod callbacks / cleanup) explicitly.
    """
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        deferrable=True,
        get_logs=True,
        **GKE_KWARGS,
    )
    pod_callback = MagicMock()
    op.callbacks = [*op.callbacks, pod_callback]
    if configure:
        configure(op)
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    ti.dag_id = "dbt_dag"
    ti.task.task_group.group_id = None
    context = {"ti": ti, "run_id": "manual__1"}

    pod = MagicMock()
    pod.metadata.name = "dbt-pod"
    pod.metadata.namespace = "default"
    raw_logs = [(line + "\n").encode() for line in log_lines]

    exception = None
    with (
        patch.object(DbtProducerWatcherGcpGkeOperator, "hook", MagicMock(get_pod=MagicMock(return_value=pod))),
        patch.object(DbtProducerWatcherGcpGkeOperator, "client", MagicMock()) as client,
        patch.object(DbtProducerWatcherGcpGkeOperator, "_clean") as clean,
    ):
        if log_read_error is not None:
            client.read_namespaced_pod_log.side_effect = log_read_error
        else:
            client.read_namespaced_pod_log.return_value = raw_logs
        event = {"status": status, "name": "dbt-pod", "namespace": "default", "message": "Container state failed"}
        event.update(event_extra or {})
        try:
            op.trigger_reentry(context, event)
        except AirflowException as e:
            exception = e
    if return_outcome:
        return {"ti": ti, "exception": exception, "clean": clean, "pod_callback": pod_callback, "client": client}
    if return_client:
        return ti, client
    return ti


def test_deferrable_producer_replays_dbt_errors_at_error_level(caplog, variable_store):
    """dbt ``error`` events must keep their severity when the GKE producer replays the pod log after deferral."""
    import logging

    with caplog.at_level(logging.DEBUG):
        _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE])

    # Ignore DEBUG records: Cosmos echoes the raw parsed line at DEBUG, which is not user-facing.
    dbt_records = [
        r for r in caplog.records if "Database Error in model orders" in r.getMessage() and r.levelno > logging.DEBUG
    ]
    assert dbt_records, "dbt error message was not logged at all"
    assert all(r.levelno >= logging.ERROR for r in dbt_records), [(r.name, r.levelname) for r in dbt_records]


def test_deferrable_producer_publishes_status_after_fresh_reentry(variable_store):
    """Per-model status XCom must be published from the replayed log, using the context passed to re-entry."""
    outcome = _run_deferrable_trigger_reentry([_DBT_PASSED_MODEL_LINE, _DBT_FAILED_MODEL_LINE], return_outcome=True)
    ti = outcome["ti"]

    # The failed pod event still fails the task with the pod's own error.
    assert outcome["exception"] is not None
    assert "Container state failed" in str(outcome["exception"])
    outcome["pod_callback"].on_pod_completion.assert_called()
    outcome["pod_callback"].on_pod_teardown.assert_called()
    outcome["clean"].assert_called_once()

    pushed = {call.kwargs["key"]: call.kwargs["value"] for call in ti.xcom_push.call_args_list}
    assert pushed["model__pkg__customers_status"]["status"] == "success"
    assert pushed["model__pkg__orders_status"]["status"] == "error"


@patch("cosmos.dataset.compute_model_outlet_uris", return_value={"model.pkg.orders": ["postgres://h:5432/db.s.orders"]})
@patch("cosmos.dataset.get_dataset_namespace", return_value="postgres://h:5432")
def test_deferrable_reentry_restores_model_outlet_uris(mock_namespace, mock_compute, variable_store):
    def configure(op):
        op.profile_config = MagicMock()
        op.manifest_filepath = "manifest.json"

    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], configure=configure)

    pushed = {call.kwargs["key"]: call.kwargs["value"] for call in ti.xcom_push.call_args_list}
    assert pushed["model__pkg__orders_status"]["outlet_uris"] == ["postgres://h:5432/db.s.orders"]


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
def test_deferrable_producer_deletes_xcom_backup_on_successful_reentry(variable_store):
    """The backup Variable is written while the log is replayed and deleted once the resumed producer succeeds."""
    written = []

    def record_and_store(key, value):
        written.append(key)
        variable_store[key] = value

    with patch("cosmos.operators._watcher.xcom.set_variable", side_effect=record_and_store):
        ti = _run_deferrable_trigger_reentry([_DBT_PASSED_MODEL_LINE], status="success")

    assert ti._cosmos_xcom_backup_var_key in written
    assert ti._cosmos_xcom_backup_var_key not in variable_store


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
def test_deferrable_producer_keeps_xcom_backup_on_failed_reentry(mock_delete, variable_store):
    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], status="failed")

    mock_delete.assert_not_called()
    assert "model__pkg__orders_status" in ti._cosmos_xcom_backup_buffer


@pytest.mark.parametrize("status", ["failed", "error", "timeout"])
def test_deferrable_producer_failed_event_types_surface_pod_error(status, variable_store):
    """Every non-success event type fails with the real pod error, after callbacks and pod cleanup."""
    outcome = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], status=status, return_outcome=True)

    assert outcome["exception"] is not None
    assert "Container state failed" in str(outcome["exception"])
    outcome["pod_callback"].on_pod_completion.assert_called()
    outcome["pod_callback"].on_pod_teardown.assert_called()
    outcome["clean"].assert_called_once()
    pushed_keys = [call.kwargs.get("key") for call in outcome["ti"].xcom_push.call_args_list]
    assert "model__pkg__orders_status" in pushed_keys


@pytest.mark.parametrize("api_status", [403, 404, 500])
@pytest.mark.parametrize("status", ["failed", "error", "timeout"])
@patch("tenacity.nap.time.sleep")
@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
def test_deferrable_producer_log_read_failure_keeps_pod_error(
    mock_delete, mock_sleep, status, api_status, variable_store
):
    """An unreadable log (403/404/5xx) must not hide the real pod error or skip callbacks/cleanup."""
    from kubernetes.client.exceptions import ApiException

    outcome = _run_deferrable_trigger_reentry(
        [],
        status=status,
        log_read_error=ApiException(status=api_status, reason="log read failed"),
        return_outcome=True,
    )

    assert outcome["exception"] is not None
    assert "Container state failed" in str(outcome["exception"])
    outcome["pod_callback"].on_pod_completion.assert_called()
    outcome["pod_callback"].on_pod_teardown.assert_called()
    outcome["clean"].assert_called_once()
    # The XCom backup is kept so the on-failure callback can flush it.
    mock_delete.assert_not_called()


@pytest.mark.parametrize("api_status", [403, 404, 500])
@patch("tenacity.nap.time.sleep")
@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
def test_deferrable_producer_log_read_failure_on_success_fails_task(
    mock_delete, mock_sleep, api_status, caplog, variable_store
):
    """A successful pod with an unreadable log fails the task instead of finishing green.

    Same success-only raise as WATCHER_KUBERNETES (#3271), via the shared mixin: callbacks and
    cleanup still run, and the XCom backup is kept.
    """
    import logging

    from kubernetes.client.exceptions import ApiException

    with caplog.at_level(logging.WARNING):
        outcome = _run_deferrable_trigger_reentry(
            [],
            status="success",
            log_read_error=ApiException(status=api_status, reason="log read failed"),
            return_outcome=True,
        )

    assert outcome["exception"] is not None
    assert "Reading the producer pod's log failed" in str(outcome["exception"])
    assert "Pod event status: 'success'" in str(outcome["exception"])
    outcome["pod_callback"].on_pod_completion.assert_called()
    outcome["pod_callback"].on_pod_teardown.assert_called()
    outcome["clean"].assert_called_once()
    mock_delete.assert_not_called()


def test_deferrable_producer_ignores_provider_since_time(variable_store):
    """The event's ``last_log_time`` must not limit the read: the fresh instance replays the whole log.

    The provider's own ``_write_logs`` turns ``last_log_time`` into ``since_seconds``.
    """
    ti, client = _run_deferrable_trigger_reentry(
        [_DBT_FAILED_MODEL_LINE],
        event_extra={"last_log_time": datetime(2026, 11, 18, 16, 0, 0, tzinfo=timezone.utc)},
        return_client=True,
    )

    client.read_namespaced_pod_log.assert_called_once()
    read_kwargs = client.read_namespaced_pod_log.call_args.kwargs
    assert read_kwargs.get("since_seconds") is None
    assert read_kwargs.get("since_time") is None
    pushed_keys = [call.kwargs.get("key") for call in ti.xcom_push.call_args_list]
    assert "model__pkg__orders_status" in pushed_keys


def test_deferrable_reentry_builds_gke_hook_and_client_from_cluster_info(variable_store, monkeypatch):
    """On re-entry the fresh producer builds the real ``GKEKubernetesHook`` and Kubernetes client from ``cluster_info``.

    ``cluster_info`` (normally fetched through ``gcp_conn_id``) and the GCP credentials are stubbed, and the Kubernetes
    API calls are stubbed at ``CoreV1Api``, below the hook and the client. It proves the fresh-instance wiring,
    not token acquisition through ``gcp_conn_id`` or a real API call.
    """
    from google.oauth2.credentials import Credentials
    from kubernetes.client import CoreV1Api

    monkeypatch.setenv("AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT", "google-cloud-platform://")
    op = DbtProducerWatcherGcpGkeOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        deferrable=True,
        get_logs=True,
        **GKE_KWARGS,
    )
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    ti.dag_id = "dbt_dag"
    ti.task.task_group.group_id = None
    context = {"ti": ti, "run_id": "manual__1"}

    pod = MagicMock()
    pod.metadata.name = "dbt-pod"
    pod.metadata.namespace = "default"
    ca_cert = "LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCg=="  # base64 of a PEM header; never used to connect

    with (
        patch.object(DbtProducerWatcherGcpGkeOperator, "cluster_info", ("https://10.0.0.1", ca_cert)),
        patch(
            "airflow.providers.google.cloud.hooks.kubernetes_engine.GKEKubernetesHook.get_credentials",
            return_value=Credentials(token="gke-token"),
        ),
        patch.object(CoreV1Api, "read_namespaced_pod", return_value=pod),
        patch.object(
            CoreV1Api, "read_namespaced_pod_log", return_value=[(_DBT_FAILED_MODEL_LINE + "\n").encode()]
        ) as read_log,
        patch.object(DbtProducerWatcherGcpGkeOperator, "_clean"),
    ):
        event = {"status": "failed", "name": "dbt-pod", "namespace": "default", "message": "Container state failed"}
        with pytest.raises(AirflowException):
            op.trigger_reentry(context, event)

        configuration = op.client.api_client.configuration
        assert configuration.host == "https://10.0.0.1"
        # The api_key name depends on the google provider version ("authorization", plus "BearerToken" in newer ones).
        assert "gke-token" in configuration.api_key.values()

    read_log.assert_called_once()
    pushed_keys = [call.kwargs.get("key") for call in ti.xcom_push.call_args_list]
    assert "model__pkg__orders_status" in pushed_keys
