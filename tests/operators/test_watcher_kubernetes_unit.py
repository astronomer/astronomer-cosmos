import json
import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.providers.cncf.kubernetes import __version__ as airflow_k8s_provider_version
from airflow.providers.cncf.kubernetes.secret import Secret
from kubernetes.client.exceptions import ApiException
from packaging.version import Version
from urllib3.exceptions import HTTPError

from cosmos.config import ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import (
    PRODUCER_WATCHER_TASK_ID,
    LoadMode,
    TestBehavior,
    _K8s_WATCHER_MIN_K8S_PROVIDER_VERSION,
)
from cosmos.operators._watcher.state import get_unfinished_dbt_events

if Version(airflow_k8s_provider_version) < _K8s_WATCHER_MIN_K8S_PROVIDER_VERSION:
    pytest.skip(
        f"Watcher Kubernetes depends on apache-airflow-providers-cncf-kubernetes >= {_K8s_WATCHER_MIN_K8S_PROVIDER_VERSION}. Currenl version: {airflow_k8s_provider_version} ",
        allow_module_level=True,
    )
else:
    from cosmos.operators import _k8s_common
    from cosmos.operators._k8s_common import CONTEXT_HOLDER_KEY, CONTEXT_KEY
    from cosmos.operators.watcher_kubernetes import (
        DbtBuildWatcherKubernetesOperator,
        DbtConsumerWatcherKubernetesSensor,
        DbtProducerWatcherKubernetesOperator,
        DbtTestWatcherKubernetesOperator,
    )

DEFAULT_DBT_ROOT_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt"

DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
AIRFLOW_DBT_PROJECT_DIR = DBT_ROOT_PATH / "jaffle_shop"

K8S_PROJECT_DIR = "dags/dbt/jaffle_shop"
KBS_DBT_PROFILES_YAML_FILEPATH = Path(K8S_PROJECT_DIR) / "profiles.yml"

DBT_IMAGE = "dbt-jaffle-shop:1.0.0"

project_seeds = [{"project": "jaffle_shop", "seeds": ["raw_customers", "raw_payments", "raw_orders"]}]

postgres_password_secret = Secret(
    deploy_type="env",
    deploy_target="POSTGRES_PASSWORD",
    secret="postgres-secrets",
    key="password",
)

postgres_host_secret = Secret(
    deploy_type="env",
    deploy_target="POSTGRES_HOST",
    secret="postgres-secrets",
    key="host",
)

operator_args = {
    "deferrable": False,
    "image": DBT_IMAGE,
    "get_logs": True,
    "is_delete_operator_pod": False,
    "log_events_on_failure": True,
    "secrets": [postgres_password_secret, postgres_host_secret],
    "env_vars": {
        "POSTGRES_DB": "postgres",
        "POSTGRES_SCHEMA": "public",
        "POSTGRES_USER": "postgres",
    },
    "retry": 0,
}

profile_config = ProfileConfig(
    profile_name="postgres_profile", target_name="dev", profiles_yml_filepath=KBS_DBT_PROFILES_YAML_FILEPATH
)

project_config = ProjectConfig(
    project_name="jaffle_shop",
    manifest_path=AIRFLOW_DBT_PROJECT_DIR / "target/manifest.json",
)

render_config = RenderConfig(load_method=LoadMode.DBT_MANIFEST, test_behavior=TestBehavior.NONE)


def test_emit_datasets_is_a_template_field_on_consumer():
    assert "emit_datasets" in DbtConsumerWatcherKubernetesSensor.template_fields


def test_producer_default_task_id_matches_watcher_task_id():
    """The Kubernetes producer must default its ``task_id`` to ``PRODUCER_WATCHER_TASK_ID``.

    Consumer sensors default ``producer_task_id`` to ``PRODUCER_WATCHER_TASK_ID``, so a
    directly-instantiated producer with a different default would make consumers poll the
    wrong task and hang. The Cosmos-rendered graph always sets ``task_id`` explicitly, but
    this guards direct instantiation and keeps parity with ``DbtProducerWatcherOperator``.
    """
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
    )
    assert op.task_id == PRODUCER_WATCHER_TASK_ID


def test_producer_honours_explicit_task_id():
    """An explicitly-provided ``task_id`` is still respected."""
    op = DbtProducerWatcherKubernetesOperator(
        task_id="custom_producer",
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
    )
    assert op.task_id == "custom_producer"


@patch("cosmos.operators._k8s_common._restore_xcom_backup")
@patch("cosmos.operators.kubernetes.DbtBuildKubernetesOperator.execute")
def test_skips_retry_attempt(mock_execute, mock_restore):
    """Smoke-test that the K8s producer delegates to ``execute_watcher_producer``.

    Full coverage of the producer's retry / XCom backup behaviour lives in
    ``test_k8s_common.py``; this just guards against a missing delegation.
    """
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
    )

    ti = MagicMock()
    ti.try_number = 2
    context = {"ti": ti, "run_id": "test_run"}

    with pytest.raises(AirflowSkipException, match="does not support Airflow retries"):
        op.execute(context=context)

    mock_restore.assert_called_once_with(context, read_task_state_store=True)
    mock_execute.assert_not_called()


def test_dbt_build_watcher_kubernetes_operator_raises_not_implemented_error():
    expected_message = (
        "`ExecutionMode.WATCHER_KUBERNETES` does not expose a DbtBuild operator, "
        "since the build command is executed by the producer task."
    )

    with pytest.raises(NotImplementedError, match=expected_message):
        DbtBuildWatcherKubernetesOperator()


def make_sensor(**kwargs):
    extra_context = {"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}}
    kwargs["extra_context"] = extra_context
    sensor = DbtConsumerWatcherKubernetesSensor(
        task_id="model.my_model",
        project_dir="/tmp/project",
        profile_config=None,
        deferrable=False,
        image="dbt-image:latest",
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


@patch("cosmos.operators.kubernetes.DbtKubernetesBaseOperator.build_and_run_cmd")
def test_retry_executes_as_dbt_run_kubernetes_operator(mock_build_and_run_cmd):
    """
    On retry (try_number > 1) with a terminated producer, the sensor should
    fall back to executing as DbtRunKubernetesOperator by calling build_and_run_cmd.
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


@patch("cosmos.operators._watcher.base.get_xcom_val")
@patch("cosmos.operators._watcher.base.BaseConsumerSensor._log_startup_events")
def test_retry_keeps_polling_when_producer_still_running(mock_startup_events, mock_get_xcom_val):
    """
    On retry (try_number > 1) with the producer still running, the sensor
    should keep polling instead of launching a duplicate dbt run.
    """
    sensor = make_sensor()
    sensor._get_producer_task_status.return_value = "running"

    ti = MagicMock()
    ti.try_number = 2
    ti.xcom_pull.return_value = None
    mock_get_xcom_val.return_value = None
    context = make_context(ti)

    result = sensor.poke(context)

    assert result is False
    assert sensor.poke_retry_number == 1


def test_producer_uses_watcher_k8s_callback():
    """Test that the WatcherK8sCallback is included in the producer's callbacks."""
    from cosmos.operators._k8s_common import WatcherK8sCallback

    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
    )
    assert WatcherK8sCallback in op.callbacks


def test_producer_stores_tests_per_model():
    """tests_per_model kwarg is stored on the operator for later use in execute()."""
    tests_per_model = {"model.pkg.orders": ["test.pkg.t1", "test.pkg.t2"]}
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        tests_per_model=tests_per_model,
    )
    assert op._tests_per_model is tests_per_model
    assert op._test_results_per_model == {}


@patch("cosmos.operators._k8s_common.CosmosKubernetesPodManager")
def test_producer_pod_manager_wires_callback_extra_kwargs(mock_manager_cls):
    """pod_manager forwards tests_per_model, test_results_per_model, and the context holder (by reference) to CosmosKubernetesPodManager."""
    tests_per_model = {"model.pkg.orders": ["test.pkg.t1"]}
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        tests_per_model=tests_per_model,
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
@patch("cosmos.operators.kubernetes.DbtBuildKubernetesOperator.execute")
def test_pod_manager_created_before_execute_sees_execution_context(mock_execute, mock_init, mock_delete):
    """pod_manager accessed before execute() must not hold a stale context=None (#2543 follow-up).

    callback_extra_kwargs captures the mutable context holder by reference,
    so the context set by execute() is visible to the manager no matter when
    it was created and the log callbacks can push model/test status XComs.
    """
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        tests_per_model={"model.pkg.orders": ["test.pkg.t1"]},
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
    sensor = DbtTestWatcherKubernetesOperator(
        task_id="test.stg_orders",
        project_dir="/tmp/project",
        profile_config=None,
        deferrable=False,
        image="dbt-image:latest",
        **kwargs,
    )
    sensor._get_producer_task_status = MagicMock(return_value=None)
    return sensor


def test_test_sensor_is_test_sensor_property():
    """DbtTestWatcherKubernetesOperator should report is_test_sensor=True."""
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
    invoke ``_fallback_to_non_watcher_run``, which launches a pod running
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


# ---------------------------------------------------------------------------
# Per-model outlet emission (ExecutionMode.WATCHER_KUBERNETES)
#
# The producer builds an outlet URI map from the scheduler-side manifest and
# threads it (plus should_generate_model_uris) to the log-parsing callback; each
# consumer sensor then emits one Airflow Asset per URI on success. The map is
# pre-populated on the scheduler because the pod's manifest isn't reachable from
# there. See cosmos.operators._k8s_common.
# ---------------------------------------------------------------------------


def test_producer_initialises_outlet_state():
    """The producer defaults ``_should_generate_model_uris`` to True and initialises
    the (empty, mutable) outlet map and unset namespace at construction time."""
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
    )
    assert op._should_generate_model_uris is True
    assert op._model_outlet_uris == {}
    assert op._dataset_namespace is None
    assert op.manifest_filepath == ""


def test_producer_respects_should_generate_model_uris_flag():
    """``_should_generate_model_uris`` is wired explicitly by ``_add_watcher_producer_task``
    and must be honoured over the operator-level ``emit_datasets`` default."""
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        _should_generate_model_uris=False,
    )
    assert op._should_generate_model_uris is False


def test_producer_stores_manifest_filepath():
    """``manifest_filepath`` (threaded from ProjectConfig.manifest_path) is stored so
    execute() can read the manifest on the scheduler."""
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        manifest_filepath="/some/target/manifest.json",
    )
    assert op.manifest_filepath == "/some/target/manifest.json"


@patch("cosmos.operators._k8s_common.CosmosKubernetesPodManager")
def test_producer_pod_manager_forwards_outlet_state(mock_manager_cls):
    """pod_manager forwards the (by-reference) outlet map and the generation flag so the
    log-parsing callback can attach outlet URIs to each model's status XCom."""
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
    )
    op.client = MagicMock()

    op.pod_manager  # noqa: B018 — access triggers cached_property creation

    extra = mock_manager_cls.call_args.kwargs["callback_extra_kwargs"]
    assert extra["model_outlet_uris"] is op._model_outlet_uris
    assert extra["should_generate_model_uris"] is op._should_generate_model_uris


@patch("cosmos.dataset.compute_model_outlet_uris", return_value={"model.jaffle.a": ["postgres://h:5432/db.schema.a"]})
@patch("cosmos.dataset.get_dataset_namespace", return_value="postgres://h:5432")
def test_populate_model_outlet_uris_from_manifest(mock_namespace, mock_compute, tmp_path):
    """When enabled with a profile and an existing manifest, the producer resolves the
    namespace and fills the (same) outlet map in place from the manifest."""
    from cosmos.operators import _k8s_common

    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")

    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=profile_config,
        image="dbt-image:latest",
        manifest_filepath=str(manifest),
    )
    outlet_map = op._model_outlet_uris  # capture the reference shared with the callback

    _k8s_common._populate_producer_model_outlet_uris(op)

    assert op._dataset_namespace == "postgres://h:5432"
    assert op._model_outlet_uris is outlet_map  # mutated in place, not reassigned
    assert op._model_outlet_uris == {"model.jaffle.a": ["postgres://h:5432/db.schema.a"]}
    # The manifest path is forwarded verbatim (never wrapped in Path) so remote schemes survive.
    mock_compute.assert_called_once_with(str(manifest), "postgres://h:5432")


@patch("cosmos.dataset.compute_model_outlet_uris")
def test_populate_model_outlet_uris_skips_when_disabled(mock_compute):
    """With ``_should_generate_model_uris=False`` the producer does no dataset work."""
    from cosmos.operators import _k8s_common

    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=profile_config,
        image="dbt-image:latest",
        _should_generate_model_uris=False,
    )

    _k8s_common._populate_producer_model_outlet_uris(op)

    assert op._model_outlet_uris == {}
    assert op._dataset_namespace is None
    mock_compute.assert_not_called()


@patch("cosmos.dataset.compute_model_outlet_uris")
@patch("cosmos.dataset.get_dataset_namespace", return_value="postgres://h:5432")
def test_populate_model_outlet_uris_noop_without_manifest(mock_namespace, mock_compute):
    """A missing/empty manifest_filepath degrades to a no-op (dbt still runs; no datasets)."""
    from cosmos.operators import _k8s_common

    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=profile_config,
        image="dbt-image:latest",
        manifest_filepath="",
    )

    _k8s_common._populate_producer_model_outlet_uris(op)

    assert op._model_outlet_uris == {}
    mock_compute.assert_not_called()


@patch("cosmos.dataset.get_dataset_namespace")
def test_populate_model_outlet_uris_noop_without_profile(mock_namespace):
    """Without a ProfileConfig the namespace can't be resolved, so emission is a no-op."""
    from cosmos.operators import _k8s_common

    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        manifest_filepath="/some/manifest.json",
    )

    _k8s_common._populate_producer_model_outlet_uris(op)

    assert op._model_outlet_uris == {}
    assert op._dataset_namespace is None
    mock_namespace.assert_not_called()


@patch("cosmos.dataset.compute_model_outlet_uris", return_value={"model.jaffle.a": ["s3-uri"]})
@patch("cosmos.dataset.get_dataset_namespace", return_value="postgres://h:5432")
def test_populate_model_outlet_uris_forwards_remote_manifest_unchanged(mock_namespace, mock_compute):
    """A remote ``ObjectStoragePath`` manifest (e.g. ``s3://``) is passed to
    ``compute_model_outlet_uris`` unchanged, so its scheme is preserved (regression guard for
    wrapping it in ``Path`` which would mangle ``s3://b/m.json`` into ``s3:/b/m.json``)."""
    try:
        from airflow.sdk import ObjectStoragePath
    except ImportError:
        from airflow.io.path import ObjectStoragePath

    from cosmos.operators import _k8s_common

    remote_manifest = ObjectStoragePath("s3://my-bucket/target/manifest.json")
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=profile_config,
        image="dbt-image:latest",
        manifest_filepath=remote_manifest,
    )

    _k8s_common._populate_producer_model_outlet_uris(op)

    mock_compute.assert_called_once_with(remote_manifest, "postgres://h:5432")
    assert op._model_outlet_uris == {"model.jaffle.a": ["s3-uri"]}


@patch("cosmos.dataset.register_dataset_on_task")
def test_consumer_emits_datasets_on_success(mock_register):
    """Smoke test that the K8s consumer inherits BaseConsumerSensor dataset emission and that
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


@patch("cosmos.operators.kubernetes.DbtBuildKubernetesOperator.on_kill")
def test_producer_on_kill_pushes_unfinished_dbt_events(mock_parent_on_kill):
    op = DbtProducerWatcherKubernetesOperator(project_dir=".", profile_config=None, image="dbt-image:latest")
    ti = MagicMock()
    get_unfinished_dbt_events(ti)["model.pkg.my_model"] = {"status": "started"}
    op._context_holder[CONTEXT_KEY] = {"ti": ti}

    op.on_kill()

    mock_parent_on_kill.assert_called_once_with()
    ti.xcom_push.assert_called_once_with(key="model__pkg__my_model_dbt_event", value={"status": "started"})


@patch(
    "cosmos.operators.kubernetes.DbtBuildKubernetesOperator.on_kill", side_effect=RuntimeError("pod already deleted")
)
def test_producer_on_kill_pushes_unfinished_dbt_events_when_parent_on_kill_raises(mock_parent_on_kill):
    op = DbtProducerWatcherKubernetesOperator(project_dir=".", profile_config=None, image="dbt-image:latest")
    ti = MagicMock()
    get_unfinished_dbt_events(ti)["model.pkg.my_model"] = {"status": "started"}
    op._context_holder[CONTEXT_KEY] = {"ti": ti}

    with pytest.raises(RuntimeError):
        op.on_kill()

    ti.xcom_push.assert_called_once_with(key="model__pkg__my_model_dbt_event", value={"status": "started"})


# --- Repro for BOSS-846 / GH #3204: deferrable producer replays dbt output via the provider's ``_write_logs`` ---

_DBT_FAILED_MODEL_LINE = (
    '{"info": {"level": "error", "msg": "Database Error in model orders (models/orders.sql)", '
    '"name": "LogModelResult", "ts": "2026-11-18T16:00:00.000000Z"}, '
    '"data": {"node_info": {"unique_id": "model.pkg.orders", "node_status": "error", "resource_type": "model"}}}'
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


def _run_deferrable_trigger_reentry(log_lines, status="failed", prime_context_holder=True, configure=None):
    """Drive the provider's ``trigger_reentry`` on a deferrable producer, with the pod log stubbed out."""
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".",
        profile_config=None,
        image="dbt-image:latest",
        deferrable=True,
        get_logs=True,
    )
    if configure:
        configure(op)
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    ti.dag_id = "dbt_dag"
    ti.task.task_group.group_id = None
    context = {"ti": ti, "run_id": "manual__1"}
    if prime_context_holder:
        op._context_holder[CONTEXT_KEY] = context

    pod = MagicMock()
    pod.metadata.name = "dbt-pod"
    pod.metadata.namespace = "default"
    raw_logs = [(line + "\n").encode() for line in log_lines]

    with (
        patch.object(DbtProducerWatcherKubernetesOperator, "hook", MagicMock(get_pod=MagicMock(return_value=pod))),
        patch.object(DbtProducerWatcherKubernetesOperator, "client", MagicMock()) as client,
        patch.object(DbtProducerWatcherKubernetesOperator, "_clean"),
    ):
        client.read_namespaced_pod_log.return_value = raw_logs
        event = {"status": status, "name": "dbt-pod", "namespace": "default", "message": "Container state failed"}
        try:
            op.trigger_reentry(context, event)
        except AirflowException:
            pass
    return ti


def test_deferrable_producer_replays_dbt_errors_at_error_level(caplog, variable_store):
    """dbt ``error`` events must keep their severity when replayed in deferrable mode (currently hardcoded INFO)."""
    import logging

    with caplog.at_level(logging.DEBUG):
        _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE])

    # Ignore DEBUG records: Cosmos echoes the raw parsed line at DEBUG, which is not user-facing.
    dbt_records = [
        r for r in caplog.records if "Database Error in model orders" in r.getMessage() and r.levelno > logging.DEBUG
    ]
    assert dbt_records, "dbt error message was not logged at all"
    assert all(r.levelno >= logging.ERROR for r in dbt_records), [(r.name, r.levelname) for r in dbt_records]


def test_deferrable_producer_publishes_model_status_xcom(variable_store):
    """The replayed pod log should still feed ``WatcherK8sCallback`` so per-model status reaches the consumers."""
    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE])

    pushed_keys = [call.kwargs.get("key") for call in ti.xcom_push.call_args_list]
    assert "model__pkg__orders_status" in pushed_keys


def test_deferrable_producer_publishes_status_after_fresh_reentry(variable_store):
    """After deferral Airflow resumes at ``trigger_reentry`` on a *new* operator instance: ``execute()`` did not run,
    so the context holder is empty. Status must still be published using the context passed to ``trigger_reentry``."""
    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], prime_context_holder=False)

    pushed_keys = [call.kwargs.get("key") for call in ti.xcom_push.call_args_list]
    assert "model__pkg__orders_status" in pushed_keys


@patch("cosmos.dataset.compute_model_outlet_uris", return_value={"model.pkg.orders": ["postgres://h:5432/db.s.orders"]})
@patch("cosmos.dataset.get_dataset_namespace", return_value="postgres://h:5432")
def test_deferrable_reentry_restores_model_outlet_uris(mock_namespace, mock_compute, variable_store):
    """``execute()`` fills the outlet URI map; after re-entry it must be rebuilt so status values carry the URIs."""

    def configure(op):
        op.profile_config = MagicMock()
        op.manifest_filepath = "manifest.json"

    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], prime_context_holder=False, configure=configure)

    pushed = {call.kwargs["key"]: call.kwargs["value"] for call in ti.xcom_push.call_args_list}
    assert pushed["model__pkg__orders_status"]["outlet_uris"] == ["postgres://h:5432/db.s.orders"]


def test_deferrable_reentry_clears_stale_upstream_failure_skipped_ids(variable_store):
    ops = []

    def configure(op):
        op._upstream_failure_skipped_ids.add("model.pkg.stale")
        ops.append(op)

    _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], prime_context_holder=False, configure=configure)

    assert "model.pkg.stale" not in ops[0]._upstream_failure_skipped_ids


def _replay_operator(read_side_effect=None, raw_lines=()):
    op = MagicMock()
    callback = MagicMock()
    op.callbacks = [callback]
    op.pod_manager._extra_kwargs_for.return_value = {}
    op.base_container_name = "base"
    if read_side_effect is not None:
        op.client.read_namespaced_pod_log.side_effect = read_side_effect
    else:
        op.client.read_namespaced_pod_log.return_value = list(raw_lines)
    return op, callback


def test_replay_pod_logs_skips_empty_lines_and_forwards_follow():
    op, callback = _replay_operator(raw_lines=[b"first\n", b"\n", b"second\n"])

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock(), follow=True)

    assert [c.kwargs["line"] for c in callback.progress_callback.call_args_list] == ["first", "second"]
    assert op.client.read_namespaced_pod_log.call_args.kwargs["follow"] is True


_READ_ERRORS = [
    ApiException(status=429, reason="Too Many Requests"),
    ApiException(status=500, reason="Internal Server Error"),
    HTTPError("connection reset"),
]


@pytest.mark.parametrize("error", _READ_ERRORS)
@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_retries_transient_read_error_and_recovers(mock_sleep, error):
    op, callback = _replay_operator(read_side_effect=[error, [b"first\n", b"second\n"]])

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    assert op.client.read_namespaced_pod_log.call_count == 2
    assert [c.kwargs["line"] for c in callback.progress_callback.call_args_list] == ["first", "second"]
    mock_sleep.assert_called_once_with(_k8s_common._LOG_REPLAY_BACKOFF_SECONDS)
    op.log.warning.assert_called_once()
    assert "will retry" in op.log.warning.call_args.args[0]
    op.log.error.assert_not_called()


@pytest.mark.parametrize("error", _READ_ERRORS)
@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_stashes_failure_after_exhausting_retries(mock_sleep, error):
    op, callback = _replay_operator(read_side_effect=error)

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    # Not the original error type: the provider's ``trigger_reentry`` swallows HTTPError / ApiException,
    # so the failure is stashed for the producer to raise after the provider returns normally.
    assert isinstance(op._log_replay_failure, AirflowException)
    assert "failed after 3 attempt(s)" in str(op._log_replay_failure)
    assert op._log_replay_failure.__cause__ is error
    assert op.client.read_namespaced_pod_log.call_count == _k8s_common._LOG_REPLAY_MAX_ATTEMPTS
    # Exponential backoff between attempts, and no sleep after the final one.
    assert [c.args[0] for c in mock_sleep.call_args_list] == [
        _k8s_common._LOG_REPLAY_BACKOFF_SECONDS * 2**i for i in range(_k8s_common._LOG_REPLAY_MAX_ATTEMPTS - 1)
    ]
    callback.progress_callback.assert_not_called()
    op.log.error.assert_called_once()


@pytest.mark.parametrize("status", [403, 404])
@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_does_not_retry_permanent_api_error(mock_sleep, status):
    """A permanent error such as 403 on pods/log or a gone pod (404) fails after one attempt, no backoff."""
    error = ApiException(status=status, reason="Forbidden" if status == 403 else "Not Found")
    op, callback = _replay_operator(read_side_effect=error)

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    assert isinstance(op._log_replay_failure, AirflowException)
    assert "failed after 1 attempt(s)" in str(op._log_replay_failure)
    assert op._log_replay_failure.__cause__ is error
    assert op.client.read_namespaced_pod_log.call_count == 1
    mock_sleep.assert_not_called()
    callback.progress_callback.assert_not_called()


@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_stashes_failure_for_trigger_reentry(mock_sleep):
    """The deferrable path stashes the failure for trigger_reentry instead of raising inside _write_logs."""
    op, _callback = _replay_operator(read_side_effect=ApiException(status=403, reason="Forbidden"))

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    assert isinstance(op._log_replay_failure, AirflowException)
    assert "failed after 1 attempt(s)" in str(op._log_replay_failure)


@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_rereads_full_log_after_mid_stream_failure(mock_sleep):
    """A failure while iterating the stream re-reads from the start; repeated status pushes are idempotent."""

    def interrupted_stream():
        yield b"first\n"
        raise HTTPError("connection reset")

    op, callback = _replay_operator(read_side_effect=[interrupted_stream(), [b"first\n", b"second\n"]])

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    assert [c.kwargs["line"] for c in callback.progress_callback.call_args_list] == ["first", "first", "second"]
    mock_sleep.assert_called_once()


@pytest.mark.parametrize(
    "error",
    [ApiException(status=403, reason="Forbidden"), ApiException(status=500, reason="Internal Server Error")],
)
@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_callback_error_is_not_a_log_read_failure(mock_sleep, error):
    """An ApiException from a user's progress_callback propagates as itself: no retry, no stash."""
    op, callback = _replay_operator(raw_lines=[b"first\n", b"second\n"])
    callback.progress_callback.side_effect = error

    with pytest.raises(ApiException) as exc_info:
        _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    assert exc_info.value is error
    assert op.client.read_namespaced_pod_log.call_count == 1
    assert op._log_replay_failure is None
    mock_sleep.assert_not_called()


@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_releases_stream_before_retry(mock_sleep):
    """A stream that drops mid-iteration is closed and released before the log is re-read."""
    order = []

    def interrupted_lines():
        yield b"first\n"
        raise HTTPError("connection reset")

    stream = MagicMock()
    stream.__iter__ = MagicMock(return_value=interrupted_lines())
    stream.close.side_effect = lambda: order.append("close")
    stream.release_conn.side_effect = lambda: order.append("release_conn")

    def read_side_effect(**_kwargs):
        order.append("read")
        return stream if order.count("read") == 1 else [b"first\n", b"second\n"]

    op, callback = _replay_operator(read_side_effect=read_side_effect)

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    assert order == ["read", "close", "release_conn", "read"]
    assert [c.kwargs["line"] for c in callback.progress_callback.call_args_list] == ["first", "first", "second"]


def test_store_startup_event_from_log_does_not_duplicate_on_replay():
    """Replaying the same startup line after a log-read retry keeps one dbt_startup_events entry."""
    from cosmos.operators._watcher.base import _store_startup_event_from_log

    stored = {}
    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda key: stored.get(key)
    ti.xcom_push.side_effect = lambda key, value: stored.__setitem__(key, value)
    log_line = {"info": {"name": "MainReportVersion", "msg": "Running with dbt=1.9.0", "ts": "2026-12-24T00:00:00Z"}}

    _store_startup_event_from_log(ti, log_line)
    _store_startup_event_from_log(ti, log_line)

    assert stored["dbt_startup_events"] == [
        {"name": "MainReportVersion", "msg": "Running with dbt=1.9.0", "ts": "2026-12-24T00:00:00Z"}
    ]


@patch("tenacity.nap.time.sleep")
def test_replay_pod_logs_double_replay_test_result_aggregates_once(mock_sleep):
    """A test-result line replayed after a mid-stream failure is counted once in the aggregated status."""
    from cosmos.operators._watcher.base import store_dbt_resource_status_from_log

    test_line = json.dumps(
        {
            "info": {"name": "LogTestResult"},
            "data": {
                "node_info": {
                    "unique_id": "test.pkg.not_null_orders_id",
                    "node_status": "pass",
                    "resource_type": "test",
                }
            },
        }
    )
    ti = MagicMock()
    tests_per_model = {"model.pkg.orders": ["test.pkg.not_null_orders_id"]}
    test_results_per_model: dict = {}

    def progress_callback(line, **_kwargs):
        store_dbt_resource_status_from_log(
            line,
            {"context": {"ti": ti}},
            tests_per_model=tests_per_model,
            test_results_per_model=test_results_per_model,
        )

    def interrupted_stream():
        yield (test_line + "\n").encode()
        raise HTTPError("connection reset")

    op, callback = _replay_operator(read_side_effect=[interrupted_stream(), [(test_line + "\n").encode()]])
    callback.progress_callback.side_effect = progress_callback

    _k8s_common.replay_pod_logs_through_callbacks(op, MagicMock())

    assert test_results_per_model == {"model.pkg.orders": {"test.pkg.not_null_orders_id": "pass"}}
    pushed = [
        call.kwargs["value"]
        for call in ti.xcom_push.call_args_list
        if call.kwargs.get("key", "").endswith("_tests_status")
    ]
    assert pushed
    assert all(value["total_count"] == 1 and value["passed_count"] == 1 for value in pushed)


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
def test_deferrable_producer_deletes_xcom_backup_on_successful_reentry(mock_delete, variable_store):
    """``execute()`` never reaches its backup-cleanup tail when it defers, so ``trigger_reentry`` must do it."""
    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], status="success", prime_context_holder=False)

    mock_delete.assert_called_once()
    # The backup key lives on the (new) task instance, so it must have been re-initialised on re-entry.
    assert isinstance(ti._cosmos_xcom_backup_var_key, str)


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
def test_deferrable_producer_keeps_xcom_backup_on_failed_reentry(mock_delete, variable_store):
    """On failure the backup must survive so the on-failure callback can flush it."""
    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], status="failed", prime_context_holder=False)

    mock_delete.assert_not_called()
    assert (
        "model__pkg__orders_status" in ti._cosmos_xcom_backup_buffer
    ), "status XCom pushes should be buffered for the failure-path flush"


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
@patch("tenacity.nap.time.sleep")
def test_deferrable_producer_fails_when_log_replay_keeps_failing(mock_sleep, mock_delete, variable_store):
    """Through the provider's real ``trigger_reentry``: a pod that succeeded but whose log can't be read must not
    finish green with missing statuses, and its XCom backup must be kept."""
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".", profile_config=None, image="dbt-image:latest", deferrable=True, get_logs=True
    )
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    ti.dag_id = "dbt_dag"
    ti.task.task_group.group_id = None
    context = {"ti": ti, "run_id": "manual__1"}
    pod = MagicMock()
    pod.metadata.name = "dbt-pod"
    pod.metadata.namespace = "default"

    with (
        patch.object(DbtProducerWatcherKubernetesOperator, "hook", MagicMock(get_pod=MagicMock(return_value=pod))),
        patch.object(DbtProducerWatcherKubernetesOperator, "client", MagicMock()) as client,
        patch.object(DbtProducerWatcherKubernetesOperator, "_clean") as clean,
    ):
        client.read_namespaced_pod_log.side_effect = HTTPError("connection reset")
        event = {"status": "success", "name": "dbt-pod", "namespace": "default", "message": "Pod completed"}
        with pytest.raises(AirflowException, match=r"failed after 3 attempt\(s\)") as exc_info:
            op.trigger_reentry(context, event)

    # The raised error carries the pod event status and message for context.
    assert "Pod event status: 'success'" in str(exc_info.value)
    assert "Pod event message: Pod completed" in str(exc_info.value)

    assert client.read_namespaced_pod_log.call_count == _k8s_common._LOG_REPLAY_MAX_ATTEMPTS
    clean.assert_called_once()  # the provider still cleans up the pod
    mock_delete.assert_not_called()


@pytest.mark.parametrize("status", ["failed", "error", "timeout"])
@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
@patch("tenacity.nap.time.sleep")
def test_deferrable_producer_failed_pod_error_wins_over_log_replay_failure(
    mock_sleep, mock_delete, status, variable_store
):
    """On a failed/error/timeout event, an unreadable log must not hide the real pod error or skip callbacks."""
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".", profile_config=None, image="dbt-image:latest", deferrable=True, get_logs=True
    )
    pod_callback = MagicMock()
    op.callbacks = [pod_callback]
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    ti.dag_id = "dbt_dag"
    ti.task.task_group.group_id = None
    context = {"ti": ti, "run_id": "manual__1"}
    pod = MagicMock()
    pod.metadata.name = "dbt-pod"
    pod.metadata.namespace = "default"

    with (
        patch.object(DbtProducerWatcherKubernetesOperator, "hook", MagicMock(get_pod=MagicMock(return_value=pod))),
        patch.object(DbtProducerWatcherKubernetesOperator, "client", MagicMock()) as client,
        patch.object(DbtProducerWatcherKubernetesOperator, "_clean") as clean,
    ):
        client.read_namespaced_pod_log.side_effect = HTTPError("connection reset")
        event = {"status": status, "name": "dbt-pod", "namespace": "default", "message": "Container state failed"}
        with pytest.raises(AirflowException) as exc_info:
            op.trigger_reentry(context, event)

    # The real pod error surfaces, not the log-read failure.
    assert "Container state failed" in str(exc_info.value)
    assert "Reading the producer pod's log failed" not in str(exc_info.value)
    pod_callback.on_pod_completion.assert_called()
    pod_callback.on_pod_teardown.assert_called()
    clean.assert_called_once()
    mock_delete.assert_not_called()


def _gone_pod_producer(get_logs):
    op = DbtProducerWatcherKubernetesOperator(
        project_dir=".", profile_config=None, image="dbt-image:latest", deferrable=True, get_logs=get_logs
    )
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    ti.dag_id = "dbt_dag"
    ti.task.task_group.group_id = None
    return op, {"ti": ti, "run_id": "manual__1"}


@patch("cosmos.settings.enable_watcher_reliable_retry", True)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
def test_deferrable_producer_fails_when_pod_gone_before_log_replay(mock_delete, variable_store):
    """Provider returns without calling _write_logs (pod deleted, get_pod 404): fail, keep the backup."""
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

    op, context = _gone_pod_producer(get_logs=True)
    event = {"status": "success", "name": "dbt-pod", "namespace": "default", "message": "Pod completed"}

    with patch.object(KubernetesPodOperator, "trigger_reentry", return_value=None):
        with pytest.raises(AirflowException, match="never replayed") as exc_info:
            op.trigger_reentry(context, event)

    assert "Pod event status: 'success'" in str(exc_info.value)
    mock_delete.assert_not_called()


@patch("cosmos.settings.enable_watcher_reliable_retry", False)
def test_deferrable_producer_gone_pod_stays_green_when_get_logs_off(variable_store):
    """With get_logs off the provider skips _write_logs on purpose, so no replay is not a failure."""
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

    op, context = _gone_pod_producer(get_logs=False)
    event = {"status": "success", "name": "dbt-pod", "namespace": "default", "message": "Pod completed"}

    with patch.object(KubernetesPodOperator, "trigger_reentry", return_value="done"):
        assert op.trigger_reentry(context, event) == "done"


@pytest.mark.parametrize("status", ["failed", "error", "timeout"])
def test_deferrable_producer_gone_pod_failed_event_keeps_real_pod_error(status, variable_store):
    """On a failed/error/timeout event the provider raises the real pod error; it must win."""
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

    op, context = _gone_pod_producer(get_logs=True)
    event = {"status": status, "name": "dbt-pod", "namespace": "default", "message": "Container state failed"}

    with patch.object(KubernetesPodOperator, "trigger_reentry", side_effect=AirflowException("Container state failed")):
        with pytest.raises(AirflowException, match="Container state failed") as exc_info:
            op.trigger_reentry(context, event)

    assert "never replayed" not in str(exc_info.value)


@patch("cosmos.settings.enable_watcher_reliable_retry", False)
@patch("cosmos.operators._k8s_common._delete_xcom_backup")
def test_deferrable_producer_skips_backup_delete_without_reliable_retry(mock_delete, variable_store):
    _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], status="success", prime_context_holder=False)

    mock_delete.assert_not_called()


@patch("cosmos.settings.enable_watcher_reliable_retry", False)
def test_deferrable_producer_failure_after_resume_is_restorable_on_retry(variable_store):
    """End to end: a producer that fails after resuming from deferral flushes its status XCom through the
    on-failure callback, and the next try restores it (the producer skips the retry and re-publishes)."""
    from cosmos.operators._watcher.xcom import _backup_xcom_to_variable, _restore_xcom_backup

    store = variable_store
    # Try 1: resume from deferral, dbt failed, task raises. Airflow then runs the on-failure callback.
    failed_ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], prime_context_holder=False)
    _backup_xcom_to_variable({"ti": failed_ti, "run_id": "manual__1"})
    assert len(store) == 1

    # Try 2: a brand-new task instance for the same DAG run restores what try 1 had published.
    retry_ti = MagicMock()
    retry_ti.dag_id = "dbt_dag"
    retry_ti.task.task_group.group_id = None
    assert _restore_xcom_backup({"ti": retry_ti, "run_id": "manual__1"}) is True

    pushed = {call.kwargs["key"]: call.kwargs["value"] for call in retry_ti.xcom_push.call_args_list}
    assert pushed["model__pkg__orders_status"]["status"] == "error"
    assert not store, "backup Variable should be deleted after a successful restore"


def test_replay_pod_logs_reads_full_log():
    """The whole log is replayed on re-entry, so no ``since_seconds`` cutoff may be applied."""
    from cosmos.operators._k8s_common import replay_pod_logs_through_callbacks

    operator = MagicMock()
    operator.client.read_namespaced_pod_log.return_value = []

    replay_pod_logs_through_callbacks(operator, MagicMock())

    assert "since_seconds" not in operator.client.read_namespaced_pod_log.call_args.kwargs


def test_deferrable_producer_republishes_cmd_flags_into_backup(variable_store):
    """The fresh backup buffer must contain the producer flags, so a later retry can restore them."""
    from cosmos.constants import _PRODUCER_CMD_FLAGS_XCOM_KEY

    ti = _run_deferrable_trigger_reentry([_DBT_FAILED_MODEL_LINE], prime_context_holder=False)

    assert _PRODUCER_CMD_FLAGS_XCOM_KEY in ti._cosmos_xcom_backup_buffer
