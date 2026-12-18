import os
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("airflow.providers.cncf.kubernetes.operators.pod_exec")

from airflow.exceptions import AirflowSkipException
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.operators.pod_exec import KubernetesPodExecOperator

from cosmos.constants import PRODUCER_WATCHER_TASK_ID
from cosmos.operators._k8s_common import CONTEXT_KEY
from cosmos.operators.watcher_kubernetes_exec import (
    DbtBuildWatcherKubernetesExecOperator,
    DbtConsumerWatcherKubernetesExecSensor,
    DbtProducerWatcherKubernetesExecOperator,
    DbtRunWatcherKubernetesExecOperator,
    DbtSeedWatcherKubernetesExecOperator,
    DbtTestWatcherKubernetesExecOperator,
)

EXEC_KWARGS = {"pod_name": "warm-dbt", "namespace": "dbt", "container_name": "dbt"}


def make_producer(**kwargs):
    return DbtProducerWatcherKubernetesExecOperator(
        project_dir="/dbt/project", profile_config=None, **EXEC_KWARGS, **kwargs
    )


def test_producer_runs_dbt_build_with_json_logs_and_without_xcom_output():
    op = make_producer(callbacks=[MagicMock()], do_xcom_push=True)

    assert op.task_id == PRODUCER_WATCHER_TASK_ID
    assert op.base_cmd == ["build"]
    assert op.dbt_cmd_flags[-2:] == ["--log-format", "json"]
    assert op.do_xcom_push is False
    assert isinstance(op, KubernetesPodExecOperator)


def test_producer_keeps_user_retries():
    assert make_producer(retries=5).retries == 5


@patch("cosmos.operators._k8s_common._restore_xcom_backup")
@patch("cosmos.operators.kubernetes_exec.DbtBuildKubernetesExecOperator.execute")
def test_producer_skips_retry_attempt(mock_execute, mock_restore):
    op = make_producer()
    ti = MagicMock()
    ti.try_number = 2
    context = {"ti": ti, "run_id": "test_run"}

    with pytest.raises(AirflowSkipException, match="does not support Airflow retries"):
        op.execute(context=context)

    mock_restore.assert_called_once_with(context, read_task_state_store=True)
    mock_execute.assert_not_called()


@patch("cosmos.operators.watcher_kubernetes_exec.store_dbt_resource_status_from_log")
def test_producer_parses_every_stdout_line(mock_store):
    op = make_producer()
    context = {"ti": MagicMock()}
    op._context_holder[CONTEXT_KEY] = context

    op._log_lines(
        ['{"info": {"name": "NodeFinished"}}\r', '{"info": {"name": "MainReportVersion"}}'], stream_name="stdout"
    )

    assert [call.args for call in mock_store.call_args_list] == [
        ('{"info": {"name": "NodeFinished"}}', {"context": context}),
        ('{"info": {"name": "MainReportVersion"}}', {"context": context}),
    ]
    kwargs = mock_store.call_args.kwargs
    assert kwargs["tests_per_model"] is op._tests_per_model
    assert kwargs["upstream_failure_skipped_ids"] is op._upstream_failure_skipped_ids


@patch("cosmos.operators.watcher_kubernetes_exec.store_dbt_resource_status_from_log")
def test_producer_does_not_parse_stderr(mock_store):
    op = make_producer()

    op._log_lines(["some warning"], stream_name="stderr")

    mock_store.assert_not_called()


def test_dbt_build_watcher_kubernetes_exec_operator_raises_not_implemented_error():
    with pytest.raises(NotImplementedError, match="does not expose a DbtBuild operator"):
        DbtBuildWatcherKubernetesExecOperator()


@pytest.mark.parametrize(
    "operator_class",
    [DbtRunWatcherKubernetesExecOperator, DbtSeedWatcherKubernetesExecOperator, DbtTestWatcherKubernetesExecOperator],
)
def test_consumers_fall_back_by_exec_not_by_new_pod(operator_class):
    """A consumer's fallback (manual clear or retry) must exec into the same Pod, never start a new one."""
    assert issubclass(operator_class, DbtConsumerWatcherKubernetesExecSensor)
    assert issubclass(operator_class, KubernetesPodExecOperator)
    assert not issubclass(operator_class, KubernetesPodOperator)


@patch("cosmos.operators.kubernetes_exec.KubernetesPodExecOperator.execute", autospec=True)
def test_test_sensor_fallback_runs_dbt_test_for_the_model(mock_execute):
    sensor = DbtTestWatcherKubernetesExecOperator(
        task_id="stg_orders_test",
        project_dir="/dbt/project",
        profile_config=None,
        extra_context={"dbt_node_config": {"unique_id": "model.jaffle_shop.stg_orders"}},
        **EXEC_KWARGS,
    )

    assert sensor._fallback_to_non_watcher_run(try_number=2, context=MagicMock()) is True

    command = mock_execute.call_args.args[0].command
    assert command[command.index("dbt") :][:4] == ["dbt", "test", "--select", "stg_orders"]


DEFAULT_DBT_ROOT_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt"
DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
AIRFLOW_DBT_PROJECT_DIR = DBT_ROOT_PATH / "jaffle_shop"


def test_dag_structure_with_watcher_kubernetes_exec():
    from cosmos import DbtDag
    from cosmos.config import ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
    from cosmos.constants import ExecutionMode, LoadMode, TestBehavior

    dag = DbtDag(
        dag_id="watcher_kubernetes_exec_structure_test",
        start_date=datetime(2022, 11, 27),
        catchup=False,
        project_config=ProjectConfig(
            project_name="jaffle_shop",
            manifest_path=AIRFLOW_DBT_PROJECT_DIR / "target/manifest.json",
        ),
        profile_config=ProfileConfig(
            profile_name="postgres_profile",
            target_name="dev",
            profiles_yml_filepath=Path("/dbt/jaffle_shop") / "profiles.yml",
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST, test_behavior=TestBehavior.NONE),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER_KUBERNETES_EXEC,
            dbt_project_path="/dbt/jaffle_shop",
        ),
        operator_args=EXEC_KWARGS,
    )

    assert len(dag.task_dict) == 9
    producer = dag.task_dict["dbt_producer_watcher"]
    assert isinstance(producer, DbtProducerWatcherKubernetesExecOperator)
    assert producer.pod_name == "warm-dbt"
    assert isinstance(dag.task_dict["raw_customers_seed"], DbtSeedWatcherKubernetesExecOperator)
    assert isinstance(dag.task_dict["customers_run"], DbtRunWatcherKubernetesExecOperator)
    assert producer.downstream_task_ids == {"raw_payments_seed", "raw_orders_seed", "raw_customers_seed"}


def test_after_all_tests_run_by_exec():
    from cosmos.airflow.graph import _calculate_test_operator_class
    from cosmos.config import RenderConfig
    from cosmos.constants import ExecutionMode, TestBehavior

    class_path = _calculate_test_operator_class(
        ExecutionMode.WATCHER_KUBERNETES_EXEC, RenderConfig(test_behavior=TestBehavior.AFTER_ALL)
    )

    assert class_path == "cosmos.operators.kubernetes_exec.DbtTestKubernetesExecOperator"
