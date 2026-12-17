from __future__ import annotations

import importlib.metadata
import logging
import sys
import time
import warnings
from datetime import datetime
from typing import Any

import sqlalchemy
from airflow.configuration import secrets_backend_list
from airflow.exceptions import AirflowSkipException
from airflow.models.dag import DAG
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.secrets.local_filesystem import LocalFilesystemBackend
from airflow.utils import timezone
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import DagRunState, State
from airflow.utils.types import DagRunType
from packaging.version import Version
from sqlalchemy.orm.session import Session

from cosmos.constants import AIRFLOW_VERSION, DBT_DISTRIBUTION_NAMES

log = logging.getLogger(__name__)

MAX_SECONDS_WITHOUT_SCHEDULABLE_TASKS = 30


def make_dag_bag(*args: Any, **kwargs: Any) -> Any:
    """Construct a ``DagBag``, dropping ``include_examples`` on Airflow >= 3.3.

    Airflow 3.3 removed the ``include_examples`` kwarg from ``DagBag`` as part of
    AIP-66 ("provider example DAGs as dedicated bundles", apache/airflow#66161);
    example loading is now gated by ``[core] load_examples``. Pointing
    ``dag_folder`` at a directory still loads only that directory, so dropping the
    kwarg preserves the test's intent. Also tracks the import-location move to
    ``airflow.dag_processing.dagbag`` in Airflow 3.1+.
    """
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:
        from airflow.models.dagbag import DagBag

    # Compare the release tuple, not the Version: a pre-release sorts below its
    # final release (PEP 440), so Version("3.3.0b2") >= Version("3.3") is False and
    # would wrongly keep the kwarg on 3.3 betas.
    if AIRFLOW_VERSION.release[:2] >= (3, 3):
        kwargs.pop("include_examples", None)
    return DagBag(*args, **kwargs)


def run_dag(
    dag: DAG,
    conn_file_path: str | None = None,
    expected_dag_state: DagRunState = DagRunState.SUCCESS,
) -> DagRun:
    return test_dag(dag=dag, conn_file_path=conn_file_path, expected_dag_state=expected_dag_state)


def check_dag_state(dag_run: DagRun | None, expected_dag_state: DagRunState = DagRunState.SUCCESS) -> bool:
    """Check if a DAG reached the expected state, if that Airflow version allows it."""
    if dag_run is not None:
        return dag_run.state == expected_dag_state
    return True


def serialize_dag_to_db(dag: DAG) -> None:
    """Serialize ``dag`` to the metadata DB.

    Airflow 3.1+ requires a DAG to be serialized before ``dag.test()`` / ``create_dagrun()``,
    which check for DagVersion and DagModel records. No-op on older Airflow.
    """
    if AIRFLOW_VERSION.release[:2] < (3, 1):
        return

    try:
        from airflow.dag_processing.dagbag import sync_bag_to_db
    except ImportError:
        from airflow.models.dagbag import sync_bag_to_db

    from airflow.models.dagbundle import DagBundleModel
    from airflow.utils.session import create_session

    # Create the DagBundle the DagModel foreign key needs (mimics manager.sync_bundles_to_db()),
    # then bag + sync to create the DagModel and DagVersion records.
    with create_session() as session:
        session.merge(DagBundleModel(name="test_bundle"))
        session.commit()

    dagbag = make_dag_bag(include_examples=False)
    dagbag.bag_dag(dag)
    sync_bag_to_db(dagbag, bundle_name="test_bundle", bundle_version="1")


def new_test_dag(dag: DAG, expected_dag_state: DagRunState = DagRunState.SUCCESS) -> DagRun:
    if AIRFLOW_VERSION.release[:2] >= (3, 1):
        serialize_dag_to_db(dag)
        dr = dag.test(logical_date=timezone.utcnow())
    elif AIRFLOW_VERSION.release[:2] >= (3, 0):
        # In Airflow 3.0, dag.test() does not properly register Assets as active, must be registered manually
        from airflow.models.asset import AssetActive, AssetModel
        from airflow.utils.session import create_session
        from sqlalchemy import select

        with create_session() as session:
            # Loop through each Task in the DAG, looking for outlets
            for task in dag.tasks:
                for outlet in getattr(task, "outlets", []):
                    if not hasattr(outlet, "uri"):
                        continue  # Skip the outlet

                    name = getattr(outlet, "name", outlet.uri)
                    uri = outlet.uri

                    # Retrieve Assets from DB to validate if they exist
                    asset_model = session.execute(
                        select(AssetModel).where(AssetModel.name == name, AssetModel.uri == uri)
                    ).scalar_one_or_none()

                    if asset_model is None:
                        # Add the Asset
                        asset_model = AssetModel(name=name, uri=uri)
                        session.add(asset_model)
                        session.flush()

                    if asset_model.active is None:
                        # Set the Asset as "active"
                        session.add(AssetActive.for_asset(asset_model))
                        session.flush()

        dr = dag.test(logical_date=timezone.utcnow())
    else:
        dr = dag.test()
    assert check_dag_state(
        dr, expected_dag_state
    ), f"Dag {dag.dag_id} did not reach expected state {expected_dag_state}. State: {dr.state}."
    return dr


def clear_tasks_and_resume_dag_run(dag: DAG, dag_run: DagRun, task_ids: set[str]) -> DagRun:
    """Clear ``task_ids`` of a finished ``dag_run`` and run them again in the same DAG run.

    ``dag.test()`` replaces an existing run of the same logical date, so it cannot resume one. This uses the same
    ``clear_task_instances`` call as the API, then schedules like ``dag.test()`` with Airflow's private ``_run_task``.
    It moves the DAG run straight to ``RUNNING``, where the API leaves it ``QUEUED`` for the scheduler, and only
    supports Airflow 3.2 and newer. Returns the resumed DAG run.
    """
    from airflow.models.taskinstance import clear_task_instances
    from airflow.sdk.definitions.dag import _run_task
    from airflow.serialization.serialized_objects import DagSerialization
    from airflow.utils.session import create_session
    from airflow.utils.state import State, TaskInstanceState

    with create_session() as session:
        dag_run = session.merge(dag_run)
        dag_run.dag = DagSerialization.deserialize_dag(DagSerialization.serialize_dag(dag))
        task_instances_to_clear = [ti for ti in dag_run.get_task_instances(session=session) if ti.task_id in task_ids]
        clear_task_instances(task_instances_to_clear, session, dag_run_state=DagRunState.RUNNING)
        session.commit()

        seconds_without_schedulable_tasks = 0
        while dag_run.state == DagRunState.RUNNING:
            session.expire_all()
            schedulable_task_instances, _ = dag_run.update_state(session=session)
            for task_instance in schedulable_task_instances:
                if AIRFLOW_VERSION.release[:2] >= (3, 4):
                    # Airflow 3.4 clear_task_instances already moves the task instance to its next try.
                    task_instance.try_number = task_instance.try_number or 1
                elif task_instance.state != TaskInstanceState.UP_FOR_RESCHEDULE:
                    task_instance.try_number += 1
                task_instance.state = TaskInstanceState.SCHEDULED
            session.commit()
            for task_instance in schedulable_task_instances:
                _run_task(ti=task_instance, task=dag.task_dict[task_instance.task_id], run_triggerer=True)

            if schedulable_task_instances or dag_run.state != DagRunState.RUNNING:
                seconds_without_schedulable_tasks = 0
                continue
            if seconds_without_schedulable_tasks >= MAX_SECONDS_WITHOUT_SCHEDULABLE_TASKS:
                unfinished_task_states = {
                    ti.task_id: ti.state
                    for ti in dag_run.get_task_instances(session=session)
                    if ti.state not in State.finished
                }
                raise TimeoutError(
                    f"No task of DAG run {dag_run.run_id} could be scheduled for "
                    f"{MAX_SECONDS_WITHOUT_SCHEDULABLE_TASKS} seconds. Unfinished tasks: {unfinished_task_states}"
                )
            time.sleep(1)
            seconds_without_schedulable_tasks += 1
    return dag_run


def test_dag(
    dag,
    conn_file_path: str | None = None,
    custom_tester: bool = False,
    expected_dag_state: DagRunState = DagRunState.SUCCESS,
) -> DagRun:
    dr = None
    if custom_tester:
        dr = test_old_dag(dag, conn_file_path)
    elif AIRFLOW_VERSION.major >= 3:
        dr = new_test_dag(dag, expected_dag_state=expected_dag_state)
        assert check_dag_state(
            dr, expected_dag_state
        ), f"Dag {dag.dag_id} did not reach expected state {expected_dag_state}. State: {dr.state}. "
    else:
        # This is a work around until we fix the issue in Airflow:
        # https://github.com/apache/airflow/issues/42495
        """
        FAILED tests/test_example_dags.py::test_example_dag[example_model_version] - sqlalchemy.exc.PendingRollbackError:
        This Session's transaction has been rolled back due to a previous exception during flush. To begin a new transaction with this Session, first issue Session.rollback().
        Original exception was: Can't flush None value found in collection DatasetModel.aliases (Background on this error at: https://sqlalche.me/e/14/7s2a)
        FAILED tests/test_example_dags.py::test_example_dag[basic_cosmos_dag]
        FAILED tests/test_example_dags.py::test_example_dag[cosmos_profile_mapping]
        FAILED tests/test_example_dags.py::test_example_dag[user_defined_profile]
        """
        try:
            dr = new_test_dag(dag, expected_dag_state=expected_dag_state)
            assert check_dag_state(
                dr, expected_dag_state
            ), f"Dag {dag.dag_id} did not reach expected state {expected_dag_state}. State: {dr.state}. "
        except sqlalchemy.exc.PendingRollbackError:
            warnings.warn("Airflow 2 has issues when running the test command with DatasetAlias / Datasets")
    return dr


# TODO: Test operators/test_local.py::test_run_operator_dataset_inlets_and_outlets_airflow_210
# still depends on this utility. Remove this once that test is fixed.
# https://github.com/astronomer/astronomer-cosmos/issues/2166
@provide_session
def test_old_dag(
    dag,
    execution_date: datetime | None = None,
    run_conf: dict[str, Any] | None = None,
    conn_file_path: str | None = None,
    variable_file_path: str | None = None,
    session: Session = NEW_SESSION,
) -> DagRun:
    """
    Execute one single DagRun for a given DAG and execution date.

    :param execution_date: execution date for the DAG run
    :param run_conf: configuration to pass to newly created dagrun
    :param conn_file_path: file path to a connection file in either yaml or json
    :param variable_file_path: file path to a variable file in either yaml or json
    :param session: database connection (optional)
    """

    if conn_file_path or variable_file_path:
        local_secrets = LocalFilesystemBackend(
            variables_file_path=variable_file_path, connections_file_path=conn_file_path
        )
        secrets_backend_list.insert(0, local_secrets)

    execution_date = execution_date or timezone.utcnow()

    dag.log.debug("Clearing existing task instances for execution date %s", execution_date)
    dag.clear(
        start_date=execution_date,
        end_date=execution_date,
        dag_run_state=False,
        session=session,
    )
    dag.log.debug("Getting dagrun for dag %s", dag.dag_id)
    dr: DagRun = _get_or_create_dagrun(
        dag=dag,
        start_date=execution_date,
        execution_date=execution_date,
        run_id=DagRun.generate_run_id(DagRunType.MANUAL, execution_date),
        session=session,
        conf=run_conf,
    )

    tasks = dag.task_dict
    dag.log.debug("starting dagrun")
    # Instead of starting a scheduler, we run the minimal loop possible to check
    # for task readiness and dependency management. This is notably faster
    # than creating a BackfillJob and allows us to surface logs to the user
    while dr.state == State.RUNNING:
        schedulable_tis, _ = dr.update_state(session=session)
        for ti in schedulable_tis:
            add_logger_if_needed(dag, ti)
            ti.task = tasks[ti.task_id]
            _run_task(ti, session=session)
    if conn_file_path or variable_file_path:
        # Remove the local variables we have added to the secrets_backend_list
        secrets_backend_list.pop(0)

    print("conn_file_path", conn_file_path)

    return dr


def add_logger_if_needed(dag: DAG, ti: TaskInstance):
    """
    Add a formatted logger to the task instance so all logs are surfaced to the command line instead
    of into a task file. Since this is a local test run, it is much better for the user to see logs
    in the command line, rather than needing to search for a log file.

    :param dag: The DAG that will receive a logger
    :param ti: The task instance that will receive a logger
    """
    logging_format = logging.Formatter("[%(asctime)s] {%(filename)s:%(lineno)d} %(levelname)s - %(message)s")
    handler = logging.StreamHandler(sys.stdout)
    handler.level = logging.INFO
    handler.setFormatter(logging_format)
    # only add log handler once
    if not any(isinstance(h, logging.StreamHandler) for h in ti.log.handlers):
        dag.log.debug("Adding Streamhandler to taskinstance %s", ti.task_id)
        ti.log.addHandler(handler)


def _run_task(ti: TaskInstance, session):
    """
    Run a single task instance, and push result to Xcom for downstream tasks. Bypasses a lot of
    extra steps used in `task.run` to keep our local running as fast as possible
    This function is only meant for the `dag.test` function as a helper function.

    Args:
        ti: TaskInstance to run
    """
    log.info("*****************************************************")
    if hasattr(ti, "map_index") and ti.map_index > 0:
        log.info("Running task %s index %d", ti.task_id, ti.map_index)
    else:
        log.info("Running task %s", ti.task_id)
    try:
        ti._run_raw_task(session=session)
        session.flush()
        log.info("%s ran successfully!", ti.task_id)
    except AirflowSkipException:
        log.info("Task Skipped, continuing")
    log.info("*****************************************************")


def _get_or_create_dagrun(
    dag: DAG,
    conf: dict[Any, Any] | None,
    start_date: datetime,
    execution_date: datetime,
    run_id: str,
    session: Session,
) -> DagRun:
    """
    Create a DAGRun, but only after clearing the previous instance of said dagrun to prevent collisions.
    This function is only meant for the `dag.test` function as a helper function.
    :param dag: Dag to be used to find dagrun
    :param conf: configuration to pass to newly created dagrun
    :param start_date: start date of new dagrun, defaults to execution_date
    :param execution_date: execution_date for finding the dagrun
    :param run_id: run_id to pass to new dagrun
    :param session: sqlalchemy session
    :return:
    """
    log.info("dagrun id: %s", dag.dag_id)
    dr: DagRun = (
        session.query(DagRun).filter(DagRun.dag_id == dag.dag_id, DagRun.execution_date == execution_date).first()
    )
    if dr:
        session.delete(dr)
        session.commit()
    dr = dag.create_dagrun(
        state=DagRunState.RUNNING,
        execution_date=execution_date,
        run_id=run_id,
        start_date=start_date or execution_date,
        session=session,
        conf=conf,
    )
    log.info("created dagrun %s", str(dr))

    return dr


def get_dbt_version() -> Version:
    """Return the installed dbt version, for dbt-core 1.x and dbt-oss (dbt-oss has no ``dbt.version`` module).

    Assumes a single dbt install: it returns the first of dbt-core, dbt-oss and dbt that is installed, while
    ``is_dbt_v2()`` treats any of them at major version 2 as dbt 2, so the two disagree if dbt-core 1.x is installed
    next to dbt-oss.
    """
    for distribution in DBT_DISTRIBUTION_NAMES:
        try:
            return Version(importlib.metadata.version(distribution))
        except importlib.metadata.PackageNotFoundError:
            continue
    raise RuntimeError(f"None of {DBT_DISTRIBUTION_NAMES} is installed.")
