from __future__ import annotations

import ast
import importlib.metadata
import logging
import os
import time
import warnings
from collections.abc import Callable, Iterable
from functools import cache
from pathlib import Path
from typing import Any

import sqlalchemy
from airflow.configuration import conf
from airflow.models.dag import DAG
from airflow.models.dagrun import DagRun
from airflow.utils import timezone
from airflow.utils.state import DagRunState
from packaging.version import Version

from cosmos.constants import AIRFLOW_VERSION, DBT_DISTRIBUTION_NAMES

log = logging.getLogger(__name__)

MAX_SECONDS_WITHOUT_SCHEDULABLE_TASKS = 30

DAGBAG_IMPORT_TIMEOUT_RETRIES_ENV = "COSMOS_TEST_DAGBAG_IMPORT_TIMEOUT_RETRIES"
DAG_RUN_TIMEOUT_SECONDS = 300  # matches --timeout in scripts/test/integration.sh
_DAGBAG_IMPORT_TIMEOUT_ERROR = "DagBag import timeout for"
_DAG_CONSTRUCTORS = frozenset({"DAG", "DbtDag"})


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


def get_dagbag_import_timeout_retries() -> int:
    """How many times to parse a DAG file again after a DagBag import timeout (default 1)."""
    value = os.getenv(DAGBAG_IMPORT_TIMEOUT_RETRIES_ENV) or "1"
    try:
        retries = int(value)
    except ValueError:
        raise ValueError(f"{DAGBAG_IMPORT_TIMEOUT_RETRIES_ENV} must be an integer, got {value!r}") from None
    if retries < 0:
        raise ValueError(f"{DAGBAG_IMPORT_TIMEOUT_RETRIES_ENV} must be >= 0, got {retries}")
    return retries


def example_dag_test_timeout() -> float:
    """Seconds an example DAG test may take: every parse attempt of its file plus the DAG run.

    Airflow's DagBag import timeout uses SIGALRM, so pair this with pytest-timeout's thread method, not signal.
    """
    parse_attempts = 1 + get_dagbag_import_timeout_retries()
    return parse_attempts * conf.getfloat("core", "dagbag_import_timeout") + DAG_RUN_TIMEOUT_SECONDS


def _call_name(func: ast.expr) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _literal_dag_id(call: ast.Call) -> str | None:
    arg = next((kw.value for kw in call.keywords if kw.arg == "dag_id"), call.args[0] if call.args else None)
    return arg.value if isinstance(arg, ast.Constant) and isinstance(arg.value, str) else None


def _read_dag_ids(path: Path) -> list[str] | None:
    """Return the dag ids ``path`` defines without importing it.

    None when the file cannot be parsed, defines no DAG, or has a dag id that is not a string literal.
    """
    try:
        tree = ast.parse(path.read_bytes(), filename=str(path))
    except (SyntaxError, ValueError, RecursionError):
        return None
    dag_ids = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _call_name(node.func) in _DAG_CONSTRUCTORS:
            dag_id = _literal_dag_id(node)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            decorators = [
                d for d in node.decorator_list if _call_name(d.func if isinstance(d, ast.Call) else d) == "dag"
            ]
            if not decorators:
                continue
            decorator = decorators[0]
            has_dag_id = isinstance(decorator, ast.Call) and (
                decorator.args or any(kw.arg == "dag_id" for kw in decorator.keywords)
            )
            dag_id = _literal_dag_id(decorator) if has_dag_id else node.name
        else:
            continue
        if dag_id is None:
            return None
        dag_ids.append(dag_id)
    return list(dict.fromkeys(dag_ids)) or None


def _might_contain_dag(path: Path) -> bool:
    # Airflow's safe-mode heuristic (DagBag skips files without these words), so helpers and dbt models are left out.
    content = path.read_bytes().lower()
    return b"airflow" in content and (b"dag" in content or b"asset" in content)


def example_dag_files(
    dags_dir: Path, ignored_files: Iterable[str] = (), only_file: str | None = None
) -> dict[str, list[str]]:
    """Map each dag id under ``dags_dir`` to the files (relative paths) defining it, reading source, not importing.

    A file whose dag ids cannot be read is keyed by its path, and an id in several files lists them all, so either
    case fails its own test instead of the whole collection.
    """
    ignored = set(ignored_files)
    dag_files: dict[str, list[str]] = {}
    for path in sorted(dags_dir.rglob("*.py")):
        relative_path = path.relative_to(dags_dir).as_posix()
        if (only_file is not None and relative_path != only_file) or relative_path in ignored:
            continue
        if not path.is_file() or not _might_contain_dag(path):
            continue
        for dag_id in _read_dag_ids(path) or [relative_path]:
            dag_files.setdefault(dag_id, []).append(relative_path)
    return dag_files


def _is_dagbag_import_timeout(error: Any) -> bool:
    # Match Airflow's own message line, not any traceback line that happens to quote it.
    return any(
        line.startswith(_DAGBAG_IMPORT_TIMEOUT_ERROR) or f"AirflowTaskTimeout: {_DAGBAG_IMPORT_TIMEOUT_ERROR}" in line
        for line in str(error).splitlines()
    )


def parse_example_dag_file(dag_file: Path) -> Any:
    """Parse one DAG file, again when every import error is a DagBag import timeout (e.g. a stalled remote manifest)."""
    retries = get_dagbag_import_timeout_retries()
    for attempt in range(retries + 1):
        dag_bag = make_dag_bag(dag_file, include_examples=False)
        errors = dag_bag.import_errors.values()
        if not errors or not all(_is_dagbag_import_timeout(error) for error in errors):
            break
        if attempt < retries:
            warnings.warn(
                f"DagBag import of {dag_file.name} timed out, retrying ({attempt + 1}/{retries})", stacklevel=2
            )
    return dag_bag


# Cached with its import errors, so the other DAGs of a failing file fail without parsing it again.
get_example_dag_bag = cache(parse_example_dag_file)


def get_example_dag(
    dags_dir: Path,
    dag_files: dict[str, list[str]],
    dag_id: str,
    parse_dag_file: Callable[[Path], Any] = get_example_dag_bag,
) -> DAG:
    """Parse only the file that defines ``dag_id`` and return the DAG, failing on any import error."""
    assert dag_id in dag_files, f"{dag_id} is not among the selected example DAGs (TEST_SINGLE_DAG or an ignore list)"
    files = dag_files[dag_id]
    assert len(files) == 1, f"dag id {dag_id} is defined in more than one file: {', '.join(files)}"
    dag_file = files[0]
    dag_bag = parse_dag_file(dags_dir / dag_file)
    assert not dag_bag.import_errors, dag_bag.import_errors
    unexpected = set(dag_bag.dag_ids) - {known for known, known_files in dag_files.items() if dag_file in known_files}
    assert not unexpected, f"{dag_file} defines {sorted(unexpected)}, which the tests cannot find without importing it"
    dag = dag_bag.get_dag(dag_id)
    assert dag is not None, f"{dag_file} did not define {dag_id}"
    return dag


def run_dag(dag: DAG, expected_dag_state: DagRunState = DagRunState.SUCCESS) -> DagRun:
    return test_dag(dag=dag, expected_dag_state=expected_dag_state)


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
    expected_dag_state: DagRunState = DagRunState.SUCCESS,
) -> DagRun:
    dr = None
    if AIRFLOW_VERSION.major >= 3:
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
