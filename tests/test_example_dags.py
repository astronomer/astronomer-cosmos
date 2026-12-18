from __future__ import annotations

import importlib.util
import os
import subprocess
from functools import cache
from pathlib import Path
from unittest.mock import patch

import pytest
from airflow.utils.db import create_default_connections
from airflow.utils.session import provide_session
from packaging.version import Version

from cosmos.constants import AIRFLOW_VERSION

from . import utils as test_utils
from .dbt_oss_enabled import dag_files_to_ignore

EXAMPLE_DAGS_DIR = Path(__file__).parent.parent / "dev/dags"
KUBERNETES_DAGS = ["jaffle_shop_kubernetes", "jaffle_shop_watcher_kubernetes"]
# DAGs whose source tables must be seeded first; run via the dedicated tests below.
DAGS_WITH_SEED_DEPENDENCY = ["watcher_source_rendering_dag", "source_pruning_dag"]
# DAGs whose source freshness check reads altered_jaffle_shop's raw_orders and can run before the DAG's own seed task.
DAGS_NEEDING_SEEDED_ALTERED_JAFFLE_SHOP = {"example_watcher_with_freshness", "source_rendering_dag"}
IGNORED_DAG_FILES = [
    "performance_dag.py",
    "jaffle_shop_kubernetes.py",
    "jaffle_shop_watcher_kubernetes.py",
    "example_databricks_metric_view.py",
    "example_snowflake_semantic_view.py",
]

# cross_project_manifest_dag.py, cross_project_dbt_ls_dag.py, and
# cross_project_bidirectional_dag.py exercise dbt-loom cross-project references and
# need dbt-loom installed. When it isn't, the dedicated Run-Integration-Tests-dbt-Loom
# CI job covers these DAGs instead.
if importlib.util.find_spec("dbt_loom") is None:
    IGNORED_DAG_FILES.append("cross_project_manifest_dag.py")
    IGNORED_DAG_FILES.append("cross_project_dbt_ls_dag.py")
    IGNORED_DAG_FILES.append("cross_project_bidirectional_dag.py")

# A test may parse its DAG file, so its limit covers every parse attempt plus the DAG run. The thread method ends the
# whole pytest process on overrun, which is why the limit must not be too tight. Signal would not work: the DagBag
# import timeout uses SIGALRM too and cancels pytest-timeout's alarm.
pytestmark = pytest.mark.timeout(test_utils.example_dag_test_timeout(), method="thread")


@provide_session
def get_session(session=None):
    create_default_connections(session=session)
    return session


@pytest.fixture()
def session():
    return get_session()


def get_ignored_dag_files() -> list[str]:
    """Example DAG files these tests skip on this Airflow version and job, unless ``TEST_SINGLE_DAG`` is set."""
    ignored = [*IGNORED_DAG_FILES, *dag_files_to_ignore(EXAMPLE_DAGS_DIR)]
    # Compare release tuples, so a pre-release counts as its final release (PEP 440 sorts 3.1.0rc1 below 3.1.0).
    if AIRFLOW_VERSION.release[:2] >= (3, 0):
        ignored.append("example_cosmos_cleanup_dag.py")
    if (3, 0) <= AIRFLOW_VERSION.release[:2] < (3, 1):
        # dag.test() runs the WatcherTrigger inline, and its XCom fetch needs SUPERVISOR_COMMS, which dag.test() on
        # Airflow 3.0 does not set, so the deferred task re-queues forever. Drop once the floor is Airflow 3.1.
        ignored.append("watcher_with_freshness_check.py")
    return ignored


@cache
def get_dag_files() -> dict[str, str]:
    """Map each dag id under test to its file: only ``TEST_SINGLE_DAG``'s file when set, else all not ignored."""
    single_dag = os.getenv("TEST_SINGLE_DAG")
    if single_dag:
        ignored = [path.name for path in EXAMPLE_DAGS_DIR.glob("*.py") if path.name != single_dag]
    else:
        ignored = get_ignored_dag_files()
    dag_files = test_utils.example_dag_files(EXAMPLE_DAGS_DIR, ignored)
    assert dag_files, f"No example DAGs selected (TEST_SINGLE_DAG={single_dag!r})"
    return dag_files


def run_dag(dag_id: str):
    test_utils.run_dag(test_utils.get_example_dag(EXAMPLE_DAGS_DIR, get_dag_files(), dag_id))


@pytest.fixture()
def seeded_altered_jaffle_shop():
    """Seed altered_jaffle_shop so the raw_orders source-freshness check of the DAGs in
    DAGS_NEEDING_SEEDED_ALTERED_JAFFLE_SHOP has its table regardless of task order. dbt deps first: the project depends
    on dbt_utils. This runs in every workflow that runs ``test_example_dag`` (an extra ``dbt deps`` and ``dbt seed``).
    """
    project_dir = EXAMPLE_DAGS_DIR / "dbt" / "altered_jaffle_shop"
    dbt_args = ["--project-dir", str(project_dir), "--profiles-dir", str(project_dir)]
    # cwd: dbt-oss resolves the seed files (seeds/raw_orders.csv) from the working directory, not from --project-dir.
    subprocess.run(["dbt", "deps", *dbt_args], check=True, cwd=project_dir)
    subprocess.run(["dbt", "seed", "--full-refresh", *dbt_args], check=True, cwd=project_dir)


@pytest.mark.integration
@pytest.mark.parametrize("dag_id", list(get_dag_files()))
def test_example_dag(session, request, dag_id: str):
    if dag_id in KUBERNETES_DAGS or dag_id in DAGS_WITH_SEED_DEPENDENCY:
        return
    if dag_id in DAGS_NEEDING_SEEDED_ALTERED_JAFFLE_SHOP:
        request.getfixturevalue("seeded_altered_jaffle_shop")
    run_dag(dag_id)


@pytest.mark.integration
def test_watcher_source_rendering_dag(session, seeded_altered_jaffle_shop):
    """Run source_rendering_dag first to load seeds, then watcher_source_rendering_dag.

    Seeded by the fixture so the raw_orders source-freshness check is order-independent.
    """
    run_dag("source_rendering_dag")
    run_dag("watcher_source_rendering_dag")


@pytest.mark.integration
def test_source_pruning_dag(session, seeded_altered_jaffle_shop):
    """Seeded by the fixture so the raw_orders source-freshness check is order-independent."""
    run_dag("source_pruning_dag")


@pytest.mark.skipif(
    AIRFLOW_VERSION >= Version("3.1.0"),
    reason="https://github.com/astronomer/astronomer-cosmos/issues/2045",
)
@patch.dict(
    os.environ,
    {"AIRFLOW__COSMOS__ENABLE_SETUP_ASYNC_TASK": "false", "AIRFLOW__COSMOS__ENABLE_TEARDOWN_ASYNC_TASK": "false"},
)
@pytest.mark.integration
def test_async_example_dag_without_setup_task(session, monkeypatch):
    async_dag_id = "simple_dag_async"
    run_dag(async_dag_id)
