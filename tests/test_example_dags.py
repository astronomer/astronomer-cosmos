from __future__ import annotations

import importlib.util
import os
import subprocess
from functools import cache
from pathlib import Path
from unittest.mock import patch

import pytest
from airflow.models.dagbag import DagBag
from airflow.utils.db import create_default_connections
from airflow.utils.session import provide_session
from packaging.version import Version

from cosmos.constants import AIRFLOW_VERSION

from . import utils as test_utils
from .dbt_oss_enabled import dag_files_to_ignore

EXAMPLE_DAGS_DIR = Path(__file__).parent.parent / "dev/dags"
AIRFLOW_IGNORE_FILE = EXAMPLE_DAGS_DIR / ".airflowignore"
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


@provide_session
def get_session(session=None):
    create_default_connections(session=session)
    return session


@pytest.fixture()
def session():
    return get_session()


@cache
def get_dag_bag() -> DagBag:  # noqa: C901
    """Create a DagBag by adding the files that are not supported to .airflowignore"""

    with open(AIRFLOW_IGNORE_FILE, "w+") as file:
        for dagfile in IGNORED_DAG_FILES:
            print(f"Adding {dagfile} to .airflowignore")
            file.writelines([f"{dagfile}\n"])

        # The dbt-oss job only runs the DAGs that are enabled for it (tests/dbt_oss_enabled.py); no-op elsewhere.
        for dagfile in dag_files_to_ignore(EXAMPLE_DAGS_DIR):
            file.writelines([f"{dagfile}\n"])

        if AIRFLOW_VERSION >= Version("3.0.0"):
            file.writelines("example_cosmos_cleanup_dag.py\n")

        if Version("3.0.0") <= AIRFLOW_VERSION < Version("3.1.0"):
            # `dag.test()` on Airflow 3.0 runs the WatcherTrigger inline. The trigger calls
            # `airflow.sdk.execution_time.xcom.XCom.get_one`, which imports `SUPERVISOR_COMMS`
            # from `airflow.sdk.execution_time.task_runner`. That symbol does not exist until
            # Airflow 3.1, so the import fails, `dag.test()` re-queues the deferred task
            # forever, and the integration job hangs until GH Actions kills it. The watcher
            # path works on AF 3.0 in a real triggerer process; this skip only excludes the
            # `dag.test()` exerciser. Drop once we either depend on AF >= 3.1 or rework the
            # trigger's XCom fetch to not need `SUPERVISOR_COMMS`.
            file.writelines("watcher_with_freshness_check.py\n")

    print(".airflowignore contents: ")
    print(AIRFLOW_IGNORE_FILE.read_text())
    db = test_utils.make_dag_bag(EXAMPLE_DAGS_DIR, include_examples=False)
    assert db.dags
    assert not db.import_errors
    return db


def get_dag_bag_single_dag(single_dag: str) -> DagBag:
    """Create a DagBag by adding the files that are not supported to .airflowignore"""
    # add everything to airflow ignore that isn't performance_dag.py
    with open(AIRFLOW_IGNORE_FILE, "w+") as f:
        for file in EXAMPLE_DAGS_DIR.iterdir():
            if file.is_file() and file.suffix == ".py":
                if file.name != single_dag:
                    print(f"Adding {file.name} to .airflowignore")
                    f.write(f"{file.name}\n")
    print(".airflowignore contents: ")
    print(AIRFLOW_IGNORE_FILE.read_text())
    db = test_utils.make_dag_bag(EXAMPLE_DAGS_DIR, include_examples=False)
    assert db.dags
    assert not db.import_errors
    return db


def get_dagbag_depending_on_single_dag() -> DagBag:
    """Return DagBag for a single DAG or for all DAGs, depending on environment variable TEST_SINGLE_DAG"""
    single_dag = os.getenv("TEST_SINGLE_DAG")
    if single_dag:
        dag_bag = get_dag_bag_single_dag(single_dag)
    else:
        dag_bag = get_dag_bag()
    return dag_bag


def get_dag_ids() -> list[str]:
    dag_bag = get_dagbag_depending_on_single_dag()
    return dag_bag.dag_ids


def run_dag(dag_id: str):
    dag_bag = get_dagbag_depending_on_single_dag()
    dag = dag_bag.get_dag(dag_id)
    assert dag
    test_utils.run_dag(dag)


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
@pytest.mark.parametrize("dag_id", get_dag_ids())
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
@pytest.mark.skipif(
    os.getenv("COSMOS_CI_SKIP_AWS_S3_TASKS", "").lower() == "true",
    reason="TEMPORARY: this DAG checks the S3 remote target path, which uses `aws_s3_conn`.",
)
@patch.dict(
    os.environ,
    {"AIRFLOW__COSMOS__ENABLE_SETUP_ASYNC_TASK": "false", "AIRFLOW__COSMOS__ENABLE_TEARDOWN_ASYNC_TASK": "false"},
)
@pytest.mark.integration
def test_async_example_dag_without_setup_task(session, monkeypatch):
    async_dag_id = "simple_dag_async"
    run_dag(async_dag_id)
