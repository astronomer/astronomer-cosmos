from __future__ import annotations

from functools import cache
from pathlib import Path

import pytest

from cosmos.constants import AIRFLOW_VERSION

from . import utils as test_utils
from .dbt_oss_enabled import dag_files_to_ignore

EXAMPLE_DAGS_DIR = Path(__file__).parent.parent / "dev/dags"

IGNORED_DAG_FILES = [
    "performance_dag.py",
    "jaffle_shop_kubernetes.py",
    "jaffle_shop_watcher_kubernetes.py",
    "cosmos_manifest_selectors_example.py",
    "cross_project_dbt_ls_dag.py",
    # cosmos_profile_mapping uses the automatic profile rendering from an Airflow connection,
    # so we can't parse that without live connections
    "cosmos_profile_mapping.py",
]

# See tests/test_example_dags.py for why the limit grows with the parse attempts and uses the thread method.
pytestmark = pytest.mark.timeout(test_utils.example_dag_test_timeout(), method="thread")

# Its own cache, so this module parses each file itself instead of reusing test_example_dags.py's DagBag. Parsing now
# happens at test time, so on Airflow 2, which looks up connections in the DB while parsing, ones created by earlier
# tests are visible.
parse_dag_file = cache(test_utils.parse_example_dag_file)


@cache
def get_dag_files() -> dict[str, list[str]]:
    ignored = [*IGNORED_DAG_FILES, *dag_files_to_ignore(EXAMPLE_DAGS_DIR)]
    if AIRFLOW_VERSION.release[:2] >= (3, 0):
        ignored.append("example_cosmos_cleanup_dag.py")
    dag_files = test_utils.example_dag_files(EXAMPLE_DAGS_DIR, ignored)
    assert dag_files, "No example DAGs selected"
    return dag_files


@pytest.mark.integration
@pytest.mark.parametrize("dag_id", list(get_dag_files()))
def test_parse_dags_without_connections(dag_id: str):
    assert test_utils.get_example_dag(EXAMPLE_DAGS_DIR, get_dag_files(), dag_id, parse_dag_file) is not None
