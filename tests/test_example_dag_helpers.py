from __future__ import annotations

import warnings
from types import SimpleNamespace

import pytest

from . import utils as test_utils

TIMEOUT_ERROR = "DagBag import timeout for /dags/slow.py after 120.0s."
# How Airflow reports it when tracebacks are on: the source lines first, the exception line last.
TIMEOUT_TRACEBACK = f'Traceback (most recent call last):\n  File "slow.py", line 1\nAirflowTaskTimeout: {TIMEOUT_ERROR}'


def test_example_dag_files_reads_dag_ids_without_importing(tmp_path):
    (tmp_path / "positional.py").write_text('import sys\nsys.exit(1)\nwith DAG("first"):\n    pass\n')
    (tmp_path / "keyword.py").write_text('a = DbtDag(dag_id="second")\nb = models.DAG(dag_id="third")\n')
    (tmp_path / "decorated.py").write_text(
        '@dag\ndef fourth():\n    pass\n\n@dag(dag_id="fifth")\ndef ignored_name():\n    pass\n'
    )
    (tmp_path / "computed.py").write_text('DAG(dag_id=f"{prefix}_dag")\n')
    (tmp_path / "broken.py").write_text("with DAG(\n")
    (tmp_path / "not_utf8.py").write_bytes(b'DAG("\xff")\n')
    (tmp_path / "conditional.py").write_text('if AIRFLOW_V3:\n    DAG("same")\nelse:\n    DAG("same")\n')
    (tmp_path / "skipped.py").write_text('DAG("skipped")\n')

    assert test_utils.example_dag_files(tmp_path, ignored_files=["skipped.py"]) == {
        "broken.py": "broken.py",
        "computed.py": "computed.py",
        "same": "conditional.py",
        "not_utf8.py": "not_utf8.py",
        "fourth": "decorated.py",
        "fifth": "decorated.py",
        "second": "keyword.py",
        "third": "keyword.py",
        "first": "positional.py",
    }

    (tmp_path / "duplicate.py").write_text('DAG("first")\n')
    assert test_utils.example_dag_files(tmp_path)["first"] == "duplicate.py, positional.py"


@pytest.mark.parametrize(
    ("retries", "parse_errors", "expected_parses", "expected_errors"),
    [
        pytest.param("1", [{"a": TIMEOUT_TRACEBACK}, {}], 2, {}, id="timeout-then-success"),
        pytest.param(
            "1", [{"a": TIMEOUT_ERROR}, {"a": TIMEOUT_ERROR}], 2, {"a": TIMEOUT_ERROR}, id="retries-exhausted"
        ),
        pytest.param(
            "1",
            [{"a": TIMEOUT_ERROR, "b": "SyntaxError"}],
            1,
            {"a": TIMEOUT_ERROR, "b": "SyntaxError"},
            id="not-only-timeouts",
        ),
        pytest.param("0", [{"a": TIMEOUT_ERROR}], 1, {"a": TIMEOUT_ERROR}, id="retries-off"),
        pytest.param(
            "1",
            [{"a": f"RuntimeError: {TIMEOUT_ERROR}"}],
            1,
            {"a": f"RuntimeError: {TIMEOUT_ERROR}"},
            id="quoted-in-other-error",
        ),
    ],
)
def test_get_example_dag_bag_retries_only_import_timeouts(
    monkeypatch, tmp_path, retries, parse_errors, expected_parses, expected_errors
):
    parses = iter(parse_errors)
    calls = []

    def fake_make_dag_bag(dag_file, **kwargs):
        calls.append(dag_file)
        return SimpleNamespace(import_errors=next(parses))

    monkeypatch.setenv(test_utils.DAGBAG_IMPORT_TIMEOUT_RETRIES_ENV, retries)
    monkeypatch.setattr(test_utils, "make_dag_bag", fake_make_dag_bag)
    test_utils.get_example_dag_bag.cache_clear()

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")
        dag_bag = test_utils.get_example_dag_bag(tmp_path / "slow.py")
    retry_warnings = [w for w in recorded if "timed out, retrying" in str(w.message)]
    test_utils.get_example_dag_bag(tmp_path / "slow.py")
    test_utils.get_example_dag_bag.cache_clear()

    assert len(calls) == expected_parses
    assert len(retry_warnings) == expected_parses - 1
    assert dag_bag.import_errors == expected_errors


@pytest.mark.parametrize(
    ("dag_files", "message"),
    [
        pytest.param({"literal": "x.py"}, r"x\.py defines \['from_factory'\]", id="dag-the-source-read-missed"),
        pytest.param({"literal": "x.py, y.py"}, r"more than one file: x\.py, y\.py", id="id-in-two-files"),
    ],
)
def test_get_example_dag_fails_when_the_source_read_disagrees(tmp_path, dag_files, message):
    dag_bag = SimpleNamespace(import_errors={}, dag_ids=["literal", "from_factory"], get_dag=lambda dag_id: object())

    with pytest.raises(AssertionError, match=message):
        test_utils.get_example_dag(tmp_path, dag_files, "literal", lambda dag_file: dag_bag)
