import json
import os
import shutil
import sys
import tempfile
import types
from enum import Enum
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from unittest.mock import MagicMock, patch

from airflow import DAG
from pendulum import datetime

from cosmos.config import InvocationMode, ProfileConfig
from cosmos.operators.local import DbtRunLocalOperator
from cosmos.operators.watcher import DbtProducerWatcherOperator

sys.modules.pop("dbt.cli.main", None)

from types import SimpleNamespace

import pytest

import cosmos.dbt.runner as dbt_runner
from cosmos.exceptions import CosmosDbtRunError

DBT_PROJECT_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt/jaffle_shop"


@pytest.fixture
def valid_dbt_project_dir():
    """
    Creates a plain dbt project structure, which does not contain logs or target folders.
    """
    tmp_dir = Path(tempfile.mkdtemp())
    source_proj_dir = DBT_PROJECT_PATH
    target_proj_dir = tmp_dir / "jaffle_shop"
    shutil.copytree(source_proj_dir, target_proj_dir)
    shutil.rmtree(target_proj_dir / "logs", ignore_errors=True)
    shutil.rmtree(target_proj_dir / "target", ignore_errors=True)
    yield target_proj_dir

    shutil.rmtree(tmp_dir, ignore_errors=True)  # delete directory


@pytest.fixture
def invalid_dbt_project_dir(valid_dbt_project_dir):
    """
    Create an invalid dbt project dir, that will raise exceptions if attempted to be run.
    """
    file_to_be_deleted = valid_dbt_project_dir / "packages.yml"
    file_to_be_deleted.unlink()

    file_to_be_changed = valid_dbt_project_dir / "models/staging/stg_orders.sql"
    with open(str(file_to_be_changed), "w") as fp:
        fp.writelines("select 1 as id")

    return valid_dbt_project_dir


@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_is_available_is_false():
    assert not dbt_runner.is_available()


@patch("cosmos.dbt.runner.version", return_value="2.0.0rc2")
def test_is_dbt_v2(mock_version):
    assert dbt_runner.is_dbt_v2()
    mock_version.assert_called_once_with("dbt-core")


@patch("cosmos.dbt.runner.version")
def test_is_dbt_v2_is_false_for_dbt_v1(mock_version):
    mock_version.side_effect = ["1.12.6", PackageNotFoundError("dbt-oss"), PackageNotFoundError("dbt")]
    assert not dbt_runner.is_dbt_v2()
    assert mock_version.call_count == 3
    mock_version.assert_called_with("dbt")


@patch("cosmos.dbt.runner.version")
def test_is_dbt_v2_is_false_for_dbt_v3(mock_version):
    mock_version.side_effect = ["3.0.0", PackageNotFoundError("dbt-oss"), PackageNotFoundError("dbt")]
    assert not dbt_runner.is_dbt_v2()
    assert mock_version.call_count == 3
    mock_version.assert_called_with("dbt")


@patch("cosmos.dbt.runner.version")
def test_is_dbt_v2_ignores_invalid_version(mock_version):
    mock_version.side_effect = ["not-a-version", PackageNotFoundError("dbt-oss"), PackageNotFoundError("dbt")]
    assert not dbt_runner.is_dbt_v2()
    assert mock_version.call_count == 3


@patch("cosmos.dbt.runner.version")
def test_is_dbt_v2_with_dbt_core_v1_next_to_dbt_v2(mock_version):
    mock_version.side_effect = ["1.12.6", PackageNotFoundError("dbt-oss"), "2.0.8"]
    assert dbt_runner.is_dbt_v2()
    assert mock_version.call_count == 3


def test_cleanup_dbt_adapters_calls_reset_adapters_and_gc():
    """_cleanup_dbt_adapters calls reset_adapters when available and always runs gc.collect()."""
    factory_mock = MagicMock()
    with (
        patch("cosmos.dbt.runner.gc") as mock_gc,
        patch.dict("sys.modules", {"dbt.adapters.factory": factory_mock}),
    ):
        dbt_runner._cleanup_dbt_adapters()
    factory_mock.reset_adapters.assert_called_once()
    mock_gc.collect.assert_called_once()


def test_cleanup_dbt_adapters_handles_import_error():
    """_cleanup_dbt_adapters does not raise when dbt.adapters.factory is not available."""

    # Use a fake module in sys.modules so the "from dbt.adapters.factory import ..." fails
    # with ImportError without patching builtins.__import__ globally.
    class FakeFactoryModule(types.ModuleType):
        def __getattr__(self, name: str):
            raise ImportError("No module named 'dbt.adapters.factory'")

    fake_factory = FakeFactoryModule("dbt.adapters.factory")
    with (
        patch("cosmos.dbt.runner.gc") as mock_gc,
        patch.dict("sys.modules", {"dbt.adapters.factory": fake_factory}),
    ):
        dbt_runner._cleanup_dbt_adapters()
    mock_gc.collect.assert_called_once()


def test_cleanup_dbt_adapters_handles_reset_exception():
    """_cleanup_dbt_adapters catches exceptions from reset_adapters and still runs gc.collect()."""
    factory_mock = MagicMock()
    factory_mock.reset_adapters.side_effect = RuntimeError("adapter error")
    with (
        patch("cosmos.dbt.runner.gc") as mock_gc,
        patch("cosmos.dbt.runner.logger") as mock_logger,
        patch.dict("sys.modules", {"dbt.adapters.factory": factory_mock}),
    ):
        dbt_runner._cleanup_dbt_adapters()
    mock_gc.collect.assert_called_once()
    mock_logger.debug.assert_called_once_with("Error resetting dbt adapters", exc_info=True)


def test_run_command_calls_cleanup_dbt_adapters():
    """run_command calls _cleanup_dbt_adapters after runner.invoke to release semaphores."""
    fake_result = MagicMock()
    fake_result.success = True
    fake_result.exception = None
    fake_result.result = None

    fake_runner = MagicMock()
    original_argv = sys.argv
    command = ["dbt", "deps"]

    def invoke(cli_args):
        assert sys.argv == command
        assert sys.argv is not command
        sys.argv.append("--from-test")
        return fake_result

    fake_runner.invoke.side_effect = invoke

    def get_runner(*args, **kwargs):
        assert sys.argv is original_argv
        return fake_runner

    mock_logger = MagicMock()

    def info(*args, **kwargs):
        assert sys.argv is original_argv

    mock_logger.info.side_effect = info

    with (
        patch.object(dbt_runner, "get_runner", side_effect=get_runner),
        patch.object(dbt_runner, "_cleanup_dbt_adapters") as mock_cleanup,
        patch.object(dbt_runner, "change_working_directory"),
        patch.object(dbt_runner, "environ"),
        patch.object(dbt_runner, "logger", mock_logger),
    ):
        result = dbt_runner.run_command(
            command=command,
            env={},
            cwd="/tmp/project",
        )
    assert result is fake_result
    assert command == ["dbt", "deps"]
    assert sys.argv is original_argv
    fake_runner.invoke.assert_called_once_with(["deps"])
    mock_cleanup.assert_called_once()


def test_run_command_excludes_dags_folder_from_sys_path():
    """run_command wraps the dbtRunner invoke with exclude_dags_folder_from_sys_path so dbt's
    dbt_* plugin discovery does not import DAG files during in-process parsing/execution.
    See https://github.com/astronomer/astronomer-cosmos/issues/1673"""
    fake_result = MagicMock()
    fake_result.success = True
    fake_result.exception = None
    fake_result.result = None

    fake_runner = MagicMock()
    fake_runner.invoke.return_value = fake_result

    call_order = []

    class TrackingContextManager:
        def __init__(self, label):
            self.label = label

        def __enter__(self):
            call_order.append(f"{self.label}_enter")

        def __exit__(self, *args):
            call_order.append(f"{self.label}_exit")

    def fake_invoke(*args, **kwargs):
        call_order.append("invoke")
        return fake_result

    fake_runner.invoke.side_effect = fake_invoke

    with (
        patch.object(dbt_runner, "get_runner", return_value=fake_runner),
        patch.object(dbt_runner, "_cleanup_dbt_adapters"),
        patch.object(dbt_runner, "change_working_directory", return_value=TrackingContextManager("cwd")),
        patch.object(dbt_runner, "environ"),
        patch.object(dbt_runner, "exclude_dags_folder_from_sys_path", return_value=TrackingContextManager("exclude")),
        patch.object(dbt_runner, "logger"),
    ):
        dbt_runner.run_command(
            command=["dbt", "ls"],
            env={},
            cwd="/tmp/project",
        )

    assert call_order == ["exclude_enter", "cwd_enter", "invoke", "cwd_exit", "exclude_exit"]
    # exclude must enter before the chdir so a relative DAGS_FOLDER resolves against the Airflow
    # process cwd, not the dbt project dir. See https://github.com/astronomer/astronomer-cosmos/issues/1673
    assert call_order.index("exclude_enter") < call_order.index("cwd_enter")


def test_run_command_calls_cleanup_dbt_adapters_when_invoke_raises():
    """run_command calls _cleanup_dbt_adapters even when runner.invoke raises (try/finally)."""
    fake_runner = MagicMock()
    original_argv = sys.argv

    def invoke(cli_args):
        assert sys.argv == ["dbt", "deps"]
        raise RuntimeError("invoke failed")

    fake_runner.invoke.side_effect = invoke

    with (
        patch.object(dbt_runner, "get_runner", return_value=fake_runner),
        patch.object(dbt_runner, "_cleanup_dbt_adapters") as mock_cleanup,
        patch.object(dbt_runner, "change_working_directory"),
        patch.object(dbt_runner, "environ"),
        patch.object(dbt_runner, "logger"),
    ):
        with pytest.raises(RuntimeError, match="invoke failed"):
            dbt_runner.run_command(
                command=["dbt", "deps"],
                env={},
                cwd="/tmp/project",
            )
    assert sys.argv is original_argv
    fake_runner.invoke.assert_called_once_with(["deps"])
    mock_cleanup.assert_called_once()


@pytest.mark.integration
def test_is_available_is_true():
    assert dbt_runner.is_available()


@pytest.mark.integration
def test_get_runner():
    from dbt.cli.main import dbtRunner

    runner = dbt_runner.get_runner()
    assert isinstance(runner, dbtRunner)


@pytest.mark.integration
def test_run_command(valid_dbt_project_dir):
    from dbt.cli.main import dbtRunnerResult

    response = dbt_runner.run_command(command=["dbt", "deps"], env=os.environ, cwd=valid_dbt_project_dir)
    assert isinstance(response, dbtRunnerResult)
    assert response.success
    assert response.exception is None
    assert response.result is None

    assert dbt_runner.handle_exception_if_needed(response) is None


@pytest.mark.skipif(
    dbt_runner.is_dbt_v2(),
    reason="dbt 2 installs the missing dbt_packages itself on dbt ls, so the command does not fail",
)
@pytest.mark.integration
def test_handle_exception_if_needed_after_exception(valid_dbt_project_dir):
    # The following command will fail because we didn't run `dbt deps` in advance
    response = dbt_runner.run_command(command=["dbt", "ls"], env=os.environ, cwd=valid_dbt_project_dir)
    assert not response.success
    assert response.exception

    with pytest.raises(CosmosDbtRunError) as exc_info:
        dbt_runner.handle_exception_if_needed(response)

    err_msg = str(exc_info.value)
    expected1 = "dbt invocation did not complete with unhandled error: Compilation Error"
    assert expected1 in err_msg

    # dbt 1.12 reworded the missing-package Compilation Error. Pick the expected
    # text by installed dbt version, comparing on major.minor: a plain
    # Version("1.11.0")/Version("1.12.0") boundary is unstable here — it would
    # exclude 1.11.x patches (1.11.11 > 1.11.0) and misclassify 1.12 pre-releases
    # (PEP 440 sorts 1.12.0b2 < 1.12.0).
    from tests.utils import get_dbt_version

    installed_dbt_version = get_dbt_version()
    if (installed_dbt_version.major, installed_dbt_version.minor) <= (1, 11):
        expected2 = "dbt found 1 package(s) specified in packages.yml, but only 0 package(s) installed"
    else:
        expected2 = "dbt expects 1 package(s) based on packages specified in packages.yml, but found only 0 package(s) installed in dbt_packages"
    assert expected2 in err_msg


@pytest.mark.integration
def test_handle_exception_if_needed_after_exception_invalid_project_file(valid_dbt_project_dir):
    """Same path as above, with a failure that dbt 1.x and dbt 2 both raise: ``dbt_project.yml`` is not valid YAML.

    It checks that the exception becomes a CosmosDbtRunError, not the missing-packages message.
    """
    (valid_dbt_project_dir / "dbt_project.yml").write_text("name: [broken\n")

    response = dbt_runner.run_command(command=["dbt", "ls"], env=os.environ, cwd=valid_dbt_project_dir)
    assert not response.success
    assert response.exception

    with pytest.raises(CosmosDbtRunError) as exc_info:
        dbt_runner.handle_exception_if_needed(response)

    assert "dbt invocation did not complete with unhandled error:" in str(exc_info.value)


@pytest.mark.integration
def test_handle_exception_if_needed_after_error(invalid_dbt_project_dir):
    # The following command fails, but has no exceptions - only results
    response = dbt_runner.run_command(command=["dbt", "run"], env=os.environ, cwd=invalid_dbt_project_dir)
    assert not response.success
    assert response.exception is None
    assert response.result

    with pytest.raises(CosmosDbtRunError) as exc_info:
        dbt_runner.handle_exception_if_needed(response)

    err_msg = str(exc_info.value)
    expected1 = "dbt invocation completed with errors:"
    assert expected1 in err_msg


def _failed_result(*results):
    """A dbtRunnerResult of a failed command with no exception, as ``dbtRunner`` returns it for node errors."""
    return SimpleNamespace(success=False, exception=None, result=SimpleNamespace(results=list(results)))


def _node_result(unique_id, status, message):
    return SimpleNamespace(status=status, message=message, unique_id=unique_id)


@patch("cosmos.dbt.runner.is_dbt_v2", return_value=True)
def test_handle_exception_if_needed_dbt_2_failure_on_every_node_is_reported_once(mock_is_dbt_v2):
    """dbt-oss 2.0.8 returns 37 results, all ``Compilation Error``, for a failing ``run-operation`` macro."""
    unique_ids = ["exposure.jaffle_shop.weekly_metrics"] + [f"model.jaffle_shop.model_{i}" for i in range(36)]
    response = _failed_result(*(_node_result(unique_id, "error", "Compilation Error") for unique_id in unique_ids))

    with pytest.raises(CosmosDbtRunError) as exc_info:
        dbt_runner.handle_exception_if_needed(response)

    assert str(exc_info.value) == (
        'dbt invocation completed with errors: all 37 nodes reported "Compilation Error". '
        "dbt 2 reports a failure that is not tied to one node (for example the error of a run-operation macro) "
        "on every node: see the dbt output above for the cause."
    )


@patch("cosmos.dbt.runner.is_dbt_v2", return_value=True)
@pytest.mark.parametrize(
    "results, expected_message",
    [
        pytest.param(
            [
                _node_result("model.p.a", "error", "Database Error in model a"),
                _node_result("model.p.b", "error", "Database Error in model b"),
            ],
            "dbt invocation completed with errors: model.p.a: Database Error in model a\n"
            "model.p.b: Database Error in model b",
            id="different_messages",
        ),
        pytest.param(
            [
                _node_result("model.p.a", "error", "Compilation Error"),
                _node_result("model.p.b", "success", "Succeeded"),
            ],
            "dbt invocation completed with errors: model.p.a: Compilation Error",
            id="not_every_node_failed",
        ),
        pytest.param(
            [_node_result("model.p.a", "error", "Compilation Error")],
            "dbt invocation completed with errors: model.p.a: Compilation Error",
            id="single_node",
        ),
        pytest.param(
            # What dbt-oss 2.0.8 returns for ``dbt test`` when two tests each return a row.
            [_node_result("test.p.fail_a", "fail", "Error"), _node_result("test.p.fail_b", "fail", "Error")],
            "dbt invocation completed with errors: test.p.fail_a: Error\ntest.p.fail_b: Error",
            id="failing_tests_with_the_same_message",
        ),
        pytest.param(
            [
                _node_result("model.p.a", "error", "permission denied"),
                _node_result("model.p.b", "error", "permission denied"),
            ],
            "dbt invocation completed with errors: model.p.a: permission denied\nmodel.p.b: permission denied",
            id="every_node_with_another_same_message",
        ),
    ],
)
def test_handle_exception_if_needed_dbt_2_lists_the_nodes_otherwise(mock_is_dbt_v2, results, expected_message):
    with pytest.raises(CosmosDbtRunError) as exc_info:
        dbt_runner.handle_exception_if_needed(_failed_result(*results))

    assert str(exc_info.value) == expected_message


@patch("cosmos.dbt.runner.is_dbt_v2", return_value=False)
def test_handle_exception_if_needed_dbt_1_keeps_listing_nodes_with_the_same_message(mock_is_dbt_v2):
    """On dbt 1 five models can fail for the same reason, and the user needs to know which."""
    response = _failed_result(*(_node_result(f"model.p.m{i}", "error", "permission denied") for i in range(2)))

    with pytest.raises(CosmosDbtRunError) as exc_info:
        dbt_runner.handle_exception_if_needed(response)

    assert str(exc_info.value) == (
        "dbt invocation completed with errors: model.p.m0: permission denied\nmodel.p.m1: permission denied"
    )


@pytest.mark.integration
def test_dbt_runner_caching_and_callbacks(valid_dbt_project_dir):
    """Test that:
    1. DbtRunLocalOperator uses cached runner (no callbacks)
    2. DbtProducerWatcherOperator creates new runner with callbacks
    """
    # Track dbtRunner instances
    instances = []

    class _MockTI:
        """Mock TaskInstance with required attributes."""

        def __init__(self):
            self.openlineage_events_completes = []
            self.store = {}
            self.dag_id = "test_dag"
            self.task_id = "test_task"

        def xcom_push(self, key, value, **_):
            self.store[key] = value

    class _FakeResult:
        """Mock dbtRunnerResult."""

        def __init__(self):
            self.success = True
            self.result = None

    class _FakeRunner:
        """Mock dbtRunner that tracks instances."""

        def __init__(self, callbacks=None):
            self.callbacks = callbacks or []
            instances.append(self)

        def invoke(self, *args):
            return _FakeResult()

    # Create mock context with task_instance
    mock_ti = _MockTI()
    mock_context = {
        "ti": mock_ti,
        "task_instance": mock_ti,
        "run_id": "test_run",
    }

    mock_profile = ProfileConfig(
        profile_name="test", target_name="test", profiles_yml_filepath=str(valid_dbt_project_dir / "profiles.yml")
    )

    with DAG(
        "test_dag",
        start_date=datetime(2025, 1, 1),
        schedule=None,
    ) as dag:
        with (
            patch.dict(
                sys.modules,
                {
                    "dbt": type("dbt", (), {}),
                    "dbt.cli": type("dbt.cli", (), {}),
                    "dbt.cli.main": type("dbt.cli.main", (), {"dbtRunner": _FakeRunner}),
                    "dbt.version": type("dbt.version", (), {"__version__": "1.9.0"}),
                },
            ),
            patch(
                "cosmos.operators.local.DbtLocalBaseOperator.build_cmd",
                return_value=(["dbt", "run"], {}),
            ),
            patch("cosmos.operators.local.AbstractDbtLocalBase._handle_post_execution"),
        ):
            # First operator - DbtRunLocalOperator should use cached runner
            op1 = DbtRunLocalOperator(
                task_id="dbt_run",
                project_dir=str(valid_dbt_project_dir),
                profile_config=mock_profile,
                install_deps=False,
            )
            mock_context["dag"] = dag
            op1.execute(context=mock_context)

            # Second operator - DbtProducerWatcherOperator should create new runner with callback
            op2 = DbtProducerWatcherOperator(
                task_id="dbt_watch",
                project_dir=str(valid_dbt_project_dir),
                profile_config=mock_profile,
                install_deps=False,
            )
            op2.invocation_mode = InvocationMode.DBT_RUNNER

            with (
                patch("cosmos.operators._watcher.xcom._persist_backup"),
                patch("airflow.models.Variable"),
            ):
                op2.execute(context=mock_context)

            # Verify:
            # 1. We have two dbt Runner instances (cached + new with callbacks)
            assert len(instances) == 2
            # 2. First instance (cached) has no callbacks
            assert not instances[0].callbacks
            # 3. Second instance has one callback
            assert len(instances[1].callbacks) == 1


def test_extract_message_by_status_falls_back_to_unique_id_without_node():
    entry = SimpleNamespace(status="error", unique_id="macro.probe.boom", message=None)
    result = SimpleNamespace(result=SimpleNamespace(results=[entry]))

    names, messages = dbt_runner.extract_message_by_status(result, ["error"])

    assert names == ["macro.probe.boom"]
    assert messages == ["None"]


def test_extract_message_by_status_still_prefers_node_name():
    entry = SimpleNamespace(status="error", node=SimpleNamespace(name="my_model"), message="boom")
    result = SimpleNamespace(result=SimpleNamespace(results=[entry]))

    names, messages = dbt_runner.extract_message_by_status(result, ["error"])

    assert names == ["my_model"]
    assert messages == ["boom"]


class _DbtOssFreshnessStatus(str, Enum):
    """Mirrors dbt-oss, which reports a source freshness warning as ``<FreshnessStatus.WARN: 'Warn'>``."""

    WARN = "Warn"


def test_extract_message_by_status_matches_the_warn_status_in_any_case():
    results = [
        SimpleNamespace(status=_DbtOssFreshnessStatus.WARN, unique_id="source.p.s.a"),
        SimpleNamespace(status="warn", node=SimpleNamespace(name="test_b"), message="warned"),
        SimpleNamespace(status="pass", node=SimpleNamespace(name="test_c"), message=None),
    ]
    result = SimpleNamespace(result=SimpleNamespace(results=results))

    names, messages = dbt_runner.extract_message_by_status(result)

    assert names == ["source.p.s.a", "test_b"]
    assert messages == ["warn", "warned"]


def test_extract_message_by_status_handles_results_without_a_message():
    # dbt-oss source freshness results (``FreshnessResultsNode``) carry a status and a ``unique_id``, but no ``node``
    # and no ``message``.
    freshness = SimpleNamespace(status=_DbtOssFreshnessStatus.WARN, unique_id="source.p.s.a")
    result = SimpleNamespace(result=SimpleNamespace(results=[freshness]))

    names, messages = dbt_runner.extract_message_by_status(result)

    assert names == ["source.p.s.a"]
    assert messages == ["warn"]


def test_extract_message_by_status_matches_the_levels_in_any_case():
    results = [
        SimpleNamespace(status="error", node=SimpleNamespace(name="model_a"), message="boom"),
        SimpleNamespace(status="Runtime Error", node=SimpleNamespace(name="model_b"), message="bad"),
        SimpleNamespace(status="success", node=SimpleNamespace(name="model_c"), message=None),
    ]
    result = SimpleNamespace(result=SimpleNamespace(results=results))

    names, _ = dbt_runner.extract_message_by_status(result, ["Error", "Fail", "runtime error"])

    assert names == ["model_a", "model_b"]


def test_parse_number_of_warnings_counts_the_warn_status_in_any_case():
    statuses = [_DbtOssFreshnessStatus.WARN, "warn", "pass", "error"]
    result = SimpleNamespace(result=SimpleNamespace(results=[SimpleNamespace(status=s) for s in statuses]))

    assert dbt_runner.parse_number_of_warnings(result) == 2


def _dbt_event(event_class: str, **kwargs):
    """Build a real dbt ``EventMsg``.

    The collector goes through dbt's protobuf event shape, so a hand-rolled stand-in would not
    exercise the path that actually breaks when dbt changes its event fields.
    """
    # dbt 2 ships neither ``dbt.events`` nor ``dbt_common``, and its ``dbtRunner`` has no event callbacks.
    dbt_event_types = pytest.importorskip("dbt.events.types", reason="dbt 2 has no Python event types")
    from dbt_common.events.base_types import msg_from_base_event

    return msg_from_base_event(getattr(dbt_event_types, event_class)(**kwargs))


def _run_operation_runner(event, fake_result, seen):
    def fake_get_runner(callbacks=None):
        seen.append(callbacks)
        runner = MagicMock()

        def invoke(cli_args):
            for callback in callbacks or []:
                callback(event)
            return fake_result

        runner.invoke.side_effect = invoke
        return runner

    return fake_get_runner


def _patched_run_command(fake_get_runner, command):
    with (
        patch.object(dbt_runner, "get_runner", side_effect=fake_get_runner),
        patch.object(dbt_runner, "_cleanup_dbt_adapters"),
        patch.object(dbt_runner, "change_working_directory"),
        patch.object(dbt_runner, "environ"),
        patch.object(dbt_runner, "logger") as mock_logger,
    ):
        return dbt_runner.run_command(command=command, env={}, cwd="/tmp/project"), mock_logger


def test_run_command_fills_run_operation_message_from_macro_error_event():
    """dbt < 1.12 leaves message unset, so the macro error is only available as an event."""
    entry = SimpleNamespace(status="error", unique_id="macro.probe.boom", message=None)
    fake_result = SimpleNamespace(success=False, exception=None, result=SimpleNamespace(results=[entry]))
    event = _dbt_event("RunningOperationCaughtError", exc="Database Error in boom")

    _patched_run_command(_run_operation_runner(event, fake_result, []), ["dbt", "run-operation", "boom"])

    # dbt < 1.12 prefixes the event text ("Encountered an error while running operation: ..."),
    # so assert the macro error is carried rather than pinning dbt's own wording.
    assert "Database Error in boom" in entry.message


def test_run_command_keeps_run_operation_message_set_by_dbt():
    """On dbt >= 1.12 the message is already populated and must not be overwritten."""
    entry = SimpleNamespace(status="error", unique_id="macro.probe.boom", message="Database Error in boom")
    fake_result = SimpleNamespace(success=False, exception=None, result=SimpleNamespace(results=[entry]))
    event = _dbt_event("RunningOperationUncaughtError", exc="event text")

    _, mock_logger = _patched_run_command(
        _run_operation_runner(event, fake_result, []), ["dbt", "run-operation", "boom"]
    )

    assert entry.message == "Database Error in boom"
    assert mock_logger.debug.call_count == 0


def test_run_command_ignores_unrelated_events():
    entry = SimpleNamespace(status="error", unique_id="macro.probe.boom", message=None)
    fake_result = SimpleNamespace(success=False, exception=None, result=SimpleNamespace(results=[entry]))
    event = _dbt_event("MainReportVersion", version="1.9.0", log_version=3)

    _, mock_logger = _patched_run_command(
        _run_operation_runner(event, fake_result, []), ["dbt", "run-operation", "boom"]
    )

    assert entry.message is None
    # Without this the test also passes when the event was never read at all.
    assert mock_logger.debug.call_count == 0


def test_run_command_registers_macro_collector_only_for_run_operation():
    fake_result = SimpleNamespace(success=True, exception=None, result=None)
    seen = []
    event = _dbt_event("MainReportVersion", version="1.9.0", log_version=3)
    fake_get_runner = _run_operation_runner(event, fake_result, seen)

    _patched_run_command(fake_get_runner, ["dbt", "run"])
    _patched_run_command(fake_get_runner, ["dbt", "run-operation", "boom"])

    assert seen[0] is None
    assert len(seen[1]) == 1


def test_run_command_fills_message_when_flags_surround_run_operation():
    """build_cmd puts flags on both sides of the subcommand, so position tells nothing."""
    entry = SimpleNamespace(status="error", unique_id="macro.probe.boom", message=None)
    fake_result = SimpleNamespace(success=False, exception=None, result=SimpleNamespace(results=[entry]))
    event = _dbt_event("RunningOperationCaughtError", exc="Database Error in boom")

    _patched_run_command(
        _run_operation_runner(event, fake_result, []),
        ["dbt", "--log-level", "debug", "run-operation", "boom", "--vars", "{}", "--quiet"],
    )

    assert "Database Error in boom" in entry.message


@patch.object(dbt_runner, "is_dbt_v2", return_value=True)
def test_run_command_registers_no_callbacks_for_run_operation_on_dbt_2(mock_is_dbt_v2):
    """dbt 2's ``dbtRunner`` raises ``NotImplementedError`` when given ``callbacks=``."""
    fake_result = SimpleNamespace(success=True, exception=None, result=SimpleNamespace(results=[]))
    seen = []

    _patched_run_command(_run_operation_runner(None, fake_result, seen), ["dbt", "run-operation", "boom"])

    assert seen == [None]


def test_dbt_event_to_json_exposes_the_event_info_fields():
    """Both invocation modes read ``info.name``/``info.msg``, so keep those names locked."""
    event = _dbt_event("RunningOperationCaughtError", exc="Database Error in boom")

    info = json.loads(dbt_runner.dbt_event_to_json(event))["info"]

    assert info["name"] == "RunningOperationCaughtError"
    assert "Database Error in boom" in info["msg"]


def test_fill_missing_messages_logs_when_there_is_nowhere_to_attach():
    """A dbt result without ``results`` must surface as a debug log, never as an exception."""
    result = SimpleNamespace(result=SimpleNamespace())

    with patch.object(dbt_runner, "logger") as mock_logger:
        dbt_runner._fill_missing_messages(result, ["Database Error in boom"])

    assert mock_logger.debug.call_count == 1


def test_run_command_swallows_a_failure_to_read_a_dbt_event():
    """A collector that raises would reach dbt as GenericExceptionOnRun, hiding the real error."""
    entry = SimpleNamespace(status="error", unique_id="macro.probe.boom", message=None)
    fake_result = SimpleNamespace(success=False, exception=None, result=SimpleNamespace(results=[entry]))
    event = _dbt_event("RunningOperationCaughtError", exc="Database Error in boom")

    with patch.object(dbt_runner, "dbt_event_to_json", side_effect=RuntimeError("unreadable event")):
        _, mock_logger = _patched_run_command(
            _run_operation_runner(event, fake_result, []), ["dbt", "run-operation", "boom"]
        )

    assert entry.message is None
    assert mock_logger.debug.call_count == 1
