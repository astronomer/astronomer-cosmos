import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import kubernetes.client as k8s
import pytest
from airflow.models import DAG

try:
    from airflow.sdk.definitions.context import Context
except ImportError:
    from airflow.utils.context import Context

from pendulum import datetime

from cosmos import ExecutionConfig, ExecutionMode, ProfileConfig, ProjectConfig
from cosmos.airflow.task_group import DbtTaskGroup
from cosmos.constants import InvocationMode
from cosmos.operators._k8s_common import DbtTestWarningHandler
from cosmos.operators.kubernetes import (
    DbtBuildKubernetesOperator,
    DbtCloneKubernetesOperator,
    DbtDocsKubernetesOperator,
    DbtDocsS3KubernetesOperator,
    DbtKubernetesBaseOperator,
    DbtLSKubernetesOperator,
    DbtRunKubernetesOperator,
    DbtRunOperationKubernetesOperator,
    DbtSeedKubernetesOperator,
    DbtSnapshotKubernetesOperator,
    DbtSourceKubernetesOperator,
    DbtTestKubernetesOperator,
)
from cosmos.profiles import PostgresUserPasswordProfileMapping
from tests.conftest import make_task_instance

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=MagicMock(),
)


@pytest.fixture()
def mock_kubernetes_execute():
    with patch("cosmos.operators.kubernetes.KubernetesPodOperator.execute") as mock_execute:
        yield mock_execute


@pytest.fixture()
def fake_kubernetes_execute_pod_completion():
    def execute(self, *args, **kwargs):
        if isinstance(self.callbacks, list):
            for callback in self.callbacks:
                callback.on_pod_completion(pod="pod")
        else:
            self.callbacks.on_pod_completion(pod="pod")

    with patch("cosmos.operators.kubernetes.KubernetesPodOperator.execute", new=execute) as mock_execute:
        yield mock_execute


@pytest.fixture()
def base_operator(mock_kubernetes_execute):
    from cosmos.operators.kubernetes import DbtKubernetesBaseOperator

    class ConcreteDbtKubernetesBaseOperator(DbtKubernetesBaseOperator):
        base_cmd = ["cmd"]

    return ConcreteDbtKubernetesBaseOperator


@pytest.fixture
def kubernetes_pod_operator_callback():
    try:
        from airflow.providers.cncf.kubernetes.callbacks import KubernetesPodOperatorCallback

        return KubernetesPodOperatorCallback
    except ImportError:
        pytest.skip("Skipping: airflow.providers.cncf.kubernetes.callbacks not available")


def test_dbt_kubernetes_operator_add_global_flags(base_operator) -> None:
    dbt_kube_operator = base_operator(
        conn_id="my_airflow_connection",
        task_id="my-task",
        image="my_image",
        project_dir="my/dir",
        vars={
            "start_time": "{{ data_interval_start.strftime('%Y%m%d%H%M%S') }}",
            "end_time": "{{ data_interval_end.strftime('%Y%m%d%H%M%S') }}",
        },
        no_version_check=True,
    )
    assert dbt_kube_operator.add_global_flags() == [
        "--vars",
        "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
        "--no-version-check",
    ]


@patch("cosmos.operators.kubernetes.DbtKubernetesBaseOperator.build_kube_args")
def test_dbt_kubernetes_operator_execute(mock_build_kube_args, base_operator, mock_kubernetes_execute):
    """Tests that the execute method call results in both the build_kube_args method and the kubernetes execute method being called."""
    operator = base_operator(
        conn_id="my_airflow_connection",
        task_id="my-task",
        image="my_image",
        project_dir="my/dir",
    )
    operator.execute(context={})
    # Assert that the build_kube_args method was called in the execution
    mock_build_kube_args.assert_called_once()
    # Assert that the kubernetes execute method was called in the execution
    mock_kubernetes_execute.assert_called_once()
    assert mock_kubernetes_execute.call_args.args[-1] == {}


@patch("cosmos.operators.kubernetes.KubernetesPodOperator.execute")
def test_build_and_run_cmd_invokes_interceptors(mock_kube_execute, base_operator):
    """
    Test that build_and_run_cmd calls interceptors before build_kube_args and that modified vars/env are used.
    """
    context = {"run_id": "test_run", "data_interval_start": MagicMock(), "data_interval_end": MagicMock()}
    interceptor_mock = MagicMock()

    def interceptor_modify_vars_and_env(ctx, task):
        interceptor_mock(ctx, task)
        task.vars = {"new_var": "new_var_value"}
        task.env = {"NEW_ENV_VAR": "new_env_var_value"}

    operator = base_operator(
        conn_id="my_airflow_connection",
        task_id="my-task",
        image="my_image",
        project_dir="my/dir",
        vars=None,
        env=None,
        interceptors=[interceptor_modify_vars_and_env],
    )

    operator.build_and_run_cmd(context=context)

    interceptor_mock.assert_called_once_with(context, operator)
    assert operator.vars == {"new_var": "new_var_value"}
    assert operator.env == {"NEW_ENV_VAR": "new_env_var_value"}

    assert "--vars" in operator.arguments
    vars_idx = operator.arguments.index("--vars")
    assert "new_var: new_var_value" in operator.arguments[vars_idx + 1]
    assert any(
        getattr(e, "name", None) == "NEW_ENV_VAR" and getattr(e, "value", None) == "new_env_var_value"
        for e in operator.env_vars
    )


@patch("cosmos.operators.base.context_to_airflow_vars")
def test_dbt_kubernetes_operator_get_env(p_context_to_airflow_vars: MagicMock, base_operator) -> None:
    """
    If an end user passes in a
    """
    dbt_kube_operator = base_operator(
        conn_id="my_airflow_connection", task_id="my-task", image="my_image", project_dir="my/dir", append_env=False
    )
    dbt_kube_operator.env = {
        "start_date": "20220101",
        "end_date": "20220102",
        "some_path": Path(__file__),
        "retries": 3,
        ("tuple", "key"): "some_value",
    }
    p_context_to_airflow_vars.return_value = {"START_DATE": "2023-02-15 12:30:00"}
    env = dbt_kube_operator.get_env(
        Context(execution_date=datetime(2023, 2, 15, 12, 30)),
    )
    expected_env = {
        "start_date": "20220101",
        "end_date": "20220102",
        "some_path": Path(__file__),
        "START_DATE": "2023-02-15 12:30:00",
    }
    assert env == expected_env


base_kwargs = {
    "conn_id": "my_airflow_connection",
    "task_id": "my-task",
    "image": "my_image",
    "project_dir": "my/dir",
    "vars": {
        "start_time": "{{ data_interval_start.strftime('%Y%m%d%H%M%S') }}",
        "end_time": "{{ data_interval_end.strftime('%Y%m%d%H%M%S') }}",
    },
    "no_version_check": True,
}

result_map = {
    ("ls",): DbtLSKubernetesOperator(**base_kwargs),
    ("run",): DbtRunKubernetesOperator(**base_kwargs),
    ("test",): DbtTestKubernetesOperator(**base_kwargs),
    ("build",): DbtBuildKubernetesOperator(**base_kwargs),
    ("seed",): DbtSeedKubernetesOperator(**base_kwargs),
    ("clone",): DbtCloneKubernetesOperator(**base_kwargs),
    ("source", "freshness"): DbtSourceKubernetesOperator(**base_kwargs),
}


def test_dbt_kubernetes_build_command():
    """
    Since we know that the KubernetesOperator is tested, we can just test that the
    command is built correctly and added to the "arguments" parameter.
    """
    for command_name, command_operator in result_map.items():
        command_operator.build_kube_args(context=MagicMock(), cmd_flags=MagicMock())
        assert command_operator.cmds == []
        assert command_operator.arguments == [
            "dbt",
            *command_name,
            "--vars",
            "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
            "--no-version-check",
            "--project-dir",
            "my/dir",
        ]


def test_dbt_kubernetes_build_command_with_explicit_cmds():
    """
    If the user has explicitly set ``cmds`` on the operator, build_kube_args should honor that by
    splitting the executable from the rest of the arguments, instead of leaving ``cmds`` untouched.
    """
    operator = DbtLSKubernetesOperator(cmds=["dbt"], **base_kwargs)
    operator.build_kube_args(context=MagicMock(), cmd_flags=MagicMock())
    assert operator.cmds == ["dbt"]
    assert operator.arguments == [
        "ls",
        "--vars",
        "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
        "--no-version-check",
        "--project-dir",
        "my/dir",
    ]


def test_dbt_kubernetes_build_command_preserves_custom_cmds():
    """
    A user-supplied wrapper ``cmds`` must be preserved unchanged, with the full dbt command
    (including the ``dbt`` executable) passed as ``arguments`` for the wrapper to invoke
    (regression for #2889).
    """
    operator = DbtLSKubernetesOperator(cmds=["/custom-entrypoint.sh"], **base_kwargs)
    operator.build_kube_args(context=MagicMock(), cmd_flags=MagicMock())
    assert operator.cmds == ["/custom-entrypoint.sh"]
    assert operator.arguments == [
        "dbt",
        "ls",
        "--vars",
        "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
        "--no-version-check",
        "--project-dir",
        "my/dir",
    ]


def test_dbt_test_kubernetes_operator_constructor(kubernetes_pod_operator_callback):
    test_operator = DbtTestKubernetesOperator(on_warning_callback=(lambda *args, **kwargs: None), **base_kwargs)
    if isinstance(test_operator.callbacks, list):
        assert any([isinstance(cb, kubernetes_pod_operator_callback) for cb in test_operator.callbacks])
    else:
        assert isinstance(test_operator.callbacks, kubernetes_pod_operator_callback)


def test_dbt_source_kubernetes_operator_constructor(kubernetes_pod_operator_callback):
    test_operator = DbtSourceKubernetesOperator(on_warning_callback=(lambda *args, **kwargs: None), **base_kwargs)
    if isinstance(test_operator.callbacks, list):
        assert any([isinstance(cb, kubernetes_pod_operator_callback) for cb in test_operator.callbacks])
    else:
        assert isinstance(test_operator.callbacks, kubernetes_pod_operator_callback)


class FakePodManager:
    def __init__(self, log_string):
        self.log_string = log_string

    def read_pod_logs(self, pod, container):
        assert pod == "pod"
        assert container == "base"
        return (log.encode("utf-8") for log in self.log_string.split("\n"))


def create_test_handler():
    """Helper function to create a test handler with mocks"""
    mock_callback = Mock()
    mock_operator = Mock()
    mock_context = {"task_instance": Mock()}
    handler = DbtTestWarningHandler(
        on_warning_callback=mock_callback,
        operator=mock_operator,
        test_operator_class=DbtTestKubernetesOperator,
        source_operator_class=DbtSourceKubernetesOperator,
        context=mock_context,
    )
    return handler, mock_callback, mock_operator, mock_context


@pytest.mark.parametrize(
    ("log_text", "expected_warn_count"),
    [
        # Standard warning with summary
        (
            """
            19:48:25  Concurrency: 4 threads (target='target')
            19:48:27  1 of 2 WARN dbt_utils_accepted_range ..................... [WARN 117 in 1.83s]
            19:48:27  2 of 2 PASS unique_table__uuid ................................................ [PASS in 1.85s]
            19:48:27  Done. PASS=1 WARN=1 ERROR=0 SKIP=0 TOTAL=2
            """,
            1,
        ),
        # Multiple warnings
        (
            """
            19:48:25  Concurrency: 4 threads (target='target')
            19:48:27  1 of 3 WARN test_one ..................... [WARN in 1.83s]
            19:48:27  2 of 3 WARN test_two ..................... [WARN in 1.85s]
            19:48:27  3 of 3 PASS test_three ................... [PASS in 1.85s]
            19:48:27  Done. PASS=1 WARN=2 ERROR=0 SKIP=0 TOTAL=3
            """,
            2,
        ),
        # No warnings
        (
            """
            19:48:25  Concurrency: 4 threads (target='target')
            19:48:27  1 of 2 PASS test_one ..................... [PASS in 1.83s]
            19:48:27  2 of 2 PASS test_two ..................... [PASS in 1.85s]
            19:48:27  Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2
            """,
            0,
        ),
        # No summary (like source freshness)
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:20 1 of 1 START freshness of auction_net.raw .......................... [RUN]
            15:49:21 1 of 1 WARN freshness of auction_net.raw ........................... [WARN in 0.90s]
            15:49:21 Done.
            """,
            None,
        ),
    ],
)
def test_detect_standard_warnings(log_text, expected_warn_count):
    """Test detection of standard dbt test warnings"""
    handler, _, _, _ = create_test_handler()
    warn_count = handler._detect_standard_warnings(log_text)
    assert warn_count == expected_warn_count


@pytest.mark.parametrize(
    ("log_text", "expected_warning_count", "expected_sources"),
    [
        # Single source freshness warning
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:20 1 of 1 START freshness of auction_net.auction_net_raw .......................... [RUN]
            15:49:21 1 of 1 WARN freshness of auction_net.auction_net_raw ........................... [WARN in 0.90s]
            15:49:21 Done.
            """,
            1,
            ["auction_net.auction_net_raw"],
        ),
        # Multiple source freshness warnings
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:20 1 of 3 START freshness of source1.table1 .......................... [RUN]
            15:49:21 1 of 3 WARN freshness of source1.table1 ........................... [WARN in 0.90s]
            15:49:21 2 of 3 START freshness of source2.table2 .......................... [RUN]
            15:49:22 2 of 3 WARN freshness of source2.table2 ........................... [WARN in 1.20s]
            15:49:22 3 of 3 START freshness of source3.table3 .......................... [RUN]
            15:49:23 3 of 3 PASS freshness of source3.table3 ........................... [PASS in 0.45s]
            15:49:23 Done.
            """,
            2,
            ["source1.table1", "source2.table2"],
        ),
        # No source freshness warnings - all pass
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:20 1 of 1 START freshness of auction_net.raw .......................... [RUN]
            15:49:21 1 of 1 PASS freshness of auction_net.raw ........................... [PASS in 0.90s]
            15:49:21 Done.
            """,
            0,
            [],
        ),
        # Empty source freshness log
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:21 Done.
            """,
            0,
            [],
        ),
    ],
)
def test_detect_source_freshness_warnings(log_text, expected_warning_count, expected_sources):
    """Test detection of source freshness warnings"""
    handler, _, _, _ = create_test_handler()
    warnings = handler._detect_source_freshness_warnings(log_text)
    assert len(warnings) == expected_warning_count

    if expected_sources:
        actual_sources = [w["source"] for w in warnings]
        for expected_source in expected_sources:
            assert expected_source in actual_sources


@pytest.mark.parametrize(
    ("log_text",),
    [
        # Source freshness log with single warning
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:18 Concurrency: 2 threads (target='default')
            15:49:20 1 of 1 START freshness of auction_net.auction_net_raw .......................... [RUN]
            15:49:21 1 of 1 WARN freshness of auction_net.auction_net_raw ........................... [WARN in 0.90s]
            15:49:21 Finished running 1 source in 0 hours 0 minutes and 3.27 seconds (3.27s).
            15:49:21 Done.
            """,
        ),
        # Source freshness log with multiple warnings
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:18 Concurrency: 2 threads (target='default')
            15:49:20 1 of 3 START freshness of source1.table1 .......................... [RUN]
            15:49:21 1 of 3 WARN freshness of source1.table1 ........................... [WARN in 0.90s]
            15:49:21 2 of 3 START freshness of source2.table2 .......................... [RUN]
            15:49:22 2 of 3 WARN freshness of source2.table2 ........................... [WARN in 1.20s]
            15:49:22 3 of 3 START freshness of source3.table3 .......................... [RUN]
            15:49:23 3 of 3 PASS freshness of source3.table3 ........................... [PASS in 0.45s]
            15:49:23 Finished running 3 sources in 0 hours 0 minutes and 5.12 seconds (5.12s).
            15:49:23 Done.
            """,
        ),
        # Source freshness log with no warnings
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:18 Concurrency: 2 threads (target='default')
            15:49:20 1 of 2 START freshness of auction_net.raw .......................... [RUN]
            15:49:21 1 of 2 PASS freshness of auction_net.raw ........................... [PASS in 0.90s]
            15:49:21 2 of 2 START freshness of another_source.table .......................... [RUN]
            15:49:22 2 of 2 PASS freshness of another_source.table ........................... [PASS in 0.45s]
            15:49:22 Finished running 2 sources in 0 hours 0 minutes and 4.32 seconds (4.32s).
            15:49:22 Done.
            """,
        ),
        # Source freshness log with mixed results
        (
            """
            15:49:18 Found 205 models, 27 data tests, 66 sources, 639 macros
            15:49:18 Concurrency: 2 threads (target='default')
            15:49:20 1 of 4 START freshness of source_a.table_a .......................... [RUN]
            15:49:21 1 of 4 PASS freshness of source_a.table_a ........................... [PASS in 0.90s]
            15:49:21 2 of 4 START freshness of source_b.table_b .......................... [RUN]
            15:49:22 2 of 4 WARN freshness of source_b.table_b ........................... [WARN in 1.10s]
            15:49:22 3 of 4 START freshness of source_c.table_c .......................... [RUN]
            15:49:23 3 of 4 PASS freshness of source_c.table_c ........................... [PASS in 0.45s]
            15:49:23 4 of 4 START freshness of source_d.table_d .......................... [RUN]
            15:49:24 4 of 4 WARN freshness of source_d.table_d ........................... [WARN in 0.78s]
            15:49:24 Finished running 4 sources in 0 hours 0 minutes and 6.45 seconds (6.45s).
            15:49:24 Done.
            """,
        ),
    ],
)
def test_source_freshness_log_formats(log_text):
    """Test various source freshness log formats to ensure parsing works correctly"""
    handler, _, _, _ = create_test_handler()
    warnings = handler._detect_source_freshness_warnings(log_text)

    # Count expected warnings by counting "WARN freshness of" occurrences
    expected_warnings = log_text.count("WARN freshness of")
    assert len(warnings) == expected_warnings

    # Verify each warning has required fields
    for warning in warnings:
        assert "name" in warning
        assert "status" in warning
        assert warning["status"] == "WARN"
        assert "type" in warning
        assert warning["type"] == "source_freshness"
        assert "source" in warning


@pytest.mark.parametrize(
    ("log_string", "should_call"),
    (
        (
            """
        19:48:25  Concurrency: 4 threads (target='target')
        19:48:25
        19:48:25  1 of 2 START test dbt_utils_accepted_range_table_col__12__0 ................... [RUN]
        19:48:25  2 of 2 START test unique_table__uuid .......................................... [RUN]
        19:48:27  1 of 2 WARN dbt_utils_accepted_range_table_col__12__0 ..................... [WARN in 1.83s]
        19:48:27  2 of 2 PASS unique_table__uuid ................................................ [PASS in 1.85s]
        19:48:27
        19:48:27  Finished running 2 tests, 1 hook in 0 hours 0 minutes and 12.86 seconds (12.86s).
        19:48:27
        19:48:27  Completed with 1 warning:
        19:48:27
        19:48:27  Warning in test dbt_utils_accepted_range_table_col__12__0 (models/ads/ads.yaml)
        19:48:27  Got 252 results, configured to warn if >0
        19:48:27
        19:48:27    compiled Code at target/compiled/model/models/table/table.yaml/dbt_utils_accepted_range_table_col__12__0.sql
        19:48:27
        19:48:27  Done. PASS=1 WARN=1 ERROR=0 SKIP=0 TOTAL=2
        19:48:27  Command `dbt test` succeeded at 07:50:02.340364 after 43.98 seconds
        19:48:27  Flushing usage events
        """,
            True,
        ),
        (
            """
        19:48:25  Concurrency: 4 threads (target='target')
        19:48:25
        19:48:25  1 of 2 START test dbt_utils_accepted_range_table_col__12__0 ................... [RUN]
        19:48:25  2 of 2 START test unique_table__uuid .......................................... [RUN]
        19:48:27  1 of 2 PASS 252 dbt_utils_accepted_range_table_col__12__0 ..................... [PASS in 1.83s]
        19:48:27  2 of 2 PASS unique_table__uuid ................................................ [PASS in 1.85s]
        19:48:27
        19:48:27  Finished running 2 tests, 1 hook in 0 hours 0 minutes and 12.86 seconds (12.86s).
        19:48:27
        19:48:27  Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2
        """,
            False,
        ),
        (
            """
        gibberish
        """,
            False,
        ),
    ),
)
def test_dbt_kubernetes_operator_handle_warnings(
    caplog, fake_kubernetes_execute_pod_completion, kubernetes_pod_operator_callback, log_string, should_call
):
    mock_warning_callback = Mock()
    test_operator = DbtTestKubernetesOperator(on_warning_callback=mock_warning_callback, **base_kwargs)

    task_instance = make_task_instance(test_operator)

    task_instance.task.pod_manager = FakePodManager(log_string)
    task_instance.task.pod = task_instance.task.remote_pod = "pod"

    context = Context(task_instance=task_instance)
    test_operator.build_and_run_cmd(context)

    if should_call:
        mock_warning_callback.assert_called_once()
    else:
        mock_warning_callback.assert_not_called()

    if "gibberish" in log_string:
        assert "Failed to scrape warning count" in caplog.text


def test_dbt_kubernetes_operator_handle_warnings_noop(
    caplog, fake_kubernetes_execute_pod_completion, kubernetes_pod_operator_callback
):
    mock_warning_callback = Mock()
    run_operator = DbtRunKubernetesOperator(on_warning_callback=mock_warning_callback, **base_kwargs)
    task_instance = make_task_instance(run_operator)
    context = Context(task_instance=task_instance)

    warning_handler_no_context = DbtTestWarningHandler(
        mock_warning_callback,
        run_operator,
        test_operator_class=DbtTestKubernetesOperator,
        source_operator_class=DbtSourceKubernetesOperator,
        context=None,
    )
    warning_handler_no_context.on_pod_completion(pod="pod")

    assert "No context provided" in caplog.text

    warning_handler = DbtTestWarningHandler(
        mock_warning_callback,
        run_operator,
        test_operator_class=DbtTestKubernetesOperator,
        source_operator_class=DbtSourceKubernetesOperator,
        context=context,
    )
    warning_handler.on_pod_completion(pod="pod")

    assert "Cannot handle dbt warnings for task of type" in caplog.text


def test_created_pod():
    ls_kwargs = {"env_vars": {"FOO": "BAR"}, "namespace": "foo", "append_env": False}
    ls_kwargs.update(base_kwargs)
    ls_operator = DbtLSKubernetesOperator(**ls_kwargs)
    ls_operator.hook = MagicMock()
    ls_operator.hook.is_in_cluster = False
    ls_operator.build_kube_args(context={}, cmd_flags=MagicMock())
    pod_obj = ls_operator.build_pod_request_obj()

    metadata = pod_obj.metadata
    assert metadata.labels["airflow_kpo_in_cluster"] == "False"
    assert metadata.namespace == "foo"

    container = pod_obj.spec.containers[0]
    assert container.env[0].name == "FOO"
    assert container.env[0].value == "BAR"
    assert container.env[0].value_from is None
    assert container.image == "my_image"

    expected_container_args = [
        "dbt",
        "ls",
        "--vars",
        "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
        "--no-version-check",
        "--project-dir",
        "my/dir",
    ]
    assert container.args == expected_container_args
    assert container.command == []


@pytest.mark.parametrize(
    "operator_class,kwargs,expected_args",
    [
        (
            DbtSeedKubernetesOperator,
            {"full_refresh": True},
            ["seed", "--full-refresh", "--project-dir", "my/dir"],
        ),
        (
            DbtBuildKubernetesOperator,
            {"full_refresh": True},
            ["build", "--full-refresh", "--project-dir", "my/dir"],
        ),
        (
            DbtRunKubernetesOperator,
            {"full_refresh": True},
            ["run", "--full-refresh", "--project-dir", "my/dir"],
        ),
        (
            DbtTestKubernetesOperator,
            {},
            ["test", "--project-dir", "my/dir"],
        ),
        (
            DbtTestKubernetesOperator,
            {"select": []},
            ["test", "--project-dir", "my/dir"],
        ),
        (
            DbtTestKubernetesOperator,
            {"full_refresh": True, "select": ["tag:daily"], "exclude": ["tag:disabled"]},
            ["test", "--select", "tag:daily", "--exclude", "tag:disabled", "--project-dir", "my/dir"],
        ),
        (
            DbtTestKubernetesOperator,
            {"full_refresh": True, "selector": "nightly_snowplow"},
            ["test", "--selector", "nightly_snowplow", "--project-dir", "my/dir"],
        ),
    ],
)
def test_operator_execute_with_flags(operator_class, kwargs, expected_args):
    task = operator_class(
        task_id="my-task",
        project_dir="my/dir",
        **kwargs,
    )

    with (
        patch(
            "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.hook",
            is_in_cluster=False,
            # kubernetes>=37 models validate assignments, so the namespace must be a real string, not a MagicMock.
            **{"get_namespace.return_value": "default"},
        ),
        patch("airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.cleanup"),
        patch(
            "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.get_or_create_pod",
            side_effect=ValueError("Mock"),
        ) as get_or_create_pod,
    ):
        try:
            task.execute(context={})
        except ValueError as e:
            if e != get_or_create_pod.side_effect:
                raise

    container = get_or_create_pod.call_args.kwargs["pod_request_obj"].to_dict()["spec"]["containers"][0]

    # By default, cmds is left untouched (empty) so the container image's ENTRYPOINT is
    # preserved; the full dbt command (including the "dbt" executable) is passed as args.
    assert container["command"] == []
    assert container["args"] == ["dbt", *expected_args]


@pytest.mark.parametrize(
    "operator_class",
    (
        DbtDocsKubernetesOperator,
        DbtDocsS3KubernetesOperator,
    ),
)
def test_operator_execute_without_flags(operator_class):
    operator_class_kwargs = {
        DbtDocsS3KubernetesOperator: {"connection_id": "aws_s3_conn", "bucket_name": "fake-bucket"},
    }
    task = operator_class(
        profile_config=profile_config,
        task_id="my-task",
        project_dir="my/dir",
        invocation_mode=InvocationMode.DBT_RUNNER,
        **operator_class_kwargs.get(operator_class, {}),
    )

    with (
        patch(
            "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.hook",
            is_in_cluster=False,
        ),
        patch("airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.cleanup"),
        patch(
            "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.get_or_create_pod",
            side_effect=ValueError("Mock"),
        ) as get_or_create_pod,
        patch.object(operator_class, "build_and_run_cmd") as mock_build_and_run_cmd,
    ):
        try:
            task.execute(context={})
        except ValueError as e:
            if e != get_or_create_pod.side_effect:
                raise

    mock_build_and_run_cmd.assert_called_once_with(context={}, cmd_flags=[])


DBT_ROOT_PATH = Path(__file__).parent.parent.parent / "dev/dags/dbt"
DBT_PROJECT_NAME = "jaffle_shop"


@pytest.mark.integration
def test_kubernetes_task_group():
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )

    group_id = "test_group"
    image = "test_image"
    with DAG(
        "test-id-dbt-compile",
        start_date=datetime(2022, 1, 1),
        default_args={
            "image": image,
        },
    ) as dag:
        task_group = DbtTaskGroup(
            group_id=group_id,
            project_config=ProjectConfig(
                DBT_ROOT_PATH / "jaffle_shop",
            ),
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.KUBERNETES,
            ),
            profile_config=profile_config,
        )

    assert all(t.task_id.startswith(f"{group_id}.") for t in task_group)
    assert len(dag.tasks) == len([*task_group])
    assert any(t for t in task_group if isinstance(t, DbtKubernetesBaseOperator))
    assert all(t.image == image for t in (t for t in task_group if isinstance(t, DbtKubernetesBaseOperator)))


@pytest.mark.integration
def test_kubernetes_default_args():
    profile_config = ProfileConfig(
        profile_name="default",
        target_name="dev",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
            disable_event_tracking=True,
        ),
    )

    image = "test_image"
    with DAG(
        "test-id-dbt-compile",
        start_date=datetime(2022, 1, 1),
        default_args={"project_dir": DBT_ROOT_PATH / "jaffle_shop", "image": image, "profile_config": profile_config},
    ):
        dbt_run_operation = DbtRunOperationKubernetesOperator(
            task_id="run_macro_command",
            macro_name="macro",
        )

    assert dbt_run_operation.image == image
    assert dbt_run_operation.project_dir == DBT_ROOT_PATH / "jaffle_shop"
    assert dbt_run_operation.profile_config.target_name == profile_config.target_name


def test_kubernetes_pod_container_resources():
    """Test that the container_resources are converted to V1ResourceRequirements in the operator."""
    resources = {
        "requests": {"cpu": "100m", "memory": "128Mi"},
        "limits": {"cpu": "500m", "memory": "512Mi"},
    }
    a_operator = DbtRunOperationKubernetesOperator(
        task_id="run_macro_command",
        macro_name="macro",
        project_dir=DBT_ROOT_PATH / "jaffle_shop",
        container_resources=resources,
    )
    assert isinstance(a_operator.container_resources, k8s.V1ResourceRequirements)
    assert a_operator.container_resources.to_dict()["requests"] == resources["requests"]
    assert a_operator.container_resources.to_dict()["limits"] == resources["limits"]

    b_operator = DbtRunOperationKubernetesOperator(
        task_id="run_macro_command",
        macro_name="macro",
        project_dir=DBT_ROOT_PATH / "jaffle_shop",
        container_resources=k8s.V1ResourceRequirements(**resources),
    )
    assert isinstance(b_operator.container_resources, k8s.V1ResourceRequirements)
    assert b_operator.container_resources.to_dict()["requests"] == resources["requests"]
    assert b_operator.container_resources.to_dict()["limits"] == resources["limits"]

    c_operator = DbtRunOperationKubernetesOperator(
        task_id="run_macro_command",
        macro_name="macro",
        project_dir=DBT_ROOT_PATH / "jaffle_shop",
    )
    assert c_operator.container_resources is None


def test_dbt_docs_kubernetes_operator_with_static_flags():
    operator = DbtDocsKubernetesOperator(
        task_id="fake-task",
        project_dir="fake-dir",
        profile_config=profile_config,
        dbt_cmd_flags=["--static"],
    )
    assert operator.required_files == ["static_index.html"]


def test_dbt_docs_kubernetes_operator_ignores_graph_gpickle():
    class CustomDbtDocsLocalOperator(DbtDocsKubernetesOperator):
        required_files = ["index.html", "manifest.json", "graph.gpickle", "catalog.json"]

    operator = CustomDbtDocsLocalOperator(
        task_id="fake-task",
        project_dir="fake-dir",
        profile_config=profile_config,
        dbt_cmd_global_flags=["--no-write-json"],
    )
    assert operator.required_files == ["index.html", "manifest.json", "catalog.json"]


@pytest.mark.parametrize(
    ("folder_dir", "expected_folder_dir", "region_name", "session_token"),
    [
        ("docs", "docs", "us-east-1", "session-token"),
        (None, "", None, None),
        ("docs/", "docs", None, None),
    ],
)
@patch(
    "cosmos.operators.kubernetes.DbtKubernetesBaseOperator.build_cmd", return_value=(["dbt", "docs", "generate"], {})
)
def test_dbt_docs_s3_kubernetes_operator_uses_connection_id(
    _mock_build_cmd, mock_kubernetes_execute, folder_dir, expected_folder_dir, region_name, session_token
):
    operator = DbtDocsS3KubernetesOperator(
        task_id="fake-task",
        project_dir="fake-dir",
        image="fake-image",
        profile_config=profile_config,
        connection_id="aws_s3_conn",
        bucket_name="fake-bucket",
        folder_dir=folder_dir,
    )

    with patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook") as mock_aws_base_hook:
        mock_hook = mock_aws_base_hook.return_value
        mock_hook.get_credentials.side_effect = AssertionError("worker credentials should not be resolved")
        mock_hook.region_name = region_name
        mock_hook.verify = None
        mock_hook.conn_config.aws_access_key_id = "access-key"
        mock_hook.conn_config.aws_secret_access_key = "secret-key"
        mock_hook.conn_config.aws_session_token = session_token
        mock_hook.conn_config.get_service_endpoint_url.return_value = None
        mock_hook.conn_config.extra_config = {}

        operator.build_and_run_cmd(context={})

    mock_aws_base_hook.assert_called_once_with(aws_conn_id="aws_s3_conn", client_type="s3")
    mock_hook.get_credentials.assert_not_called()

    env_vars = {env_var.name: env_var.value for env_var in operator.env_vars}
    assert env_vars["AWS_ACCESS_KEY_ID"] == "access-key"
    assert env_vars["AWS_SECRET_ACCESS_KEY"] == "secret-key"
    if session_token:
        assert env_vars["AWS_SESSION_TOKEN"] == session_token
    else:
        assert "AWS_SESSION_TOKEN" not in env_vars
    if region_name:
        assert env_vars["AWS_DEFAULT_REGION"] == region_name
        assert env_vars["AWS_REGION"] == region_name
    else:
        assert "AWS_DEFAULT_REGION" not in env_vars
        assert "AWS_REGION" not in env_vars

    # Guard the bash -c path: build_kube_args splits "dbt" into self.cmds, so the shell
    # command must still start with the full "dbt docs generate" and not drop the executable
    # (regression in the cloud-docs build_and_run_cmd, see PR #2488).
    assert operator.cmds == ["/bin/bash", "-c"]

    shell_cmd = operator.arguments[0]
    assert shell_cmd.startswith("dbt docs generate")
    assert "--profile default" in shell_cmd
    assert "--target dev" in shell_cmd
    assert "--project-dir fake-dir" in shell_cmd
    assert " && $(command -v python3 || command -v python) - <<'PY'" in shell_cmd
    assert f'folder_dir = "{expected_folder_dir}"' in shell_cmd


@patch(
    "cosmos.operators.kubernetes.DbtKubernetesBaseOperator.build_cmd", return_value=(["dbt", "docs", "generate"], {})
)
def test_dbt_docs_s3_kubernetes_operator_passes_s3_client_config(_mock_build_cmd, mock_kubernetes_execute):
    operator = DbtDocsS3KubernetesOperator(
        task_id="fake-task",
        project_dir="fake-dir",
        image="fake-image",
        profile_config=profile_config,
        connection_id="aws_s3_conn",
        bucket_name="fake-bucket",
        folder_dir="docs",
    )

    with patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook") as mock_aws_base_hook:
        mock_hook = mock_aws_base_hook.return_value
        mock_hook.get_credentials.side_effect = AssertionError("worker credentials should not be resolved")
        mock_hook.region_name = None
        mock_hook.verify = False
        mock_hook.conn_config.aws_access_key_id = None
        mock_hook.conn_config.aws_secret_access_key = None
        mock_hook.conn_config.aws_session_token = None
        mock_hook.conn_config.get_service_endpoint_url.return_value = "http://minio:9000"
        mock_hook.conn_config.extra_config = {"config_kwargs": {"s3": {"addressing_style": "path"}}}

        operator.build_and_run_cmd(context={})

    env_vars = {env_var.name: env_var.value for env_var in operator.env_vars}
    assert "AWS_ACCESS_KEY_ID" not in env_vars
    assert "AWS_SECRET_ACCESS_KEY" not in env_vars
    assert "AWS_SESSION_TOKEN" not in env_vars
    assert env_vars["AWS_ENDPOINT_URL_S3"] == "http://minio:9000"
    assert json.loads(env_vars["COSMOS_AWS_CLIENT_CONFIG"]) == {
        "verify": False,
        "config_kwargs": {"s3": {"addressing_style": "path"}},
    }

    shell_cmd = operator.arguments[0]
    assert 'endpoint_url = os.environ.get("AWS_ENDPOINT_URL_S3")' in shell_cmd
    assert 'client_config = json.loads(os.environ.get("COSMOS_AWS_CLIENT_CONFIG", "{}"))' in shell_cmd
    assert 'client_kwargs["endpoint_url"] = endpoint_url' in shell_cmd
    assert 'client_kwargs["verify"] = client_config["verify"]' in shell_cmd
    assert "from botocore.config import Config" in shell_cmd
    assert 'client_kwargs["config"] = Config(**config_kwargs)' in shell_cmd
    assert 's3 = boto3.client("s3", **client_kwargs)' in shell_cmd


def test_dbt_docs_s3_kubernetes_operator_upload_script_uploads_target_tree(tmp_path, monkeypatch):
    target_dir = tmp_path / "target"
    (target_dir / "nested").mkdir(parents=True)
    (target_dir / "index.html").write_text("<html></html>", encoding="utf-8")
    (target_dir / "nested" / "artifact").write_text("{}", encoding="utf-8")

    uploads = []

    def fake_upload_file(filename, bucket, key, ExtraArgs=None):
        uploads.append(
            {
                "filename": filename,
                "bucket": bucket,
                "key": key,
                "ExtraArgs": ExtraArgs,
            }
        )

    def fake_client(service_name, **kwargs):
        assert service_name == "s3"
        assert kwargs == {}
        return SimpleNamespace(upload_file=fake_upload_file)

    monkeypatch.setitem(sys.modules, "boto3", SimpleNamespace(client=fake_client))
    monkeypatch.delenv("AWS_ENDPOINT_URL_S3", raising=False)
    monkeypatch.delenv("COSMOS_AWS_CLIENT_CONFIG", raising=False)

    operator = DbtDocsS3KubernetesOperator(
        task_id="fake-task",
        project_dir="fake-dir",
        image="fake-image",
        profile_config=profile_config,
        connection_id="aws_s3_conn",
        bucket_name="fake-bucket",
        folder_dir="docs",
    )

    shell_cmd = operator.build_upload_shell_command(str(target_dir))
    upload_script = shell_cmd.split("<<'PY'\n", 1)[1].removesuffix("\nPY")

    exec(upload_script, {})

    assert sorted(uploads, key=lambda upload: upload["key"]) == [
        {
            "filename": str(target_dir / "index.html"),
            "bucket": "fake-bucket",
            "key": "docs/index.html",
            "ExtraArgs": {"ContentType": "text/html"},
        },
        {
            "filename": str(target_dir / "nested" / "artifact"),
            "bucket": "fake-bucket",
            "key": "docs/nested/artifact",
            "ExtraArgs": None,
        },
    ]


def _make_postgres_profile_config(tmp_path: Path) -> ProfileConfig:
    profiles_yml = tmp_path / "profiles.yml"
    profiles_yml.write_text(
        "jaffle_shop:\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: postgres\n"
        "      host: pg.example.internal\n"
        "      port: 5432\n"
    )
    return ProfileConfig(
        profile_name="jaffle_shop",
        target_name="dev",
        profiles_yml_filepath=profiles_yml,
    )


@pytest.mark.parametrize(
    "operator_cls,resource_type,unique_id,alias",
    [
        (DbtRunKubernetesOperator, "model", "model.jaffle_shop.customers", "customers"),
        (DbtBuildKubernetesOperator, "model", "model.jaffle_shop.orders", "orders_v2"),
        (DbtSeedKubernetesOperator, "seed", "seed.jaffle_shop.raw_customers", "raw_customers"),
        (DbtSnapshotKubernetesOperator, "snapshot", "snapshot.jaffle_shop.orders_snap", "orders_snap"),
    ],
)
@patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", return_value=None)
@patch("cosmos.dataset.register_dataset_on_task")
def test_k8s_operators_emit_datasets_from_node_relation(
    mock_register, mock_pod_execute, tmp_path, operator_cls, resource_type, unique_id, alias
):
    from cosmos.dataset import construct_dataset_uri

    profile_config = _make_postgres_profile_config(tmp_path)
    op = operator_cls(
        task_id="my_task",
        project_dir="my/dir",
        image="my-image",
        profile_config=profile_config,
        extra_context={
            "dbt_node_config": {"unique_id": unique_id, "resource_type": resource_type},
            "dbt_node_relation": {"database": "postgres", "schema": "public", "alias": alias},
        },
    )
    context = {"ti": MagicMock()}
    op.execute(context=context)

    mock_pod_execute.assert_called_once()
    mock_register.assert_called_once()
    _, _, outlets, passed_ctx = mock_register.call_args.args
    expected_uri = construct_dataset_uri("postgres://pg.example.internal:5432", f"postgres.public.{alias}")
    assert [o.uri for o in outlets] == [expected_uri]
    assert passed_ctx is context


@patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", return_value=None)
@patch("cosmos.dataset.register_dataset_on_task")
def test_k8s_operator_emits_datasets_from_manifest_fallback(mock_register, mock_pod_execute, tmp_path):
    from cosmos.dataset import construct_dataset_uri

    profile_config = _make_postgres_profile_config(tmp_path)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "nodes": {
                    "model.jaffle_shop.customers": {
                        "resource_type": "model",
                        "database": "postgres",
                        "schema": "public",
                        "alias": "customers",
                    }
                }
            }
        )
    )
    op = DbtRunKubernetesOperator(
        task_id="customers_run",
        project_dir="my/dir",
        image="my-image",
        profile_config=profile_config,
        manifest_filepath=manifest,
        extra_context={"dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"}},
    )
    op.execute(context={"ti": MagicMock()})

    mock_register.assert_called_once()
    _, _, outlets, _ = mock_register.call_args.args
    expected_uri = construct_dataset_uri("postgres://pg.example.internal:5432", "postgres.public.customers")
    assert [o.uri for o in outlets] == [expected_uri]


@patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", return_value=None)
@patch("cosmos.dataset.register_dataset_on_task")
def test_k8s_operator_without_manifest_warns_and_succeeds(mock_register, mock_pod_execute, tmp_path, caplog):
    op = DbtRunKubernetesOperator(
        task_id="customers_run",
        project_dir="my/dir",
        image="my-image",
        profile_config=_make_postgres_profile_config(tmp_path),
        extra_context={"dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"}},
    )
    with caplog.at_level("WARNING"):
        op.execute(context={"ti": MagicMock()})

    mock_pod_execute.assert_called_once()
    mock_register.assert_not_called()
    assert "dbt node 'model.jaffle_shop.customers': a dbt manifest is required" in caplog.text


@pytest.mark.parametrize("emit_value", [False, "false", "0"])
@patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", return_value=None)
@patch("cosmos.dataset.register_dataset_on_task")
def test_k8s_operator_skips_datasets_when_emit_datasets_false(mock_register, mock_pod_execute, tmp_path, emit_value):
    op = DbtRunKubernetesOperator(
        task_id="customers_run",
        project_dir="my/dir",
        image="my-image",
        profile_config=_make_postgres_profile_config(tmp_path),
        emit_datasets=emit_value,
        extra_context={
            "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"},
            "dbt_node_relation": {"database": "postgres", "schema": "public", "alias": "customers"},
        },
    )
    op.execute(context={"ti": MagicMock()})
    mock_register.assert_not_called()


def test_k8s_operator_honors_global_emit_assets_setting(tmp_path):
    """``[cosmos] emit_assets = False`` turns emission off, unless the operator sets ``emit_datasets`` explicitly.

    The setting is bound as the default of ``emit_datasets`` when Cosmos is imported, so this runs in a new process.
    """
    _make_postgres_profile_config(tmp_path)
    code = textwrap.dedent("""
        import sys
        from unittest.mock import MagicMock, patch

        from cosmos import ProfileConfig
        from cosmos.operators.kubernetes import DbtRunKubernetesOperator

        def count_emissions(**kwargs):
            op = DbtRunKubernetesOperator(
                task_id="customers_run",
                project_dir="my/dir",
                image="my-image",
                profile_config=ProfileConfig(
                    profile_name="jaffle_shop", target_name="dev", profiles_yml_filepath=sys.argv[1]
                ),
                extra_context={
                    "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"},
                    "dbt_node_relation": {"database": "postgres", "schema": "public", "alias": "customers"},
                },
                **kwargs,
            )
            with (
                patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", return_value=None),
                patch("cosmos.dataset.register_dataset_on_task") as mock_register,
            ):
                op.execute(context={"ti": MagicMock()})
            return mock_register.call_count

        print(f"default={count_emissions()} explicit={count_emissions(emit_datasets=True)}")
        """)
    result = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "profiles.yml")],
        env={**os.environ, "AIRFLOW__COSMOS__EMIT_ASSETS": "False"},
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-1] == "default=0 explicit=1"


@patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", side_effect=RuntimeError("pod failed"))
@patch("cosmos.dataset.register_dataset_on_task")
def test_k8s_operator_does_not_emit_datasets_on_pod_failure(mock_register, mock_pod_execute, tmp_path):
    op = DbtRunKubernetesOperator(
        task_id="customers_run",
        project_dir="my/dir",
        image="my-image",
        profile_config=_make_postgres_profile_config(tmp_path),
        extra_context={
            "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"},
            "dbt_node_relation": {"database": "postgres", "schema": "public", "alias": "customers"},
        },
    )
    with pytest.raises(RuntimeError, match="pod failed"):
        op.execute(context={"ti": MagicMock()})
    mock_register.assert_not_called()


@pytest.mark.parametrize(
    "operator_cls", [DbtTestKubernetesOperator, DbtSourceKubernetesOperator, DbtLSKubernetesOperator]
)
@patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", return_value=None)
@patch("cosmos.dataset.register_dataset_on_task")
def test_non_emitting_k8s_operators_do_not_emit_datasets(mock_register, mock_pod_execute, tmp_path, operator_cls):
    op = operator_cls(
        task_id="non_emitting_task",
        project_dir="my/dir",
        image="my-image",
        profile_config=_make_postgres_profile_config(tmp_path),
        extra_context={
            "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"},
            "dbt_node_relation": {"database": "postgres", "schema": "public", "alias": "customers"},
        },
    )
    op.execute(context={"ti": MagicMock()})
    mock_register.assert_not_called()


@patch(
    "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator.trigger_reentry", return_value={"ok": True}
)
@patch("cosmos.dataset.register_dataset_on_task")
def test_k8s_operator_emits_datasets_on_deferrable_trigger_reentry(mock_register, mock_super_reentry, tmp_path):
    from cosmos.dataset import construct_dataset_uri

    op = DbtRunKubernetesOperator(
        task_id="customers_run",
        project_dir="my/dir",
        image="my-image",
        deferrable=True,
        profile_config=_make_postgres_profile_config(tmp_path),
        extra_context={
            "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"},
            "dbt_node_relation": {"database": "postgres", "schema": "public", "alias": "customers"},
        },
    )
    context = {"ti": MagicMock()}
    res = op.trigger_reentry(context=context, event={"status": "success"})
    assert res == {"ok": True}
    mock_super_reentry.assert_called_once()
    mock_register.assert_called_once()
    _, _, outlets, _ = mock_register.call_args.args
    assert [o.uri for o in outlets] == [
        construct_dataset_uri("postgres://pg.example.internal:5432", "postgres.public.customers")
    ]


@patch("cosmos.settings.enable_uri_xcom", True)
@patch("cosmos.operators._k8s_common.KubernetesPodOperator.execute", return_value=None)
@patch("cosmos.dataset.register_dataset_on_task")
def test_k8s_operator_pushes_uri_xcom_when_enabled(mock_register, mock_pod_execute, tmp_path):
    from cosmos.dataset import construct_dataset_uri

    ti = MagicMock()
    op = DbtRunKubernetesOperator(
        task_id="customers_run",
        project_dir="my/dir",
        image="my-image",
        profile_config=_make_postgres_profile_config(tmp_path),
        extra_context={
            "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"},
            "dbt_node_relation": {"database": "postgres", "schema": "public", "alias": "customers"},
        },
    )
    op.execute(context={"ti": ti})
    expected = [construct_dataset_uri("postgres://pg.example.internal:5432", "postgres.public.customers")]
    ti.xcom_push.assert_called_once_with(key="uri", value=expected)


def test_k8s_dbt_dag_manifest_populates_node_relation_and_matches_compute_model_outlet_uris(tmp_path):
    from cosmos import DbtDag, ExecutionConfig, ExecutionMode, LoadMode, ProjectConfig, RenderConfig
    from cosmos.dataset import compute_model_outlet_uris, compute_node_outlet_uris

    sample_manifest = Path(__file__).parent.parent / "sample" / "manifest.json"
    profile_config = _make_postgres_profile_config(tmp_path)

    dag = DbtDag(
        dag_id="test_k8s_assets_manifest_dag",
        start_date=datetime(2024, 1, 1),
        project_config=ProjectConfig(manifest_path=sample_manifest, project_name="jaffle_shop"),
        profile_config=profile_config,
        execution_config=ExecutionConfig(execution_mode=ExecutionMode.KUBERNETES, dbt_project_path="/app/jaffle_shop"),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
        operator_args={"image": "my-image"},
    )

    expected_map = compute_model_outlet_uris(sample_manifest, "postgres://pg.example.internal:5432")
    customer_tasks = [
        t
        for t in dag.tasks
        if isinstance(t, DbtRunKubernetesOperator)
        and t.extra_context.get("dbt_node_config", {}).get("unique_id") == "model.jaffle_shop.customers"
    ]
    assert len(customer_tasks) == 1
    run_task = customer_tasks[0]
    relation = run_task.extra_context["dbt_node_relation"]
    node_cfg = run_task.extra_context["dbt_node_config"]
    uris = compute_node_outlet_uris(
        profile_config=run_task.profile_config,
        resource_type=node_cfg["resource_type"],
        unique_id=node_cfg["unique_id"],
        database=relation["database"],
        schema=relation["schema"],
        alias=relation["alias"],
    )
    assert uris == expected_map["model.jaffle_shop.customers"]
