import importlib
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException
from packaging.version import Version

import cosmos
from cosmos._utils.importer import load_method_from_module
from cosmos.operators.aws_eks import (
    DbtAwsEksBaseOperator,
    DbtBuildAwsEksOperator,
    DbtCloneAwsEksOperator,
    DbtLSAwsEksOperator,
    DbtRunAwsEksOperator,
    DbtSeedAwsEksOperator,
    DbtSourceAwsEksOperator,
    DbtTestAwsEksOperator,
)
from cosmos.operators.kubernetes import DbtSourceKubernetesOperator


@pytest.fixture()
def mock_kubernetes_execute():
    with patch("cosmos.operators.kubernetes.KubernetesPodOperator.execute") as mock_execute:
        yield mock_execute


base_kwargs = {
    "conn_id": "my_airflow_connection",
    "cluster_name": "my-cluster",
    "task_id": "my-task",
    "image": "my_image",
    "project_dir": "my/dir",
    "vars": {
        "start_time": "{{ data_interval_start.strftime('%Y%m%d%H%M%S') }}",
        "end_time": "{{ data_interval_end.strftime('%Y%m%d%H%M%S') }}",
    },
    "no_version_check": True,
}


def test_dbt_kubernetes_build_command():
    """
    Since we know that the KubernetesOperator is tested, we can just test that the
    command is built correctly and added to the "arguments" parameter.
    """
    result_map = {
        "ls": DbtLSAwsEksOperator(**base_kwargs),
        "run": DbtRunAwsEksOperator(**base_kwargs),
        "test": DbtTestAwsEksOperator(**base_kwargs),
        "build": DbtBuildAwsEksOperator(**base_kwargs),
        "seed": DbtSeedAwsEksOperator(**base_kwargs),
        "source freshness": DbtSourceAwsEksOperator(**base_kwargs),
        "clone": DbtCloneAwsEksOperator(**base_kwargs),
    }

    for command_name, command_operator in result_map.items():
        command_operator.build_kube_args(context=MagicMock(), cmd_flags=MagicMock())
        assert command_operator.cmds == []
        assert command_operator.arguments == [
            "dbt",
            *command_name.split(),
            "--vars",
            "{end_time: '{{ data_interval_end.strftime(''%Y%m%d%H%M%S'') }}', start_time: '{{ data_interval_start.strftime(''%Y%m%d%H%M%S'') }}'}",
            "--no-version-check",
            "--project-dir",
            "my/dir",
        ]


def test_dbt_aws_eks_build_command_preserves_custom_cmds():
    """
    A user-supplied wrapper ``cmds`` must be preserved unchanged, with the full dbt command
    (including the ``dbt`` executable) passed as ``arguments`` for the wrapper to invoke
    (regression for #2889).
    """
    operator = DbtLSAwsEksOperator(cmds=["/custom-entrypoint.sh"], **base_kwargs)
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


@patch("cosmos.operators.aws_eks._AMAZON_PROVIDER_VERSION", new=Version("9.0.0"))
@patch("cosmos.operators.kubernetes.DbtKubernetesBaseOperator.build_kube_args")
@patch("cosmos.operators.aws_eks.EksHook")
def test_dbt_kubernetes_operator_execute_legacy_provider(
    mock_eks_hook_class, mock_build_kube_args, mock_kubernetes_execute
):
    """Tests execute with apache-airflow-providers-amazon <9.13.0 (legacy signature without credentials_file)."""
    mock_hook = mock_eks_hook_class.return_value

    operator = DbtLSAwsEksOperator(
        conn_id="my_airflow_connection",
        cluster_name="my-cluster",
        task_id="my-task",
        image="my_image",
        project_dir="my/dir",
    )
    operator.execute(context={})

    mock_build_kube_args.assert_called_once()
    mock_hook.generate_config_file.assert_called_once_with(eks_cluster_name="my-cluster", pod_namespace="default")
    mock_kubernetes_execute.assert_called_once()
    assert mock_kubernetes_execute.call_args.args[-1] == {}


@patch("cosmos.operators.aws_eks._AMAZON_PROVIDER_VERSION", new=Version("9.13.0"))
@patch("cosmos.operators.kubernetes.DbtKubernetesBaseOperator.build_kube_args")
@patch("cosmos.operators.aws_eks.EksHook")
def test_dbt_kubernetes_operator_execute_new_provider(
    mock_eks_hook_class, mock_build_kube_args, mock_kubernetes_execute
):
    """Tests execute with apache-airflow-providers-amazon >=9.13.0 (credentials_file required)."""
    mock_hook = mock_eks_hook_class.return_value
    mock_credentials = MagicMock()
    mock_credentials.access_key = "test-access-key"
    mock_credentials.secret_key = "test-secret-key"
    mock_credentials.token = "test-session-token"
    mock_hook.get_credentials.return_value = mock_credentials
    mock_hook._secure_credential_context.return_value.__enter__ = MagicMock(return_value="/tmp/creds")
    mock_hook._secure_credential_context.return_value.__exit__ = MagicMock(return_value=False)

    operator = DbtLSAwsEksOperator(
        conn_id="my_airflow_connection",
        cluster_name="my-cluster",
        task_id="my-task",
        image="my_image",
        project_dir="my/dir",
    )
    operator.execute(context={})

    mock_build_kube_args.assert_called_once()
    mock_hook.get_credentials.assert_called_once()
    mock_hook._secure_credential_context.assert_called_once_with(
        "test-access-key", "test-secret-key", "test-session-token"
    )
    mock_hook.generate_config_file.assert_called_once_with(
        eks_cluster_name="my-cluster", pod_namespace="default", credentials_file="/tmp/creds"
    )
    mock_kubernetes_execute.assert_called_once()
    assert mock_kubernetes_execute.call_args.args[-1] == {}


def test_provided_config_file_fails():
    """Tests that the constructor fails if it is called with a config_file."""
    with pytest.raises(AirflowException) as err_context:
        DbtLSAwsEksOperator(
            conn_id="my_airflow_connection",
            cluster_name="my-cluster",
            task_id="my-task",
            image="my_image",
            project_dir="my/dir",
            config_file="my/config",
        )
    assert "The config_file is not an allowed parameter for the EksPodOperator." in str(err_context.value)


def test_dbt_source_aws_eks_operator_is_publicly_exported():
    """cosmos.DbtSourceAwsEksOperator must resolve lazily to DbtSourceAwsEksOperator."""
    assert cosmos.DbtSourceAwsEksOperator is DbtSourceAwsEksOperator
    assert load_method_from_module("cosmos.operators.aws_eks", "DbtSourceAwsEksOperator") is DbtSourceAwsEksOperator

    eks_module = importlib.import_module("cosmos.operators.aws_eks")
    assert not hasattr(eks_module, "DbtSourceAzureContainerInstanceOperator")


def test_dbt_source_aws_eks_operator_template_fields():
    assert DbtSourceAwsEksOperator.template_fields == (
        DbtAwsEksBaseOperator.template_fields + DbtSourceKubernetesOperator.template_fields
    )


def test_dbt_source_aws_eks_operator_registers_warning_callback():
    """on_warning_callback must be wired through to the Kubernetes warning handler for EKS source operators."""
    operator = DbtSourceAwsEksOperator(on_warning_callback=lambda *args, **kwargs: None, **base_kwargs)

    # Validate that the on_warning_callback is passed through
    assert operator.warning_handler is not None
    callbacks = operator.callbacks if isinstance(operator.callbacks, list) else [operator.callbacks]
    assert operator.warning_handler in callbacks


@patch("cosmos.operators.aws_eks.EksHook")
@patch("cosmos.dataset.register_dataset_on_task")
def test_dbt_run_aws_eks_operator_emits_datasets(mock_register, mock_eks_hook_class, mock_kubernetes_execute, tmp_path):
    from cosmos.config import ProfileConfig
    from cosmos.dataset import construct_dataset_uri

    profiles_yml = tmp_path / "profiles.yml"
    profiles_yml.write_text("jaffle_shop:\n  outputs:\n    dev:\n      type: bigquery\n      project: my-gcp-proj\n")
    profile_config = ProfileConfig(
        profile_name="jaffle_shop",
        target_name="dev",
        profiles_yml_filepath=profiles_yml,
    )
    op = DbtRunAwsEksOperator(
        **{**base_kwargs, "vars": {}},
        profile_config=profile_config,
        extra_context={
            "dbt_node_config": {"unique_id": "model.jaffle_shop.customers", "resource_type": "model"},
            "dbt_node_relation": {"database": "my-gcp-proj", "schema": "analytics", "alias": "customers"},
        },
    )
    op.execute(context={"ti": MagicMock()})
    mock_kubernetes_execute.assert_called_once()
    mock_register.assert_called_once()
    _, _, outlets, _ = mock_register.call_args.args
    assert [o.uri for o in outlets] == [construct_dataset_uri("bigquery", "my-gcp-proj.analytics.customers")]
