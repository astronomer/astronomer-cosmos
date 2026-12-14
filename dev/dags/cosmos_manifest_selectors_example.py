"""
An example DAG that uses Cosmos to render a dbt project into Airflow using a dbt manifest file with YAML selectors.
"""

import os
from datetime import datetime
from pathlib import Path

from airflow import DAG

try:
    from airflow.providers.standard.operators.empty import EmptyOperator
except ImportError:
    from airflow.operators.empty import EmptyOperator

from cosmos import DbtTaskGroup, ExecutionConfig, LoadMode, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.profiles import DbtProfileConfigVars, PostgresUserPasswordProfileMapping

DEFAULT_DBT_ROOT_PATH = Path(__file__).parent / "dbt"
DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))

# TEMPORARY: CI sets this flag to skip the tasks that use `aws_s3_conn`. Revert together with the workflow env.
SKIP_AWS_S3_TASKS = os.getenv("COSMOS_CI_SKIP_AWS_S3_TASKS", "").lower() == "true"

execution_config = ExecutionConfig(dbt_project_path=DBT_ROOT_PATH / "altered_jaffle_shop")

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="example_conn",
        profile_args={"schema": "public"},
        dbt_config_vars=DbtProfileConfigVars(send_anonymous_usage_stats=True),
    ),
)

render_config = RenderConfig(
    load_method=LoadMode.DBT_MANIFEST,
    selector="critical_path",
    airflow_vars_to_purge_dbt_yaml_selectors_cache=["purge"],
)


with DAG(
    dag_id="cosmos_manifest_selectors_example",
    schedule="@daily",
    start_date=datetime(2023, 1, 1),
    catchup=False,
    default_args={"retries": 0},
):
    pre_dbt = EmptyOperator(task_id="pre_dbt")

    # The selector `critical_path` only selects the `customers` model, which means we were lacking its upstream tasks.
    # Without `stg_customers`, dbt will not be able to run the `customers` model
    pre_condition = DbtTaskGroup(
        group_id="pre_condition",
        project_config=ProjectConfig(
            manifest_path=DBT_ROOT_PATH / "altered_jaffle_shop" / "target" / "manifest.json",
            project_name="jaffle_shop",
        ),
        profile_config=profile_config,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            select=["+customers", "+orders", "raw_orders", "raw_payments"],
            airflow_vars_to_purge_dbt_yaml_selectors_cache=["purge"],
        ),
        execution_config=execution_config,
        operator_args={"install_deps": True},
    )

    # [START local_example]
    local_example = DbtTaskGroup(
        group_id="local_example",
        project_config=ProjectConfig(
            manifest_path=DBT_ROOT_PATH / "altered_jaffle_shop" / "target" / "manifest.json",
            project_name="jaffle_shop",
        ),
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
        operator_args={"install_deps": True},
    )
    # [END local_example]

    aws_s3_example = None
    if not SKIP_AWS_S3_TASKS:
        # [START aws_s3_example]
        aws_s3_example = DbtTaskGroup(
            group_id="aws_s3_example",
            project_config=ProjectConfig(
                manifest_path="s3://cosmos-manifest-test/manifest_with_selector.json",
                manifest_conn_id="aws_s3_conn",
                # `manifest_conn_id` is optional. If not provided, the default connection ID `aws_default` is used.
                project_name="jaffle_shop",
            ),
            profile_config=profile_config,
            render_config=render_config,
            execution_config=execution_config,
            operator_args={"install_deps": True},
        )
        # [END aws_s3_example]

    # [START gcp_gs_example]
    gcp_gs_example = DbtTaskGroup(
        group_id="gcp_gs_example",
        project_config=ProjectConfig(
            manifest_path="gs://cosmos_remote_target/manifest_with_selector.json",
            manifest_conn_id="gcp_gs_conn",
            # `manifest_conn_id` is optional. If not provided, the default connection ID `google_cloud_default` is used.
            project_name="jaffle_shop",
        ),
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
        operator_args={"install_deps": True},
    )
    # [END gcp_gs_example]

    # [START azure_abfs_example]
    azure_abfs_example = DbtTaskGroup(
        group_id="azure_abfs_example",
        project_config=ProjectConfig(
            manifest_path="abfs://cosmos-manifest-test/manifest_with_selector.json",
            manifest_conn_id="azure_abfs_conn",
            # `manifest_conn_id` is optional. If not provided, the default connection ID `wasb_default` is used.
            project_name="jaffle_shop",
        ),
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
        operator_args={"install_deps": True},
    )
    # [END azure_abfs_example]

    post_dbt = EmptyOperator(task_id="post_dbt")

    if aws_s3_example is not None:
        (
            pre_dbt
            >> pre_condition
            >> local_example
            >> aws_s3_example
            >> gcp_gs_example
            >> azure_abfs_example
            >> post_dbt
        )
    else:
        (pre_dbt >> pre_condition >> local_example >> gcp_gs_example >> azure_abfs_example >> post_dbt)
