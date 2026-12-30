"""
Example DAG for ``ExecutionMode.AIRFLOW_ASYNC`` against Snowflake.

Uses the ``snowflake_default`` connection with key-pair auth (``private_key_content``
or ``private_key_file``). The Snowflake SQL API used by the deferrable model tasks
requires key-pair JWT or OAuth; password alone is not enough for those tasks.

Optional: ``COSMOS_DEMO_SCHEMA`` (default ``cosmos_async``) and ``DBT_ADAPTER_VERSION``.
The dbt project directory name matches the ``name`` in ``dbt_project.yml``
(``snowflake_async``).
"""

import os
from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ExecutionMode, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import TestBehavior
from cosmos.profiles import SnowflakePrivateKeyPemProfileMapping

DBT_PROJECT_PATH = Path(__file__).parent / "dbt" / "snowflake_async"
DBT_ADAPTER_VERSION = os.getenv("DBT_ADAPTER_VERSION", "1.9")

profile_config = ProfileConfig(
    profile_name="snowflake_async",
    target_name="dev",
    profile_mapping=SnowflakePrivateKeyPemProfileMapping(
        conn_id="snowflake_default",
        profile_args={"schema": os.getenv("COSMOS_DEMO_SCHEMA", "cosmos_async")},
    ),
)

# [START snowflake_airflow_async_execution_mode_example]
example_snowflake_async = DbtDag(
    project_config=ProjectConfig(DBT_PROJECT_PATH),
    profile_config=profile_config,
    execution_config=ExecutionConfig(
        execution_mode=ExecutionMode.AIRFLOW_ASYNC,
        async_py_requirements=[f"dbt-snowflake=={DBT_ADAPTER_VERSION}"],
    ),
    render_config=RenderConfig(select=["path:models"], test_behavior=TestBehavior.AFTER_EACH),
    operator_args={
        "install_deps": True,
        "full_refresh": True,
        "virtualenv_dir": "dbt_venv_snowflake_async",
    },
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    dag_id="example_snowflake_async",
    tags=["snowflake", "async"],
    default_args={"retries": 0},
)
# [END snowflake_airflow_async_execution_mode_example]
