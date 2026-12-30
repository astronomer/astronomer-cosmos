"""
Example DAG for ``ExecutionMode.AIRFLOW_ASYNC`` against Snowflake.

Uses the ``snowflake_default`` connection with key-pair auth (``private_key_content``,
via ``SnowflakePrivateKeyPemProfileMapping``; use ``SnowflakePrivateKeyFilePemProfileMapping``
if the connection stores ``private_key_file`` instead). The Snowflake SQL API used by the
deferrable model tasks requires key-pair JWT or OAuth; password alone is not enough for
those tasks.

Optional: ``COSMOS_DEMO_SCHEMA`` (default ``cosmos_async``) and ``DBT_ADAPTER_VERSION``
(CI sets this from the dbt matrix; the default is for local runs without that env).
The dbt project directory name matches the ``name`` in ``dbt_project.yml``
(``snowflake_async``). Seeds are included so ``raw_events`` is loaded before models.
"""

import os
from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ExecutionMode, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import TestBehavior
from cosmos.profiles import SnowflakePrivateKeyPemProfileMapping

DBT_PROJECT_PATH = Path(__file__).parent / "dbt" / "snowflake_async"
DBT_ADAPTER_VERSION = os.getenv("DBT_ADAPTER_VERSION", "1.12.6")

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
    render_config=RenderConfig(test_behavior=TestBehavior.AFTER_EACH),
    operator_args={
        "install_deps": True,
        # Omit relative virtualenv_dir: DbtVirtualenvBaseOperator resolves it from the
        # worker cwd, while dbt runs under a temp project dir. Use an absolute path only
        # when you intentionally reuse a venv across runs.
    },
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    dag_id="example_snowflake_async",
    tags=["snowflake", "async"],
    default_args={"retries": 0},
)
# [END snowflake_airflow_async_execution_mode_example]
