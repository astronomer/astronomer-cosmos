.. _async-execution-mode:

Apache Airflow® async execution mode
=====================================

The ``airflow_async`` execution mode runs dbt model SQL with Airflow
`deferrable operators <https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html>`__
instead of invoking ``dbt run`` per model. Workers are released while the warehouse
runs the SQL, which can raise task throughput for long-running models.

It is available for BigQuery and Snowflake. On **BigQuery**, this mode has been
measured at roughly **35% faster** than Cosmos ``LOCAL`` (see the table below).
Snowflake support uses the same setup and compile pattern with
``SnowflakeSqlApiOperator``; no comparable measurement is available for Snowflake.

While this mode was introduced in Cosmos 1.9, use the latest Cosmos release for
performance and correctness fixes.

In this mode, a ``SetupAsyncOperator`` pre-generates SQL for the dbt project and
uploads it to Airflow XCom or a remote location. Airflow only uses a remote
location if you set ``AIRFLOW__COSMOS__REMOTE_TARGET_PATH`` and
``AIRFLOW__COSMOS__REMOTE_TARGET_PATH_CONN_ID``. Model tasks then run as
``DbtRunAirflowAsyncOperator`` subclasses:

- BigQuery: ``BigQueryInsertJobOperator``
- Snowflake: ``SnowflakeSqlApiOperator`` (Snowflake SQL API, ``deferrable=True``),
  which requires ``apache-airflow-providers-snowflake`` (extra:
  ``astronomer-cosmos[snowflake]``)

You can also use other existing provider-operator features, such as the BigQuery UI job links when targeting BigQuery.

Snowflake support at a glance
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

**Supported**

- Materializations: ``table``, ``view``, ``incremental``
- Incremental strategies: ``merge`` (including ``tmp_relation_type`` ``table`` or
  ``transient``), ``delete+insert``, ``append``, ``insert_overwrite``
- ``on_schema_change='ignore'`` (the default)
- Model pre-/post-hooks (including multi-statement hooks), grants,
  ``copy_grants``, enforced contracts, custom schemas, SQL with comments or
  semicolons inside string literals
- Per-model ``snowflake_warehouse`` (replayed via captured ``USE WAREHOUSE``)
- Per-model and profile-level ``query_tag`` (passed as the SQL API request
  ``parameters.query_tag``; the Snowflake provider defaults that field to
  ``""``, which would otherwise clear tags set only via ``ALTER SESSION`` or
  ``session_parameters``)
- Remote SQL storage (``AIRFLOW__COSMOS__REMOTE_TARGET_PATH``) and XCom
- Key-pair JWT authentication for the SQL API
- Airflow Assets / Datasets after async SQL completes (URI uses the model's
  resolved database, schema, and alias captured during setup against the real
  profile, so mock-profile ``dbt ls`` does not emit ``mock_value``)

**Unsupported (fail with a clear error during setup or execute)**

- ``incremental_strategy='microbatch'``
- ``on_schema_change`` values other than ``ignore``
- Other materializations such as dynamic tables
- ``persist_docs`` with ``columns: true``
- Project ``on-run-start`` / ``on-run-end`` hooks that write to the warehouse
  (including multi-statement hooks that start with ``USE`` / ``SELECT`` and then
  write)
- ``enable_setup_async_task=False``
- dbt Fusion and dbt 2.x / ``dbt-oss``
- Password-only Snowflake connections for the deferrable model tasks (SQL API)

Session-only project hooks (for example ``USE`` or ``ALTER SESSION`` with no
writes) are not rejected; they run only in the setup session and are not
replayed on model tasks. Session statements inside **model** hooks (and dbt's
own ``snowflake_warehouse`` / ``query_tag`` directives) are captured with the
model SQL: warehouse changes are replayed as SQL, while ``query_tag`` is applied
through the SQL API ``parameters.query_tag`` field (see support list above).
Other profile session settings beyond ``query_tag`` are not applied to SQL API
sessions. Ephemeral models are rendered as ``EmptyOperator`` no-ops by default
(same as other execution modes) and are not sent through the SQL API; downstream
models that inline them still work.

**Differences from** ``ExecutionMode.LOCAL``

- String columns are not widened. Before an incremental ``MERGE`` or ``INSERT``,
  dbt normally alters a target ``VARCHAR(n)`` column when the new data has a
  larger size. Setup does not create the temporary relation dbt compares against,
  so no ``ALTER`` is recorded, and the model task fails if a value is longer than
  the target column. Widen the column in Snowflake or run the model once with
  ``ExecutionMode.LOCAL``. This also applies to columns built from string literals,
  because Snowflake gives them the length of the literal.
- ``SELECT`` statements in model hooks run with the model, not during setup.
  Queries whose result dbt needs to compile the model, such as ``run_query`` in a
  macro, still run during setup, so they must not have side effects.
- ``SELECT`` statements in project ``on-run-start`` / ``on-run-end`` hooks run
  once during setup, before any model is built.

**Tested versions (live smoke)**

- Smoke project on dbt-snowflake 1.8 through 1.12 on Airflow 3.4, and separately
  on Airflow 2.11 (not a full cross-product matrix)
- From Cosmos 1.16.0 the supported product path for ``AIRFLOW_ASYNC`` is
  Airflow 3+

Install with ``astronomer-cosmos[dbt-snowflake, snowflake]`` (the ``snowflake``
extra includes ``aiohttp``).

Advantages of Airflow Async Mode
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

- **Improved Task Throughput:** Async tasks free up Airflow workers by leveraging the Airflow Trigger framework. While long-running SQL transformations are executing in the data warehouse, the worker is released and can handle other tasks, increasing overall task throughput.
- **Better Resource Utilization:** By minimizing idle time on Airflow workers, async tasks allow more efficient use of compute resources. Workers aren't blocked waiting for external systems and can be reused for other work while waiting on async operations.
- **Faster Task Execution:** With Cosmos ``SetupAsyncOperator``, the SQL transformations are precompiled and uploaded to XCom (default behaviour) or a remote location. Instead of invoking a full dbt run during each dbt model task, the SQL files are downloaded from this XCom or remote path and executed directly. This eliminates unnecessary overhead from running the full dbt command, resulting in faster and more efficient task execution.

We have `observed <https://github.com/astronomer/astronomer-cosmos/pull/1934>`_ the following performance improvements by running a dbt project with 129 models **on BigQuery**:

+----------------------------------------------+--------------------------+
| How the dbt pipeline was executed            | Execution Time (seconds) |
+==============================================+==========================+
| ``dbt run`` with dbt Core 1.10               | 13                       |
+----------------------------------------------+--------------------------+
| Cosmos 1.11 with ExecutionMode.LOCAL         | 11                       |
+----------------------------------------------+--------------------------+
| Cosmos 1.11 with ExecutionMode.AIRFLOW_ASYNC | 7                        |
+----------------------------------------------+--------------------------+


Getting started with Airflow async mode
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

This guide walks you through setting up an Astro CLI project and running a Cosmos-based DAG with a deferrable operator, enabling asynchronous task execution in Apache Airflow.

Prerequisites
+++++++++++++

- `Astro CLI <https://www.astronomer.io/docs/astro/cli/install-cli>`_
- Airflow>=3.0 (from Cosmos 1.16.0, ``AIRFLOW_ASYNC`` is no longer supported on Airflow 2.x, so stay on Cosmos 1.15.x or older if you cannot upgrade)

1. Create Astro-CLI project
+++++++++++++++++++++++++++

Run the following command in your terminal:

.. code-block:: bash

    astro dev init

This will create an Astro project with the following structure:

.. code-block:: bash

    .
    ├── Dockerfile
    ├── README.md
    ├── airflow_settings.yaml
    ├── dags/
    ├── include/
    ├── packages.txt
    ├── plugins/
    ├── requirements.txt
    └── tests/


2. Update Dockerfile
++++++++++++++++++++

Edit your Dockerfile to ensure all necessary requirements are included.

.. code-block:: bash

    FROM astrocrpublic.azurecr.io/runtime:3.0-2


3. Add astronomer-cosmos dependency
+++++++++++++++++++++++++++++++++++

In your ``requirements.txt``, add the extras for your target. For BigQuery:

.. code-block:: bash

    astronomer-cosmos[dbt-bigquery, google]>=1.9

For Snowflake:

.. code-block:: bash

    astronomer-cosmos[dbt-snowflake, snowflake]


4. Create Airflow DAG
+++++++++++++++++++++

1. Create a new DAG file: ``dags/cosmos_async_dag.py``

**BigQuery** — update the ``dataset`` and ``project``:

.. code-block:: python

    import os
    from datetime import datetime
    from pathlib import Path

    from cosmos import (
        DbtDag,
        ExecutionConfig,
        ExecutionMode,
        ProfileConfig,
        ProjectConfig,
    )
    from cosmos.profiles import GoogleCloudServiceAccountDictProfileMapping

    DEFAULT_DBT_ROOT_PATH = Path(__file__).resolve().parent / "dbt"
    DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
    DBT_ADAPTER_VERSION = os.getenv("DBT_ADAPTER_VERSION", "1.9")

    cosmos_async_dag = DbtDag(
        project_config=ProjectConfig(
            DBT_ROOT_PATH / "jaffle_shop",
        ),
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profile_mapping=GoogleCloudServiceAccountDictProfileMapping(
                conn_id="gcp_conn",
                profile_args={
                    "dataset": "cosmos_async_demo",
                    "project": "astronomer-**",
                },
            ),
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.AIRFLOW_ASYNC,
            async_py_requirements=[f"dbt-bigquery=={DBT_ADAPTER_VERSION}"],
        ),
        schedule=None,
        start_date=datetime(2025, 1, 1),
        catchup=False,
        dag_id="cosmos_async_dag",
        operator_args={
            "location": "US",
            "install_deps": True,
            "full_refresh": True,
            "virtualenv_dir": "dbt_venv",
        },
    )

**Snowflake** — use a Snowflake Airflow connection with key-pair JWT auth for
the SQL API (password alone is not enough for the deferrable model tasks).
Use ``SnowflakePrivateKeyPemProfileMapping`` when the connection Extra has
``private_key_content``, or ``SnowflakePrivateKeyFilePemProfileMapping`` when it
has ``private_key_file``. See also ``dev/dags/example_snowflake_async.py``.
CI sets ``DBT_ADAPTER_VERSION`` from the dbt matrix; the default below is for local runs:

.. code-block:: python

    import os
    from datetime import datetime
    from pathlib import Path

    from cosmos import (
        DbtDag,
        ExecutionConfig,
        ExecutionMode,
        ProfileConfig,
        ProjectConfig,
        RenderConfig,
    )
    from cosmos.constants import TestBehavior
    from cosmos.profiles import SnowflakePrivateKeyPemProfileMapping

    DEFAULT_DBT_ROOT_PATH = Path(__file__).resolve().parent / "dbt"
    DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
    DBT_ADAPTER_VERSION = os.getenv("DBT_ADAPTER_VERSION", "1.12.6")

    cosmos_async_snowflake_dag = DbtDag(
        project_config=ProjectConfig(DBT_ROOT_PATH / "snowflake_async"),
        profile_config=ProfileConfig(
            profile_name="snowflake_async",
            target_name="dev",
            profile_mapping=SnowflakePrivateKeyPemProfileMapping(
                conn_id="snowflake_default",
                profile_args={
                    "database": "ANALYTICS",
                    "schema": "COSMOS_ASYNC",
                    "warehouse": "COMPUTE_WH",
                    "account": "xy12345",
                },
            ),
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.AIRFLOW_ASYNC,
            async_py_requirements=[f"dbt-snowflake=={DBT_ADAPTER_VERSION}"],
        ),
        render_config=RenderConfig(test_behavior=TestBehavior.AFTER_EACH),
        schedule=None,
        start_date=datetime(2025, 1, 1),
        catchup=False,
        dag_id="cosmos_async_snowflake_dag",
        operator_args={
            "install_deps": True,
        },
    )

2. Folder structure for dbt project

- Add a valid dbt project inside your Airflow project under ``dags/dbt/``.
- Name the dbt project directory after the ``name`` in ``dbt_project.yml`` (see the
  project-directory limitation below).


5. Start the project
++++++++++++++++++++

Launch the Airflow project locally:

.. code-block:: bash

    astro dev start

This will:

- Spin up the scheduler, webserver, and triggerer (needed for deferrable operators)
- Expose Airflow UI at http://localhost:8080

6. Create Airflow connection
++++++++++++++++++++++++++++

**BigQuery** — create an Airflow connection with the following configuration:

- Connection ID: gcp_conn
- Connection Type: google_cloud_platform
- Extra Fields JSON:

.. code-block:: bash

    {
      "project": "astronomer-**",
      "keyfile_dict": {
        "type": "***",
        "project_id": "***",
        "private_key_id": "***",
        "private_key": "***",
        "client_email": "***",
        "client_id": "***",
        "auth_uri": "***",
        "token_uri": "***",
        "auth_provider_x509_cert_url": "***",
        "client_x509_cert_url": "***",
        "universe_domain": "***"
      }
    }

**Snowflake** — create a Snowflake connection with key-pair auth in the Extra:
``private_key_content`` with ``SnowflakePrivateKeyPemProfileMapping``, or
``private_key_file`` with ``SnowflakePrivateKeyFilePemProfileMapping``. Password
alone is enough for the setup/compile path through dbt, but not for the
deferrable ``SnowflakeSqlApiOperator`` model tasks.


7. Execute the DAG
++++++++++++++++++

1. Visit the Airflow UI at ``http://localhost:8080``
2. Enable the DAG: ``cosmos_async_dag``
3. Trigger the DAG manually

.. image:: /_static/jaffle_shop_async_execution_mode.png
    :alt: Cosmos dbt Async DAG
    :align: center

The ``run`` tasks will run asynchronously via the deferrable operator, freeing up worker slots while waiting on I/O or long-running tasks.


Control where to upload the SQL files
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For optimal performance we encourage to keep Cosmos standard behaviour (introduced in 1.11), which is to upload the SQL files to XCom, instead of a remote object location.

For the benchmark example described in a previous section, there was an overhead of ~500 seconds with remote SQL file upload/download, but only ~2 seconds using XCom, which can outweigh the performance  improvements introduced by using deferrable operators.

However, if you want to upload the SQL files to a remote object location instead of XCom, you can set the following environment variables:

.. code-block:: bash

    AIRFLOW__COSMOS__REMOTE_TARGET_PATH=gs://cosmos_remote_target_demo
    AIRFLOW__COSMOS__REMOTE_TARGET_PATH_CONN_ID=gcp_conn


Limitations
~~~~~~~~~~~

1. **Limited to dbt models**: Only dbt resource type models are run asynchronously using Airflow deferrable operators. Other resource types are executed synchronously, similar to the local execution mode.

2. **Supported targets**: BigQuery and Snowflake. Other adapters are on the roadmap; an unsupported profile type fails when the async operator class cannot be loaded.

3. **ProfileMapping parameter required**: You need to specify the ``ProfileMapping`` parameter in the ``ProfileConfig`` for your DAG. Refer to the example DAG below for details on setting this parameter.

4. **Location parameter required (BigQuery)**: For BigQuery you must specify the location of the dataset in the ``operator_args`` of the ``DbtDag`` or ``DbtTaskGroup``. The example DAG below provides guidance on this.

5. **async_py_requirements parameter required**: If you're using the default approach of having a setup task, you must specify the necessary dbt adapter Python requirements based on your profile type for the async execution mode in the ``ExecutionConfig`` of your ``DbtDag`` or ``DbtTaskGroup``. The example DAG below provides guidance on this.

6. **Creation of new isolated virtual environment for each task run**: By default, the ``SetupAsyncOperator`` creates and executes within a new isolated virtual environment for each task run, which can cause performance issues. To reuse an existing virtual environment, use the ``virtualenv_dir`` parameter within the ``operator_args`` of the ``DbtDag``. Pass an **absolute** path: a relative ``virtualenv_dir`` is resolved from the worker's current working directory, while dbt runs under a temporary project directory, so the reused ``dbt`` binary may not be found. We have observed that for ``dbt-bigquery``, the ``SetupAsyncOperator`` executes approximately 30% faster when reusing an existing virtual environment, particularly for transformations that take around 10 minutes to complete.

7. **Performance degradation when uploading to remote object location**: Even though it is possible to upload the SQL files to a remote object location by setting environment variables, it is slow. We observed that this introduces a significant overhead in the execution time (500s for 129 models).

8. **TeardownAsyncOperator limitation**: When using a remote object location, in addition to the ``SetupAsyncOperator``, a ``TeardownAsyncOperator`` is also added to the DAG. This task will delete the SQL files from the remote location by the end of the DAG Run. This is can lead to a limitation from a retry perspective, as described in the issue `#2066 <https://github.com/astronomer/astronomer-cosmos/issues/2066>`_. This can be avoided by setting the ``enable_teardown_async_task`` configuration to ``False``, as described in the :ref:`enable_teardown_async_task` section.

9. **Incremental models (BigQuery)**: Incremental models using the ``merge`` or ``insert_overwrite`` strategy are not supported on BigQuery. Use ``ExecutionMode.LOCAL`` for those models.

10. **Snowflake setup async**: Setup mocks warehouse writes and records multi-statement run SQL (temporary relation, transaction, merge or equivalent, cleanup, model hooks, and per-model ``USE WAREHOUSE`` / ``query_tag`` session directives) for the SQL API. It also records each model's resolved database, schema, and alias (from the real profile used at setup) into the flushed run SQL so Asset URIs stay correct under mock-profile ``dbt ls``. It sends read-only metadata statements so incremental reruns compile as incremental. Multi-statement strings are classified per statement, so a hook that starts with ``USE`` or ``SELECT`` and then writes is mocked rather than sent to Snowflake during setup. The ``CREATE SCHEMA IF NOT EXISTS`` statements that dbt issues before running models are captured and prepended to each model's SQL; prefer seeds or another local task that creates the schema when that fits your project. Unsupported configs listed under "Snowflake support at a glance" fail clearly during setup or execute.

11. **Multi-statement SQL (Snowflake)**: Cosmos defaults ``statement_count=0`` (variable ``MULTI_STATEMENT_COUNT``) so multi-statement compiled SQL can run in one deferrable task. You can pass an exact ``statement_count`` via ``operator_args``. Some SQL API commands remain unsupported (for example ``PUT`` / ``GET`` / certain ``CALL`` forms); see the Snowflake SQL API docs.

12. **Snowflake SQL API authentication**: ``SnowflakeSqlApiOperator`` authenticates with key-pair JWT. Use a key-pair Airflow Snowflake connection for the deferrable run tasks. Match the profile mapping to the Extra field: ``SnowflakePrivateKeyPemProfileMapping`` for ``private_key_content``, ``SnowflakePrivateKeyFilePemProfileMapping`` for ``private_key_file``. Password-based ``ProfileMapping`` still works for the setup/compile path that talks to Snowflake through dbt.

13. **Project directory name must match the dbt project name**: The model tasks look for the SQL compiled by the ``SetupAsyncOperator`` under the name of the dbt project directory, while dbt writes it under the ``name`` in ``dbt_project.yml``. When the two differ, the model tasks fail to find the SQL, as described in the issue `#3218 <https://github.com/astronomer/astronomer-cosmos/issues/3218>`_. Until this is fixed, name the dbt project directory after the ``name`` in ``dbt_project.yml``.

For a comparison between different Cosmos execution modes, please, check the :ref:`execution-modes-comparison` section.
