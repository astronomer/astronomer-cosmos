.. _scheduling:

Scheduling
==========

Because Cosmos uses `Apache Airflow® <https://airflow.apache.org/>`_ to power scheduling, you can leverage Airflow's scheduling capabilities to schedule your dbt projects. This includes cron-based scheduling, timetables, and data-aware scheduling. For more info on Airflow's scheduling capabilities, check out the Airflow documentation or check out the `Astronomer documentation <https://www.astronomer.io/docs/learn/scheduling-in-airflow>`_.

Time-based scheduling
~~~~~~~~~~~~~~~~~~~~~

To schedule a dbt project on a time-based schedule, you can use Airflow's scheduling options. For example, to run a dbt project every day starting on January 1, 2023, you can use the following DAG:

.. code-block:: python

    from cosmos import DbtDag

    jaffle_shop = DbtDag(
        # ...
        start_date=datetime(2023, 1, 1),
        schedule="@daily",
    )

.. _data-aware-scheduling:

Data-aware scheduling
~~~~~~~~~~~~~~~~~~~~~

`Apache Airflow® <https://airflow.apache.org/>`_ 2.4 introduced the concept of `scheduling based on Datasets <https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/datasets.html>`_.

By default, Cosmos emits `Airflow Datasets <https://airflow.apache.org/docs/apache-airflow/stable/concepts/datasets.html>`_ when running dbt projects. This allows you to use Airflow's data-aware scheduling capabilities to schedule your dbt projects. Cosmos emits datasets using the OpenLineage URI format, as detailed in the `OpenLineage Naming Convention <https://github.com/OpenLineage/OpenLineage/blob/main/spec/Naming.md>`_.

.. important::

   This feature is only available for ``ExecutionMode.LOCAL``, ``ExecutionMode.VIRTUALENV``, ``ExecutionMode.WATCHER`` and ``ExecutionMode.AIRFLOW_ASYNC``.

.. note::

   Since Cosmos v1.15.0, ephemeral dbt models are rendered as ``EmptyOperator`` tasks by default (``RenderConfig.ephemeral_models_as_empty_operator=True``). These tasks do not run dbt and therefore do not emit datasets, so a DAG scheduled on an ephemeral model's dataset will not be triggered by it. Set ``ephemeral_models_as_empty_operator=False`` to render ephemeral models as regular dbt run tasks and keep emitting their datasets.

Cosmos calculates these URIs during the task execution, by using the library `OpenLineage Integration Common <https://pypi.org/project/openlineage-integration-common/>`_.

This block illustrates a Cosmos-generated dataset for Postgres:

.. code-block:: python

    Dataset("postgres://host:5432/database.schema.table")

The table in the URI is the relation that dbt materializes, which is the model's ``alias``. For a `versioned model <https://docs.getdbt.com/docs/mesh/govern/model-versions>`_ such as ``stg_users`` with ``v: 1``, the URI ends with ``stg_users_v1``, and a model with a custom ``alias`` uses that alias.

.. note::

   On Airflow 3 versions before 3.3.2, the Assets tab in the UI may appear empty even though Cosmos tasks emit asset events. Cosmos registers the per-model assets at task runtime through an ``AssetAlias``, and no DAG file declares them. Airflow treats such assets as inactive, and the Assets tab and ``GET /api/v2/assets`` hide inactive assets by default. The asset events, lineage and scheduling on the DAG run are not affected. Airflow 3.3.2 fixes this (`apache/airflow#71555 <https://github.com/apache/airflow/pull/71555>`_). On earlier versions, upgrade Airflow, or list the assets with ``GET /api/v2/assets?only_active=false`` or ``airflow assets list``.


For example, let's say you have:

- A dbt project (``project_one``) with a model called ``my_model`` that runs daily
- A second dbt project (``project_two``) with a model called ``my_other_model`` that you want to run immediately after ``my_model``

We are assuming that the Database used is Postgres, the host is ``host``, the database is ``database`` and the schema is ``schema``.

Then, you can use Airflow's data-aware scheduling capabilities to schedule ``my_other_model`` to run after ``my_model``. For example, you can use the following DAGs:

.. code-block:: python

    from cosmos import DbtDag

    project_one = DbtDag(
        # ...
        start_date=datetime(2023, 1, 1),
        schedule="@daily",
    )

    project_two = DbtDag(
        schedule=[Dataset("postgres://host:5432/database.schema.my_model")],
        dbt_project_name="project_two",
    )

In this scenario, ``project_one`` runs once a day and ``project_two`` runs immediately after ``project_one``. You can view these dependencies in Airflow's UI.


Examples
++++++++

This example DAG:

..
   The following renders in Sphinx but not Github:

.. literalinclude:: ../../../../dev/dags/basic_cosmos_dag.py
    :language: python
    :start-after: [START local_example]
    :end-before: [END local_example]


Will trigger the following DAG to be run:

.. code-block:: python

    from datetime import datetime
    from airflow import DAG
    from airflow.datasets import Dataset
    from airflow.operators.empty import EmptyOperator

    with DAG(
        "dataset_triggered_dag",
        description="A DAG that should be triggered via Dataset",
        start_date=datetime(2024, 9, 1),
        schedule=[Dataset(uri="postgres://0.0.0.0:5434/postgres.public.orders")],
    ) as dag:
        t1 = EmptyOperator(
            task_id="task_1",
        )
        t2 = EmptyOperator(
            task_id="task_2",
        )

        t1 >> t2


It is also possible to trigger DAGs to be run by using ``DatasetAliases``:

.. code-block:: python

    from datetime import datetime
    from airflow import DAG
    from airflow.datasets import DatasetAlias
    from airflow.operators.empty import EmptyOperator

    with DAG(
        "datasetalias_triggered_dag",
        description="A DAG that should be triggered via Dataset alias",
        start_date=datetime(2024, 9, 1),
        schedule=[DatasetAlias(name="basic_cosmos_dag__orders__run")],
    ) as dag:

        t3 = EmptyOperator(
            task_id="task_3",
        )

        t3


Dataset URI Patterns
++++++++++++++++++++

Cosmos generates dataset URIs using the `OpenLineage naming convention <https://openlineage.io/docs/spec/naming/>`_.
Each URI is composed of a **namespace** (derived from the database connection) and a **name** (derived from the dbt model's
database, schema, and table/alias).

The general format is:

- **Airflow 2**: ``<namespace>/<database>.<schema>.<table>``
- **Airflow 3**: ``<namespace>/<database>/<schema>/<table>``

The namespace depends on your database adapter:

+---------------+-----------------------------------------------+------------------------------+
| Adapter       | Namespace format                              | Example                      |
+===============+===============================================+==============================+
| Postgres      | ``postgres://<host>:<port>``                  | ``postgres://myhost:5432``   |
+---------------+-----------------------------------------------+------------------------------+
| Snowflake     | ``snowflake://<account>``                     | ``snowflake://xy12345``      |
+---------------+-----------------------------------------------+------------------------------+
| BigQuery      | ``bigquery``                                  | ``bigquery``                 |
+---------------+-----------------------------------------------+------------------------------+
| Redshift      | ``redshift://<host>:<port>``                  | ``redshift://myhost:5439``   |
+---------------+-----------------------------------------------+------------------------------+
| Databricks    | ``databricks://<host>``                       | ``databricks://myhost``      |
+---------------+-----------------------------------------------+------------------------------+
| Trino         | ``trino://<host>:<port>``                     | ``trino://myhost:8080``      |
+---------------+-----------------------------------------------+------------------------------+
| SQL Server    | ``mssql://<server>:<port>``                   | ``mssql://myserver:1433``    |
+---------------+-----------------------------------------------+------------------------------+
| Athena        | ``awsathena://athena.<region>.amazonaws.com`` | ``awsathena://athena...``    |
+---------------+-----------------------------------------------+------------------------------+
| DuckDB        | ``duckdb://<path>``                           | ``duckdb:///tmp/my.db``      |
+---------------+-----------------------------------------------+------------------------------+
| ClickHouse    | ``clickhouse://<host>:<port>``                | ``clickhouse://myhost:8123`` |
+---------------+-----------------------------------------------+------------------------------+
| Spark         | ``spark://<host>:<port>``                     | ``spark://myhost:10001``     |
+---------------+-----------------------------------------------+------------------------------+

.. note::

   Dataset emission is only supported for adapters that the `OpenLineage dbt integration
   <https://github.com/OpenLineage/OpenLineage/tree/main/integration/dbt>`_ supports.
   Adapters like MySQL, Oracle, Vertica, Exasol, and Teradata do not emit datasets in any execution mode.

For example, a Postgres model ``customers`` in database ``analytics`` and schema ``public`` running on
host ``myhost:5432`` produces:

- **Airflow 2**: ``postgres://myhost:5432/analytics.public.customers``
- **Airflow 3**: ``postgres://myhost:5432/analytics/public/customers``

To schedule a downstream DAG on this dataset, use the URI directly:

.. code-block:: python

    from airflow.datasets import Dataset

    # Airflow 2
    my_dataset = Dataset(uri="postgres://myhost:5432/analytics.public.customers")

    # Airflow 3
    my_dataset = Dataset(uri="postgres://myhost:5432/analytics/public/customers")

You can also inspect the URIs emitted by a Cosmos DAG at runtime by enabling the
``enable_uri_xcom`` setting — see `Emitting Dataset URIs as XCom`_ below.


How Dataset Emission Differs by Execution Mode
+++++++++++++++++++++++++++++++++++++++++++++++

+-------------------------------+--------------------------------------------+
| Execution Mode                | How datasets are emitted                   |
+===============================+============================================+
| ``LOCAL``, ``VIRTUALENV``     | Each dbt task emits its own datasets       |
|                               | using the OpenLineage library to parse     |
|                               | dbt artifacts (``manifest.json``,          |
|                               | ``run_results.json``) after execution.     |
+-------------------------------+--------------------------------------------+
| ``WATCHER``                   | The **producer** task runs ``dbt build``   |
|                               | once but does **not** emit datasets.       |
|                               | Instead, it reads the manifest to compute  |
|                               | per-model URIs and passes them to          |
|                               | **consumer** sensor tasks via XCom.        |
|                               | Each consumer emits the dataset for its    |
|                               | own model upon successful completion.      |
|                               | This preserves per-model granularity in    |
|                               | Airflow's data-aware scheduling.           |
+-------------------------------+--------------------------------------------+
| ``AIRFLOW_ASYNC``             | Each task emits its own datasets after     |
|                               | the async SQL execution completes.         |
|                               | URIs are constructed directly from the     |
|                               | task's BigQuery project, dataset, and      |
|                               | table name (BigQuery only).                |
+-------------------------------+--------------------------------------------+

.. important::

   **WATCHER mode caveats for dataset emission:**

   In ``LOCAL`` and ``VIRTUALENV`` modes, Cosmos delegates namespace resolution entirely to the
   `OpenLineage dbt integration <https://pypi.org/project/openlineage-integration-common/>`_
   library, which parses dbt artifacts at runtime. This means URIs always reflect the latest
   OL naming conventions.

   In ``WATCHER`` mode, Cosmos derives the dataset namespace from your ``ProfileConfig``
   using its own adapter-to-namespace mapping. This mapping was aligned with the OpenLineage
   library as of Cosmos 1.14.0. If a future OpenLineage release changes its namespace logic
   (e.g. changes a scheme or adds a new adapter), there is a window where ``WATCHER`` mode
   may produce slightly different URIs than ``LOCAL`` mode until Cosmos is updated to match.

   If you depend on exact URI parity between execution modes, verify that both modes produce
   the same URIs after upgrading either Cosmos or the OpenLineage library. You can inspect
   emitted URIs by enabling the ``enable_uri_xcom`` setting (see `Emitting Dataset URIs as XCom`_).


Asset event metadata
++++++++++++++++++++

On Airflow 3, each asset event that Cosmos emits carries what the dbt run did to that relation in the event ``extra``. The Airflow UI shows it on the asset page, under each event, and the REST API returns it from ``GET /api/v2/assets/events``. A Dag scheduled on the asset reads it from ``triggering_asset_events``:

.. code-block:: python

    from airflow.sdk import Asset, dag, task


    @dag(schedule=[Asset("postgres://myhost:5432/analytics/public/customers")])
    def customers_report():
        @task
        def report(triggering_asset_events=None):
            for events in triggering_asset_events.values():
                for event in events:
                    print(
                        event.extra.get("dbt_rows_affected"),
                        event.extra.get("dbt_execution_time_seconds"),
                    )

        report()


    customers_report()

Every key starts with ``dbt_`` and every value is a string, a number or a boolean, so a UI can plot a numeric key over time. A key is left out when dbt does not report a value for it. Only a node that dbt reports as ``success`` gets metadata. When Cosmos cannot read the metadata, it emits the asset without it, and the task is not affected. An unexpected error is logged as a warning. A missing ``run_results.json``, or an asset with no successful run result, is logged at debug level. In local and virtualenv mode, relations of one dbt run whose names differ only by case or quoting, such as ``Customers`` and ``customers``, get no metadata, since Cosmos cannot tell their run results apart.

+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| Key                            | Value                                                                              | Execution modes     |
+================================+====================================================================================+=====================+
| ``dbt_unique_id``              | The ``unique_id`` of the dbt node, such as ``model.jaffle_shop.customers``.        | All                 |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_resource_type``          | ``model``, ``seed`` or ``snapshot``.                                               | All                 |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_materialization``        | The materialization of the node, such as ``table``, ``view`` or ``incremental``.   | All (see below)     |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_relation_name``          | The relation, as dbt writes it, such as ``"analytics"."public"."customers"``.      | All                 |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_execution_time_seconds`` | How long dbt took to run the node, in seconds.                                     | All                 |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_invocation_id``          | The ``invocation_id`` of the dbt command that ran the node.                        | All                 |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_adapter_message``        | The message of the adapter response, such as ``SELECT 100``.                       | Local (see below)   |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_adapter_code``           | The code of the adapter response, such as ``SELECT`` or ``CREATE VIEW``.           | Local (see below)   |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_rows_affected``          | The rows the adapter says the statement changed. Left out when it reports ``-1``.  | Local (see below)   |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_bytes_processed``,       | The bytes the query processed and billed, and its slot milliseconds (BigQuery).    | Local (see below)   |
| ``dbt_bytes_billed``,          |                                                                                    |                     |
| ``dbt_slot_ms``                |                                                                                    |                     |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+
| ``dbt_query_id``,              | The id of the query (for example Snowflake) or of the job (BigQuery).              | Local (see below)   |
| ``dbt_job_id``                 |                                                                                    |                     |
+--------------------------------+------------------------------------------------------------------------------------+---------------------+

.. important::

   ``dbt_rows_affected`` is the number the adapter returns for the statement dbt ran, not the number of rows in the table. It depends on the adapter and the materialization. For example, Postgres reports the rows that a ``create table as`` inserted, a view reports ``-1``, which Cosmos leaves out, and some warehouses report ``1`` for a ``create table as``.

Execution modes:

- ``LOCAL`` and ``VIRTUALENV`` read every key from ``target/run_results.json`` in the project directory, and the materialization from the node that ``DbtDag`` or ``DbtTaskGroup`` rendered. An operator used on its own has no rendered node, so its events have no ``dbt_materialization``. Like the other Cosmos features that read dbt artifacts, this reads ``target/``. A ``target-path`` in ``dbt_project.yml`` or ``DBT_TARGET_PATH`` moves the file, so the assets are emitted without metadata. A ``--target-path`` in ``dbt_cmd_flags`` also moves it away from where OpenLineage looks, so that task emits no assets at all, as before this change. Cosmos matches a run result to an asset by comparing dbt's ``relation_name`` with the dataset name that OpenLineage reports. When the two differ, for example when one has two parts and the other three, the asset is emitted without metadata.
- ``WATCHER``, ``WATCHER_KUBERNETES`` and ``WATCHER_GCP_GKE`` read the keys from the dbt event that reports the node as finished, and the producer passes them to the consumer with the node status. The adapter response is only in a debug-level dbt event, so these events do not have the adapter keys.
- When a ``WATCHER`` consumer builds its node itself, for example on a retry or after dbt skipped the node for an upstream failure, the build runs like ``LOCAL`` and its event has every key of that build, the adapter keys included. A ``WATCHER_KUBERNETES`` or ``WATCHER_GCP_GKE`` consumer builds it in a pod, so that event has no metadata. A try never emits the same asset twice. When the build itself emits no asset, for example a seed that OpenLineage reports no outputs for, the consumer emits the assets that the producer reported, without metadata. A ``WATCHER_KUBERNETES`` or ``WATCHER_GCP_GKE`` consumer whose retry starts after the producer ended does not read the node status that holds the asset URIs, so it emits the asset from the manifest relation metadata, like ``KUBERNETES``. A try emits no event only when neither its own build nor the producer gives the consumer an asset URI, for example when no manifest is available.
- In ``AIRFLOW_ASYNC``, a model task that runs its SQL as a BigQuery job emits its asset without metadata, because the SQL does not run through dbt. The other tasks, such as seeds and snapshots, run like ``LOCAL`` and their events have the same keys.
- ``KUBERNETES``, ``AWS_EKS`` and ``GCP_GKE`` emit assets from the manifest relation metadata (see :ref:`kubernetes-known-limitations`). These assets do not carry dbt run metadata.
- ``DOCKER`` and the other container modes do not emit assets.

Airflow versions:

- Airflow 3.0 and later store the metadata on the asset event. Airflow 3.0 shows it on the asset page as a JSON string, and Airflow 3.1 and later as a collapsible JSON object.
- Airflow 3.0 to 3.1.2 group the events of an ``AssetAlias`` by their ``extra`` with a ``frozenset``, which accepts only values like strings and numbers. This is why every value is a scalar. Airflow 3.1.3 and later use JSON instead.
- Airflow 2 emits the datasets without metadata, as before.

The metadata is on the asset event, not on the asset. Several dbt nodes or Dags can emit the same asset, and Airflow does not merge the ``extra`` of an asset that two of them define differently.


Known limitations
+++++++++++++++++

Airflow 3.0 and beyond
^^^^^^^^^^^^^^^^^^^^^^

Airflow Asset (Dataset) URIs validation rules changed in Airflow 3.0.0 and OpenLineage URIs (standard used by Cosmos) are no longer valid in Airflow 3.

Therefore, if using Cosmos with Airflow 3, the Airflow Dataset URIs will be changed to use slashes instead of dots to separate the schema and table name.

Example of Airflow 2 Cosmos Dataset URI:
- postgres://0.0.0.0:5434/postgres.public.orders

Example of Airflow 3 Cosmos Asset URI:
- postgres://0.0.0.0:5434/postgres/public/orders


If you want to use the Airflow 3 URI standard while still using Airflow 2, please set:

.. code-block:: bash

    export AIRFLOW__COSMOS__USE_DATASET_AIRFLOW3_URI_STANDARD=1

Remember to update any DAGs that are scheduled using this dataset.

Slow task completion on Airflow 3.0 to 3.3.0
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

On Airflow 3, Cosmos emits one asset event per dbt model through the task's ``AssetAlias``. Before Airflow 3.3.1, Airflow loads the alias's whole event history to record each event, while holding the task instance lock (`apache/airflow#66853 <https://github.com/apache/airflow/issues/66853>`_).

As the alias grows, marking tasks as successful gets slower, and it can delay other tasks' heartbeats until they are killed. Tasks that run many models, such as ``DbtBuildLocalOperator`` or mapped tasks that share one alias, are the most affected.

To avoid it:

- Upgrade to Airflow 3.3.1 or later.
- If nothing consumes these assets, set ``emit_datasets=False`` in ``RenderConfig`` or in the operator, or per node with ``meta.cosmos.operator_kwargs``.
- Delete old asset events with ``airflow db clean --tables asset_event --clean-before-timestamp <timestamp>``. This only helps until the alias grows again.

Airflow 2 with ``enable_dataset_alias`` set to ``False``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

If using Cosmos with Airflow 2 and ``enable_dataset_alias`` set to ``False``,
users will experience the following issues:

- The task inlets and outlets generated by Cosmos will not be seen in the Airflow UI
- The scheduler logs will contain many messages saying "Orphaning unreferenced dataset"

Example of scheduler logs:

.. code-block:: text

    scheduler | [2023-09-08T10:18:34.252+0100] {scheduler_job_runner.py:1742} INFO - Orphaning unreferenced dataset 'postgres://0.0.0.0:5432/postgres.public.stg_customers'
    scheduler | [2023-09-08T10:18:34.252+0100] {scheduler_job_runner.py:1742} INFO - Orphaning unreferenced dataset 'postgres://0.0.0.0:5432/postgres.public.stg_payments'
    scheduler | [2023-09-08T10:18:34.252+0100] {scheduler_job_runner.py:1742} INFO - Orphaning unreferenced dataset 'postgres://0.0.0.0:5432/postgres.public.stg_orders'
    scheduler | [2023-09-08T10:18:34.252+0100] {scheduler_job_runner.py:1742} INFO - Orphaning unreferenced dataset 'postgres://0.0.0.0:5432/postgres.public.customers'


References about the root cause of these issues:

- https://github.com/astronomer/astronomer-cosmos/issues/522
- https://github.com/apache/airflow/issues/34206


``airflow dags test`` with DatasetAlias on Airflow 2
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

With ``enable_dataset_alias`` enabled (the default), the two issues previously described are resolved, since Cosmos uses ``DatasetAlias``
to support the dynamic creation of datasets during task execution. However, users may face ``sqlalchemy.orm.exc.FlushError``
errors if they attempt to run Cosmos-powered DAGs using ``airflow dags test``. This has been seen on Airflow 2.11.0.

We've reported this issue and it will be resolved in future versions of Airflow:

- https://github.com/apache/airflow/issues/42495

For users to overcome this limitation in local tests, until the Airflow community solves this, we introduced the configuration
``AIRFLOW__COSMOS__ENABLE_DATASET_ALIAS``, that is ``True`` by default. If users want to run ``dags test`` and not see ``sqlalchemy.orm.exc.FlushError``,
they can set this configuration to ``False``. It can also be set in the ``airflow.cfg`` file:

.. code-block:: ini

    [cosmos]
    enable_dataset_alias = False

Starting in Airflow 3, Cosmos users are no longer allowed to set ``AIRFLOW__COSMOS__ENABLE_DATASET_ALIAS`` to ``False``.


Emitting Dataset URIs as XCom
+++++++++++++++++++++++++++++

By default, Cosmos emits datasets as Airflow inlets/outlets but does not expose the raw dataset URIs as XCom values.
If you need access to the dataset URIs (for example, to use them in downstream tasks or for debugging purposes),
you can enable the ``enable_uri_xcom`` setting.

When enabled, Cosmos will push the outlet URIs to XCom with the key ``uri`` after each task execution that emits datasets.

To enable this feature, set the environment variable:

.. code-block:: bash

    export AIRFLOW__COSMOS__ENABLE_URI_XCOM=True

Or in your ``airflow.cfg``:

.. code-block:: ini

    [cosmos]
    enable_uri_xcom = True

When enabled, you can access the URIs in downstream tasks using XCom:

.. code-block:: python

    from airflow.decorators import task


    @task
    def process_uris(**context):
        ti = context["ti"]
        uris = ti.xcom_pull(task_ids="my_dbt_task", key="uri")
        for uri in uris:
            print(f"Processing dataset: {uri}")

.. note::

    This feature is available for all Airflow versions (2.4+) and works alongside the existing dataset emission behavior.
    The ``uri`` XCom contains a list of URI strings, even if there is only one outlet.
