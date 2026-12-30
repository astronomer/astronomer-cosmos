.. _kubernetes-exec:

Kubernetes exec execution mode
==============================

``ExecutionMode.KUBERNETES_EXEC`` runs dbt commands in an existing running Kubernetes
container using Airflow's ``KubernetesPodExecOperator``. Cosmos still creates tasks
and dependencies for individual dbt nodes, but does not create, restart or delete Pods.
This avoids provisioning a Pod for each task. Each command still starts a new dbt process.

Requirements
~~~~~~~~~~~~

Install the optional dependency on the Airflow workers and components that parse Dags:

.. code-block:: bash

    pip install 'astronomer-cosmos[kubernetes-exec]'

This mode requires ``apache-airflow-providers-cncf-kubernetes>=10.22.0``. Other Kubernetes
execution modes retain their existing minimum provider version.

The target container must already be running and provide:

- dbt, its database adapter and the ``env`` executable.
- The dbt project and installed dbt packages at the configured container path.
- A ``profiles.yml`` file and database credentials accessible to dbt.
- Writable directories for dbt's logs and generated artifacts.

The Airflow Kubernetes connection must reach the cluster and have permission to read
the target Pod and execute commands through ``pods/exec``. A non-running target fails
the task; Cosmos does not wait for the Pod to become ready.

Configure the mode
~~~~~~~~~~~~~~~~~~

Keep the manifest available to the Dag parser. ``dbt_project_path`` below is the path
inside the target container; ``dbt_executable_path`` also refers to that container.
It defaults to ``dbt`` on the container's ``PATH``, independently of the scheduler's
dbt installation. Set an explicit path to use a different executable in the container.
The container's default environment is inherited. ``ProjectConfig.env_vars`` adds or
overrides variables for each exec process without modifying the Pod configuration.

.. code-block:: python

    from cosmos import DbtDag, ExecutionConfig, ProjectConfig, RenderConfig
    from cosmos.constants import ExecutionMode, LoadMode

    dbt_dag = DbtDag(
        dag_id="dbt_existing_pod",
        project_config=ProjectConfig(
            manifest_path="/opt/airflow/dbt/manifest.json",
            project_name="analytics",
            env_vars={"DBT_PROFILES_DIR": "/opt/dbt/profiles"},
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.KUBERNETES_EXEC,
            dbt_project_path="/opt/dbt/analytics",
        ),
        operator_args={
            "pod_name": "dbt-runner",
            "namespace": "analytics",
            "container_name": "dbt",
            "kubernetes_conn_id": "kubernetes_default",
            "pool": "dbt_runner",
        },
        schedule=None,
        catchup=False,
    )

Create the ``dbt_runner`` Airflow pool with one slot before running this example.
Use that pool for every task and Dag that shares this Pod and project directory.
For parallel execution, provide independent workspaces or Pods, including separate
dbt target and log paths. Sharing writable artifacts between concurrent dbt processes
can corrupt their results. dbt also stores its partial parsing cache in the target
directory. Runs with different environment variables can invalidate each other's cache
when they share that directory.

Supported commands include run, build, seed, snapshot, test, source freshness, ls,
run-operation and clone. Their operators are available in
``cosmos.operators.kubernetes_exec`` for direct use outside ``DbtDag`` and ``DbtTaskGroup``.

Set ``execution_timeout`` in ``operator_args`` to a ``datetime.timedelta`` that allows
enough time for the longest dbt task. If the exec connection stays open but stops
sending output, Airflow can otherwise keep waiting after dbt finishes in the container.

Set ``do_xcom_push=True`` in ``operator_args`` to return command stdout through XCom,
using the provider's output size limit (``max_xcom_output_size``). This does not
collect dbt artifact files.

Pod lifecycle
~~~~~~~~~~~~~

The same mode supports a Pod created before a Dag run and removed afterwards, or a Pod
kept available by an external process. For a run-specific Pod, add setup and readiness
tasks before a ``DbtTaskGroup`` and a teardown task afterwards. Pass its name through
the templated ``pod_name`` argument. The process that owns the Pod is responsible for
its lifetime, readiness, project version and cleanup.

Limitations
~~~~~~~~~~~

- Pod creation options such as ``image``, ``volumes`` and ``container_resources`` do not
  apply. Configure them when creating the Pod.
- Exec does not rerun the image entrypoint. Any setup needed by dbt must already be
  available, or be performed by a wrapper executable selected with ``dbt_executable_path``.
- ``ProfileConfig`` selects the profile and target names only. Cosmos does not generate
  or copy profiles into the container, install packages, or collect dbt artifact files.
- Commands stream stdout and stderr to task logs. ``on_warning_callback`` is not supported;
  use dbt's ``warn_error`` option when warnings should fail a task.
- Execution is synchronous. This mode does not implement the Watcher protocol or deferral;
  see :ref:`kubernetes-exec-watcher` for the variant that does.
- A nonzero remote exit code fails the task. Closing the exec connection on cancellation
  does not guarantee the remote dbt process stops. Before retrying a disconnected or
  cancelled task, ensure the previous command has stopped to avoid overlapping executions.
- Container reuse removes Pod startup overhead, not dbt process startup or project parsing.

.. _kubernetes-exec-watcher:

Watcher variant
~~~~~~~~~~~~~~~

``ExecutionMode.WATCHER_KUBERNETES_EXEC`` applies the :ref:`watcher-kubernetes-execution-mode`
protocol to an existing container. A single producer task runs ``dbt build`` once per Dag run,
by exec in the target container. Each dbt node becomes a consumer sensor that follows the
producer's progress through XCom. Use it to start one dbt process per Dag run instead of one
per node, while the Pod's lifecycle stays outside Airflow.

.. code-block:: python

    from cosmos import DbtDag, ExecutionConfig, ProjectConfig, RenderConfig
    from cosmos.constants import ExecutionMode, LoadMode

    dag = DbtDag(
        dag_id="dbt_watcher_in_existing_pod",
        project_config=ProjectConfig(
            manifest_path="/usr/local/airflow/dbt/target/manifest.json"
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER_KUBERNETES_EXEC,
            dbt_project_path="/app/dbt",
            # The producer is the only task that writes; consumers must not hold its pool slot.
            setup_operator_args={"pool": "dbt_runner"},
        ),
        operator_args={
            "kubernetes_conn_id": "kubernetes_default",
            "namespace": "dbt",
            "pod_name": "dbt-runner-0",
            "container_name": "dbt",
        },
        schedule=None,
        catchup=False,
    )

The requirements and limitations above apply, with these differences:

- The producer runs ``dbt build --log-format json`` and parses its output for each node's
  status. Its output is not returned through XCom.
- When a consumer runs its node itself (after a manual clear, an Airflow retry, or a producer
  that failed before reporting the node), it runs the node by exec in the same container.
  That run does not take the producer's pool slot.
- The producer does not support Airflow retries, as in the other watcher modes.
- Cancelling the producer leaves its ``dbt build`` running in the container, as with any exec.
