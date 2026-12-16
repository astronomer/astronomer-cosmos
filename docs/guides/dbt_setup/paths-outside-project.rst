.. _paths-outside-project:

Reference paths outside the dbt project
=======================================

A dbt project can use files that live outside its own directory. Two common cases are a folder of models
shared by several projects, and a local package:

.. code-block:: yaml

    # dbt_project.yml
    model-paths: ["models", "../../shared_models"]

.. code-block:: yaml

    # packages.yml
    packages:
      - local: ../../packages/my_utils

Cosmos runs dbt from a temporary copy of the project directory, both to render the DAG and to run tasks. Since
Cosmos 1.17, it finds these references and makes the paths available next to the copy, so the relative paths
keep resolving. You don't need to configure anything.

What Cosmos detects
~~~~~~~~~~~~~~~~~~~

Cosmos reads these entries and keeps the relative paths that start above the project directory, such as
``../shared_models``:

- every ``*-paths`` list in ``dbt_project.yml``: ``model-paths``, ``macro-paths``, ``seed-paths``,
  ``snapshot-paths``, ``test-paths``, ``analysis-paths``, ``docs-paths``, ``asset-paths`` and so on;
- every ``local:`` package in ``packages.yml`` and ``dependencies.yml``.

Values that use ``env_var()`` are rendered with the environment dbt runs with: ``ProjectConfig.env_vars`` and the
worker environment, or only the task ``env`` when ``InvocationMode.SUBPROCESS`` runs dbt without ``append_env``.

Absolute paths work without any help from Cosmos, because dbt reads them directly. Paths inside the project
directory are already in the copy, and so are paths that pass through it first, such as
``models/../../shared_models``.

The temporary copy is nested deep enough that every ``..`` reference resolves inside the temporary directory.
For each reference, Cosmos links the first directory after the ``..`` components, ``../shared_models`` in the
example, to the same location next to the project. Nothing is copied, and the operating system resolves the rest of
the path inside the real directory, so further ``..`` components and symbolic links behave as they do when dbt
runs in the project directory. The temporary directory is removed when dbt finishes.

Changes to the referenced paths also refresh the ``dbt ls`` cache, as changes to the project itself do.

Where it applies
~~~~~~~~~~~~~~~~

Paths outside the project are made available when Cosmos runs dbt on the Airflow worker:

- rendering with ``LoadMode.DBT_LS``, including its cache;
- ``ExecutionMode.LOCAL``, ``ExecutionMode.VIRTUALENV``, ``ExecutionMode.WATCHER`` and
  ``ExecutionMode.AIRFLOW_ASYNC``.

They don't apply to the following, which don't run dbt from a temporary copy of the project on the worker:

- the container-based execution modes: ``ExecutionMode.DOCKER``, ``ExecutionMode.KUBERNETES``,
  ``ExecutionMode.AWS_EKS``, ``ExecutionMode.AWS_ECS``, ``ExecutionMode.AZURE_CONTAINER_INSTANCE``,
  ``ExecutionMode.GCP_CLOUD_RUN_JOB``, ``ExecutionMode.GCP_GKE``, ``ExecutionMode.WATCHER_KUBERNETES`` and
  ``ExecutionMode.WATCHER_GCP_GKE``. dbt runs inside the image, so put the referenced paths in the image at the
  same location relative to the project;
- ``LoadMode.DBT_MANIFEST`` and ``LoadMode.DBT_LS_FILE``, which read a file dbt has already produced and don't
  run dbt while rendering;
- ``LoadMode.CUSTOM``, which only parses the model, seed and snapshot directories configured in ``ProjectConfig``
  inside the project.

Limitations
~~~~~~~~~~~

- A value that uses dbt context other than ``env_var()``, such as ``var()`` or ``target``, can't be evaluated
  before dbt runs. Cosmos skips it and logs a message; if it points above the project directory, put the
  directory in place another way or use an absolute path.
- Cosmos only reads the files of the project itself. If a local package declares further ``local:`` packages
  above its own directory, those are not detected.
- A reference to a parent of the project directory, such as ``..``, can't be reproduced and is skipped with a
  warning.
- ``packages-install-path`` is not included: ``dbt deps`` writes to it, so it is handled like the project's
  packages folder.
