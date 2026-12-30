.. _caching:

Caching
=======

This page explains the caching strategies in ``astronomer-cosmos`` Astronomer Cosmos behavior.

All Cosmos caching mechanisms can be enabled or turned off in the ``airflow.cfg`` file or using environment variables.

.. note::
    For more information, see :ref:`configuring a Cosmos project <project-config>`.

Depending on the Cosmos version, it creates a cache for three types of data:

- The ``dbt ls`` output
- The dbt ``partial_parse.msgpack`` file
- The parsed manifest selectors

It is possible to turn off any cache in Cosmos by exporting the environment variable ``AIRFLOW__COSMOS__ENABLE_CACHE=0``.
Disabling individual types of cache in Cosmos is also possible, as explained below.

.. _render-config-cache:

Per-DAG cache settings
~~~~~~~~~~~~~~~~~~~~~~

By default, Cosmos derives the cache key from the DAG and task group IDs and stores local partial
parse files under the global :ref:`cache_dir` setting. You can override either setting independently
in :ref:`RenderConfig <render-config>`.

For example, a DAG factory might run the same project on two schedules. Set ``cache_identifier`` to
reuse the same ``dbt ls`` result. If this project needs more disk space, set ``cache_dir`` to a
dedicated volume mounted on the scheduler and workers. Other projects keep the global cache root.

.. code-block:: python

    from pathlib import Path

    from cosmos import LoadMode, RenderConfig

    render_config = RenderConfig(
        load_method=LoadMode.DBT_LS,
        cache_identifier="sales",
        cache_dir=Path("/mnt/dbt-cache"),
    )

With ``LoadMode.DBT_LS``, DAGs ``daily`` and ``weekly`` share the ``dbt ls`` result under the key
``cosmos_cache__sales``. Concurrent parses keep their local files separate under
``/mnt/dbt-cache/daily/target/`` and ``/mnt/dbt-cache/weekly/target/``. Cosmos always derives these
subdirectories from the DAG and task group IDs, even when the cache key is shared.

If two sets of IDs produce the same subdirectory, use different ``cache_dir`` roots. For example,
the DAG ``orders__daily`` and the task group ``daily`` in the DAG ``orders`` both use ``orders__daily/``.
Changing ``cache_identifier`` alone leaves that path unchanged.

Identifiers can contain letters, digits, underscores, dots and hyphens. Empty names, ``.`` and ``..`` are invalid.
Airflow Variable keys allow 250 characters, leaving 236 for an explicit identifier after the
``cosmos_cache__`` prefix. This limit does not apply to remote cache files.

Cosmos expands a leading ``~`` in ``cache_dir`` and rejects empty or relative paths.
Neither option enables caching when ``AIRFLOW__COSMOS__ENABLE_CACHE=0`` is set.

.. warning::
    Share an identifier only across DAGs or task groups that parse the same dbt project with identical
    settings. Avoid collisions with default identifiers. For example, if a ``DbtDag`` named ``sales``
    uses its default identifier, choose a different identifier for the shared cache.

    - Use the same load method because ``dbt ls`` and YAML selectors write to the same Airflow Variable
      for a given identifier. One can overwrite the other's result.
    - Use identical profile contents. For explicit identifiers, Cosmos checks the profile and target
      names when validating the ``dbt ls`` cache. It does not compare the resolved profile contents.
      Different ``profiles.yml`` files or different ``profile_args`` with ``enable_mock_profile=False``
      can produce different node lists even when the names match. Use separate identifiers to avoid
      rendering another DAG's nodes. If you update the shared profile without changing its name or
      target name, clear the cached ``dbt ls`` result or switch to a new identifier before the next parse.
    - Keep ``select``, ``exclude``, dbt vars and configured environment variables identical. Differences
      can cause each DAG to rerun ``dbt ls`` and replace the other's entry.

    Both ``delete_unused_dbt_cache`` (Airflow Variables) and ``delete_unused_dbt_remote_cache_files``
    (remote files) use the ``dag_id`` of the last writer. If that DAG becomes inactive, cleanup can
    delete an entry another DAG still reads. Changing an identifier while the writer stays active can
    leave the old Variable or remote file behind. Remove it only after all DAGs have stopped using it.

Caching the dbt ls output
~~~~~~~~~~~~~~~~~~~~~~~~~

(Introduced in Cosmos 1.5)

While parsing a dbt project using :ref:`LoadMode.DBT_LS <parsing-methods-dbt-ls>`, Cosmos uses subprocess to run ``dbt ls``.
This operation can be very costly; it can increase the DAG parsing times and affect not only the scheduler DAG processing but
also the tasks queueing time.

Cosmos 1.5 introduced a feature to mitigate the performance issue associated with ``LoadMode.DBT_LS`` by caching the output
of this command as an  `Airflow Variable <https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/variables.html>`_.
Based on an initial `analysis <https://github.com/astronomer/astronomer-cosmos/pull/1014>`_, enabling this setting reduced some DAGs task queueing from 30s to 0s. Additionally, some users `reported improvements of 84% <https://github.com/astronomer/astronomer-cosmos/pull/1014#issuecomment-2168185343>`_ in the DAG run time.

This feature is on by default. To turn it off, export the following environment variable: ``AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS=0``.

(Introduced in Cosmos 1.6 - Experimental feature)

Starting with Cosmos 1.6.0, users can also set a remote directory path to store this cache instead of using Airflow
Variables. To do so, you need to configure a remote cache directory. See :ref:`remote_cache_dir` and
:ref:`remote_cache_dir_conn_id` for more information. This is an experimental feature introduced in 1.6.0 to gather
user feedback. The ``remote_cache_dir`` will eventually be merged into the :ref:`cache_dir` setting in upcoming
releases.

**Choosing between Variable cache and remote cache**

By default, Cosmos stores this cache in an Airflow Variable, which is read directly from the Airflow metadata database
and is typically the fastest option. The remote cache directory stores the cache in object storage (S3, GCS, Azure Blob)
and trades that for portability across environments; in exchange, every DAG parse fetches the cache over the network.
On busy deployments, this has been observed to add roughly 2 to 4 seconds of latency per parse. If parse time matters
more than cross-environment portability for your workload, prefer the default Variable cache.

Disabling this cache entirely (``AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS=0``) is also supported, but means ``dbt ls`` runs
on every DAG parse cycle, which can significantly increase scheduler DAG processing time and task queueing time on
deployments with many Cosmos DAGs.

**How the cache is refreshed**

If using the default Variables cache approach, users can purge or delete the cache via Airflow UI by identifying and
deleting the cache key. In case you're using the alternative approach by setting the ``remote_cache_dir`` introduced
in Cosmos 1.6.0, you can delete the cache by removing the specific files by identifying them using your configured path
in the remote store.

Cosmos will refresh the cache in a few circumstances:

- if any files of the dbt project change
- if one of the arguments that affect the dbt ls command execution changes

To evaluate if the dbt project changed, it calculates the changes using a few of the MD5 of all the files in the directory.

Additionally, if any of the following DAG configurations are changed, we'll automatically purge the cache of the DAGs that use that specific configuration:

- ``ProjectConfig.dbt_vars``
- ``ProjectConfig.env_vars``
- ``ProjectConfig.partial_parse``
- ``RenderConfig.env_vars``
- ``RenderConfig.exclude``
- ``RenderConfig.select``
- ``RenderConfig.selector``

Finally, if users would like to define specific Airflow variables that, if changed, will cause the recreation of the cache, they can specify those by using:

- ``RenderConfig.airflow_vars_to_purge_dbt_ls_cache``

Example:

.. code-block:: python

    RenderConfig(airflow_vars_to_purge_dbt_ls_cache=["refresh_cache"])

**Cleaning up stale cache**

Not rarely, Cosmos DbtDags and DbtTaskGroups may be renamed or deleted. In those cases, to clean up the Airflow metadata database, it is possible to use the method ``delete_unused_dbt_ls_cache``.

The method deletes the Cosmos cache stored in Airflow Variables based on the last execution of their associated DAGs.

As an example, the following clean-up DAG will delete any cache associated with Cosmos that has not been used for the last five days:

.. literalinclude:: ../../dev/dags/example_cosmos_cleanup_dag.py
    :language: python
    :start-after: [START cache_example]
    :end-before: [END cache_example]

**Cache key**

The Airflow variables that represent the dbt ls cache are prefixed by ``cosmos_cache``.
By default, ``DbtDag`` keys use the DAG name. For ``DbtTaskGroup``, they include the group, its parent groups and the DAG.

Examples:

- The ``DbtDag`` "cosmos_dag" will have the cache represented by "cosmos_cache__basic_cosmos_dag".
- The ``DbtTaskGroup`` "customers" declared inside the DAG "basic_cosmos_task_group" will have the cache key "cosmos_cache__basic_cosmos_task_group__customers".

**Cache value**

The cache values contain a few properties:

- ``last_modified`` timestamp, represented using the ISO 8601 format.
- ``version`` is a hash that represents the version of the dbt project and arguments used to run dbt ls by the time Cosmos created the cache
- ``dbt_ls_compressed`` represents the dbt ls output compressed using zlib and encoded to base64 so Cosmos can record the value as a compressed string in the Airflow metadata database.
- ``dag_id`` is the DAG associated to this cache
- ``task_group_id`` is the TaskGroup associated to this cache
- ``cosmos_type`` is either ``DbtDag`` or ``DbtTaskGroup``

Caching the YAML selectors
~~~~~~~~~~~~~~~~~~~~~~~~~~

(Introduced in Cosmos 1.13)

While parsing a dbt project using :ref:`LoadMode.DBT_MANIFEST <parsing-methods-dbt-manifest>`, if a ``selector`` argument is provided to the :ref:`RenderConfig <render-config>` instance passed to the ``DbtDag`` or ``DbtTaskGroup``,
Cosmos will parse the preprocessed YAML selectors found in the manifest. The YAML selectors will be parsed into selection criteria that Cosmos will use to filter the dbt nodes to include in the Airflow DAG. The parsed selectors will be cached to improve performance during DAG parsing.

This feature is on by default. To turn it off, export the following environment variable: ``AIRFLOW__COSMOS__ENABLE_CACHE_DBT_YAML_SELECTORS=0``.

Similar to the caching of ``dbt ls`` output, users can also set a remote directory path to store this cache instead of using Airflow
Variables. To do so, you need to configure a remote cache directory. See :ref:`remote_cache_dir` and
:ref:`remote_cache_dir_conn_id` for more information. This is an experimental feature introduced in 1.6.0 to gather
user feedback. The ``remote_cache_dir`` will eventually be merged into the :ref:`cache_dir` setting in upcoming
releases.

**Choosing between Variable cache and remote cache**

By default, Cosmos stores this cache in an Airflow Variable, which is read directly from the Airflow metadata database
and is typically the fastest option. The remote cache directory stores the cache in object storage (S3, GCS, Azure Blob)
and trades that for portability across environments; in exchange, every DAG parse fetches the cache over the network.
On busy deployments, this has been observed to add roughly 2 to 4 seconds of latency per parse. If parse time matters
more than cross-environment portability for your workload, prefer the default Variable cache.

Disabling this cache entirely (``AIRFLOW__COSMOS__ENABLE_CACHE_DBT_YAML_SELECTORS=0``) is also supported, but means
the YAML selectors are reparsed on every DAG parse cycle, which can increase scheduler DAG processing time on
deployments with many Cosmos DAGs that use ``RenderConfig.selector``.

**How the cache is refreshed**

If using the default Variables cache approach, users can purge or delete the cache via Airflow UI by identifying and
deleting the cache key. In case you're using the alternative approach by setting the ``remote_cache_dir`` introduced
in Cosmos 1.6.0, you can delete the cache by removing the specific files by identifying them using your configured path
in the remote store.

Cosmos will refresh the cache in a few circumstances:

- if any files of the dbt project change
- if the YAML selectors in the manifest file change
- if the implementation of the YAML selector parsing logic changes

  - For new definitions of the dbt YAML selector specification.

To evaluate if the dbt project changed, it calculates the changes using a few of the MD5 of all the files in the directory.

Finally, if users would like to define specific Airflow variables that, if changed, will cause the recreation of the cache, they can specify those by using:

- ``RenderConfig.airflow_vars_to_purge_dbt_yaml_selectors_cache``

Example:

.. code-block:: python

    RenderConfig(airflow_vars_to_purge_dbt_yaml_selectors_cache=["refresh_cache"])

**Cleaning up stale cache**

Not rarely, Cosmos DbtDags and DbtTaskGroups may be renamed or deleted. In those cases, to clean up the Airflow metadata database, it is possible to use the method ``delete_unused_dbt_yaml_selectors_cache``.

The method deletes the Cosmos cache stored in Airflow Variables based on the last execution of their associated DAGs.

As an example, the following clean-up DAG will delete any cache associated with Cosmos that has not been used for the last five days:

.. literalinclude:: ../../dev/dags/example_cosmos_cleanup_dag.py
    :language: python
    :start-after: [START cache_example]
    :end-before: [END cache_example]

.. warning::
    Because the backing Airflow Variable is shared between the dbt ls cache and the YAML selectors cache, delete methods for the non-remote cache delete the same Airflow Variable.
    In other words, if you call ``delete_unused_dbt_ls_cache``, it will also delete the YAML selectors cache for the same DAG or TaskGroup, and vice versa, and calling ``delete_unused_dbt_yaml_selectors_cache`` will delete the corresponding dbt ls cache.

**Cache key**

The Airflow variables that represent the yaml selectors cache are prefixed by ``cosmos_cache``.
By default, ``DbtDag`` keys use the DAG name. For ``DbtTaskGroup``, they include the group, its parent groups and the DAG.

Examples:

- The ``DbtDag`` "cosmos_dag" will have the cache represented by "cosmos_cache__basic_cosmos_dag".
- The ``DbtTaskGroup`` "customers" declared inside the DAG "basic_cosmos_task_group" will have the cache key "cosmos_cache__basic_cosmos_task_group__customers".

**Cache value**

The cache values contain a few properties:

- ``last_modified`` timestamp, represented using the ISO 8601 format.
- ``version`` is a hash that represents the version of the dbt project, the raw YAML selectors, and a hash of the YAML selector parser implementation version combined with the keys specified by ``airflow_vars_to_purge_dbt_yaml_selectors_cache``
- ``raw_selectors_compressed`` represents the raw YAML selector definitions compressed using zlib and encoded to base64
- ``parsed_selectors_compressed`` represents the parsed YAML selector definitions compressed using zlib and encoded to base64
- ``dag_id`` is the DAG associated to this cache
- ``task_group_id`` is the TaskGroup associated to this cache
- ``cosmos_type`` is either ``DbtDag`` or ``DbtTaskGroup``

**Shared Cache Behavior**

When using Airflow variables as the backend to store cached cosmos artifacts, both the dbt ls output and the YAML selectors cache will use the same variable. It should not be possible
to have both artifacts occupy the cache at the same time due to their distinct :ref:`RenderConfig.load_mode <render-config>` and switching from using one cache to the other will invalidate the cache on the next version check.

Caching the partial parse file
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

(Introduced in Cosmos 1.4)

After parsing the dbt project, dbt stores an internal project manifest in a file called ``partial_parse.msgpack`` (`official docs <https://docs.getdbt.com/reference/parsing#partial-parsing>`_).
This file contributes significantly to the performance of running dbt commands when the dbt project did not change.

Cosmos 1.4 introduced `support to partial parse files <https://github.com/astronomer/astronomer-cosmos/pull/800>`_ both
provided by the user, and also by storing in the disk temporary folder in the Airflow scheduler and worker node the file
generated after running dbt commands.

Users can customize where to store the cache using the setting ``AIRFLOW__COSMOS__CACHE_DIR``.

It is possible to switch off this feature by exporting the environment variable ``AIRFLOW__COSMOS__ENABLE_CACHE_PARTIAL_PARSE=0``.

For more information, read the :ref:`Cosmos partial parsing documentation <partial-parsing>`


Caching the profiles
~~~~~~~~~~~~~~~~~~~~

(Introduced in Cosmos 1.5)

Cosmos 1.5 introduced `support to profile caching <https://github.com/astronomer/astronomer-cosmos/pull/1046>`_,
enabling caching for the profile mapping in the path specified by env ``AIRFLOW__COSMOS__CACHE_DIR`` and ``AIRFLOW__COSMOS__PROFILE_CACHE_DIR_NAME``.
This feature facilitates the reuse of Airflow connections and ``profiles.yml``.

Users have the flexibility to customize the cache storage location using the settings ``AIRFLOW__COSMOS__CACHE_DIR`` and ``AIRFLOW__COSMOS__PROFILE_CACHE_DIR_NAME``.

To disable this feature, users can set the environment variable ``AIRFLOW__COSMOS__ENABLE_CACHE_PROFILE=False``
