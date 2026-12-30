Changelog
=========

1.17.0 (Unreleased)
-------------------

Breaking Changes

* ``DbtSourceAzureContainerInstanceOperator`` has been removed from ``cosmos.operators.aws_eks``, where it was a misnamed copy of the AWS EKS source freshness operator, so importing it from there now raises ``ImportError``. Use ``DbtSourceAwsEksOperator`` instead, which is now also available as ``cosmos.DbtSourceAwsEksOperator`` and fixes ``ExecutionMode.AWS_EKS`` failing to render dbt ``source`` nodes. The real ``DbtSourceAzureContainerInstanceOperator`` in ``cosmos.operators.azure_container_instance`` is unchanged. See #3163.
* With ``openlineage-integration-common`` 1.37.0 or older, the datasets (assets) that ``ExecutionMode.LOCAL`` and ``ExecutionMode.VIRTUALENV`` emit for dbt models, seeds and snapshots are now named after their ``alias``, which is the relation dbt materializes, instead of their ``name``. **If a model has a version (``stg_users`` materialized as ``stg_users_v1``) or a custom ``alias``, its dataset URI changes to the name of the materialized table; update any DAG scheduled on the previous URI.** Previously, every version of a versioned model emitted the same dataset, without the version suffix. The OpenLineage events Cosmos emits use the same names. Datasets of sources keep their name. With ``openlineage-integration-common`` 1.38.0 or later, which already uses the alias, nothing changes. See #2525.
* With ``LoadMode.DBT_MANIFEST``, two kinds of YAML selector that Cosmos cannot evaluate now raise ``CosmosValueError`` when the DAG uses them: an ``exclude`` on a single item of a ``union`` inside an ``intersection``, and an ``intersection`` with more than 1,000 combinations of ``union`` items. **A DAG that uses one of them and was imported before now fails to import, even if its selection was right.** To fix it, exclude from the whole ``union`` or ``intersection``, or use fewer or smaller unions. A selector that refers to one of them with ``method: selector`` does not raise, and its selection can differ from dbt. See #3304.

Behaviour Changes

* With ``LoadMode.DBT_MANIFEST``, YAML selectors with a ``union`` nested in an ``intersection`` now select the nodes that match any item of the ``union``, and an ``exclude`` nested in an ``intersection`` is now applied. Previously, the items of the nested ``union`` were read as part of the ``intersection``, which selected nothing for most unions of tags, and the nested ``exclude`` was ignored. **Tasks can appear in or disappear from an existing DAG.** The ``exclude`` of an ``intersection`` that is itself an item of a ``union`` is still ignored. See #3304.

Behaviour Changes

* ``path:`` selectors now also match a test through any of its parents when Cosmos applies the selection itself (``LoadMode.DBT_MANIFEST`` and ``LoadMode.CUSTOM``), wherever the test is defined. **With** ``LoadMode.DBT_MANIFEST``, **an** ``exclude`` **such as** ``exclude=["path:models/marts/core,resource_type:test"]`` **that used to miss tests defined outside the folder now removes them, so test tasks can disappear and task ids can change in an existing DAG**, for example from ``customers.run`` and ``customers.test`` to a single ``customers_run``. Other combinations with ``path:``, such as ``path:<folder>,tag:<tag>``, can also match more tests. See #3295.

Features

* Accept a Jinja template as the profile mapping ``conn_id``, rendered when each task runs, so the connection can come from a DAG param or ``dag_run.conf``. Supported with ``ExecutionMode.LOCAL``, ``VIRTUALENV`` and ``WATCHER``, and with ``AIRFLOW_ASYNC`` on BigQuery, by @tatiana in #3198
* Add the ``[cosmos] emit_assets`` Airflow setting (``AIRFLOW__COSMOS__EMIT_ASSETS``), the default for whether Cosmos operators emit Airflow Assets (Datasets in Airflow 2), so emission can be turned off across a whole deployment. Defaults to ``True``, so nothing changes unless it is set, by @vincentpwls in #3238

Bug Fixes

* Combine a ``union`` nested in an ``intersection`` correctly, and apply an ``exclude`` nested in an ``intersection``, in YAML selectors with ``LoadMode.DBT_MANIFEST``, by @takaokensei in #3304
* Accept the ``@`` graph operator before a selector method, such as ``@tag:nightly``, when Cosmos applies the selection itself (``LoadMode.DBT_MANIFEST`` and ``LoadMode.CUSTOM``). Previously it raised ``CosmosValueError``, including for YAML selectors with ``childrens_parents: true``, by @takaokensei in #3304
* Under ``LoadMode.DBT_MANIFEST``, ``config.meta.<path>:<value>`` no longer matches a node whose meta value is a scalar before the end of the path, so ``config.meta.owner.team:a`` no longer matches a node with ``meta: {owner: a}``. As a result, ``select`` can drop such a node and ``exclude`` no longer removes it. dbt does not match it either, by @AHKSammich in #3293
* ``path:`` selectors now select the tests of the models in the path, wherever the tests are defined, as ``dbt ls`` does. Previously, a test defined outside the path was only considered if it came from a file named ``schema.yml`` and had a single parent, and even then the test or its model could be dropped depending on the order of the nodes, by @AHKSammich in #3295
* Include ``ProfileConfig.profile_name`` and ``ProfileConfig.target_name`` in the ``dbt ls`` cache key, so Cosmos no longer reuses a graph cached for another target. Every existing ``dbt ls`` cache entry is rebuilt once after upgrading, so each DAG runs ``dbt ls`` once, by @aoelvp94 in #3184

1.16.1 (2026-12-17)
-------------------

Behaviour Changes

These changes adjust observable behaviour. Some of them can make a DAG that worked before fail or render differently, so review them before upgrading.

* A failed ``dbt deps`` at task execution time now fails the task. Previously Cosmos only logged the failure and ran the dbt command with whatever packages were already in the project, so the task could succeed with outdated packages. This applies to every ``dbt deps`` failure and ignores ``skip_exit_code``, which only applies to the dbt command. **If your workers cannot reach the package sources and you ship pre-installed packages, set** ``install_dbt_deps=False`` **on** ``ProjectConfig`` **or** ``ExecutionConfig`` **so Cosmos uses them instead of running** ``dbt deps``. See #3173.
* ``source:`` selectors now match the way dbt's source method does under ``LoadMode.DBT_MANIFEST``, so ``source:<source>`` selects every table of the source. **An** ``exclude`` **such as** ``exclude=["source:raw+"]`` **that used to match nothing now removes the source tables and their downstream models, so tasks can disappear from an existing DAG.** A table whose name contains a dot (source ``raw``, table ``orders.v1``) can no longer be selected with ``source:raw.orders.v1``, which matched before and now selects nothing, with no warning, as in ``dbt ls``. To select that table, use ``source:raw.orders?v1``. See #3213.
* In ``ExecutionMode.WATCHER``, including the deferrable consumer sensors, a consumer now runs its own ``dbt run --select <node>`` when the producer ends ``upstream_failed`` or ``removed``, instead of polling or waiting until the timeout. If the upstream data is broken, the consumer now fails with the dbt error. When clearing a producer that never ran, clear it together with its consumers. See #3219.
* The ``dbt ls`` cache key now includes the ``dbt ls`` output keys, so every existing ``dbt ls`` cache entry is rebuilt once after upgrading and the first DAG parse reruns ``dbt ls`` for every project. See #3179.
* In ``ExecutionMode.WATCHER``, a task whose node dbt skipped for an upstream failure now runs its dbt command on its first attempt, on the task's own queue even when ``watcher_dbt_retry_queue`` is set. This includes tasks with ``retries=0`` that are cleared together with a failed upstream task, which used to fail. See #3207.

Enhancements

* When the watcher producer stops before a model finishes, for example on a DAG run timeout, the model's watcher task now logs when the model started and which producer task log to search, instead of only ``No XCom value found``, by @tatiana in #3201
* Log a warning at render time when ``ExecutionMode.WATCHER``, ``WATCHER_KUBERNETES`` or ``WATCHER_GCP_GKE`` ignores per-node ``meta.cosmos.profile_config`` overrides, listing the affected nodes, by @tatiana in #3197
* Log a warning when the folder task groups created by ``group_nodes_by_folder`` depend on each other in a cycle, naming the task groups and the dbt dependencies that form it, by @tatiana in #3091
* Build the Airflow 3 dbt docs app on its first request, so the scheduler, triggerer and task runner no longer import the Airflow API server security modules, by @tatiana in #3084

Bug Fixes

* Avoid tasks hanging or aborting when Cosmos starts dbt from a task process with live gRPC threads (grpcio 1.68 or later, for example with the Google Secret Manager secrets backend), by starting dbt with ``start_new_session=True`` instead of ``preexec_fn``, by @tatiana in #3199
* The Snowflake profile mappings now convert ``"true"`` and ``"false"`` strings (any case, surrounding whitespace ignored) in the connection Extra fields ``insecure_mode`` and ``client_session_keep_alive`` to booleans. Previously the string was copied to the dbt profile as is, for example from a connection defined as a URI, and every dbt task failed with ``'false' is not valid under any of the given schemas``, by @delasy in #3224
* Cosmos now resolves ``env_var()`` in the ``packages-install-path`` of ``dbt_project.yml`` with ``ProjectConfig.env_vars`` and the operator ``env`` before the worker environment, as dbt does. Previously a path that depended on a variable set only there was resolved to the wrong folder, so Cosmos symlinked the real packages folder into the temporary project and ``dbt deps`` failed with ``Cannot call rmtree on a symbolic link``, by @hkc-8010 in #3173
* ``RedshiftUserPasswordProfileMapping`` now passes the connection Extra ``timeout`` to the dbt profile as ``connect_timeout``, the field dbt-redshift reads. Previously it was written as ``timeout``, which dbt ignored. ``profile_args`` can still override it, by @jroachgolf84 in #3182
* Include the ``dbt ls`` output keys in the ``dbt ls`` cache key, so changing ``source_rendering_behavior`` or upgrading to a Cosmos release that requests different keys no longer serves cached output with the old keys. Every existing ``dbt ls`` cache entry is rebuilt once after upgrading, so the first DAG parse reruns ``dbt ls`` for every project, by @sohailshk in #3179
* Fall back in ``ExecutionMode.WATCHER`` consumer sensors, including deferrable ones, when the producer ends ``upstream_failed`` or ``removed``, instead of polling or waiting until the timeout. The consumers now run their own ``dbt run --select <node>``, which fails with the dbt error if the upstream data is broken. When clearing a producer that never ran, clear it together with its consumers, by @pankajkoti in #3219
* Fix the deferrable ``DbtProducerWatcherKubernetesOperator`` after it resumes from deferral: it now replays the dbt pod log through its callbacks, so dbt severities are kept (errors are no longer logged as INFO) and per-model status reaches the consumers, and it restores its state and deletes the XCom backup, by @pankajastro in #3233
* ``source:`` selectors now match the way dbt's source method does under ``LoadMode.DBT_MANIFEST``: ``source:<source>`` selects every table of the source, ``source:<package>.<source>.<table>`` also checks the package, and each part accepts ``*`` wildcards. Previously only ``source:<source>.<table>`` matched, so ``select=["source:raw+"]`` rendered no task. A value with more than three parts, which dbt rejects, now logs a warning, by @omarboukherys in #3213
* Fix ``ExecutionMode.WATCHER`` tasks with ``retries=0`` failing when cleared together with a failed upstream task. A task whose node dbt skipped for an upstream failure now runs its dbt command on its first attempt, on the task's own queue even when ``watcher_dbt_retry_queue`` is set. This also applies outside a clear, for example after a failing source test, by @m1racoli in #3207
* Fix ``ExecutionMode.WATCHER`` tasks waiting for the producer's ``retry_delay`` before they recover a node that failed or that dbt skipped for an upstream failure. This applies on Airflow older than 3.4; on 3.4 and newer they still wait for the producer's retry. A deferred task that is retried while the producer is still running now runs its dbt command once the producer stops, instead of failing that attempt too, by @goingforstudying-ctrl in #3003 and @tatiana in #3267

Docs

* Document the slow task completion on Airflow 3.0 to 3.3.0 caused by the growing ``AssetAlias`` event history, and how to avoid it, by @tatiana in #3200
* Document that ``group_nodes_by_folder`` can create cyclic folder task groups, and how to avoid them, by @tatiana in #3092
* Document that ``ExecutionMode.WATCHER`` works with dbt Fusion and dbt OSS, and update the dbt Fusion page now that dbt Fusion is generally available, by @tatiana in #3215
* Document why the Assets tab can look empty on Airflow 3 and how to list the assets, by @pankajastro in #3248
* Fix a broken AIP-103 link in the watcher execution mode docs that made the docs linkcheck fail, by @pankajastro in #3256

Others

* Copy only tracked files in the dbt project fixture used by tests, by @tatiana in #3202
* Fix the Kubernetes operator flags test on ``kubernetes`` 37 or later (Airflow 3.4 CI), by @pankajastro in #3249
* Add an integration test for clearing ``ExecutionMode.WATCHER`` nodes without retries, by @tatiana in #3266

1.16.0 (2026-11-03)
-------------------

Breaking Changes

* Cosmos now keeps the Airflow DAGs folder out of dbt's plugin discovery path during every dbt invocation (``sys.path`` under ``InvocationMode.DBT_RUNNER``, ``PYTHONPATH`` under ``InvocationMode.SUBPROCESS``). **If you keep a dbt plugin whose module name starts with ``dbt_`` inside the DAGs folder, it will no longer be discovered: move it out of the DAGs folder, or set ``enable_dags_folder_exclusion_from_dbt=False`` (env var ``AIRFLOW__COSMOS__ENABLE_DAGS_FOLDER_EXCLUSION_FROM_DBT``) to restore the previous behaviour.** This fixes dbt importing DAG files named ``dbt_*.py`` as plugins, which leaked or duplicated DAGs across unrelated Cosmos DAGs in-process and could crash the dbt command in subprocess mode. See #1673 and #2893.
* Bare selectors (no method prefix, such as ``marts`` or ``marts+``) now resolve against each node's fully qualified name (fqn) under ``LoadMode.DBT_MANIFEST``, as dbt does. **Review bare ``select`` and ``exclude`` entries before upgrading: an ``exclude`` that was a silent no-op, or that matched too broadly, now removes exactly the dbt-selected nodes and their descendants, so tasks can disappear from an existing DAG.** A graph operator on a folder or package root (e.g. ``post_processing+`` or ``fhir_dbt_utils+``) now resolves nodes where it previously matched nothing, and a token equal to the model-paths directory (``models``), a filesystem ancestor, or a single middle folder segment no longer matches, because those are not an fqn prefix. See #2962 and #2978.
* Raised the minimum supported dbt Core version to 1.8. dbt Core 1.5, 1.6, and 1.7 have reached End of Life per the `dbt Labs support policy <https://docs.getdbt.com/docs/dbt-versions/core>`_ and are no longer tested or supported; see the :doc:`compatibility policy </policy/compatibility-policy>` for the current supported range. See #2902.
* Raised the minimum supported Python version to 3.11. Python 3.10 has reached End of Life per the `Python release schedule <https://devguide.python.org/versions/>`_. Users on Python 3.10 can stay on Cosmos 1.15.x or move to Python 3.11 or newer. See #3159.
* Raised the minimum supported Apache Airflow version to 2.11. Apache Airflow 2.9 and 2.10 (Astro Runtime 11 and 12) are past End of Maintenance per the `Astronomer Runtime lifecycle policy <https://www.astronomer.io/docs/runtime/runtime-version-lifecycle-policy>`_ and are no longer tested or supported. Users who cannot upgrade Airflow should stay on Cosmos 1.15.x; see the :doc:`compatibility policy </policy/compatibility-policy>` for the current supported range. See #3152.
* Starting in Cosmos 1.16.0, ``ExecutionMode.AIRFLOW_ASYNC`` is no longer supported on Apache Airflow 2.x. This change was necessary in order to support this execution mode in Airflow 3.4. Users who rely on ``AIRFLOW_ASYNC`` and cannot upgrade to Airflow 3 should stay on an earlier Cosmos release. See more information on `#3050 <https://github.com/astronomer/astronomer-cosmos/pull/3050>`_.
* The Airflow 3 dbt docs plugin now requires authentication. Every ``/cosmos`` route requires a logged-in Airflow user with read access to the ``Website`` view, matching the Airflow 2 plugin; unauthenticated requests receive HTTP 401 and users without that permission receive HTTP 403. Previously these routes were served without authentication, exposing model SQL and schema metadata to anyone who could reach the API server. As a result, opening dbt docs from the Airflow UI now requires Airflow 3.1.1 or later (Astro Runtime 3.1-3 or later): the Airflow 3.1.0 UI discards its session cookie after login, so on Airflow 3.1.0 (including Astro Runtime 3.1-1 and 3.1-2) the docs return HTTP 401 and the plugin logs a warning. The plugin still loads on Airflow 3.1.0, and bearer-token API access to the docs still works. FastAPI's ``/openapi.json``, ``/docs`` and ``/redoc`` under ``/cosmos`` are disabled, and the plugin registers no sub-application or menu entry when ``dbt_docs_projects`` is empty. See `#3081 <https://github.com/astronomer/astronomer-cosmos/pull/3081>`_.

Behaviour Changes

* Cosmos now passes the ``--vars`` and ``--args`` dbt flags as one-line flow YAML (for example ``{var: '2'}``) instead of block YAML, because dbt OSS rejects block YAML that contains quoted strings, for example ``var: '2'``. dbt 1.x parses both forms to the same values, but the flag text in task logs and rendered commands differs. See `#3099 <https://github.com/astronomer/astronomer-cosmos/pull/3099>`_.
* ``RenderConfig.exclude`` is now resolved against the full project graph instead of against the subset ``RenderConfig.select`` already narrowed. Graph operators traverse outwards from the nodes their selector matches, so when ``select`` had already dropped those root nodes the traversal had nothing to start from and shared ancestors or descendants were silently kept. For example, given a ``parent`` tagged ``test`` and its ``child``, ``select=["+child"], exclude=["+tag:test"]`` previously rendered both ``parent`` and ``child``, because ``+tag:test`` was evaluated after ``+child`` had already been applied; it now renders only ``child``. This matches dbt, which evaluates both filters against the whole graph and subtracts afterwards. See #2976.
* ``ProjectConfig`` now keeps the ``models``/``seeds``/``snapshots`` relative paths it was configured with even when it has no ``dbt_project_path`` of its own, and ``LoadMode.CUSTOM`` falls back to them when the project root is supplied through ``RenderConfig``/``ExecutionConfig`` instead. Previously those relative paths were discarded in that split configuration and ``LegacyDbtProject`` silently crawled its defaults, so a project declaring e.g. ``models_relative_paths="custom/models"`` rendered no models at all; it now crawls ``custom/models`` as configured. Projects that set ``dbt_project_path`` on ``ProjectConfig`` are unaffected. See #2977.
* Under ``LoadMode.DBT_MANIFEST``, ``RenderConfig.exclude`` and a YAML selector's ``exclude`` now apply to test nodes: tests matched by the exclude (for example ``resource_type:test`` or ``tag:<x>``) are no longer rendered, where previously they were added back next to their model. With ``TestBehavior.AFTER_EACH``, a model whose tests are all excluded is rendered as a plain task instead of a run and test group, so its task ids change (for example ``model_a.run`` becomes ``model_a_run``). The tests of excluded models also leave ``DbtGraph.filtered_nodes``. Test nodes also keep their own tags in addition to the tags of every parent, so ``select tag:<x>`` matches a test tagged ``<x>`` whose parent is not. An ``exclude`` now also removes every test that depends on an excluded node, as dbt's default indirect selection does, so a multi-parent test goes with any excluded parent while the other parents stay. Selecting by a test's own tag now renders that test where the test behavior allows it: a detached task for a multi-parent test when ``should_detach_multiple_parents_tests=True``, or the single test task with ``TestBehavior.AFTER_ALL``; previously nothing was rendered. A source whose tests are all excluded no longer counts as having tests, so with ``source_rendering_behavior=WITH_TESTS_OR_FRESHNESS`` it is rendered only if it has a freshness check. See #2981 and #3080.
* ``emit_datasets`` is now a template field on the dbt operators, so emission can be decided per DAG run:
  ``operator_args={"emit_datasets": "{{ dag_run.run_type != 'backfill' }}"}`` stops backfills from triggering downstream
  asset-scheduled DAGs. ``operator_args`` now takes precedence over ``RenderConfig.emit_datasets`` (which remains a
  parse-time boolean and is not templatable). Previously an ``operator_args`` value was silently discarded, so
  ``operator_args={"emit_datasets": False}`` now takes effect. See #2996.
* When a dbt project cannot be found, Cosmos now raises a clearer error, and on Airflow 3 with an absolute ``dbt_project_path`` it appends guidance to set the path relative to the DAG file (e.g. ``(Path(__file__).parent / "dbt/my_dbt_project").absolute().as_posix()``). This makes failures caused by versioned DAG bundles (e.g. on Astronomer) relocating the project between DAG parsing and task execution self-explanatory in the logs. The missing-project case in ``create_symlinks`` now raises ``CosmosValueError`` instead of a bare ``FileNotFoundError``. See #2921.
* In ``ExecutionMode.WATCHER`` (including the Kubernetes and GKE variants), the aggregated test status that the producer pushes to XCom under ``<model_unique_id>_tests_status`` is now a dict (``status``, ``passed_count``, ``failed_count``, ``total_count`` and up to five ``failed_tests`` unique_ids) instead of the ``"pass"`` or ``"fail"`` string, and the test sensors log that summary. The sensors and the trigger still accept the string, so DAG runs in flight during the upgrade are unaffected; anything reading that XCom key directly must now read ``status`` from the dict. See #2750.
* Under ``SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS``, a source that has tests but no freshness checks now renders its freshness task as an ``EmptyOperator`` instead of a ``DbtSource`` task that always ended with "Nothing to do" and failed when warn-error is enabled, matching the existing ``SourceRenderingBehavior.ALL`` path. The ``EmptyOperator`` keeps the dbt owner and does not receive ``operator_args`` or per-node ``operator_kwargs``. The test tasks are unchanged. See #3044.
* ``ExecutionMode.WATCHER`` consumers of a node that dbt skipped for an upstream failure now run the node on attempt 1 once the producer has finished, instead of failing and waiting one ``retry_delay`` for attempt 2. Previously every level of the graph below a failed model added one ``retry_delay``. Test consumers whose model did not succeed do the same. This applies only when the task has ``retries`` set, and either ``watcher_dbt_retry_queue`` is unset or the consumer already runs on it. Such a node now gets ``retries + 1`` real dbt runs instead of ``retries``. See #3023 and #3047.
* On Airflow 3.3 and later, the ``ExecutionMode.WATCHER`` producer keeps its per-node XCom backup in the Airflow task store instead of an Airflow Variable when ``enable_watcher_reliable_retry`` is ``True``, split across keys that roll over at 8 KB so each push rewrites only the open key. Variable writes look the key up in every configured secrets backend first, so with an external backend the producer task ran between about 3 and 6 times faster in our benchmark, depending on how many backends are configured. With ``False`` the Variable flush from the retry callback is unchanged. A producer that finds no backup on a retry logs a warning when the task store was in use. On Airflow 3.4 and later, clearing the producer from the UI or the REST API discards that backup unless "Keep task state" is ticked; see the watcher execution mode guide. See #2771 and `#3076 <https://github.com/astronomer/astronomer-cosmos/pull/3076>`_.
* Under ``TestBehavior.BUILD``, a rendered dbt source that has tests is now a task group (``<source>.source`` and
  ``<source>.test``) instead of a single ``<source>_source`` task, so references to the old task id need updating.
  The source tests, which this mode never executed before, now run and can fail the DAG. See #1683 and #3037.
* Like dbt, a bare selector (a folder, a package or a name, for example ``staging`` or the project name) and ``fqn:`` no longer select sources under ``LoadMode.DBT_MANIFEST``. Before, a source matched when the folder of its YAML file or its package matched, so with source rendering on, a bare folder or package selector also rendered the source and the models that only read it. Use ``source:`` to select a source; ``package:`` and ``path:`` still select sources. See #3147.
* With ``dbt-oss`` installed in the Airflow environment and ``openlineage-integration-common`` 1.43.0 or older, local operators now emit datasets (assets); before, they emitted none. ``emit_datasets`` is enabled by default, so DAGs scheduled on the assets of dbt models can be triggered by dbt OSS runs; set ``emit_datasets=False`` to keep the previous behaviour. With ``openlineage-integration-common`` 1.44.0 or later, dbt OSS already emitted datasets and this does not change. On Airflow 2.10.5, a version where registering new datasets is only partially supported, emitting datasets can fail with ``FlushError: Can't flush None value found in collection DatasetModel.aliases``. See #3111.
* ``ExecutionMode.WATCHER`` now emits the datasets of models, seeds and snapshots when the manifest has no URI for them, as with dbt OSS, which writes ``manifest.json`` when the run ends, and dbt Fusion. The producer builds the URI from the database, schema and alias in the relation of the node event, and the manifest still wins when it has one. With ``emit_datasets=False`` nothing changes, and neither do the Kubernetes and GKE watchers. See #3129.

Features

* Log a per-model test summary (passed and failed counts, and the failing test unique_ids) in the ``ExecutionMode.WATCHER`` test sensors by @michal-mrazek in #2750
* Add opt-in experimental support for adapter-native semantic metric views (``config.materialized: metric_view`` on Databricks, ``semantic_view`` on Snowflake). When ``enable_semantic_metric_view_reclassification`` is set (env var ``AIRFLOW__COSMOS__ENABLE_SEMANTIC_METRIC_VIEW_RECLASSIFICATION``), these models are reclassified from ``model`` to ``DbtResourceType.SEMANTIC_METRIC_VIEW`` and rendered via a dedicated ``DbtSemanticMetricView*`` operator with a ``semantic_metric_run`` task suffix. Disabled by default. See the "Managing semantic metric views" guide by @corsettigyg in #2885
* Add dedicated producer, consumer, and retry queues for ``ExecutionMode.WATCHER`` by @jroachgolf84 in #2844
* Emit per-model outlets in ``ExecutionMode.WATCHER_KUBERNETES`` by @MichaelRBlack in #2595
* Support lists of paths for the relative-path arguments of ``ProjectConfig`` by @pankajastro in #2875
* Add a ``retries`` parameter to the ``gcs_upload`` callback by @TTMichaelA in #2871
* Make ``emit_datasets`` templatable via ``operator_args`` by @tatiana in #2996
* Support ``config.group`` and ``group:`` selectors by @biswasbiplob in #2980
* Add ``AIConfig`` (experimental, it may change without a deprecation period), an opt-in diagnosis of failed dbt tasks: on their last attempt, an LLM is asked for the root cause and a fix, which are added after the dbt error. It uses ``apache-airflow-providers-common-ai`` (``pip install astronomer-cosmos[ai]``, for Python 3.11+ and Airflow 2.11+), works with ``ExecutionMode.LOCAL`` and ``ExecutionMode.VIRTUALENV``, masks secrets, and lets you set what is sent and how much it can spend. See the :doc:`AI config reference </reference/configs/ai-config>` by @corsettigyg in #3018
* Add a ``dbt-oss`` extra (``pip install astronomer-cosmos[dbt-oss]``) by @pankajastro in #3130
* ``DbtDocsS3Operator``, ``DbtDocsAzureStorageOperator`` and ``DbtDocsGCSOperator`` now upload the docs site written by dbt OSS, which has no ``catalog.json``, with the content type of each file. The files uploaded for dbt 1 are unchanged by @pankajastro in #3119

Enhancements

* Surface failing dbt nodes in the subprocess exception passed to ``on_failure_callback`` by @pankajastro in #2845
* Use ``boto3`` for Kubernetes dbt docs S3 uploads by @jx2lee in #2957
* Raise the minimum supported dbt Core version to 1.8 by @pankajastro in #2939
* Clean up leftover dbt Core <1.8 references by @pankajastro in #2995
* Drop support for Python 3.10 by @pankajastro in #3159
* Drop support for Apache Airflow 2.9 and 2.10 by @jedcunningham in #3152
* Add a DAG-bundle hint when a dbt project path is missing by @pankajkoti in #2921
* Clarify missing profile field errors by @nightcityblade in #2970
* Improve ``ExecutionMode.WATCHER`` producer failure performance by keeping the per-node XCom backup in the Airflow task store on Airflow 3.3 and later by @tatiana in #3076

Bug Fixes

* On Airflow 3.0, the Cosmos plugin now logs a warning and skips the dbt docs views instead of raising ``RuntimeError`` on load. Previously, with ``[core] lazy_load_plugins = False`` (as on Astro Runtime), every Airflow CLI command logged a "Failed to import plugin cosmos" traceback, and the plugin's listeners were never registered by @jedcunningham in #3055
* ``LoadMode.DBT_LS`` now runs ``dbt ls`` through a Python subprocess when dbt OSS (``dbt-core``, ``dbt-oss`` or ``dbt`` at version 2) is installed in the Airflow environment, even under the default ``InvocationMode.DBT_RUNNER``. dbt 2's ``dbtRunner`` returns only node names for ``dbt ls --output json``, which previously rendered an empty DAG. The fallback runs ``dbt_executable_path`` and is logged at INFO level; ``dbt deps`` still runs through ``dbtRunner`` by @tatiana in #3060
* Fix async operator construction on Airflow 3.4 by @pankajkoti in #3050
* Fix ``on_warning_callback`` not being called after deferral in Kubernetes mode by @mathiasgout in #3062
* Fix the ``ExecutionMode.WATCHER`` consumer never reaching the fallback when its node errors early by @pankajkoti in #3011
* Fix ``ExecutionMode.WATCHER`` dataset emission being silently disabled when ``profiles.yml`` uses dbt Jinja filters by @goingforstudying-ctrl in #2950
* Fix ``AttributeError`` masking the real dbt error on ``run-operation`` failure by @barking-code in #2983
* Handle dict ``env_vars`` in the Kubernetes operator env merge by @pankajkoti in #3030
* Normalize Databricks OAuth hosts by @nightcityblade in #3025
* Strip the trailing slash from Databricks profile hosts by @tatiana in #3069
* Require authentication on the Airflow 3 dbt docs routes by @tatiana in #3081
* Fix duplicate dbt Docs views in the Airflow 3 plugin by @ieCecchetti in #3071
* Fall back to subprocess in the ``ExecutionMode.WATCHER`` producer on dbt (oss) 2.0 by @fpiped in #2998
* Parse dbt JSON log output when extracting error and warning messages in subprocess mode by @ieCecchetti in #3072
* Use ``EmptyOperator`` for freshness tasks of test-only sources, which now carry the dbt owner when owner inheritance is enabled by @JH0917 in #3044
* Keep the Airflow DAGs folder out of dbt's plugin discovery path by @pankajkoti in #2893
* Resolve bare folder, package, and node-name roots in graph-operator selectors under ``LoadMode.DBT_MANIFEST`` by matching the node's fqn by @pankajkoti in #2978
* Stop rendering tests removed by ``exclude`` under ``LoadMode.DBT_MANIFEST`` by @tatiana and @ege-arhan in #3080
* Resolve ``exclude`` graph selectors against the full project graph by @00yhj22-debug in #2976
* Keep ``ProjectConfig`` relative paths when the project root comes from ``RenderConfig`` by @00yhj22-debug in #2977
* Fix ``ExecutionMode.WATCHER`` consumers waiting one ``retry_delay`` per level below a failure by @biswasbiplob in #3047
* Surface the macro error on ``run-operation`` failure with dbt < 1.12 by @barking-code in #2986
* Skip dbt event callbacks for ``run-operation`` on dbt 2 by @pankajastro in #3089
* Fix a circular import when ``cosmos.constants`` is imported before Airflow by @tatiana in #3087
* Render source tests as a separate task under ``TestBehavior.BUILD`` by @developer-rpai in #3037
* Compare dbt node statuses case-insensitively in ``ExecutionMode.WATCHER`` and enable the watcher tests on dbt-oss, so a capitalised ``Warn`` or ``Error`` from dbt 2 is recognised by the source sensor and the default freshness callback by @pankajastro in #3088
* Serialize the ``--vars`` and ``--args`` dbt flags as one-line flow YAML, because dbt OSS rejects block YAML that contains quoted strings by @pankajkoti in #3099
* Local operators now emit inlets and outlets (datasets) when dbt OSS is installed in the Airflow environment and ``openlineage-integration-common`` is 1.43.0 or older (Airflow's constraints pin 1.27.0 with Airflow 2.10.5, 1.37.0 with 3.1.0 and 1.43.0 with 3.1.7). dbt 2 leaves ``args.profiles_dir`` out of ``run_results.json``. Those library versions read it without a fallback, so parsing the OpenLineage events raised a ``KeyError`` and the task got no inlets or outlets (1.44.0 and later use the ``--profiles-dir`` lookup, and Cosmos does not change their run results). Cosmos now adds the profiles directory (``--profiles-dir`` or ``DBT_PROFILES_DIR``) to the run results of the task's temporary project before parsing, only when dbt did not write it. A dbt 2 executable used with a dbt 1.x environment is not covered. dbt Fusion used with a dbt 2 environment is covered by @pankajastro in #3111
* In ``InvocationMode.SUBPROCESS``, Cosmos now reads the text output of dbt OSS for dbt tests. ``DbtTestLocalOperator`` now calls ``on_warning_callback`` with the warned tests in ``test_names`` and ``test_results``, and the exception for a failing dbt test, from any local operator, names the failing tests, with the number of failed rows when dbt 2 reports it. Previously the parsers only knew the dbt 1.x lines (``Done. PASS=.. WARN=N .. TOTAL=N``, ``Warning in test <name>``, ``Failure in test <name>``), so on dbt 2 the warning count was 0, the callback never fired, and the exception had no test details. The Kubernetes-based test operators (Kubernetes, GKE and EKS) now also read the dbt 2 ``Summary: .. | N warn`` line, so their ``on_warning_callback`` fires by @pankajastro in #3108
* ``ExecutionMode.WATCHER`` now recognises the nodes that dbt OSS skips because an upstream node failed. dbt 2 does not emit ``SkippingDetails`` or ``LogSkipBecauseError`` for them, only ``MarkSkippedChildren``, so their consumers ended SKIPPED and were never built after the upstream recovered on a retry. Cosmos now reads the ``MarkSkippedChildren`` event that dbt 2 emits for each node it skips and treats the node as it does for dbt 1, including the nodes below a failed test and below an excluded node by @pankajastro in #3124, see #2698 and #3023
* ``InvocationMode.DBT_RUNNER`` now matches dbt node statuses case-insensitively when it collects warnings. dbt OSS reports a source freshness warning as ``Warn``, which did not match ``warn``, so ``DbtSourceLocalOperator`` called ``on_warning_callback`` with empty ``test_names`` and ``test_results``. dbt 2 source freshness results have no ``message``, so their status is reported in ``test_results`` instead. dbt 1 is unchanged by @pankajastro in #3123
* ``ExecutionMode.WATCHER`` now emits the datasets of models, seeds and snapshots when the manifest has no URI for them, as with dbt-oss and dbt Fusion by @pankajastro in #3129
* Do not select sources with bare and ``fqn:`` selectors under ``LoadMode.DBT_MANIFEST``, as dbt does by @pankajastro in #3147
* Skip the ``--no-static-parser`` flag under ``InvocationMode.DBT_RUNNER`` when dbt OSS is installed. dbt 2 has no static parser, so the flag logged ``NoLongerSupportedOption (dbt1700)`` on every command, which failed the task when ``warn_error=True`` by @pankajastro in #3144
* Find the compiled SQL of dbt OSS models in the ``ExecutionMode.WATCHER`` producer. dbt 2 reports ``node_path`` relative to the project instead of the models folder, so the compiled SQL was never found by @pankajastro in #3145
* In ``InvocationMode.SUBPROCESS``, read the source freshness warnings that dbt OSS prints as ``Warned source <name> (...)``, so ``DbtSourceLocalOperator`` calls ``on_warning_callback`` with the source in ``test_names`` and the line dbt printed in ``test_results`` by @pankajastro in #3146
* Detect dbt OSS source freshness warnings in the Kubernetes and GKE operators, so ``on_warning_callback`` runs for a stale source by @pankajastro in #3156
* In ``InvocationMode.SUBPROCESS``, list the ``[error] [<Name> (dbt<code>)]`` blocks of failed models, macros and stale sources of dbt OSS in the exception of a failed command by @pankajastro in #3148
* In ``InvocationMode.DBT_RUNNER``, report a dbt OSS failure that is not tied to one node, such as a failing ``run-operation`` macro, in one line instead of listing every node of the project by @pankajastro in #3149
* Serve the ``assets/`` and ``info_schema/`` files of the dbt OSS docs site in the Airflow 2 plugin, which loaded as a blank page before by @pankajastro in #3155
* Serve the ``assets/`` and ``info_schema/`` files of the dbt OSS docs site in the Airflow 3 plugin, which loaded as a blank page before by @pankajastro in #3154

Docs

* Unify internal doc links to use the ``:ref:`` role by @pankajastro in #2873
* Document the list-based relative-path arguments of ``ProjectConfig`` by @pankajastro in #2876
* Link the ``AGENTS.md`` test matrix to ``pyproject.toml`` instead of hardcoding versions by @pankajastro in #2887
* Add dbt-core 1.12 to the Airflow/dbt conflicts table by @pankajastro in #2938
* Fix broken Slack invite links to the #airflow-dbt channel by @pankajastro in #2956
* Document ``on_failure_callback`` access to dbt test failures by @pankajastro in #2846
* Align Runtime support in the compatibility policy with End of Maintenance by @pankajkoti in #3150
* Document dbt OSS (dbt 2) in Kubernetes Pods by @pankajastro in #3157
* Fix the ``enable_dataset_alias`` value that Airflow 3 rejects in the scheduling guide by @jedcunningham in #3153
* Add a dbt OSS setup guide and list dbt Fusion and dbt OSS 2.0 separately in the compatibility policy by @pankajastro in #3132
* Add a favicon to the docs site by @jedcunningham in #3162

Architectural Proposal

* Add a proposal for a Snowflake dbt Project execution mode by @tatiana in #2896. Community contributions are welcome on the umbrella issue: https://github.com/astronomer/astronomer-cosmos/issues/3058

Others

* Add a bidirectional cross-project dbt-loom example by @pankajkoti in #2883
* Exclude flaky and bot-blocked external links from the docs link checker by @tatiana, @pankajkoti and @pankajastro in #2858, #2952, and #2965
* Pin dbt Fusion and cap the fusion job runtime by @pankajastro in #2966
* Run the test suite against Astronomer Runtime alpha images by @pankajkoti and @jedcunningham in #2991, #3068, and #3035
* Add Airflow 3.4 (beta) to the test matrix by @pankajkoti in #3049
* Keep ``manifest.json`` for ``altered_jaffle_shop`` up to date in tests by @shantanutheone in #3063
* Fix a mypy ``no-any-return`` error in ``_resolve_env_var`` by @tatiana in #2904
* Reduce ``create_test_task_metadata`` complexity by @tatiana in #2933
* Group ``github/codeql-action`` updates in a single Dependabot PR by @tatiana in #2928
* Rename the dbt Fusion CI matrix value to ``2.0-dbt-fusion`` by @pankajastro in #3043
* Add end-to-end tests for metric views and semantic views by @tatiana in #3070
* Run Snowflake CI as ``OSSUSER`` in ``OSS.COSMOS_CI`` with a key pair by @tatiana in #3075
* Fix the pre-commit black failure on ``main`` by @tatiana in #3077
* Show the Runtime alpha tag in the ``test-runtime-alpha`` run name and summary by @jedcunningham in #3078
* Unskip dbt-oss integration tests for dbt ls and profile schema by @pankajastro in #3083
* Run the integration tests against dbt-oss on BigQuery by @pankajastro in #3046
* Run unit tests against dbt-oss in CI by @pankajastro in #3052
* Enable and unskip more integration tests in the dbt-oss CI jobs by @pankajastro and @pankajkoti in #3090, #3093, #3097, #3098, #3100, #3102, #3106, #3107, #3110, #3114, #3115, #3116, #3118, #3120, #3121, #3122, #3125, #3126, #3127, #3128, and #3129
* Run the test workflows on ``ubuntu-24.04`` by @pankajastro in #3134
* Dependency updates by @dependabot and @pre-commit-ci in #2854, #2856, #2866, #2872, #2882, #2894, #2897, #2898, #2899, #2907, #2909, #2911, #2912, #2915, #2916, #2919, #2922, #2923, #2924, #2929, #2934, #2937, #2941, #2943, #2946, #2949, #2951, #2954, #2955, #2958, #2963, #2971, #2973, #2974, #2975, #2984, #2985, #2987, #2989, #2994, #3002, #3009, #3010, #3012, #3013, #3014, #3017, #3019, #3020, #3026, #3028, #3029, #3032, #3033, #3039, #3053, #3054, #3056, #3057, #3064, #3065, #3066, #3067, #3074, #3079, #3085, #3086, #3094, #3131, #3141, #3143, #3164, and #3165

1.15.1 (2026-08-04)
-------------------

Behaviour Changes

These changes adjust observable behaviour of the Kubernetes-based operators and of argument
validation in async execution mode. None of them break the public Cosmos API, but users relying
on the previous behaviour should review before upgrading.

* Kubernetes-based dbt operators no longer override the container image's ``ENTRYPOINT`` by
  default: the full dbt command is passed via ``arguments`` and any user-supplied ``cmds`` is
  preserved. Images whose entrypoint is itself ``dbt`` now require an explicit ``cmds=["dbt"]``.
  This restores the pre-1.15.0 default. See #2891.
* Passing output-only template fields (``compiled_sql``, ``freshness``) via ``operator_args`` in
  async execution mode now raises ``CosmosValueError`` at DAG parse time instead of an opaque
  ``TypeError``. See #2868.

Bug Fixes

* Preserve container ENTRYPOINT by default in Kubernetes-based dbt operators by @pankajkoti in #2891
* Make partial-parse cache reads resilient to NFS ESTALE races by @mungiyo in #2867
* Render ``env_var()`` Jinja when deriving ``ExecutionMode.WATCHER`` dataset namespace by @pankajastro in #2879
* Avoid deprecated ``airflow.exceptions.AirflowSkipException`` import on Airflow 3.1+ by @pankajastro in #2796
* Reject output-only template fields on the async ``operator_args`` path by @pankajastro in #2868
* Credit all parent models in ``ExecutionMode.WATCHER`` multi-parent test aggregation, so test sensors no longer hang by @hellowithchicken in #2901
* Honour dbt test ``operator_kwargs`` under ``TestBehavior.AFTER_EACH`` by @tatiana in #2936
* Skip generated dirs when hashing the dbt project folder by @goingforstudying-ctrl in #2942
* Address #2942 review feedback: manifest-mode hashing, additive excluded dirs, hash construction by @pankajastro in #2944
* Honor ``on_warning_callback`` passed via ``operator_args`` by @tatiana in #2940
* Fix watcher fallback silently dropping ``--full-refresh`` overrides by @pankajastro in #2917

Docs

* Document container command and image ``ENTRYPOINT`` handling for Kubernetes modes by @pankajkoti in #2906
* Document verified Cosmos/Runtime/dbt Core compatibility by @pankajastro in #2914
* Replace redirecting documentation URLs and raise the link-check timeout by @pankajkoti in #2905
* Reference stable Cosmos 1.11.0 for dbt Fusion instead of the 1.11.0a1 alpha by @pankajastro in #2861
* Clarify callback support under ``ExecutionMode.WATCHER`` by @pankajastro in #2884
* Add Airflow 3.3 row to the dbt dependency conflict matrix by @pankajastro in #2886
* Improve privacy policy by @tatiana in #2910
* Remove duplicated sections in ``contributing.rst`` by @tatiana in #2859
* Fix incorrect PR/issue references in the CHANGELOG by @tatiana in #2864
* Document retrying models but not tests by @pankajastro in #2835

Others

* Fix flaky ``source_pruning_dag`` integration test by seeding the database first by @tatiana in #2927
* Fix CI dependency cache by @tatiana in #2931
* Add dbt-core 1.12 to the test matrix by @pankajastro in #2773
* Add Python 3.14 to the test matrix (Airflow 3.2/3.3, dbt 1.12 only) by @pankajastro in #2903
* Pin Airflow 3.3 requirements and simplify the pre-install script by @pankajkoti in #2881

1.15.0 (2026-07-01)
-------------------

Now Stable

``ExecutionMode.WATCHER`` and ``ExecutionMode.WATCHER_KUBERNETES`` are now stable, effective Cosmos 1.15.0 (they were experimental through 1.14.x). This milestone is the result of an ongoing effort across several releases; the highlights landing in this line include:

* ``ExecutionMode.WATCHER_KUBERNETES`` mode with test handling. See #2529 and #2543.
* An ``enable_watcher_reliable_retry`` config to harden watcher producer retries. See #2816.
* Fixes to watcher consumer logging and to the cached ``pod_manager`` context under Kubernetes. See #2805, #2806, and #2809.
* The documentation now marks both modes as stable. See #2865.

Breaking Changes

* The unused ``DBT_NO_TESTS_MSG`` and ``DBT_WARN_MSG`` constants and the module-level logger have been removed from ``cosmos.dbt.parser.output`` as part of a parser cleanup. If your custom code imported them, inline the literals (``"Nothing to do"`` / ``"WARN"``) instead. See #2832.

Behaviour Changes

These changes adjust observable behaviour. None of them break the documented public API, but review them before upgrading — especially if you rely on ephemeral models running dbt.

* Ephemeral dbt models now render as ``EmptyOperator`` by default (``RenderConfig.ephemeral_models_as_empty_operator=True``). They no longer run dbt or emit datasets/assets, callbacks, OpenLineage events, or compiled SQL. Set ``RenderConfig(ephemeral_models_as_empty_operator=False)`` to restore the previous behaviour. See #2759.
* ``on_warning_callback`` now fires for dbt test warnings in ``ExecutionMode.LOCAL`` subprocess mode (previously skipped on dbt 1.10+, where ``PASS=.. WARN=N`` is no longer the final stdout line). See #2832.
* The output-only template fields ``compiled_sql`` and ``freshness`` are now rejected with ``CosmosValueError`` at task instantiation if passed via ``operator_args`` or directly to a local operator (they were previously overwritten by Cosmos at runtime, so any value silently had no effect); the guard covers both the synchronous local operators and the async BigQuery path. See #2726 and #2852.
* ``RenderConfig.exclude`` is now applied to per-model and detached test tasks under ``TestBehavior.AFTER_EACH`` and ``BUILD`` (previously only the ``AFTER_ALL`` aggregate test task honoured it), so exclusions such as ``exclude=["resource_type:unit_test"]`` now take effect without an ``operator_args`` workaround. See #2850.
* The Snowflake profile mappings now forward ``authenticator``, ``host``, ``port``, ``query_tag``, ``insecure_mode`` and ``client_session_keep_alive`` from the Airflow connection extras into the dbt profile (see #2650, #2744 and #2748). Values are copied as-is, so **existing connections that worked unchanged on 1.14.x can now produce an invalid dbt profile**. In particular, ``insecure_mode`` and ``client_session_keep_alive`` must be booleans in dbt: a connection that stores them as strings (for example ``"false"``, common when the connection is defined as a URI) now fails every dbt task at runtime with ``Credentials in profile ... invalid: 'false' is not valid under any of the given schemas``. Before upgrading, check your Snowflake connection extras and store these fields as booleans (or remove them if unused).

Features

* Add ``ExecutionMode.GCP_GKE`` and ``ExecutionMode.WATCHER_GCP_GKE`` execution modes by @vricciardulli in #2488
* Add ``ExecutionMode.WATCHER_KUBERNETES`` mode with test handling by @vricciardulli in #2529 and #2543
* Enable the orjson parser for the whole project (experimental) by @corsettigyg in #2552
* Support dbt docs on Kubernetes via ``DbtDocsS3KubernetesOperator`` by @jx2lee in #2058
* Add ``use_tarball`` option to the ``upload_to_gcp_gs`` callback by @TTMichaelA in #2497
* Add AWS and Azure tarball upload options by @TTMichaelA in #2553
* Expose ``freshness_callback`` in ``ExecutionConfig.setup_operator_args`` for ``ExecutionMode.WATCHER`` by @pankajastro in #2586
* Allow templating dbt deps installation via ``ExecutionConfig`` by @pankajastro in #2728
* Add configurable seed rendering behavior by @pankajkoti in #2755
* Render ephemeral dbt models as ``EmptyOperator`` by default by @pankajkoti in #2759
* Support per-node callbacks via string import paths by @highlyavailable in #2781
* Map Snowflake ``query_tag`` from connection extras to dbt profile by @pankajastro in #2650
* Add Snowflake profile mapping for non-encrypted private key file by @pankajastro in #2660
* Export Clickhouse and encrypted Snowflake mappings from ``cosmos.profiles`` by @pankajastro in #2668
* Support ``extra__google_cloud_platform__project`` in ``GoogleCloudServiceAccountDictProfileMapping`` by @jroachgolf84 in #2626
* Warn when users pass output-only template fields to local operators by @goingforstudying-ctrl in #2737
* Add an ``enable_watcher_reliable_retry`` config to harden ``ExecutionMode.WATCHER`` producer retries by @tatiana in #2816

Enhancements

* Replace ``openlineage-airflow`` with ``apache-airflow-providers-openlineage`` by @tatiana in #2753
* Refactor handling of watcher producer-only dbt flags by @tatiana in #2717
* Disclose the ``--no-static-parser`` flag in ``ExecutionMode.LOCAL`` by @pankajkoti in #2714
* Refactor ``_default_freshness_callback`` to return a list of ``(id, state)`` tuples by @pankajastro in #2572
* Restore dynamically resolved user-provided node types by @jroachgolf84 in #2608
* Promote inline watcher status collections to named constants by @pankajastro in #2671
* Align ``WATCHER_KUBERNETES`` producer default ``task_id`` with ``PRODUCER_WATCHER_TASK_ID`` by @tatiana in #2794
* Centralize version-aware ``EmptyOperator`` imports in a compatibility module by @pankajkoti in #2758
* Move ``safe_copy`` out of ``cosmos.cache`` into ``cosmos.fs`` by @pankajkoti in #2715
* Refactor seed checksum hashing and caching helpers by @pankajkoti in #2784
* Avoid O(n^2) string accumulation in ``store_compiled_sql`` by @pankajastro in #2751
* Use GA versions for ``propagate_logs`` in ``provider_info`` by @pankajastro in #2712
* Use ``cosmos.log.get_logger`` consistently by @pankajastro in #2670
* Use lazy logging instead of f-strings in logger calls by @pankajastro in #2672 and #2680
* Ban eager module-level imports of optional providers via ruff by @tatiana in #2743
* Remove unused ``# type: ignore`` comments and re-enable ``warn_unused_ignores`` by @pankajastro in #2710 and #2763
* Drop the Python <3.9 fallback for ``functools.cache`` by @pankajastro in #2732
* Remove stale Airflow 2.3 comment on ``registry_conn_id`` default by @pankajastro in #2766
* Remove an outdated TODO on watcher terminal-status handling by @pankajastro in #2697
* Remove the unused ``DBT_NO_TESTS_MSG`` / ``DBT_WARN_MSG`` constants and the module-level logger from ``cosmos.dbt.parser.output`` by @tatiana in #2832
* Unify operator logging on ``self.log`` by @pankajastro in #2681
* Centralise ``resource_name`` extraction from dbt ``unique_id`` by @pankajkoti in #2687
* Tighten ``# type: ignore`` comments to specify error codes by @pankajastro in #2711
* Defer the OpenLineage processor import to task execution to reduce DAG-parse memory by @pankajastro in #2785
* Use the SDK ``Variable`` in the ``ExecutionMode.WATCHER`` XCom backup to reduce log noise by @jhorlima in #2804
* Reduce Airflow 3 Asset URI migration warning noise in ``ExecutionMode.WATCHER`` producer runs by @faridnsh in #2788
* Log via ``self.log`` inside dbt operators for consistency by @pankajastro in #2798
* Refactor ``build_airflow_graph`` to satisfy the C901 complexity limit by @00yhj22-debug in #2689
* Surface dbt ``stdout``/``stderr`` in ``CosmosLoadDbtException`` by @DaPillah in #2826
* Avoid hard-coded watcher status strings in favour of named constants by @pankajastro in #2841

Bug Fixes

* Fix ``on_warning_callback`` skipping dbt test warnings in ``ExecutionMode.LOCAL`` subprocess mode by @tatiana in #2832
* Fix ``example_cosmos_sources`` to use a dbt project with sources by @jroachgolf84 in #2614
* Unify Postgres ``profiles.yml`` across dbt example projects by @yeoreums in #2501
* Pin ``dbt-core<2.0`` in virtualenv example DAGs to avoid alpha pickup by @pankajastro in #2752
* Cache the packages lockfile regardless of whether dependencies are reinstalled by @ms32035 in #2787
* Maintain ``outlets`` passed to ``DbtRunLocalOperator`` when ``enable_dataset_alias=True`` by @jroachgolf84 in #2574
* Treat concurrent ``cosmos_cache`` Variable insert ``IntegrityError`` as benign by @pankajkoti in #2800
* Forward ``RenderConfig.exclude`` to per-model and detached test tasks for all test behaviours by @tatiana in #2850
* Reject the output-only template fields ``compiled_sql`` and ``freshness`` when passed via ``operator_args`` or to a local operator, on both the synchronous and async BigQuery paths by @00yhj22-debug in #2726 and @qorexdevs in #2852
* Fix ``group_nodes_by_folder`` collapsing folders that share a leaf name under different parents (opt-in via ``enable_hierarchical_naming_for_group_nodes_by_folder``) by @anor4k in #2824
* Add an ``enable_hierarchical_naming_for_group_nodes_by_folder`` config (default ``False``) to opt into hierarchical task-group naming for ``group_nodes_by_folder``, rendering folders that share a leaf name under different parents as distinct task groups by @tatiana in #2862
* Raise a clear exception on an empty or invalid dbt manifest instead of an opaque ``JSONDecodeError`` by @karanw330 in #2819
* Atomically update the ``partial_parse.msgpack`` cache by @mungiyo in #2815
* Fix stale context in the cached ``pod_manager`` for ``ExecutionMode.WATCHER_KUBERNETES`` by @vricciardulli in #2809
* Capture the dbt-runner error message in ``ExecutionMode.WATCHER`` consumer logs by @pankajastro in #2806
* Fix duplicate consumer logs in ``ExecutionMode.WATCHER`` mode by @pankajastro in #2805

Docs

* Create a glossary stub by @lzdanski in #2461
* Improve the glossary: fix structure, add Cosmos-specific terms by @pankajastro in #2618
* Add a top-level FAQ page by @tatiana in #2635
* Align the FAQ page with the documentation style guide by @tatiana in #2667
* Update docs for ``DbtDocsS3KubernetesOperator`` by @jx2lee in #2575
* Add docs for ``ExecutionMode.WATCHER`` and the ``depends_on_past`` limitation by @tatiana in #2602
* Document watcher mode dbt 1.5+ requirement by @tatiana in #2700
* Improve clarity for ``watcher_dbt_execution_queue`` by @jroachgolf84 in #2705
* Document ``compiled_sql`` and ``freshness`` as output-only template fields by @00yhj22-debug in #2719
* Document seed rendering behavior by @pankajkoti in #2757
* Document tradeoffs of remote cache and disabling the dbt ls cache by @pankajkoti in #2722
* Document the LOCAL vs WATCHER benchmark on the Helm chart by @pankajkoti in #2688
* Enhance S3 dbt docs documentation by @jroachgolf84 in #2765
* Restore memory-optimised imports docs for Cosmos < 1.14.0 by @pankajkoti in #2604
* Update dbt and Airflow Spark URLs in profile mapping docstrings by @pankajastro in #2695
* Remove a duplicate ``node_conversion_by_task_group`` entry in render config docs by @pankajkoti in #2770
* Capitalize Docker as a product name in prose by @pankajkoti in #2623
* Normalize heading underlines across docs by @pankajkoti in #2641, #2655, #2656, and #2663
* Add language hints to docs code-block directives by @pankajastro in #2686
* Add the Cosmos 1.14.2 row to the watcher-retry behavior history by @tatiana in #2742
* Add additional resources to the contributing docs by @lzdanski in #2460
* Move the GCP GKE execution modes to a dedicated documentation page by @vricciardulli in #2834
* Add a note and example for custom profile mapping by @karanw330 in #2825
* Document the ``self.log`` vs ``get_logger`` logging convention by @pankajastro in #2764
* Fix a malformed dbt-fusion docs redirect target by @pankajastro in #2849
* Mark ``ExecutionMode.WATCHER`` and ``ExecutionMode.WATCHER_KUBERNETES`` as stable (effective Cosmos 1.15.0) in the documentation by @pankajkoti in #2865

Others

* Reduce integration test CI time from ~30 min to ~16 min by @pankajkoti in #2562
* Speed up Airflow 3.1+ integration tests by caching ``InProcessExecutionAPI`` by @pankajkoti in #2547
* Carve dbt-loom tests into a dedicated CI job by @pankajastro in #2761
* Re-enable the cross-project dbt ls example DAG in the dbt-loom CI job by @pankajkoti in #2775
* Move test jobs that need no secrets to an unprivileged ``pull_request`` workflow by @pankajkoti in #2791
* Remove the Authorize gate from CI jobs that don't use secrets by @pankajkoti in #2567
* Avoid running tests when PRs from forks only change docs by @tatiana in #2583
* Forward extra args to the test-integration hatch script by @tatiana in #2682
* Add ``release-*`` branches for ``pull_request_target`` to run CI on release branches by @pankajkoti in #2603
* Pin pre-commit hooks and GitHub Actions to commit SHAs by @pankajkoti in #2610, #2611, #2612, and #2613
* Set ``persist-credentials: false`` for checkout in the actionlint workflow by @pankajkoti in #2793
* Stop the stale bot from auto-closing PRs by @pankajkoti in #2746
* Make local ``hatch run docs:build`` fail on Sphinx warnings by @pankajkoti in #2639
* Skip the watcher gateway test on Airflow 3.0 by @tatiana in #2607
* Add an example DAG for seed rendering behavior by @pankajkoti in #2756
* Add integration tests for ephemeral models rendered as empty operators by @pankajkoti in #2760
* Improve coverage for ``DbtRunAirflowAsyncBigqueryOperator`` by @pankajastro in #2733
* Add test coverage for ``DbtModel._extract_config`` branches by @pankajastro in #2779
* Extract project conventions into ``AGENTS.md``; slim ``CLAUDE.md`` by @tatiana in #2703
* Document the AI agent attribution convention by @tatiana in #2718
* Teach AI agents to use pre-commit before committing and pushing by @tatiana in #2702
* Instruct Claude Code to read ``AGENTS.md`` for commands before running them by @pankajkoti in #2774
* Document docs build and serve commands, and the docs style guide, in ``CLAUDE.md`` by @pankajkoti in #2637 and #2665
* Fix the pytest-asyncio warning by marking async tests per-method instead of per-class by @pankajastro in #2795
* Ignore Claude Code user-local files by @pankajkoti in #2830
* Add ``apache-airflow`` 3.3 to the test matrix by @pankajkoti in #2831
* Add a blocking lychee linkcheck CI job and fix broken docs links by @pankajastro in #2699
* Restore running integration tests on external contributors' PRs by @tatiana in #2848
* Wait for all coverage jobs before combining coverage by @pankajastro in #2842
* Bump black from 26.3.1 to 26.5.1 by @pankajkoti in #2727
* Bump codecov-action to v6.0.2 by @pankajkoti in #2786
* Dependency updates by @dependabot in #2541, #2555, #2571, #2578, #2579, #2582, #2588, #2589, #2609, #2621, #2627, #2651, #2674, #2707, #2721, #2724, #2725, #2730, #2745, #2783, #2789, #2790, #2802, #2807, #2820, #2833, #2838, #2847, #2853, and #2855

1.14.2 (2026-05-21)
-------------------

Behaviour Changes

These changes adjust observable behaviour of the ``ExecutionMode.WATCHER`` execution mode.
None of them break the public Cosmos API, but users relying on undocumented internals
(graph wiring assertions, XCom backup Variable names, retry-on-recovery semantics, or
retry log format) should review before upgrading.

* ``ExecutionMode.WATCHER`` + ``depends_on_past=True``: when the producer task has
  ``depends_on_past=True`` (typically set via ``default_args``), the producer-done gateway
  task inside ``DbtTaskGroup`` is now wired downstream of every consumer task, in addition
  to the producer. This is required so that ``wait_for_downstream`` gating behaves
  correctly across DAG runs and the task group acts as a single unit that must fully
  succeed before the next run starts. Users with ``depends_on_past=False`` (the default)
  see no topology change. See #2615.
* ``ExecutionMode.WATCHER`` downstream retry on upstream recovery: dbt models that were
  skipped after an upstream-failure event are now retried in the same DAG run when the
  upstream task succeeds on retry. Previously these models remained skipped for the run.
  See #2684.
* ``ExecutionMode.WATCHER`` consumer-retry log format: the consumer's fallback ``dbt``
  invocation no longer inherits the producer's internal ``--log-format json`` flag, so
  retry task logs now default to dbt's normal text format. Users who relied on JSON output
  in retry logs can opt in via ``operator_args={"dbt_cmd_flags": ["--log-format", "json"]}``.
  See #2713.
* ``ExecutionMode.WATCHER`` XCom-backup Variable key scheme: the per-model XCom backup
  Variable key now includes the full task-group path and sanitises disallowed characters
  (``+`` / ``:``) from ``run_id``. External monitoring or cleanup scripts that match the
  old key pattern will need updating. See #2629 and #2683.

Bug Fixes

* Sanitize disallowed characters from XCom backup variable key by @MichaelRBlack in #2629
* Prevent watcher producers from colliding on one XCom-backup key by @tatiana in #2683
* Retry watcher downstream models on upstream-failure recovery by @tatiana in #2684
* Fix ``ExecutionMode.WATCHER`` interaction with ``depends_on_past`` by @johnhoran in #2615
* Strip ``--log-format`` from producer flags on watcher consumer retry by @tatiana in #2713
* Fix duplicate ``deferrable`` kwarg in ``DbtRunAirflowAsyncBigqueryOperator`` by @pankajastro in #2616
* Fix dbt docs iframe ``src`` missing deployment path prefix by @pankajastro in #2640
* Defer ``TaskInstance`` import in cluster policy to fix Sentry init crash by @pankajastro in #2662
* Restore type hints broken by lazy imports in ``cosmos/__init__.py`` by @pankajastro in #2647
* Fix ``ExecutionMode.WATCHER`` non-dbt stdout being suppressed from logs by @pankajastro in #2654
* Fix test sensor retry behaviour in ``ExecutionMode.WATCHER`` by @pankajkoti in #2658
* Fix watcher fallback selector for versioned dbt models by @pankajkoti in #2659
* Break out of iframe from Airflow 2 dbt Docs 404 link by @pankajastro in #2685

Docs

* Document source freshness aware execution for ``ExecutionMode.WATCHER`` by @pankajastro in #2617
* Add reference docs for ``DbtRunLocalOperator``, ``DbtTestLocalOperator``, ``DbtSnapshotLocalOperator`` and ``DbtBuildLocalOperator`` by @pankajastro in #2643
* Add watcher retry behaviour history documentation by @tatiana in #2600
* Add Apache Airflow® trademark on first prominent mention by @pankajkoti in #2624
* Sentence-case section headings by @pankajkoti in #2630
* Use ``-`` for bullet points by @pankajkoti in #2631
* Drop decorative separator lines by @pankajkoti in #2632
* Normalize heading underlines in ``docs/guides/`` and ``docs/index.rst`` by @pankajkoti in #2664
* Fix broken cross-directory doc links by @pankajastro in #2694
* Fix broken external links in hand-written docs by @pankajastro in #2696
* Document support for Airflow 3.2 in the compatibility policy by @pankajastro in #2652
* Refresh the dbt/Airflow conflicts table to match the compatibility policy by @pankajastro in #2653
* Document incremental model limitation for ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajastro in #2642

Others

* Import ``ParamValidationError`` from ``airflow.sdk`` to silence deprecation warning by @pankajastro in #2645
* Import ``DAG`` from ``airflow.sdk`` to silence deprecation warning by @pankajastro in #2644
* Enforce docs style guide via pre-commit hook by @pankajkoti and @tatiana in #2633
* Add Airflow 3.2 to the test matrix in ``CLAUDE.md`` by @pankajastro in #2646
* Document the lazy-logging standard in ``CLAUDE.md`` by @pankajastro in #2679
* Extract watcher XCom-key helpers and inline single-use bindings by @pankajastro in #2673
* Remove leftover ``scripts/airflow3`` directory by @pankajastro in #2661
* Fix ``altered_jaffle_shop`` seed-dep CTE references by @pankajastro in #2690
* Skip Airflow 3.0 integration test stuck on ``example_watcher_with_freshness`` by @pankajastro in #2692
* Fix typo "constrantis" → "constraints" in tests env comment by @pankajastro in #2669

1.14.1 (2026-04-23)
-------------------

Bug Fixes

* Fix ``ExecutionMode.WATCHER`` producer retry behaviour by @tatiana in #2559
* Prevent watcher producer skip propagating to downstream tasks via gateway task by @johnhoran and @tatiana in #2597
* Keep watcher sensor polling when producer is still running by @pankajkoti in #2592
* Fix circular import error in Cosmos plugin discovery under Astro Runtime by @tatiana in #2538
* Fix ``CosmosRichLogger`` crash on ``None`` log message by @tatiana in #2540
* Enable inlets and outlets using dbt Fusion on Airflow 3 by @ichirotakami in #2561
* Fix incorrectly skipped source downstream tasks in ``ExecutionMode.WATCHER`` by @pankajastro in #2563
* Fix duplicate logs in ``dbt build`` when source freshness is enabled by @pankajastro in #2564
* Warn and normalize when ``source_rendering_behavior=None`` is passed by @pankajastro in #2570
* Gracefully handle ``Variable.set()`` failures on Astro Remote Execution by @hkc-8010 in #2573
* Skip malformed YAML selectors instead of failing entirely by @YourRoyalLinus in #2577

Docs

* Update watcher test behavior docs for Cosmos 1.14.0 by @tatiana in #2549
* Add redirect for moved partial-parsing docs page by @tatiana in #2550
* Document ``ExecutionMode.WATCHER`` and ``depends_on_past`` limitation by @tatiana in #2602
* Restore memory-optimised imports docs for Cosmos < 1.14.0 by @pankajkoti in #2604

Others

* Speed up Airflow 3.1+ integration tests by caching InProcessExecutionAPI by @pankajkoti in #2547
* Improve stability of cache hash unit tests by @tatiana in #2539
* Fix mypy 1.20.0 type check failures by @pankajkoti in #2546
* Fix CI failures caused by docs build memory exhaustion by @pankajkoti in #2580
* Fix dbt Fusion broken integration tests by @tatiana in #2581
* Fix flaky ``cosmos_manifest_selectors_example`` DAG in CI by @pankajkoti in #2593
* Reduce pre-commit autoupdate frequency PRs by @tatiana in #2544
* Bump ``reviewdog/action-actionlint`` from 1.71.0 to 1.72.0 by @dependabot in #2542
* Skip watcher gateway test on Airflow 3.0 by @tatiana in #2607

1.14.0 (2026-04-07)
---------------------

Breaking Changes

* Drop support for Airflow versions earlier than **2.9** by @jedcunningham in #2288
* Fix inclusion of package models and selection/exclusion behavior by @pankajkoti in #2357
* ``ExecutionMode.WATCHER``: The per-node ``*_status`` XCom value is now a dict (``{"status": "<status>", "outlet_uris": [...]}``) instead of a plain string. Any custom code that reads these internal XCom keys directly will need to be updated by @pankajkoti in #2507

Features

* Add cluster policy support for ``ExecutionMode.WATCHER`` sensor retries by @astro-anand in #2293
* Add debug mode to track memory utilization by @tatiana in #2327
* Add FQN selection support for ``LoadMode.DBT_MANIFEST`` by @pankajastro in #2375
* Introduce interceptors for Cosmos tasks by @tatiana in #2419
* Add config to allow disabling dag versioning by @pankajkoti in #2470
* Implement TaskGroups by models folder by @maximilianoarcieri and @tatiana in #1566, #2469, and #2420
* feat: implement DbtTestWatcherOperator by @michal-mrazek in #2447
* Add source freshness aware execution for ``ExecutionMode.WATCHER`` by @pankajastro and @tatiana in #2467

    * Note: Like ``ExecutionMode.WATCHER``, this feature is experimental and its interface and implementation can change in the future.
* Add Airflow 3.2 support by @pankajastro and @pankajkoti in #2472

Enhancements

* Add watcher mode support for dbt test node states by @michal-mrazek in #2318
* Rename watcher-mode sensor retry queue and reuse it for producer tasks by @pankajastro in #2331
* Fix leaked semaphore warnings in Airflow 3 by resetting dbt adapters by @pankajkoti in #2335
* Improve dbt Fusion support and related tests by @tatiana in #2356
* Default Snowflake profile mappings to four threads by @tatiana in #2374
* Attempt to remove Pydantic as a dependency by @tatiana in #2377
* Log dbt-core and adapter versions in watcher consumer tasks by @pankajastro in #2412
* Log model errors in watcher consumer on dbt node failure by @pankajastro in #2431
* Reduce XCom read/write for tracking node state and errors in ConsumerWatcher task by @pankajastro in #2471
* Remove duplicate debug log in watcher subprocess path by @tatiana in #2494
* Simplify and unify WATCHER implementation regardless of InvocationMode by @tatiana in #2498
* Switch to lazy imports in cosmos/__init__.py by @pankajkoti in #2531

Bug Fixes

* Handle invalid YAML errors with ``LoadMode.DBT_MANIFEST`` and ``RenderConfig.selector`` by @YourRoyalLinus in #2316
* Populate ``compiled_sql`` for ``InvocationMode.SUBPROCESS`` in ``ExecutionMode.WATCHER`` by @pankajkoti in #2319
* Fix select/exclude type mismatch by @tatiana in #2364
* Set ``emit_datasets=False`` for ``DbtTest*`` operators by @pankajastro in #2365
* Set correct queue priority for watcher producer tasks by @pankajastro in #2372
* Preserve ``extra_context`` for watcher consumer task instances by @pankajkoti in #2381
* Respect ``deferrable=False`` from ``operator_args`` on watcher consumer sensors by @pankajkoti in #2384
* Fix watcher queue precedence and add documentation by @pankajastro in #2391
* Do not set ``compiled_sql`` on ``ExecutionMode.WATCHER`` producers by @pankajkoti in #2440
* Remove const attribute for ``__cosmos_telemetry_metadata__`` dag param by @pankajkoti in #2466
* Remove timeout override from Cosmos watcher sensors by @tatiana and @claude in #2478
* Remove forced ``retries=0`` from watcher producer operators by @tatiana in #2479
* RFC: Add patch for newer versions of amazon provider when running dbt on EKS by @aoelvp94 in #2481
* Fix ``cosmos_debug_max_memory_mb`` XCom not pushed in Watcher sensor tasks by @tatiana in #2503
* Fix ``TestBehavior.NONE`` and ``TestBehavior.AFTER_ALL`` exclude ignored with selectors in ``ExecutionMode.WATCHER`` by @pankajkoti in #2511
* Move dataset emission for ``ExecutionMode.WATCHER`` from producer to consumer sensors by @pankajkoti in #2507

Docs

* Document cluster policy configuration for ``ExecutionMode.WATCHER`` sensor tasks by @pankajastro in #2315
* Remove outdated docs for the dbt docs plugin with Airflow 3 by @pankajastro in #2353
* Make Watcher DBT Execution Queue heading clickable by @pankajastro in #2354
* Update ``ExecutionMode.WATCHER`` documentation regarding test node implementation by @jroachgolf84 in #2355
* Fix ``pre_dbt_fusion`` configuration rendering by @pankajastro in #2369
* Add documentation for including/excluding nodes based on FQN by @pankajastro in #2371
* Update watcher execution mode documentation by @tatiana in #2380
* Add documentation for ``DbtSeedLocalOperator`` by @jroachgolf84 in #2383
* Fix miscellaneous Sphinx warnings by @pankajastro in #2395
* Improve contributing documentation by @lzdanski in #2397
* Add **Get Started in 5 Minutes** guide by @lzdanski in #2398
* Add Sphinx redirects package for documentation redirects by @lzdanski in #2407
* Restructure **Getting Started** and **Guides** sections by @lzdanski in #2418
* Add open-source quickstart by @lzdanski in #2439
* Fix documentation redirects by @lzdanski in #2442
* Restructure and refactor reference documentation by @lzdanski in #2443
* Add execution modes decision documentation by @lzdanski in #2444
* Add **Core Concepts** page to Getting Started by @lzdanski in #2448
* Add guide: *How Cosmos Works* by @lzdanski in #2449
* Update **Getting Started** overview and index pages by @lzdanski in #2452
* Add guide: *How Cosmos Runs dbt* by @lzdanski in #2453
* Fix miscellaneous documentation links by @lzdanski in #2454
* Add Mermaid diagrams and execution mode diagrams by @lzdanski and @tatiana in #2459
* Add documentation for memory optimization options by @pankajastro in #2340
* Fix typo in watcher execution mode docs by @evanvolgas in #2485
* Fix minor documentation issues by @evanvolgas in #2489
* Add troubleshooting note for dbt debug logs in ExecutionMode.WATCHER by @tatiana in #2491
* docs: unify RST header styles across documentation by @jigangz in #2473
* docs: fix env var for rich logging by @vricciardulli in #2514
* docs: update dbt project path example for Airflow 3 Astro compatibility by @yeoreums in #2512
* Document missing Cosmos Airflow config settings in cosmos-conf.rst by @tatiana in #2515
* Split security-privacy policy doc and add dependency cooldown by @pankajkoti in #2519
* Add performance optimization and troubleshooting docs by @pankajkoti in #2521
* Update copyright year to 2026 by @tayloramurphy in #2527
* docs: Updating "Project Policies" to "Policies" in menu bar by @jroachgolf84 in #2526

Others

* Fix tests after removing support for Airflow versions earlier than 2.9 by @tatiana in #2321
* Enable listener tests for Airflow 3.1 by @pankajastro in #2348
* Accept ``int`` or ``float`` for ``cosmos_debug_max_memory_mb`` in integration tests by @pankajkoti in #2352
* Update ``CODEOWNERS`` to prioritize ``oss-integrations`` by @tatiana in #2359
* Fix automatic reviewer assignment in GitHub by @tatiana and @phanikumv in #2360
* Improve PyPI tagging by @tatiana in #2363
* Add integration tests for dbt Fusion and ``ExecutionMode.WATCHER`` by @tatiana in #2373
* Fix Zizmor check by @tatiana in #2376
* Remove ``methodtools`` dependency by @tatiana in #2378
* Improve comments on #2389 by @evanvolgas in #2394
* Refactor ``load_from_dbt_manifest`` to reduce code complexity by @pankajkoti in #2399
* Refactor ``_handle_no_precursors_or_descendants`` to reduce complexity by @pankajkoti in #2400
* Improve issue templates by @tatiana in #2401
* Avoid running tests when only docs change by @tatiana in #2402
* Add ``no-reload`` target for serving docs locally by @pankajkoti in #2405
* Fix test hash checks on macOS by @tatiana in #2406
* Attempt deterministic dbt project copy in test fixtures by @pankajkoti in #2409
* Pin ``virtualenv <21`` due to hatch incompatibility in CI by @pankajkoti in #2410
* Revert virtualenv pin for hatch installation in CI by @pankajkoti in #2426
* Add version comments for commit SHA pinned GitHub Actions by @pankajkoti in #2436
* Fix ``hatch run docs:build`` issues by @tatiana in #2437
* Minor code improvements by @dnskr in #2446
* Pre-commit autoupdate by @pre-commit-ci in #2367, #2396, #2422, #2451, #2468, #2495, and #2516
* Add file to support Claude understanding the Cosmos repository by @tatiana in #2458
* Dependency updates by @dependabot in #2368, #2425, #2435, #2465, #2475, #2504, #2518, and #2528
* Isolate Scarf telemetry integration test into its own CI job by @pankajkoti and @claude in #2477
* ci: upgrade Airflow version to 3.1 in MyPy type-check job by @yeoreums in #2506
* Add commit message guidelines to CLAUDE.md by @pankajkoti in #2509
* Extend skipping tests in CI for more non-code file changes by @pankajkoti in #2510
* Add Dependabot pre-commit support with 7-day cooldown by @pankajkoti in #2517
* Enforce zero warnings policy for documentation by @dnskr in #2513

1.13.1 (2026-02-25)
-------------------

Enhancements

* Change Snowflake profile mappings to default to four threads by @tatiana in #2374
* Refactor to avoid potential future ``UnboundLocalError`` for ``producer_task`` in ``calculate_tasks_map`` by @rin in #2309

Bug Fixes

* Fix graph selector when using + selector with ``dbt-loom`` by @award1230 in #2389
* Populate ``compiled_sql`` for ``InvocationMode.SUBPROCESS`` in ``ExecutionMode.WATCHER`` by @pankajkoti in #2319
* Preserve ``extra_context`` for watcher consumer task instances by @pankajkoti in #2381
* Fix watcher: respect ``deferrable=False`` from ``operator_args`` on consumer sensor by @pankajkoti in #2384
* Error handle invalid YAML with ``LoadMode.DBT_MANIFEST`` and ``RenderConfig.selector`` by @YourRoyalLinus in #2316
* Fix selecting model when it has the same name as folder by @pankajastro in #2328
* Handle Param Validation errors by @tatiana in #2358
* Fix cache swap issue by @YourRoyalLinus in #2332
* Fix leaked semaphore warnings in Airflow 3 by resetting dbt adapters by @pankajkoti in #2335

Docs

* Document ``ExecutionMode.KUBERNETES`` limitations by @tatiana in #2326

Others

* Add .airflow-registry.yaml for Airflow Provider Registry by @kaxil in #2387
* Improve test coverage for PR #2307 by @tatiana in #2308
* Address feedback from code review #2389 by @evanvolgas in #2394

1.13.0 (2026-01-30)
---------------------

Features

* Support cross-referencing models across dbt projects using dbt-loom by @pankajkoti in #2271
* Support use of YAML selectors when using ``LoadMode.DBT_MANIFEST`` by @YourRoyalLinus in #2261
* Introduce ``ExecutionMode.WATCHER_KUBERNETES`` to use the watcher with ``KubernetesPodOperator`` by @tatiana in #2207
* Add support for StarRocks profile mapping by @kurkim0661 in #2256
* Allow pushing URIs as XComs for Cosmos tasks by @corsettigyg in #2275
* Support defining custom callbacks alongside the ``WATCHER_KUBERNETES`` callback by @johnhoran in #2307

Enhancements

* Refactor: remove duplicate ``_construct_dest_file_path`` by @jx2lee in #2077
* Leverage Airflow ``::group::`` to group logs associated with DAG parsing by @tatiana in #2235
* Refactor ``DbtConsumerWatcherSensor`` for reusability by @tatiana in #2245
* Restore plain text output when using ``ExecutionMode.WATCHER`` by @tiovader in #2241

Bug Fixes

* Fix running empty models or ephemeral nodes in ``ExecutionMode.WATCHER`` by @tatiana in #2279
* Improve watcher producer task priority in scheduling and the UI by @tatiana in #2237
* Fix typos and formatting issues in documentation by @pankajkoti in #2259
* Allow watcher producer retries without erroring by @tatiana in #2283
* Fix ``TestBehavior.AFTER_ALL`` is missing project_name information when loading project using manifest file by @tuantran0910 in #2242
* Fix duplicate log lines in watcher subprocess execution and format timestamps by @pankajkoti in #2301

Docs

* Add Watcher Kubernetes documentation by @tatiana in #2303
* Document newly added telemetry metrics in the privacy notice by @pankajkoti in #2249
* Add compatibility policy document by @pankajastro in #2251
* Improve watcher documentation related to dbt threads by @tatiana in #2273
* Fix link in watcher execution mode documentation by @jedcunningham in #2277
* Update Apache Airflow minimum compatibility policy by @tatiana in #2285
* Clarify Cosmos runtime support until "End of Basic Support" by @jedcunningham in #2286
* Update watcher docs by @tatiana in #2298
* Update watcher kubernetes documentation by @tatiana in #2306

Others

* Add Airflow 3 DAG versioning tests for Cosmos by @michal-mrazek in #2177
* Add dbt Core 1.11 to the test matrix by @tatiana in #2230
* Add integration tests using InvocationMode.SUBPROCESS and validate output by @tatiana in #2287
* Fix main branch failing tests by @tatiana in #2296
* Update pre-commit hooks to the latest versions by @jedcunningham in #2289
* Pre-commit autoupdates by @pre-commit in #2222, #2264, #2274 and #2290
* Dependabot updates by @dependabot in #2218, #2219, #2220, #2280 and #2284
* Add Scarf metrics to understand Cosmos feature usage patterns

  - Add telemetry tracking for dbt docs plugin usage by @pankajkoti in #2240
  - Add DAG run telemetry metrics for load mode, invocation, and render_config parameters by @pankajkoti in #2223
  - Collect profile metrics for DAG runs by @pankajastro in #2228
  - Compress telemetry metadata to reduce serialized DAG size by @pankajkoti in #2252
  - Skip storing telemetry metadata when emission is disabled by @pankajkoti in #2278
  - Hide telemetry metadata parameters from the Airflow trigger UI by @pankajkoti in #2247

1.12.1 (2026-01-14)
-------------------

Bug Fixes

* Fix ``DbtSourceWatcherOperator.template_fields`` to inherit from ``DbtSourceLocalOperator`` instead of ``DbtConsumerWatcherSensor`` by @pankajkoti in #2226
* Fix ``TypeError`` in Watcher mode with subprocess invocation by @pankajkoti in #2227
* Error when ``RenderConfig.invocation_mode`` is incorrectly set by @tatiana in #2267

Docs

* Fix minor documentation typo by @dnskr in #2093
* Fix default values in documentation by @dnskr in #2092
* Remove emitting event for ``ExecutionMode.AIRFLOW_ASYNC`` limitation in docs by @pankajastro in #2214

Others

* Add test to check profile metrics with non-Cosmos operator by @pankajastro in #2215
* Fix CI main branch Airflow 2.6 tests by @tatiana in #2268


1.12.0 (2025-12-18)
----------------------

Breaking changes

* Introduced in the PR #2080. The following functions are expected to be used internally only to Cosmos, so we hope these won't impact end-users, but we are documenting the changes just in case:
  - ``generate_task_or_group`` receives ``render_config`` instead of its individual configurations, such as ``test_behavior``, ``source_rendering_behavior`` and ``enable_owner_inheritance``
  - ``create_task_metadata`` receives ``render_config`` instead of its individual configurations, such as ``test_behavior``, ``source_rendering_behavior`` and ``enable_owner_inheritance``
  - ``create_task_metadata`` now expects the ``node_converters`` argument
* Drop Python 3.9 support by @pankajastro in #2118
* Drop Airflow 2.4 support by @pankajastro in #2161
* Drop Airflow 2.5 support by @pankajastro in #2165

Features

* Support applying ``node_converter`` at a task level instead of task group level by @anyapriya in #1759
* Allow overriding ``DbtProducerWatcherOperator`` parameters via ``ExecutionConfig.setup_operator_args`` by @pankajastro in #2133
* Use deferrable sensors by default in ``ExecutionMode.WATCHER`` by @pankajastro in #2084
* Support real-time consumer updates when using ``ExecutionMode.WATCHER`` and ``InvocationMode.SUBPROCESS`` by @pankajastro in #2152
* Update telemetry to v3 format with query parameters by @pankajkoti in #2192
* Add initial set of telemetry task listener metrics for Cosmos operators by @pankajkoti in #2195

Enhancements

* Unify Airflow version handling into ``constants.py`` by @tatiana in #2089
* Refactor ``airflow/graph.py`` to simplify the code base by @tatiana in #2080
* Force watcher producer retries to zero by @pankajkoti in #2114
* Fail ``ExecutionMode.WATCHER`` consumer sensors immediately when the producer fails using Airflow context by @pankajkoti in #2126
* ``ExecutionMode.WATCHER``: fetch producer status asynchronously from the Airflow runtime so deferrable sensors fail immediately when the producer task fails by @pankajkoti in #2144
* Refactor ``ExecutionMode.WATCHER`` ``InvocationMode.SUBPROCESS`` log parser by @tatiana in #2183
* Replace map_index with is_mapped_task boolean in task telemetry metrics by @pankajkoti in #2210
* Collect cosmos profile metrics in task telemetry metrics by @pankajastro in #2198
* Remove unnecessary information from telemetry by @tatiana in #2211

Bug fixes

* Clarify ``ExecutionMode.WATCHER`` deferrable failure messaging by @pankajkoti in #2124
* Remove empty test tasks when all tests are detached by @anyapriya in #2010
* Fix forwarding ``DbtProducerWatcherOperator`` ``dbt build`` flags by @michal-mrazek in #2127
* Add databricks oauth mock profile by @fjmacagno in #2164
* Register listeners in Airflow 3 plugin implementation by @pankajastro in #2187
* Fix resolution of ``packages-install-path`` when it uses ``env_var`` by @tatiana in #2194
* Fix ``DbtConsumerWatcherSensor.template_fields`` to include ``DbtRunLocalOperator.template_fields`` by @tiovader and @emanuel-luis in #2201
* Emit asset events in ExecutionMode.AIRFLOW_ASYNC mode by @pankajastro in #2184
* Remove dag_run_id from telemetry tests by @tatiana in #2213

Docs

* Document dataset-event limitation when using ``ExecutionMode.AIRFLOW_ASYNC`` by @varaprasadregani in #2143
* Expand ``ExecutionMode.KUBERNETES`` guidance by @tatiana  in #2139
* Add docs for deferrable ``DbtConsumerWatcherSensor`` by @pankajastro in #2115
* Fix reStructuredText formatting by @dnskr in #2132
* Add docs for ``setup_operator_args`` param by @pankajastro in #2136
* Remove experimental flag for ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajastro in #2153
* Clarify ``ExecutionMode.AIRFLOW_ASYNC`` dataset limits by @pankajkoti in #2167
* Update PRIVACY_NOTICE.rst by @tatiana in #2212

Others

* Drop Python 3.9 support by @pankajastro in #2118
* Drop Airflow 2.4 support by @pankajastro in #2161
* Drop Airflow 2.5 support by @pankajastro in #2165
* Improve example DAG ``jaffle_shop_kubernetes.py`` by @tatiana in #2140
* Enable tests for Python 3.13 by @pankajastro in #2154
* Add Python 3.12 to CI integration tests matrix by @pankajastro in #2168
* Retry flaky Telemetry success test to stabilise CI by @pankajkoti in #2138
* Drop unused producer state xcom handling in ``ExecutionMode.WATCHER`` by @pankajkoti in #2145
* Remove unused Python3.9 uses from Github action CI by @pankajastro in #2117
* Run pre-commit on ``ExecutionMode.WATCHER`` modules by @pankajkoti in #2150
* Refactor: Use shared airflow version constant by @pankajkoti in #2157
* Pin ``pydantic<2.0`` for Airflow 2.6 compatibility by @pankajastro in #2172
* Remove duplicate ``dbt-duckdb`` dependency by @pankajastro in #2170
* Add targeted ``type: ignore`` for untyped decorators to fix ``mypy`` errors by @pankajastro in #2174
* Replace Legacy typing Aliases with Built-in Types for Python 3.10+ by @pankajastro in #2175
* Refactor to reuse ``load_method_from_module`` from ``_utils/importer.py`` by @pankajastro in #2176
* Remove try except block for cache import and unused python_version variable by @pankajastro in #2186
* Unpin Airflow to satisfy GitHub Security tab requirements by @pankajastro in #2171
* Update Python version for ``pyupgrade`` in ``pre-commit`` config by @pankajastro in #2190
* Add cooldown config in ``dependabot`` config by @pankajastro in #2189
* Adjust pre-commit so Python 3.10 or higher can be used by @tatiana in #2196
* Remove empty variables emission from telemetry metrics by @pankajkoti in #2197
* Reformat documented comments for historical URL formats by @pankajkoti in #2199
* Bump ``actions/checkout`` from ``5.0.0`` to ``5.0.1`` by @dependabot in #2135
* Bump ``actions/checkout`` to ``6.0.0`` in GitHub workflows by @dependabot in #2147
* Bump ``zizmorcore/zizmor-action`` from ``0.2.0`` to ``0.3.0`` by @dependabot in #2156
* Bump ``actions/checkout`` from ``5.0.1`` to ``6.0.0`` by @dependabot in #2155
* Bump ``actions/checkout`` from ``6.0.0`` to ``6.0.1`` by @dependabot in #2178
* Bump ``codecov/codecov-action`` from ``5.5.1`` to ``5.5.2`` by @dependabot in #2208
* pre-commit autoupdate by @pre-commit-ci[bot] in #2134, #2162, #2173, #2191, #2202

1.11.3 (2025-12-16)
-------------------

Bug Fixes

* (back-ported) Fix resolution of ``packages-install-path`` when it uses ``env_var`` by @tatiana in #2194

1.11.2 (2025-11-24)
--------------------

Bug fixes

* Force ``DbtProducerWatcherOperator`` retries to zero by @pankajkoti in #2114
* Fail ``DbtConsumerWatcherSensor`` tasks immediately when the ``DbtProducerWatcherOperator`` fails using Airflow context by @pankajkoti in #2126
* Fix forwarding ``DbtProducerWatcherOperator`` ``dbt build`` flags by @michal-mrazek in #2127

Documentation

* Expand ``ExecutionMode.KUBERNETES`` guidance by @tatiana in #2139
* Document dataset-event limitation when using ``ExecutionMode.AIRFLOW_ASYNC`` by @varaprasadregani in #2143

1.11.1 (2025-11-12)
--------------------

Bug fixes

* Fix ``ExecutionMode.WATCHER`` deadlock in Airflow 3.0 & 3.1 by @tatiana in #2087
* Fix ``ExecutionMode.AIRFLOW_ASYNC`` ``TaskGroup`` XCom issue by @tatiana in #2088
* Guard watcher callback exceptions to avoid hanging producer tasks by @pankajkoti in #2101
* Fix SQL templated field rendering for dynamically mapped tasks in Airflow 2 by @tatiana in #2119
* Fix ``ExecutionMode.WATCHER`` to use ``install_dbt_deps`` from ``ProjectConfig`` by @michal-mrazek in #2112

Enhancements

* Remove usage of contextmanager in plugins for accessing connections in Airflow >= 3.1.2 by @pankajkoti in #2073

Docs

* Improve ``ExecutionMode.AIRFLOW_ASYNC`` docs by @tatiana in #2103
* Add note about experimenting threads count for the Watcher Execution mode by @pankajkoti in #2083
* Fix minor documentation formatting issue by @dnskr in #2098
* Correct example YAML key from ``operator_args`` to ``operator_kwargs`` by @jx2lee in #2091

Others

* Fix broken CI due to fastapi incompatibility with cadwyn for Airflow 3 by @pankajkoti in #2076
* pre-commit autoupdate in #2078, #2104


1.11.0 (2025-10-29)
---------------------

Features

* Introduce ``ExecutionMode.WATCHER`` to reduce DAG run time by 1/5 in several PRs. Learn more about it `here <https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/airflow-worker/watcher-execution-mode.html>`_. This feature was implemented via multiple PRs, including:
  * Expose new execution mode by @tatiana @pankajastro @pankajkoti in #1999
  * Add ``DbtProducerWatcherOperator`` for the proposed ``ExecutionMode.WATCHER`` by @pankajkoti in #1982
  * Add ``DbtConsumerWatcherSensor`` for the proposed ``ExecutionMode.WATCHER`` by @pankajastro in #1998
  * Push producer's task completion status to XCOM by @pankajkoti in #2000
  * Add default priority_weight for ``DbtProducerWatcherOperator`` by @pankajkoti in #1995
  * Add sample dbt events for the dbt watcher execution mode by @pankajkoti in #1952
  * Add ``compiled_sql`` as a template fields on ```ExecutionMode.WATCHER``` when using ``run_results.json`` by @pankajastro in #2070
  * Set ``push_run_results_to_xcom`` kwargs correctly for invocation mode subprocess and Watcher mode by @pankajastro in #2067
  * Store compiled SQL as template field for dbt callback events in ``ExecutionMode.WATCHER`` by @pankajkoti in #2068
  * Add initial documentation for ``ExecutionMode.WATCHER`` by @tatiana in #2046
  * Support running ``State.UPSTREAM_FAILED`` tasks when WATCHER consumer upstream tasks fail by @tatiana in #2062
  * Fail sensor tasks immediately if the ``ExecutionMode.WATCHER`` producer task fails by @pankajastro in #2040
  * Add ``WATCHER`` to GitHub issue template by @tatiana in #2056
  * Add support for ``TestBehavior.AFTER_ALL`` with ``ExecutionMode.WATCHER`` by @pankajastro in #2049
  * Add support for ``TestBehavior.NONE`` with ``ExecutionMode.WATCHER``  by @pankajastro in #2047
  * Fix ``ExecutionMode.WATCHER`` behaviour with ``DbtTaskGroup`` by @tatiana in #2044
  * Fix Cosmos behaviour when using watcher with ``InvocationMode.DBT_RUNNER`` by @tatiana in #2048

* Add Airflow 3 plugin for dbt docs with multiple dbt projects support by @pankajkoti in #2009, check the `documentation <https://astronomer.github.io/astronomer-cosmos/guides/dbt_docs/hosting-docs.html>`_.
* Initial support to ``dbt Fusion`` by @tatiana in #1803. `More details here. <https://astronomer.github.io/astronomer-cosmos/guides/dbt_setup/dbt-fusion.html>`_.
* Support to prune sources without downstream references in dbt projects by @corsettigyg in #1988
* Allow to set task display name as a user-defined function by @corsettigyg in #1761
* Add dbt project's hash to dag docs to support dag versioning in Airflow 3 by @pankajkoti in #1907
* feat: Add Jinja templating support for ``dbt_cmd_flags`` by @skillicinski in #1899
* Add Scarf metric to collect the execution mode uses by @pankajastro in #1981
* Support Airflow 3.1 by @tatiana in #1980
* Add MySQL profile mapping by @Lee2532 in #1977
* Add sqlserver profile mapping by @pankajastro in #1737

Enhancement

* Use XCom to store sql when using ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajastro in #1934
* Refactor ``AIRFLOW_ASYNC`` teardown so it doesn't install the virtualenv by @pankajastro in #1938
* Reuse the virtual env for ``AIRFLOW_ASYNC`` setup task by @pankajastro in #1939
* Improve dataset/asset experience in Cosmos by @tatiana in #2030
* Add ``downstreams`` to ``DbtNode`` by @wornjs in #2028

Bug fixes

* Fix tags extraction by @ms32035 in #1915
* Fix task flow operator args by @anyapriya in #2024

Documentation

* Add documentation for Airflow 3 Plugin supporting dbt docs for multiple dbt projects by @pankajkoti in #2063
* Add Cosmos Deferrable Operator Guide by @pankajastro in #1922
* Add dbt Fusion documentation by @tatiana in #1824 #1830
* Update dbt-fusion.rst to explicitly highlight it is in alpha by @tatiana in https://github.com/astronomer/astronomer-cosmos/pull/1838
* Fix a bunch of docs build errors and warnings by @pankajkoti in https://github.com/astronomer/astronomer-cosmos/pull/1886
* Add docs note for param virtualenv_dir for async execution mode by @pankajastro in #1969
* Use pepy.tech downloads badge in README by @pankajkoti in #1920
* Correct the default value of ``cache_dir`` by @seokyun.ha in #2027
* Improve ``ExecutionMode.WATCHER`` docs by @tatiana in #2071

Others

* Promote @corsettigyg to committer by @tatiana in #1985
* Add @pankajkoti and @pankajastro to ``contributors.rst`` by @tatiana in #1983
* Update setup script for airflow3 script by @dwreeves in #2023
* Prevent pytest from trying to test classes that aren't actually tests by @anyapriya in #2032
* Fix ``dag.test()`` for Airflow 3.1+ by syncing DAG to database by @kaxil in #2037
* Disable Scarf in CI by @pankajastro in #2016
* Fix failing dbt Fusion tests when run in parallel in CI by @pankajkoti in https://github.com/astronomer/astronomer-cosmos/pull/1896
* Fix MyPy issues related to ``ObjectStoragePath`` in main branch by @tatiana in #2012
* Cleanup example dbt event JSON dictionaries kept for XCOM reference by @pankajkoti in #1997
* Bump min hatch version that includes fixes for click>=8.3.0 by @pankajkoti in #1996
* Use official postgres image from Docker hub for kubernetes setup by @pankajkoti in #1986
* Use click<8.3.0 for hatch as click 8.3 breaks hatch by @pankajkoti in #1987
* Pin Airflow version in type check CI job by @pankajastro in #2003
* Improve comments after feedback on #1948 by @tatiana in #1963
* Fix running tests with dbt Fusion 2.0.0 preview versions by @tatiana in #1948
* Test hardening of dbt node having tags as unset or missing by @pankajkoti in #1918
* Fix Sphinx issue in the main branch by @tatiana in #2064
* pre-commit autoupdate in #2065, #2043, #2033, #2019, #1990, #2019, #2008, #1941, #1935, #1924
* GitHub dependabot update in #2051, #2050, #2038, #2022, #1947, #1955, #1946, #1944, #1945, #1928, #1921, #1917


1.10.3 (2025-12-16)
-------------------

Bug Fixes

* (back-ported) Fix resolution of ``packages-install-path`` when it uses ``env_var`` by @tatiana in #2194


1.10.2 (2025-08-08)
---------------------

Bug Fixes

* Fix task instance ``try_number`` attribute for Airflow 3 compatibility by @pankajkoti in #1781
* Fix rendered template override logic when ``should_store_compiled_sql=False`` to restore pre-refactor behaviour by @pankajkoti in #1777
* Fix ``ProfileConfig`` in GCP Cloud Run job execution mode by @ramonvermeulen in #1783
* Fix dbt Docs page height by @1cadumagalhaes in #1793
* Add support to base64 encoded pem in Snowflake profiles by @brunocmartins in #1801
* Allow to disable owner inheritance from dbt into airflow DAG owners by @CorsettiS in #1787
* Fix Kubernetes Pod Operator conversion of ``container_resources`` to ``resources`` by @johnhoran in #1821
* Fix ``dbt deps`` with project level variables by @AlexandrKhabarov in #1822
* Fix source freshness warnings in kubernetes execution mode by @Pawel-Drabczyk in #1859
* Fix: Harden DbtNode against null config/meta by @pankajkoti in #1877
* Fix cache behaviour when DAG name contains "." by @tatiana in #1908

Documentation

* Fix ``contributing.rst`` docs by @tatiana in #1785
* Fix docs rendering in Airflow 3 Compatibility by @pankajastro in #1790
* Fix typo in ``selecting-excluding.rst`` by @msshroff in #1814
* Update testing behavior file with ``ExecutionMode.KUBERNETES`` by @LuigiCerone in #1813
* Add step to fork repo in contributing guide by @pankajastro in #1808
* Fix ``depends_on`` attribute by @benedikt-buchert in #1837
* Fix character name by @ThePsyjo in #1860
* Update suggested MWAA startup script by @jaklan in #1884
* Make implementation & docs consistent regarding ``use_dataset_airflow3_uri_standard`` by @Anti0ff in #1878

Others

* Set retries to 0 in example DAGs by @pankajkoti in #1782
* Fix ``test_async_example_dag_without_setup_task`` tests by @pankajastro in #1788
* Fix test hash value for Darwin when using Py 3.12.10 by @tatiana in #1786
* Upgrade Python and Airflow used to run MyPy checks by @tatiana in #1796
* Assert example DAGs' ``DagRunState`` and fix issues by @pankajkoti and @tatiana in #1778
* Update the conflict matrix to include AF 2.10, 2.11 & 3.0 and dbt 1.9 & 1.10 by @tatiana in #1820
* Fix broken CI due to Pydantic conflicts by @tatiana in #1809
* Drop Python 3.8 Support by @pankajastro in #1852
* Add Airflow 2.11 to the test matrix by @tatiana in #1807
* Require Authorize for all jobs on pull requests from external contributors in CI by @pankajkoti in #1861
* Leverage Trusted Publisher Management when publishing PyPI package by @tatiana in #1862
* CI: Add back accidentally deleted python-version matrix for running unit tests by @pankajkoti in #1872
* Remove commented code and fix mypy failures by @pankajkoti in #1876
* Add Zizmor analysis GitHub action by @pankajkoti in #1870
* Catch FlushError on Datasets for Airflow 2.11 dags test by @pankajkoti in #1880
* Add deprecation warning for ``LoadMode.CUSTOM`` parser by @duongphannamhung in #1885
* CI: Add GitHub CodeQL analysis workflow (codeql.yml) by @pankajkoti in #1871
* Resolve 'credential persistence through GitHub Actions artifacts' warnings from Zizmor by @pankajkoti in #1890
* Resolve 'overly broad permissions' warnings from Zizmor by @pankajkoti in #1889
* Resolve Zizmor error alerts for unpinned image references; mark alert for pull_request_target ignored by @pankajkoti in #1888
* Fix broken CI ``tests.py3.11-2.8-1.9:test-integration-setup`` by @tatiana in #1902
* Add dbt-core 1.10 to test matrix by @tatiana in #1767
* Pin package dbt-databricks by @pankajastro in #1909
* Enable matrix test entry for dbt-1.9, python-3.9 and airflow-3.0 tests in CI by @pankajastro in #1900
* Pre-commit updates: #1779, #1795, #1800, #1857, #1863, #1869, #1892, #1901
* Dependabot updates: #1904


1.10.1 (2025-05-21)
-------------------

Bug Fixes

* Fix ``full_refresh`` parameter in ``AIRFLOW_ASYNC`` ``ExecutionConfig`` mode by @tuantran0910 in #1738
* Fix dbt ls invocation method log message by @tatiana and @dstandish in #1749
* Ensure remote target directory is created when copying files when using local directory by @tuantran0910 and @corsettigyg in #1740
* Support custom ``packages-install-path`` by @tatiana in #1768
* Disable dbt static parser during Airflow task execution using dbt runner by @pankajkoti and @tatiana in #1760
* Fix ``ExecutionMode.LOCAL`` to leverage ``ProjectConfig.manifest_path`` by @tatiana in #1772
* Refactor ``AIRFLOW_ASYNC`` so that the path in the remote object store is specific per DAG run by @tuantran0910 in #1741
* Optimise memory usage with optional explicit imports by @pankajkoti and @tatiana in #1769

Documentation

* Fix documentation rendering for ``use_dataset_airflow3_uri_standard`` by @pankajastro in #1742
* Correct custom callback example by @walter9388 in #1747

Others

* Re-enable integration tests durations to troubleshoot performance degradation by @tatiana in #1735
* Run listener tests for Airflow 3 by @pankajastro in #1743
* Add Airflow 3 db files to ignore from git tracking by @pankajkoti in #1755
* Log contents of ``packages.yml`` when ``AIRFLOW__LOGGING__LOGGING_LEVEL=DEBUG`` by @tatiana in #1764
* Fix Airflow dependencies in the CI by @tatiana in #1773
* Pre-commit updates: #1744, #1765, #1770


1.10.0 (2025-05-01)
---------------------

Features

* Airflow 3 support. `More details here. <https://astronomer.github.io/astronomer-cosmos/policy/airflow3_compatibility/>`_.
* Support running ``dbt deps`` incrementally to pre-defined ``dbt_packages`` by @tatiana in #1668 and #1670
* Add ``DuckDB`` profile mapping by @prithvijitguha and @pankajastro in #1553
* Implement DBT exposure selector by ghjklw #1717

Bug Fixes

* Fix ``test_indirect_selection`` flag to be propagated in case of ``TestBehavior.BUILD`` by @corsettigyg in #1663
* Fix ``select`` clause in the case of detached tests by @anyapriya in #1680
* Operator argument fixes by @johnhoran in #1648

Airflow 3 Support

`Documentation about the current status <https://astronomer.github.io/astronomer-cosmos/policy/airflow3_compatibility/>`_ and completed tasks:

* Support rendering DbtDag in Airflow 3 by @tatiana and @ashb in #1657
* Refactor Rendered Task Instance Fields (RTIF) handling for Airflow 2.x and 3.x by @pankajkoti in #1661
* Run cosmos operator in Airflow 3 by @pankajastro in #1642
* Fix ``python_virtualenv.prepare_env`` top-level import for Airflow 3 by @pankajkoti in #1678
* Fix Variable not found issue in Airflow 3 by @tatiana in #1684
* Disable CosmosPlugin on Airflow 3 setup by @pankajkoti in #1692, #1698
* Use ``schedule`` param in example DAGs instead of the 2.10 deprecated and 3.0 removed ``schedule_interval`` by @pankajkoti in #1701
* Ensure ``virtualenv_dir`` path exists by @pankajkoti in #1724
* Support emitting Assets with Airflow 3 by @tatiana in #1713
* Add docs on Airflow 3 compatibility by @pankajkoti and @tatiana in #1731
* Introduce, test and document asset/dataset breaking change by @tatiana in #1672
* Improve dataset/asset driven scheduling documentation by @tatiana in #1729

Enhancements

* Allow multiple callbacks by @corsettigyg #1693
* Refactor kubernetes warning callback handling by @canbekley in #1681

Documentation

* Add documentation related to ``copy_dbt_packages`` by @tatiana in #1671
* Make wording and command consistent in the contributing doc by @pankajkoti in #1697
* Add MonteCarlo callback example for importing dbt artifacts by @corsettigyg #1695
* Change async feature to be non-experimental by @tatiana in #1732

Others

* Add sample ``dbt_packages`` to validate incremental ``dbt deps`` by @tatiana in #1669
* Add kubernetes execution mode example in Airflow 3 by @pankajastro in #1667
* Check only major version until Airflow 3 stable release by @pankajastro in #1665
* Install Airflow from main branch by @pankajastro in #1660
* Add dev tool for Airflow 3 by @pankajastro and @tatiana in #1627
* Improve Airflow 3 tooling by @pankajastro in #1656
* Skip associating ``openlineage_events_completes`` to ``ti`` in Airflow 3 by @pankajkoti in #1662
* Add .gitignore file for the scripts/airflow3 directory by @pankajkoti in #1658
* Remove ``original_jaffle_shop`` dbt project by @pankajkoti in #1676
* Fix or ignore type check error by @pankajastro in #1687
* Run virtualenv example with Airflow 3 tooling by @pankajastro in #1686
* Enable running setup/teardown tasks with Async execution DAG with Airflow 3 tooling by @pankajastro in #1696
* Enable integration tests for the DuckDB adapter by @pankajastro in #1699
* Add Airflow 3 tests matrix entries in CI by @pankajkoti in #1646
* Use a different way to get tasks count for asserting test_perf_dag by @pankajkoti in #1714
* Reinstall Airflow 3 dependency on ``pydantic>=2.11`` for dbt adapter versions 1.6 & 1.9 by @pankajkoti in #1715
* Fix outdated ``echo`` in Airflow 3 tooling script #1700
* Add files not needed for git tracking to .gitignore by @pankajkoti in #1723
* Use latest minor versions for dbt adapters to get in compatibility fixes by @pankajkoti in #1719
* Fix Airflow 3 tests raising generate_run_id() takes 0 positional arguments by @tatiana in #1725
* Fix dataset tests failing in Airflow 3 by @tatiana in #1716
* Enable example DAGs to run in CI that were disabled in PR #1646 by @pankajkoti in #1726
* Pre-commit updates: #1666, #1653, #1641, #1682, #1720


1.9.2 (2025-03-18)
------------------

Bug Fixes

* Detach dbt vars used to render DAGs from the operator args' by @tatiana in #1616

Enhancements

* Support filtering by config meta nested properties by @tatiana in #1617

Others

* Update contributing.rst to latest test matrix by @tatiana in #1614
* Pre-commit updates: #1615

1.9.1 (2025-03-13)
--------------------

Bug Fixes

* Fix import error in dbt bigquery adapter mock for ``dbt-bigquery<1.8`` for ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajkoti in #1548
* Fix ``operator_args`` override configuration by @ghjklw in #1558
* Fix missing ``install_dbt_deps`` in ``ProjectConfig`` ``__init__`` method by @ghjklw in #1556
* Fix dbt project parsing ``dbt_vars`` behavior passed via ``operator_args`` by @AlexandrKhabarov in #1543
* Avoid reading the connection during DAG parsing of the async BigQuery operator by @joppevos in #1582
* Fix: Workaround to incorrectly raised ``gcsfs.retry.HttpError`` (Invalid Credentials, 401) by @tatiana in #1598
* Fix the async execution mode read sql files for dbt packages by @pankajastro in #1588
* Improve BQ async error handling by @tatiana in #1597
* Fix path selector when ``manifest.json`` is created using MS Windows by @tatiana in #1601
* Fix log that prints 'Total filtered nodes' by @tatiana in #1603
* Fix select behaviour using ``LoadMode.MANIFEST`` and a path with star by @tatiana in #1602
* Support ``on_warning_callback`` with ``TestBehavior.BUILD`` and ``ExecutionMode.LOCAL`` by @corsettigyg in #1571
* Fix ``DbtRunLocalOperator.partial()`` support by @tatiana @ashb in #1609
* fix: ``container_name`` is null for ecs integration by @nicor88 in #1592

Docs

* Improve MWAA getting-started docs by removing unused imports by @jx2lee in #1562

Others

* Disable ``example_cosmos_dbt_build.py`` DAG in CI by @pankajastro in #1567
* Upgrade GitHub Actions Ubuntu version by @tatiana in #1561
* Update GitHub bug issue template by @pankajastro in #1586
* Enable DAG ``example_cosmos_dbt_build.py`` in CI by @pankajastro in #1573
* Run async DAG in DAG without setup/teardown task by @pankajastro in #1599
* Add test case that fully covers recent select issue by @tatiana in #1604
* Add CI job to test multiple dbt versions for the async DAG by @pankajkoti in #1535
* Improve unit tests speed from 89s to 14s by @tatiana in #1600
* Pre-commit updates: #1560, #1583, #1596

1.9.0 (2025-02-19)
--------------------

Breaking changes

* When using ``LoadMode.DBT_LS``, Cosmos will now attempt to use the ``dbtRunner`` as opposed to subprocess to run ``dbt ls``.
  While this represents significant performance improvements (half the vCPU usage and some memory consumption improvement), this may not work in
  scenarios where users had multiple Python virtual environments to manage different versions of dbt and its adaptors. In those cases,
  please, set ``RenderConfig(invocation_mode=InvocationMode.SUBPROCESS)`` to have the same behaviour Cosmos had in previous versions.
  Additional information `here <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/parsing-methods.html#dbt-ls>`_ and `here <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/render-config.html#how-to-run-dbt-ls-invocation-mode>`_.

Features

* Use ``dbtRunner`` in the DAG Processor when using ``LoadMode.DBT_LS`` if ``dbt-core`` is available by @tatiana in #1484. Additional information `here <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/render-config.html#dbt-ls>`_.
* Allow users to opt-out of ``dbtRunner`` during DAG parsing with ``InvocationMode.SUBPROCESS`` by @tatiana in #1495. Check out the `documentation <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/render-config.html#how-to-run-dbt-ls-invocation-mode>`_.
* Add structure to support multiple db for async operator execution by @pankajastro in #1483
* Support overriding the ``profile_config`` per dbt node or folder using config by @tatiana in #1492. More information `here <https://astronomer.github.io/astronomer-cosmos/profiles/#profile-customise-per-node>`_.
* Create and run accurate SQL statements when using ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajkoti, @tatiana and @pankajastro in #1474
* Add AWS ECS task run execution mode by @CarlosGitto and @aoelvp94 in #1507
* Add support for running ``DbtSourceOperator`` individually by @victormacaubas in #1510
* Add setup task for async executions by @pankajastro in #1518
* Add teardown task for async executions by @pankajastro in #1529
* Add ``ProjectConfig.install_dbt_deps`` & change operator ``install_deps=True`` as default by @tatiana in #1521
* Extend Virtualenv operator and mock dbt adapters for setup & teardown tasks in ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajkoti, @tatiana and @pankajastro in #1544

Bug Fixes

* Fix select complex intersection of three tag-based graph selectors by @tatiana in #1466
* Fix custom selector behaviour when the model name contains periods by @yakovlevvs and @60098727 in #1499
* Filter dbt and non-dbt kwargs correctly for async operator by @pankajastro in #1526

Enhancement

* Fix OpenLineage deprecation warning by @CorsettiS in #1449
* Move ``DbtRunner`` related functions into ``dbt/runner.py`` module by @tatiana in #1480
* Add ``on_warning_callback`` to ``DbtSourceKubernetesOperator`` and refactor previous operators by @LuigiCerone in #1501
* Gracefully error when users set incompatible ``RenderConfig.dbt_deps`` and ``operator_args`` ``install_deps`` by @tatiana in #1505
* Store compiled SQL as template field for ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajkoti in #1534

Docs

* Improve ``RenderConfig`` arguments documentation by @tatiana in #1514
* Improve callback documentation by @tatiana in #1516
* Improve partial parsing docs by @tatiana in #1520
* Fix typo in selecting & excluding docs by @pankajastro in #1523
* Document ``async_py_requirements`` added in ``ExecutionConfig`` for ``ExecutionMode.AIRFLOW_ASYNC`` by @pankajkoti in #1545

Others

* Ignore dbt package tests when running Cosmos tests by @tatiana in #1502
* Refactor to consolidate async dbt adapter code by @pankajkoti in #1509
* Log elapsed time for sql file(s) upload/download by @pankajastro in #1536
* Remove the fallback operator for async task by @pankajastro in #1538
* GitHub Actions Dependabot: #1487
* Pre-commit updates: #1473, #1493, #1503, #1531


1.8.2 (2025-01-15)
--------------------

Bug Fixes

* Fix ``httpx.get`` exception handling while emitting telemetry by @tatiana in #1439
* Fix (not) rendering detached tests in ``TestBehavior.NONE`` and ``AFTER_ALL`` by @tatiana in #1463
* Fix detached test tasks names so they do not exceed 250 chars by @tatiana in #1464

Enhancement

* Allow users to opt-in or out (default) of detached test nodes by @tatiana in #1470. Learn more about this `here <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/testing-behavior.html>`_.

Docs

* Docs: Fix broken links and rendering by @pankajastro in #1437
* Update ``operator args`` docs to include ``install_deps`` by @tatiana in #1456
* Improve Cosmos ``select`` docs to include latest graph operator support by @tatiana in #1467

Others

* Upgrade GitHub action artifacts upload-artifact & download-artifact to v4  by @pankajkoti in #1445
* Enable Depandabot to scan outdated Github Actions dependencies by @tatiana in #1446
* Pre-commit hook updates in #1459, #1441
* Dependabot Github action updates in #1451, #1452, #1453, #1454, #1455


1.8.1 (2024-12-30)
--------------------

Bug Fixes

* Fix rendering dbt tests with multiple parents by @tatiana in #1433
* Add ``kwargs`` param in DocsOperator method ``upload_to_cloud_storage`` by @pankajastro in #1422

Docs

* Improve OpenLineage documentation by @tatiana in #1431

Others

* Enable Docs DAG in CI leveraging existing CI connections by @pankajkoti in #1428
* Install providers with airflow by @pankajkoti in #1432
* Remove unused docs dependency by @pankajastro in #1414
* Pre-commit hook updates in #1424


1.8.0 (2024-12-20)
--------------------

New Features

* Support customizing Airflow operator arguments per dbt node by @wornjs in #1339. `More information <https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/customization/custom-airflow-properties.html>`_.
* Support uploading dbt artifacts to remote cloud storages via callback by @pankajkoti in #1389. `Read more <https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/callbacks/callbacks.html>`_.
* Add support to ``TestBehavior.BUILD`` by @tatiana in #1377. `Documentation <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/testing-behavior.html>`_.
* Add support for the "at" operator when using ``LoadMode.DBT_MANIFEST`` or ``CUSTOM`` by @benjy44 in #1372
* Add dbt clone operator by @pankajastro in #1326, as documented in `here <https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/operators/operators.html>`_.
* Support rendering tasks with non-ASCII characters by @t0momi219 in #1278 `Read more <https://astronomer.github.io/astronomer-cosmos/guides/cosmos_devex/task-display-name.html>`_.
* Add warning callback on source freshness by @pankajastro in #1400 `Read more <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/managing-sources.html#on-warning-callback-callback>`_.
* Add Oracle Profile mapping by @slords and @pankajkoti in #1190 and #1404
* Emit telemetry to Scarf during DAG run by @tatiana in #1397
* Save tasks map as ``DbtToAirflowConverter`` property by @internetcoffeephone and @hheemskerk in #1362

Bug Fixes

* Fix the mock value of port in ``TrinoBaseProfileMapping`` to be an integer by @dwolfeu #1322
* Fix access to the ``dbt docs`` menu item outside of Astro cloud by @tatiana in #1312
* Add missing ``DbtSourceGcpCloudRunJobOperator`` in module ``cosmos.operators.gcp_cloud_run_job`` by @anai-s in #1290
* Support building ``DbtDag`` without setting paths in ``ProjectConfig`` by @tatiana in #1307
* Fix parsing dbt ls outputs that contain JSONs that are not dbt nodes by @tatiana in #1296
* Fix Snowflake Profile mapping when using AWS default region by @tatiana in #1406
* Fix dag rendering for taskflow + DbtTaskGroup combo by @pankajastro in #1360

Enhancements

* Improve dbt command execution logs to troubleshoot ``None`` values by @tatiana in #1392
* Add logging of stdout to dbt graph run_command by @KarolGongola in #1390
* Add ``profile_config`` for Docker by @andrewhlui in #1347
* Support rendering build operator task-id with non-ASCII characters by @pankajastro in #1415

Docs

* Remove extra ` char from docs by @pankajastro in #1345
* Add limitation about copying target dir files to remote by @pankajkoti in #1305
* Generalise example from README by @ReadytoRocc in #1311
* Add security policy by @tatiana, @chaosmaw and @lzdanski in # 1385
* Mention in documentation that the callback functionality is supported in ``ExecutionMode.VIRTUALENV`` by @pankajkoti in #1401

Others

* Restore Jaffle Shop so that ``basic_cosmos_dag`` works as documented by @tatiana in #1374
* Remove Pytest durations from tests scripts by @tatiana in #1383
* Remove typing-extensions as dependency by @pankajastro in #1381
* Pin dbt-databricks version to < 1.9 by @pankajastro in #1376
* Refactor ``dbt-sqlite`` tests to use ``dbt-postgres`` by @pankajastro in #1366
* Remove 'dbt-core<1.8.9' pin by @tatiana in #1371
* Remove dependency ``eval_type_backport`` by @tatiana in #1370
* Enable kubernetes tests for dbt>=1.8 by @pankajastro #1364
* CI Workaround: Pin dbt-core, Disable SQLite Tests, and Correctly Ignore Clone Test to Pass CI by @pankajastro in #1337
* Enable Azure task in the remote store manifest example DAG by @pankajkoti in #1333
* Enable GCP remote manifest task by @pankajastro in #1332
* Add exempt label option in GH action stale job by @pankajastro in #1328
* Add integration test for source node rendering by @pankajastro in #1327
* Fix vulnerability issue on docs dependency by @tatiana in #1313
* Add postgres pod status check for k8s tests in CI by @pankajkoti in #1320
* [CI] Reduce the amount taking to run tests in the CI from 5h to 11min by @tatiana in #1297
* Enable secret detection precommit check by @pankajastro in #1302
* Fix security vulnerability, by not pinning Airflow 2.10.0 by @tatiana in #1298
* Fix Netlify build timeouts by @tatiana in #1294
* Add stalebot to label/close stale PRs and issues by @tatiana in #1288
* Unpin dbt-databricks version by @pankajastro in #1409
* Fix source resource type tests by @pankajastro in #1405
* Increase performance tests models by @tatiana in #1403
* Drop running 1000 models in the CI by @pankajkoti in #1411
* Fix releasing package to PyPI by @tatiana in #1396
* Address review comments on PR 1347 regarding profile_config for ExecutionMode.Docker by @pankajkoti in #1413
* Pre-commit hook updates in #1394, #1373, #1358, #1340, #1331, #1314, #1301


1.7.1 (2024-10-29)
------------------

Bug fixes

* Fix ``DbtVirtualenvBaseOperator`` to use correct virtualenv Python path by @kesompochy in #1252
* Fix displaying dbt docs as menu item in Astro by @tatiana in #1280
* Fix: Replace login by user for clickhouse profile by @petershenri in #1255

Enhancements

* Improve dbt Docs Hosting Debugging -- Update dbt_docs_not_set_up.html by @johnmcochran in #1250
* Minor refactor on VirtualenvOperators & add test for PR #1252 by @tatiana in #1286

Docs

* Add Welcome Section and "What Is Cosmos" Blurb to Home Page by @cmarteepants and @yanmastin-astro in #1251
* Update the URL for sample dbt docs hosted in Astronomer S3 bucket by @pankajkoti in #1283
* Add dedicated scarf tracking pixel to readme by @cmarteepants in #1256


Others

* Update ``CODEOWNERS`` to track all files by @pankajkoti in #1284
* Fix release after the ``raw`` rst directive was disabled in PyPI by @tatiana in #1282
* Update issue template ``bug.yml`` - cosmos version update in the dropdown by @pankajkoti in #1275
* Pre-commit hook updates in #1285, #1274, #1254, #1244


1.7.0 (2024-10-04)
------------------

New Features

* Introduction of experimental support to run dbt BQ models using Airflow deferrable operators by @pankajkoti @pankajastro @tatiana in #1224 #1230.
  This is a first step in this journey and we would really appreciate feedback from the community.

  For more information, check the documentation: https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/execution-modes.html#airflow-async-experimental

  This work has been inspired by the talk "Airflow at Monzo: Evolving our data platform as the bank scales" by
  @jonathanrainer @ed-sparkes given at Airflow Summit 2023: https://airflowsummit.org/sessions/2023/airflow-at-monzo-evolving-our-data-platform-as-the-bank-scales/.

* Support using ``DatasetAlias`` and fix orphaning unreferenced dataset by @tatiana in #1217 #1240

  Documentation: https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/customization/scheduling.html#data-aware-scheduling

* Add GCP_CLOUD_RUN_JOB execution mode by @ags-de #1153

  Learn more about it: https://astronomer.github.io/astronomer-cosmos/guides/run_dbt/container/gcp-cloud-run-job.html

Enhancements

* Create single virtualenv when ``DbtVirtualenvBaseOperator`` has ``virtualenv_dir=None`` and ``is_virtualenv_dir_temporary=True`` by @kesompochy in #1200
* Consistently handle build and imports in ``cosmos/__init__.py`` by @tatiana in #1215
* Add enum constants to init for direct import by @fabiomx in #1184

Bug fixes

* URL encode dataset names to support multibyte characters by @t0momi219 in #1198
* Fix invalid argument (``full_refresh``) passed to DbtTestAwsEksOperator (and others) by @johnhoran in #1175
* Fix ``printer_width`` arg type in ``DbtProfileConfigVars`` by @jessicaschueler in #1191
* Fix task owner fallback by @jmaicher in #1195

Docs

* Add scarf to readme and docs for website analytics by @cmarteepants in #1221
* Add ``virtualenv_dir`` param to ``ExecutionConfig`` docs by @pankajkoti in #1173
* Give credits to @LennartKloppenburg in CHANGELOG.rst by @tatiana #1174
* Refactor docs for async mode execution by @pankajkoti in #1241

Others

* Remove PR branch added for testing a change in CI in #1224 by @pankajkoti in #1233
* Fix CI wrt broken coverage upload artifact @pankajkoti in #1210
* Fix CI issues - Upgrade actions/upload-artifact & actions/download-artifact to v4 and set min version for packaging by @pankajkoti in #1208
* Resolve CI failures for Apache Airflow 2.7 jobs by @pankajkoti in #1182
* CI: Update GCP manifest file path based on new secret update by @pankajkoti in #1237
* Pre-commit hook updates in #1176 #1186, #1186, #1201, #1219, #1231


1.6.0 (2024-08-20)
--------------------

New Features

* Add support for loading manifest from cloud stores using Airflow Object Storage by @pankajkoti in #1109
* Cache ``package-lock.yml`` file by @pankajastro in #1086
* Support persisting the ``LoadMode.VIRTUALENV`` directory @LennartKloppenburg and @tatiana in #1079 and #611
* Add support to store and fetch ``dbt ls`` cache in remote stores by @pankajkoti in #1147
* Add default source nodes rendering by @arojasb3 in #1107
* Add Teradata ``ProfileMapping`` by @sc250072 in #1077

Enhancements

* Add ``DatabricksOauthProfileMapping`` profile by @CorsettiS in #1091
* Use ``dbt ls`` as the default parser when ``profile_config`` is provided by @pankajastro in #1101
* Add task owner to dbt operators by @wornjs in #1082
* Extend Cosmos custom selector to support + when using paths and tags by @mvictoria in #1150
* Simplify logging by @dwreeves in #1108

Bug fixes

* Fix Teradata ``ProfileMapping`` target invalid issue by @sc250072 in #1088
* Fix empty tag in case of custom parser by @pankajastro in #1100
* Fix ``dbt deps`` of ``LoadMode.DBT_LS`` should use ``ProjectConfig.dbt_vars`` by @tatiana in #1114
* Fix import handling by lazy loading hooks introduced in PR #1109 by @dwreeves in #1132
* Fix Airflow 2.10 regression and add Airflow 2.10 in test matrix by @pankajastro in #1162

Docs

* Fix typo in azure-container-instance docs by @pankajastro in #1106
* Use Airflow trademark as it has been registered by @pankajastro in #1105

Others

* Run some example DAGs in Kubernetes execution mode in CI by @pankajastro in #1127
* Install requirements.txt by default during dev env spin up by @@CorsettiS in #1099
* Remove ``DbtGraph.current_version`` dead code by @tatiana in #1111
* Disable test for Airflow-2.5 and Python-3.11 combination in CI by @pankajastro in #1124
* Pre-commit hook updates in #1074, #1113, #1125, #1144, #1154, #1167


1.5.1 (2024-07-17)
------------------

Bug fixes

* Fix getting temporary AWS credentials with assume_role by @piotrkubicki in #1081
* Fix issue 'No such file or directory' by @tatiana in #1097

Others

* Change Cosmos dev status from alpha to prod by @tatiana in #1098
* Pre-commit hook updates in #1083, #1092


1.5.0 (2024-06-27)
------------------

New Features

* Speed up ``LoadMode.DBT_LS`` by caching dbt ls output in Airflow Variable by @tatiana in #1014
* Support to cache profiles created via ``ProfileMapping`` by @pankajastro in #1046
* Support for running dbt tasks in AWS EKS in #944 by @VolkerSchiewe
* Add Clickhouse profile mapping by @roadan and @pankajastro in #353 and #1016
* Add node config to TaskInstance Context by @linchun3 in #1044

Bug fixes

* Support partial parsing when cache is disabled by @tatiana in #1070
* Fix disk permission error in restricted env by @pankajastro in #1051
* Add CSP header to iframe contents by @dwreeves in #1055
* Stop attaching log adaptors to root logger to reduce logging costs by @glebkrapivin in #1047

Enhancements

* Support ``static_index.html`` docs by @dwreeves in #999
* Support deep linking dbt docs via Airflow UI by @dwreeves in #1038
* Add ability to specify host/port for Snowflake connection by @whummer in #1063

Docs

* Fix rendering for env ``enable_cache_dbt_ls`` by @pankajastro in #1069

Others

* Update documentation for DbtDocs generator by @arjunanan6 in #1043
* Use uv in CI by @dwreeves in #1013
* Cache hatch folder in the CI by @tatiana in #1056
* Change example DAGs to use ``example_conn`` as opposed to ``airflow_db`` by @tatiana in #1054
* Mark plugin integration tests as integration by @tatiana in #1057
* Ensure compliance with linting rule D300 by using triple quotes for docstrings by @pankajastro in #1049
* Pre-commit hook updates in #1039, #1050, #1064
* Remove duplicates in changelog by @jedcunningham in #1068


1.4.3 (2024-06-07)
------------------

Bug fixes

* Bring back ``dataset`` as a required field for BigQuery profile by @pankajkoti in #1033

Enhancements

* Only run ``dbt deps`` when there are dependencies by @tatiana and @AlgirdasDubickas in #1030

Docs

* Fix docs so it does not reference non-existing ``get_dbt_dataset`` by @tatiana in #1034


1.4.2 (2024-06-06)
------------------

Bug fixes

* Fix the invocation mode for ``ExecutionMode.VIRTUALENV`` by @marco9663 in #1023
* Fix Cosmos ``enable_cache`` setting by @tatiana in #1025
* Make ``GoogleCloudServiceAccountDictProfileMapping`` dataset profile arg optional by @oliverrmaa and @pankajastro in #839 and #1017
* Athena profile mapping set ``aws_session_token`` in profile only if it exists by @pankajastro in #1022

Others

* Update dbt and Airflow conflicts matrix by @tatiana in #1026
* Enable Python 3.12 unittest by @pankajastro in #1018
* Improve error logging in ``DbtLocalBaseOperator`` by @davidsteinar in #1004
* Add GitHub issue templates for bug reports and feature request by @pankajkoti in #1009
* Add more fields in bug template to reduce turnaround in issue triaging by @pankajkoti in #1027
* Fix ``dev/Dockerfile`` + Add ``uv pip install`` for faster build time by @dwreeves in #997
* Drop support for Airflow 2.3 by @pankajkoti in #994
* Update Astro Runtime image by @RNHTTR in #988 and #989
* Enable ruff F linting by @pankajastro in #985
* Move Cosmos Airflow configuration to settings.py by @pankajastro in #975
* Fix CI Issues by @tatiana in #1005
* Pre-commit hook updates in #1000, #1019


1.4.1 (2024-05-17)
------------------

Bug fixes

* Fix manifest testing behavior by @chris-okorodudu in #955
* Handle ValueError when unpacking partial_parse.msgpack by @tatiana in #972

Others

* Enable pre-commit run and fix type-check job by @pankajastro in #957
* Clean databricks credentials in test/CI by @tatiana in #969
* Update CODEOWNERS by @tatiana in #968
* Update emeritus contributors list by @tatiana in #961
* Promote @dwreeves to committer by @tatiana in #960
* Pre-commit hook updates in #956


1.4.0 (2024-05-13)
--------------------

Features

* Add dbt docs natively in Airflow via plugin by @dwreeves in #737
* Add support for ``InvocationMode.DBT_RUNNER`` for local execution mode by @jbandoro in #850
* Support partial parsing to render DAGs faster when using ``ExecutionMode.LOCAL``, ``ExecutionMode.VIRTUALENV`` and ``LoadMode.DBT_LS`` by @dwreeves in #800
* Improve performance by 22-35% or more by caching partial parse artefact by @tatiana in #904
* Add Azure Container Instance as Execution Mode by @danielvdende in #771
* Add dbt build operators by @dylanharper-qz in #795
* Add dbt profile config variables to mapped profile by @ykuc in #794
* Add more template fields to ``DbtBaseOperator`` by @dwreeves in #786
* Add ``pip_install_options`` argument to operators by @octiva in #808

Bug fixes

* Make ``PostgresUserPasswordProfileMapping`` schema argument optional by @FouziaTariq in #683
* Fix ``folder_dir`` not showing on logs for ``DbtDocsS3LocalOperator`` by @PrimOox in #856
* Improve ``dbt ls`` parsing resilience to missing tags/config by @tatiana in #859
* Fix ``operator_args`` modified in place in Airflow converter by @jbandoro in #835
* Fix Docker and Kubernetes operators execute method resolution by @jbandoro in #849
* Fix ``TrinoBaseProfileMapping`` required parameter for non method authentication by @AlexandrKhabarov in #921
* Fix global flags for lists by @ms32035 in #863
* Fix ``GoogleCloudServiceAccountDictProfileMapping`` when getting values from the Airflow connection ``extra__`` keys by @glebkrapivin in #923
* Fix using the dag as a keyword argument as ``specific_args_keys`` in DbtTaskGroup by @tboutaour in #916
* Fix ACI integration (``DbtAzureContainerInstanceBaseOperator``) by @danielvdende in #872
* Fix setting dbt project dir to the tmp dir by @dwreeves in #873
* Fix dbt docs operator to not use ``graph.gpickle`` file when ``--no-write-json`` is passed by @dwreeves in #883
* Make Pydantic a required dependency by @pankajkoti in #939
* Gracefully error if users try to ``emit_datasets`` with ``Airflow 2.9.0`` or ``2.9.1`` by @tatiana in #948
* Fix parsing tests that have no parents in #933 by @jlaneve
* Correct ``root_path`` in partial parse cache by @pankajkoti in #950

Docs

* Fix docs homepage link by @jlaneve in #860
* Fix docs ``ExecutionConfig.dbt_project_path`` by @jbandoro in #847
* Fix typo in MWAA getting started guide by @jlaneve in #846
* Fix typo related to exporting docs to GCS by @tboutaour in #922
* Improve partial parsing docs by @tatiana in #898
* Improve docs for datasets for airflow >= 2.4 by @SiddiqueAhmad in #879
* Improve test behaviour docs to highlight ``warning`` feature in the ``virtualenv`` mode by @mc51 in #910
* Fix docs typo by @SiddiqueAhmad in #917
* Improve Astro docs by @RNHTTR in #951

Others

* Add performance integration tests by @jlaneve in #827
* Enable ``append_env`` in ``operator_args`` by default by @tatiana in #899
* Change default ``append_env`` behaviour depending on Cosmos ``ExecutionMode`` by @pankajkoti and @pankajastro in #954
* Expose the ``dbt`` graph in the ``DbtToAirflowConverter`` class by @tommyjxl in #886
* Improve dbt docs plugin rendering padding by @dwreeves in #876
* Add ``connect_retries`` to databricks profile to fix expensive integration failures by @jbandoro in #826
* Add import sorting (isort) to Cosmos by @jbandoro in #866
* Add Python 3.11 to CI/tests by @tatiana and @jbandoro in #821, #824 and #825
* Fix failing ``test_created_pod`` for ``apache-airflow-providers-cncf-kubernetes`` after v8.0.0 update by @jbandoro in #854
* Extend ``DatabricksTokenProfileMapping`` test to include session properties by @tatiana in #858
* Fix broken integration test uncovered from Pytest 8.0 update by @jbandoro in #845
* Add Apache Airflow 2.9 to the test matrix by @tatiana in #940
* Replace deprecated ``DummyOperator`` by ``EmptyOperator`` if Airflow >=2.4.0 by @tatiana in #900
* Improve logs to troubleshoot issue in 1.4.0a2 with astro-cli by @tatiana in #947
* Fix issue when publishing a new release to PyPI by @tatiana in #946
* Pre-commit hook updates in #820, #834, #843 and #852, #890, #896, #901, #905, #908, #919, #931, #941


1.3.2 (2024-01-26)
------------------

Bug fixes

* Fix: ensure ``DbtGraph.update_node_dependency`` is called for all load methods by @jbandoro in #803
* Fix: ensure operator ``execute`` method is consistent across all execution base subclasses by @jbandoro in #805
* Fix custom selector when ``test`` node has no ``depends_on`` values by @tatiana in #814
* Fix forwarding selectors to test task when using ``TestBehavior.AFTER_ALL`` by @tatiana in #816

Others

* Docs: Remove incorrect docstring from ``DbtLocalBaseOperator`` by @jakob-hvitnov-telia in #797
* Add more logs to troubleshoot custom selector by @tatiana in #809
* Fix OpenLineage integration documentation by @tatiana in #810
* Fix test dependencies after Airflow 2.8 release by @jbandoro and @tatiana in #806
* Use Airflow constraint file for test environment setup by @jbandoro in #812
* pre-commit updates in #799, #807


1.3.1 (2023-01-10)
------------------

Bug fixes

* Fix disable event tracking throwing error by @jbandoro in #784
* Fix support for string path for ``LoadMode.DBT_LS_FILE`` and docs by @flinz in #788
* Remove stack trace to disable unnecessary K8s error by @tatiana in #790

Others

* Update examples to use the astro-runtime 10.0.0 by @RNHTTR in #777
* Docs: add missing imports for mwaa getting started by @Benjamin0313 in #792
* Refactor common executor constructors with test coverage by @jbandoro in #774
* pre-commit updates in #789


1.3.0 (2023-01-04)
------------------

Features

* Add new parsing method ``LoadMode.DBT_LS_FILE`` by @woogakoki in #733 (`documentation <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/parsing-methods.html#dbt-ls-file>`_).
* Add support to select using (some) graph operators when using ``LoadMode.CUSTOM`` and ``LoadMode.DBT_MANIFEST`` by @tatiana in #728 (`documentation <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/selecting-excluding.html#using-select-and-exclude>`_)
* Add support for dbt ``selector`` arg for DAG parsing by @jbandoro in #755 (`documentation <https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/render-config.html#render-config>`_).
* Add ``ProfileMapping`` for Vertica by @perttus in #540, #688 and #741 (`documentation <https://astronomer.github.io/astronomer-cosmos/profiles/VerticaUserPassword.html>`_).
* Add ``ProfileMapping`` for Snowflake encrypted private key path by @ivanstillfront in #608 (`documentation <https://astronomer.github.io/astronomer-cosmos/profiles/SnowflakeEncryptedPrivateKeyFilePem.html>`_).
* Add support for Snowflake encrypted private key environment variable by @DanMawdsleyBA in #649
* Add ``DbtDocsGCSOperator`` for uploading dbt docs to GCS by @jbandoro in #616, (`documentation <https://astronomer.github.io/astronomer-cosmos/guides/dbt_docs/generating-docs.html#upload-to-gcs>`_).
* Add cosmos/propagate_logs Airflow config support for disabling log propagation by @agreenburg in #648 (`documentation <https://astronomer.github.io/astronomer-cosmos/guides/cosmos_devex/logging.html>`_).
* Add operator_args ``full_refresh`` as a templated field by @joppevos in #623
* Expose environment variables and dbt variables in ``ProjectConfig`` by @jbandoro in #735 (`documentation <https://astronomer.github.io/astronomer-cosmos/reference/configs/project-config.html#project-config-example>`_).
* Support disabling event tracking when using Cosmos profile mapping by @jbandoro in #768 (`documentation <https://astronomer.github.io/astronomer-cosmos/guides/connect_database/profile-customise-per-node.html#disabling-dbt-event-tracking>`_).

Enhancements

* Make Pydantic an optional dependency by @pixie79 in #736
* Create a symbolic link to ``dbt_packages`` when ``dbt_deps`` is False when using ``LoadMode.DBT_LS`` by @DanMawdsleyBA in #730
* Add ``aws_session_token`` for Athena mapping by @benjamin-awd in #663
* Retrieve temporary credentials from ``conn_id`` for Athena by @octiva in #758
* Extend ``DbtDocsLocalOperator`` with static flag by @joppevos  in #759

Bug fixes

* Remove Pydantic upper version restriction so Cosmos can be used with Airflow 2.8 by @jlaneve in #772

Others

* Replace flake8 for Ruff by @joppevos in #743
* Reduce code complexity to 8 by @joppevos in #738
* Speed up integration tests by @jbandoro in #732
* Fix README quickstart link in by @RNHTTR in #776
* Add package location to work with hatchling 1.19.0 by @jbandoro in #761
* Fix type check error in ``DbtKubernetesBaseOperator.build_env_args`` by @jbandoro in #766
* Improve ``DBT_MANIFEST`` documentation by @dwreeves in #757
* Update conflict matrix between Airflow and dbt versions by @tatiana in #731 and #779
* pre-commit updates in #775, #770, #762


1.2.5 (2023-11-23)
------------------

Bug fixes

* Fix running models that use alias while supporting dbt versions by @binhnq94 in #662
* Make ``profiles_yml_path`` optional for ``ExecutionMode.DOCKER`` and ``KUBERNETES`` by @MrBones757 in #681
* Prevent overriding dbt profile fields with profile args of "type" or "method" by @jbandoro in #702
* Fix ``LoadMode.DBT_LS`` fail when dbt outputs ``WarnErrorOptions`` by @adammarples in #692
* Add support for env vars in ``RenderConfig`` for dbt ls parsing by @jbandoro in #690
* Add support for Kubernetes ``on_warning_callback`` by @david-mag in #673
* Fix ``ExecutionConfig.dbt_executable_path`` to use ``default_factory`` by @jbandoro in #678

Others

* Docs fix: example DAG in the README and docs/index by @tatiana in #705
* Docs improvement: highlight DAG examples in README by @iancmoritz and @jlaneve in #695


1.2.4 (2023-11-14)
------------------

Bug fixes

* Store ``compiled_sql`` even when task fails by @agreenburg in #671
* Refactor ``LoadMethod.LOCAL`` to use symlinks instead of copying directory by @jbandoro in #660
* Fix 'Unable to find the dbt executable: dbt' error by @tatiana in #666
* Fix installing deps when using ``profile_mapping`` & ``ExecutionMode.LOCAL`` by @joppevos in #659

Others

* Docs: add execution config to MWAA code example by @ugmuka in #674
* Docs: highlight DAG examples in docs by @iancmoritz and @jlaneve in #695


1.2.3 (2023-11-09)
------------------

Bug fix

* Fix reusing config across TaskGroups/DAGs by @tatiana in #664


1.2.2 (2023-11-06)
------------------

Bug fixes

* Support ``ProjectConfig.dbt_project_path = None`` & different paths for Rendering and Execution by @MrBones757 in #634
* Fix adding test nodes to DAGs built using ``LoadMethod.DBT_MANIFEST`` and ``LoadMethod.CUSTOM`` by @edgga in #615

Others

* Add pre-commit hook for McCabe max complexity check and fix errors by @jbandoro in #629
* Update contributing docs for running integration tests by @jbandoro in #638
* Fix CI issue running integration tests by @tatiana in #640 and #644
* pre-commit updates in #637


1.2.1 (2023-10-25)
------------------

Bug fixes

* Resolve errors occurring when ``dbt_project_path`` is str and partial support ``dbt_project_path=None`` by @MrBones757 in #605
* Fix running dbt tests that depend on multiple models (support ``--indirect-selection buildable``) by @david-mag in #613
* Add tests to sources, snapshots and seeds when using ``TestBehavior.AFTER_EACH`` by @tatiana in #599
* Fix custom selector when select has a subset of tags of the models' tags by @david-mag in #606
* Fix ``LoadMode.AUTOMATIC`` behaviour to use ``LoadMode.DBT_LS`` when ``ProfileMapping`` is used by @tatiana in #625
* Fix failure if ``openlineage-common`` raises a jinja exception by @tatiana in #626

Others

* Update contributing guide docs by @raffifu in #591
* Remove unnecessary stack trace from Cosmos initialization by @tatiana in #624
* Fix running test that validates manifest-based DAGs by @tatiana in #619
* pre-commit updates in #604 and #621


1.2.0 (2023-10-13)
------------------

Features

* Add support to model versioning available since dbt 1.6 by @binhnq94 in #516
* Add AWS Athena profile mapping by @benjamin-awd in #578
* Support customizing how dbt nodes are converted to Airflow by @tatiana in #503
* Make the arg ``dbt_project_path`` in the ``ProjectConfig`` optional by @MrBones757 in #581

Bug fixes

* Fix Cosmos custom selector to support filtering a single model by @jlaneve and @harels in #576
* Fix using ``GoogleCloudServiceAccountDictProfileMapping`` together with ``LoadMethod.DBT_LS`` by @joppevos in #587
* Fix using the ``full_refresh`` argument in projects that contain tests by @EgorSemenov and @tatiana in #590
* Stop creating symbolic links for ``dbt_packages`` (solves ``LocalExecutor`` concurrency issue) by @tatiana in #600

Others

* Docs: add reference to original Jaffle Shop project by @erdos2n in #583
* Docs: retries & note about DagBag error by @TJaniF in #592
* pre-commit updates in #575 and #585


1.1.3 (2023-09-28)
------------------

Bug fixes

* Only create task group and test task only if the model has a test by @raffifu in #543
* Fix parsing test nodes when using the custom load method (LoadMethod.CUSTOM) by @raffifu in #563
* Fix ``DbtTestOperator`` when test does not have ``test_metadata`` by @javihernovoa and @tatiana in #565
* Support dbt 1.6 and apache-airflow-providers-cncf-kubernetes 7.3.0  by @tatiana in #564



1.1.2 (2023-09-27)
------------------

Bug fixes

* Fix using ``ExecutionMode.KUBERNETES`` by @pgoslatara and @tatiana in #554
* Add support to ``apache-airflow-providers-cncf-kubernetes < 7.4.0`` by @tatiana in #553
* Fix ``on_warning_callback`` behaviour on ``DbtTestLocalOperator`` by @edgga, @marco9663 and @tatiana in #558
* Use ``returncode`` instead of ``stderr`` to determine dbt graph loading errors by @cliff-lau-cloverhealth in #547
* Improve error message in ``config.py`` by @meyobagero in #532
* Fix ``target-path`` not specified issue in ``dbt-project.yml`` by @tatiana (reported in #533, fixed in release PR #562)

Others

* Docs: add reference links to dbt and Airflow columns by @TJaniF in #542
* pre-commit updates #552 and #546



1.1.1 (2023-09-14)
------------------

Bug fixes

* Fix attempt of emitting OpenLineage events if task execution fails by @tatiana in #526
* Fix Rust dependency for Windows users by @tatiana in #526
* Fix DbtRunOperationLocalOperator missing flags by @tatiana in #529
* Fix DbtRunLocalOperator to support the full refresh argument by @tatiana in #529
* Remove redundant prefix of task names when test_behavior = TestBehavior.AFTER_EACH by @binhnq94 in #524
* Fix rendering vars in ``DbtModel`` when using ``LoadMode.CUSTOM`` by @dojinkimm in #502

Others

* Docs: add `documentation comparing Airflow and dbt concepts <https://astronomer.github.io/astronomer-cosmos/getting_started/dbt-airflow-concepts.html>`_ by @tatiana in #523.
* Update PyPI project links by @tatiana in #528
* pre-commit updates


1.1.0 (2023-09-06)
------------------

Features

* Support dbt global flags (via dbt_cmd_global_flags in operator_args) by @tatiana in #469
* Support parsing DAGs when there are no connections by @jlaneve in #489

Enhancements

* Hide sensitive field when using BigQuery keyfile_dict profile mapping by @jbandoro in #471
* Consistent Airflow Dataset URIs, inlets and outlets with `Openlineage package <https://pypi.org/project/openlineage-integration-common/>`_ by @tatiana in #485. `Read more <https://astronomer.github.io/astronomer-cosmos/guides/cosmos_devex/lineage.html>`_.
* Refactor ``LoadMethod.DBT_LS`` to run from a temporary directory with symbolic links by @tatiana in #488
* Run ``dbt deps`` when using ``LoadMethod.DBT_LS`` by @DanMawdsleyBA in #481
* Update Cosmos log color to purple by @harels in #494
* Change operators to log ``dbt`` commands output as opposed to recording to XCom by @tatiana in #513

Bug fixes

* Fix bug on select node add exclude selector subset ids logic by @jensenity in #463
* Refactor dbt ls to run from a temporary directory, to avoid Read-only file system errors during DAG parsing, by @tatiana in #414
* Fix profile_config arg in DbtKubernetesBaseOperator by @david-mag in #505
* Fix SnowflakePrivateKeyPemProfileMapping private_key reference by @nacpacheco in #501
* Fix incorrect temporary directory creation in VirtualenvOperator init by @tatiana in #500
* Fix log propagation issue by @tatiana in #498
* Fix PostgresUserPasswordProfileMapping to retrieve port from connection by @jlneve in #511

Others

* Docs: Fix RenderConfig load argument by @jbandoro in #466
* Enable CI integration tests from external forks by @tatiana in #458
* Improve CI tests runtime by @tatiana in #457
* Change CI to run coverage after tests pass by @tatiana in #461
* Fix forks code revision in code coverage by @tatiana in #472
* [pre-commit.ci] pre-commit autoupdate by @pre-commit-ci in #467
* Drop support to Python 3.7 in the CI test matrix by @harels in #490
* Add Airflow 2.7 to the CI test matrix by @tatiana in #487
* Add MyPy type checks to CI since we exceeded pre-commit disk quota usage by @tatiana in #510

1.0.5 (2023-08-09)
------------------

Enhancements

* Improve logs to include astronomer-cosmos identifier by @tatiana in #450
* Support OAuth authentication for Big Query by @MonideepDe in #431

Bug fixes

* Fix selector for config tags by @javihernovoa in #441
* Fix BigQuery keyfile_dict mapping for connection created from webserver UI by @jbandoro in #449

Others

* [pre-commit.ci] pre-commit autoupdate by @pre-commit-ci in #446
* Resolve MyPy errors when adding Airflow pre-commit dependency by @abhi12mohan in #434


1.0.0 (2022-12-14)
-------------------

* Initial release, with the following **6** workflow Operators/Parsers:

.. list-table::
   :header-rows: 1

   * - Operator/Sensor Class
     - Import Path
     - Example DAG

   * - ``DBTTestOperator``
     - .. code-block:: python

        from cosmos.providers.dbt.core.operators import DBTBaseOperator
     - N/A

   * - ``DBTSeedOperator``
     - .. code-block:: python

        from cosmos.providers.dbt.core.operators import DBTSeedOperator
     - `Example DAG <https://github.com/astronomer/astronomer-cosmos/blob/1.0.0/examples/dags/extract_dag.py>`__

   * - ``DBTRunOperator``
     - .. code-block:: python

        from cosmos.providers.dbt.core.operators import DBTRunOperator
     - N/A

   * - ``DBTTestOperator``
     - .. code-block:: python

        from cosmos.providers.dbt.core.operators import DBTTestOperator
     - N/A

   * - ``DbtDag``
     - .. code-block:: python

        from cosmos.providers.dbt.core.dag import DbtDag
     - `Example DAG <https://github.com/astronomer/astronomer-cosmos/blob/1.0.0/examples/dags/attribution-playbook.py>`__

   * - ``DbtTaskGroup``
     - .. code-block:: python

        from cosmos.providers.dbt.core.dag import DbtTaskGroup
     - `Example DAG <https://github.com/astronomer/astronomer-cosmos/blob/1.0.0/examples/dags/jaffle_shop.py>`__
