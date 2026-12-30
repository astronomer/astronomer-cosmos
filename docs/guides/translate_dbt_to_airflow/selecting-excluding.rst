.. _selecting-excluding:

Selecting & Excluding
=====================

Cosmos allows you to filter to a subset of your dbt project in each ``DbtDag`` / ``DbtTaskGroup`` using the ``select`` and ``exclude`` parameters in the ``RenderConfig`` class.

    Since Cosmos 1.3, the ``selector`` parameter is available in ``RenderConfig`` when using the ``LoadMode.DBT_LS`` to parse the dbt project into `Apache Airflow® <https://airflow.apache.org/>`_.

    Since Cosmos 1.13, the ``selector`` parameter is available in ``RenderConfig`` when using the ``LoadMode.DBT_MANIFEST`` to parse the dbt project into Airflow.


Using ``select`` and ``exclude``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``select`` and ``exclude`` parameters are lists, with values like the following:

- ``tag:my_tag``: include/exclude models with the tag ``my_tag``
- ``config.meta.some_key:some_value``: include/exclude models with the config ``meta: {some_key: some_value}``
- ``config.materialized:table``: include/exclude models with the config ``materialized: table``
- ``config.group:customer_mart``: include/exclude models with the config ``group: customer_mart``
- ``group:customer_mart``: include/exclude nodes that belong to the dbt group ``customer_mart``. This is dbt's shorthand for ``config.group:customer_mart`` and selects the same nodes. The group name must be non-empty (use ``group:customer_mart``, not ``group:``).
- ``path:analytics/tables``: include/exclude models in the ``analytics/tables`` directory. In this example, ``analytics/table`` is a relative path, but absolute paths are also supported.
- ``+node_name+1`` (graph operators): include/exclude the node with name ``node_name``, all its parents, and its first generation of children (`dbt graph selector docs <https://docs.getdbt.com/reference/node-selection/graph-operators>`_)
- ``+/path/to/model_g+`` (graph operators): include/exclude all the nodes in the absolute path ``/path/to/model_g``, their parents and children. Relative paths are also supported.
- ``+tag:nightly`` (graph operators): include/exclude all nodes that have tag ``nightly`` and their parents.
- ``+config.materialized:view`` (graph operators): include/exclude all the nodes that have the materialization ``view`` and their parents
- ``@node_name`` (@ operator): include/exclude the node with name ``node_name``, all its descendants, and all ancestors of those descendants. This is useful in CI environments where you want to build a model and all its descendants, but you need the ancestors of those descendants to exist first.
- ``tag:my_tag,+node_name`` (intersection): include/exclude ``node_name`` and its parents if they have the tag ``my_tag`` (`dbt set operator docs <https://docs.getdbt.com/reference/node-selection/set-operators>`_)
- ``['tag:first_tag', 'tag:second_tag']`` (union): include/exclude nodes that have either ``tag:first_tag`` or ``tag:second_tag``

- ``resource_type:<resource>``: include nodes with the resource type ``seed, snapshot, model, test, source, semantic_metric_view``. For example, ``resource_type:source`` returns only nodes where resource_type == SOURCE. ``semantic_metric_view`` matches adapter-native semantic metric views, and only when :ref:`enable_semantic_metric_view_reclassification` is on (see :doc:`Managing semantic metric views <managing-semantic-metric-views>`). It only works when Cosmos applies selection itself (e.g. ``LoadMode.DBT_MANIFEST``). Under ``LoadMode.DBT_LS`` or ``ExecutionMode.WATCHER``, where ``select``/``exclude`` are passed directly to the dbt CLI, use ``config.materialized:metric_view`` or ``config.materialized:semantic_view`` instead (``ExecutionMode.WATCHER`` raises an error for ``resource_type:semantic_metric_view``).
- ``exclude_resource_type:<resource>``: exclude nodes with the resource type ``analysis, exposure, metric, model, saved_query, seed, semantic_model, snapshot, source, test, unit_test``. For example, ``exclude_resource_type:source`` returns only nodes where resource_type != SOURCE
- ``source:my_source``: include/exclude nodes that have the source ``my_source`` and are of resource_type ``source``
- ``source:my_source+``: include/exclude nodes that have the source ``my_source`` and their children
- ``source:my_source.my_table``: include/exclude nodes that have the source ``my_source`` and the table ``my_table``
- ``source:my_package.my_source.my_table``: also checks the package that defines the source. Each part accepts ``*`` wildcards, so ``source:*`` selects every source, ``source:my_source.*`` every table of ``my_source`` and ``source:my_source.ord*`` the tables of ``my_source`` whose name starts with ``ord``. A value with more than three parts is not a valid source selector: dbt rejects it, and Cosmos logs a warning and selects nothing. Like dbt, Cosmos splits the value on dots, so a table whose name contains a dot (``orders.v1``) cannot be selected with ``source:my_source.orders.v1``. Use ``source:my_source`` or a wildcard such as ``source:my_source.orders*`` instead. Cosmos applies these forms itself only under ``LoadMode.DBT_MANIFEST``. Under ``LoadMode.DBT_LS``, they are passed to dbt.
- ``exposure:my_exposure``: include/exclude nodes that have the exposure ``my_exposure`` and are of resource_type ``exposure``
- ``exposure:+my_exposure``: include/exclude nodes that have the exposure ``my_exposure`` and their parents
- ``fqn:some_model``: include/exclude nodes based on their fully qualified names (FQN), which consist of the project name, folder path, and model name. For example, ``fqn:my_dbt_project.analytics.tables.my_model`` selects the model ``my_model`` in the ``analytics/tables`` folder of the ``my_dbt_project`` project. Like in dbt, this selector never matches a source, even when the YAML file that defines it is in the folder: use ``source:`` for sources.
- ``package:package_name``: include/exclude all nodes that belong to the given package (e.g. ``package:dbt_artifacts``). The package name must be non-empty (use ``package:dbt_artifacts``, not ``package:``).
- ``package:package_name+``: include/exclude all nodes in the package and their descendants (children).
- ``+package:package_name``: include/exclude all nodes in the package and their ancestors (parents).
- A bare name without a method prefix (e.g. ``dbt_artifacts`` or ``child``) is resolved like dbt's default fully qualified name (fqn) selector: it matches the package, the model name, or a folder path from the project root (a top-level folder like ``folder_a``, or a dotted path like ``folder_a.sub``). A single middle folder segment on its own does not match, matching dbt. So ``select=['folder_a']`` or ``exclude=['folder_a']`` includes or excludes all models under ``folder_a``, including when using ``LoadMode.DBT_MANIFEST``. Graph operators work on these bare roots too, so ``select=['folder_a+']`` or ``select=['package_name+']`` selects the folder or package nodes and their descendants under ``LoadMode.DBT_MANIFEST``. Also like dbt, a bare name never matches a source, so ``select=['folder_a+']`` does not pick up the sources defined in ``folder_a`` or the models that only read them.

.. note::

    Test nodes match a tag selector by their own tags or by the tags of any of their parents, so ``tag:my_tag``
    also selects the tests of a tagged model. In the same way, ``path:my_folder`` also selects the tests of the
    models in ``my_folder``, even if the tests are defined in another folder. Graph operators such as ``+tag:my_tag``
    start only from the nodes that carry the tag themselves, and ``+path:my_folder`` does not match tests defined
    outside the folder. An ``exclude`` also removes every test that depends on an excluded node, as
    dbt's default indirect selection does. With ``TestBehavior.AFTER_EACH`` or ``BUILD``,
    a test selected without its model is not rendered, except a test with several parents, which still gets its own
    task when ``should_detach_multiple_parents_tests=True``. With ``TestBehavior.AFTER_ALL``, any selected test
    creates the single test task.

.. note::

    If you're using the ``dbt_ls`` parsing method, these arguments are passed directly to the dbt CLI command.

    If you're using the ``dbt_manifest`` parsing method, Cosmos will filter the models in the manifest before creating the DAG. This does not directly use dbt's CLI command, but should include all metadata that dbt would include.

    If you're using the ``custom`` parsing method, Cosmos does not currently read the ``dbt_project.yml`` file. You can still select/exclude models if you're selecting on metadata defined in the model code or ``.yml`` files in the models directory.

Task ordering across excluded nodes
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When the selection removes a node that sits between two rendered nodes, Cosmos still wires the
two rendered nodes together, so the Airflow tasks keep the ordering that dbt enforces. For
example, with ``raw_orders`` (seed) -> ``stg_orders`` -> ``orders`` and ``exclude=["tag:staging"]``,
the ``orders`` task depends on the ``raw_orders`` seed task even though ``stg_orders`` is not
rendered.

The additional edges affect Airflow task ordering only; they do not change dbt lineage.
Manifest and custom-parser loads can use the full graph they already have. With
``LoadMode.DBT_LS``, a selected node that references a missing model, seed, or snapshot
can trigger one unfiltered ``dbt ls`` to look for a rendered ancestor. This lookup can
be needed even when it finds no edge to add. A valid cache hit still supplies the selected
nodes, so the selected command is not rerun and the selected cache is not rewritten.

A ``LoadMode.DBT_LS_FILE`` generated with selection filters cannot restore ordering through
nodes missing from the file. Likewise, when a cache hit has no ``profile_config`` for a live
lookup, Cosmos keeps the cached graph and warns that task dependencies may be incomplete.

Examples:

.. code-block:: python

    from cosmos import DbtDag, RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            select=["tag:my_tag"],
        )
    )

.. code-block:: python

    from cosmos import DbtDag

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            select=["config.schema:prod"],
        )
    )

.. code-block:: python

    from cosmos import DbtDag

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            select=["path:analytics/tables"],
        )
    )

.. code-block:: python

    from cosmos import DbtDag, RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            select=["tag:include_tag1", "tag:include_tag2"],  # union
        )
    )

.. code-block:: python

    from cosmos import DbtDag, RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            select=["tag:include_tag1,tag:include_tag2"],  # intersection
        )
    )

.. code-block:: python

    from cosmos import DbtDag, RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            exclude=["node_name+"],  # node_name and its children
        )
    )

.. code-block:: python

    from cosmos import DbtDag, RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            exclude=[
                "package:dbt_artifacts"
            ],  # exclude all nodes from dbt_artifacts package (e.g. when using manifest load mode)
        )
    )

.. code-block:: python

    from cosmos import DbtDag, RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            select=["@my_model"],  # selects my_model, all its descendants,
            # and all ancestors needed to build those descendants
        )
    )

.. code-block:: python

    from cosmos.airflow.dag import DbtDag
    from cosmos.config import RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            select=[
                "fqn:jaffle_shop.analytics.tables.my_model"
            ],  # selects models by fully qualified name
        )
    )

How ``exclude`` and ``select`` interact with test tasks
+++++++++++++++++++++++++++++++++++++++++++++++++++++++++

``RenderConfig.exclude`` is passed through to the generated **test tasks for every test
behavior** (``AFTER_EACH``, ``BUILD`` and ``AFTER_ALL``). This means an exclusion such as
``exclude=["resource_type:unit_test"]`` is applied to the ``dbt test`` commands too, so you can
exclude a specific test or a whole resource type without also having to repeat it in
``operator_args``. Exclusions are purely additive, which makes this safe to forward. Since Cosmos 1.16, under
``LoadMode.DBT_MANIFEST`` a test matched by ``exclude`` is also no longer rendered as a task, so a model whose
tests are all excluded becomes a plain run task.

.. code-block:: python

    from cosmos.airflow.dag import DbtDag
    from cosmos.config import RenderConfig

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            exclude=[
                "resource_type:unit_test"
            ],  # excluded from both the run and the test tasks
        )
    )

``RenderConfig.select`` / ``RenderConfig.selector``, on the other hand, are forwarded to the test
task **only** for ``TestBehavior.AFTER_ALL``. They are intentionally not forwarded to the per-model
``AFTER_EACH`` / ``BUILD`` test tasks, because combining a global selection with the per-model
selection would require resolving dbt's union / intersection set semantics, which Cosmos does not
attempt. Those test tasks are already scoped to their own model's selection.

Using ``selector``
~~~~~~~~~~~~~~~~~~
.. note::
    Only currently supported using the ``LoadMode.DBT_LS`` (since Cosmos 1.3) or ``LoadMode.DBT_MANIFEST`` (since Cosmos 1.13).
    If  ``select`` and/or ``exclude`` are used with ``selector``, dbt will ignore the ``select`` and ``exclude`` parameters.

The ``selector`` parameter is a string that references a `dbt YAML selector <https://docs.getdbt.com/reference/node-selection/yaml-selectors>`_ already defined in a dbt project.

Examples:

.. code-block:: python

    from cosmos import DbtDag, RenderConfig, LoadMode

    jaffle_shop = DbtDag(
        render_config=RenderConfig(
            selector="my_selector",  # this selector must be defined in your dbt project
            load_method=LoadMode.DBT_LS,
        )
    )

.. code-block:: python

    from cosmos import DbtDag, RenderConfig, LoadMode

    jaffle_shop = DbtDag(
        project_config=ProjectConfig(
            manifest_path=DBT_ROOT_PATH / "jaffle_shop" / "target" / "manifest.json",
            project_name="jaffle_shop",
        ),
        render_config=RenderConfig(
            selector="nightly_models",  # this selector must be defined in your dbt project
            load_method=LoadMode.DBT_MANIFEST,
        ),
    )
    jaffle_shop_remote = DbtDag(
        project_config=ProjectConfig(
            manifest_path="s3://cosmos-manifest-test/manifest.json",
            manifest_conn_id="aws_s3_conn",
            project_name="jaffle_shop",
        ),
        render_config=RenderConfig(
            selector="nightly_models",  # this selector must be defined in your dbt project
            load_method=LoadMode.DBT_MANIFEST,
        ),
    )

Using ``selector`` with ``LoadMode.DBT_MANIFEST``
+++++++++++++++++++++++++++++++++++++++++++++++++

Since Cosmos 1.13, the ``selector`` parameter is also supported when using the ``LoadMode.DBT_MANIFEST`` parsing method.

When using this combination, Cosmos will read the preprocessed YAML selectors from the manifest file and use them to filter the dbt nodes to include in the Airflow DAG or Task Group.

The YAML selection parser expects the selectors to be defined in the dbt project and will parse the preprocessed ``selectors`` found in the manifest file. Modifying the selector definitions in the manifest file in any way may lead to undefined behavior.
The parser may or may not catch invalid selector definitions if the selectors in the manifest are altered.

The YAML selection parsing logic is based off the spec defined in the `dbt documentation <https://docs.getdbt.com/reference/node-selection/yaml-selectors>`_.
All `graph operators <https://docs.getdbt.com/reference/node-selection/graph-operators>`_ and `set operators <https://docs.getdbt.com/reference/node-selection/set-operators>`_ are supported.
Parsing of the ``default`` and ``indirect_selection`` keywords is not currently supported.

In the event the dbt YAML selector specification changes, Cosmos will attempt to keep up to date with the changes, but there may be a lag between dbt releases and Cosmos releases.
Once a new Cosmos version is released with the updated selector parsing logic, users should update their Cosmos version to ensure compatibility with the latest dbt selector specification.
For subsequent updates to the YAML selector parser, existing YAML selector caches will be invalidated the next time the DAG is parsed.

**Error Handling**

Cosmos distinguishes between two types of errors when parsing YAML selectors:

- **Structural YAML Errors** - These cause immediate failure during manifest parsing:

  - Selector definition is not a dictionary
  - Missing required ``name`` key
  - Missing required ``definition`` key

  These errors indicate malformed YAML structure and will raise a ``CosmosValueError`` immediately when calling ``YamlSelectors.parse()``.
  You can modify this behavior to log instead of raising an exception by setting ``AIRFLOW__COSMOS__ENABLE_LAX_SELECTOR_PARSING=1``.
  This allows DAGs referencing a manifest with one or more malformed selectors to render as long as the ``selector`` argument is valid.

- **Selector Definition Errors** - These are isolated and surfaced when accessing the selector:

  - Unsupported selector methods (e.g., ``method: "state"``, ``method: "package"``)
  - Invalid graph operator configurations (e.g., non-integer depth values)
  - Invalid selector logic (e.g., multiple root keys in a definition)

  These errors are collected during parsing but only raised when you attempt to retrieve the selector using ``get_parsed(selector_name)``.
  This allows the manifest to be loaded successfully even if some selectors have definition errors, enabling you to work with valid selectors while debugging invalid ones.

If a selector has multiple definition errors, they will all be reported together in a formatted error message when accessing the selector.
