import os
import warnings
from importlib import reload
from unittest.mock import patch

import pytest

from cosmos import config as cosmos_config
from cosmos import settings
from cosmos.operators import base as operators_base


@pytest.fixture(autouse=True)
def _restore_settings_after_env_var_test():
    # Tests here reload the settings module under a patched environment; without a
    # final reload the patched values leak into later test modules
    yield
    reload(settings)


@patch.dict(os.environ, {"AIRFLOW__COSMOS__ENABLE_CACHE": "False"}, clear=True)
def test_enable_cache_env_var():
    reload(settings)
    assert settings.enable_cache is False


@patch.dict(
    os.environ,
    {"AIRFLOW__COSMOS__ENABLE_HIERARCHICAL_NAMING_FOR_GROUP_NODES_BY_FOLDER": "True"},
    clear=True,
)
def test_enable_hierarchical_naming_for_group_nodes_by_folder_env_var():
    reload(settings)
    assert settings.enable_hierarchical_naming_for_group_nodes_by_folder is True


@patch.dict(os.environ, {}, clear=True)
def test_enable_hierarchical_naming_for_group_nodes_by_folder_defaults_to_false():
    reload(settings)
    assert settings.enable_hierarchical_naming_for_group_nodes_by_folder is False


@patch.dict(os.environ, {"AIRFLOW__COSMOS__EMIT_DATASETS": "False"}, clear=True)
def test_emit_datasets_env_var():
    reload(settings)
    assert settings.emit_datasets is False


@patch.dict(os.environ, {}, clear=True)
def test_emit_datasets_defaults_to_true():
    reload(settings)
    assert settings.emit_datasets is True


@pytest.fixture
def _restore_modules_bound_to_settings():
    # Unlike ``settings``, these modules define classes, so reloading them again afterwards is not enough:
    # it would leave new RenderConfig/AbstractDbtBase classes in the modules while other modules and tests
    # keep the originals, and patches targeting e.g. ``cosmos.operators.base.AbstractDbtBase`` would miss.
    # Restore the original namespaces instead.
    modules = [cosmos_config, operators_base]
    namespaces = [dict(module.__dict__) for module in modules]
    yield
    for module, namespace in zip(modules, namespaces):
        module.__dict__.clear()
        module.__dict__.update(namespace)


@patch.dict(os.environ, {"AIRFLOW__COSMOS__EMIT_DATASETS": "False"}, clear=True)
def test_emit_datasets_setting_is_the_default_for_render_config_and_operators(_restore_modules_bound_to_settings):
    """With ``[cosmos] emit_datasets`` set to False, ``RenderConfig()`` and operators should default to False.

    Both defaults are bound when ``cosmos.config`` and ``cosmos.operators.base`` are imported, so the
    test reloads them after reloading ``cosmos.settings`` under the patched environment.
    """
    reload(settings)
    config = reload(cosmos_config)
    base = reload(operators_base)

    class _DbtOperator(base.AbstractDbtBase):
        base_cmd = ["run"]

        def build_and_run_cmd(self, context, cmd_flags, run_as_async=False, async_context=None, **kwargs):
            pass

    assert config.RenderConfig().emit_datasets is False
    assert _DbtOperator(task_id="fake_task", project_dir="fake_dir").emit_datasets is False


@patch.dict(os.environ, {"AIRFLOW__COSMOS__ENABLE_DEBUG_MODE": "True"}, clear=True)
def test_enable_debug_mode_env_var():
    reload(settings)
    assert settings.enable_debug_mode is True


@patch.dict(
    os.environ,
    {"AIRFLOW__COSMOS__DEBUG_MEMORY_POLL_INTERVAL_SECONDS": "0.25"},
    clear=True,
)
def test_debug_memory_poll_interval_env_var():
    reload(settings)
    assert settings.debug_memory_poll_interval_seconds == 0.25


@patch.dict(os.environ, {"AIRFLOW__COSMOS__WATCHER_DBT_EXECUTION_QUEUE": "legacy_queue"}, clear=True)
def test_watcher_dbt_execution_queue_is_backwards_compatible_fallback():
    """If only the legacy queue is set, then producer and retry settings should take that value."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        reload(settings)

    assert settings.watcher_dbt_execution_queue == "legacy_queue"
    assert settings.watcher_dbt_producer_queue == "legacy_queue"
    assert settings.watcher_dbt_retry_queue == "legacy_queue"
    assert settings.watcher_dbt_consumer_queue is None  # Explicitly not set
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)


@patch.dict(
    os.environ,
    {
        "AIRFLOW__COSMOS__WATCHER_DBT_EXECUTION_QUEUE": "legacy_queue",
        "AIRFLOW__COSMOS__WATCHER_DBT_PRODUCER_QUEUE": "producer_queue",
        "AIRFLOW__COSMOS__WATCHER_DBT_RETRY_QUEUE": "retry_queue",
    },
    clear=True,
)
def test_watcher_dbt_execution_queue_does_not_override_explicit_new_settings():
    """Producer and retry queue take priority over legacy execution queue."""
    reload(settings)
    assert settings.watcher_dbt_producer_queue == "producer_queue"
    assert settings.watcher_dbt_retry_queue == "retry_queue"


@patch.dict(os.environ, {}, clear=True)
def test_watcher_dbt_execution_queue_defaults_to_none_without_warning():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        reload(settings)

    assert settings.watcher_dbt_execution_queue is None
    assert settings.watcher_dbt_producer_queue is None
    assert settings.watcher_dbt_retry_queue is None
    assert not any(issubclass(w.category, DeprecationWarning) for w in caught)


@patch.dict(os.environ, {}, clear=True)
def test_project_hash_excluded_dirs_defaults_to_generated_dirs():
    reload(settings)
    assert settings.project_hash_excluded_dirs == frozenset({".git", "target", "dbt_packages", "logs"})


@patch.dict(
    os.environ,
    {"AIRFLOW__COSMOS__PROJECT_HASH_EXCLUDED_DIRS": "scratch, build"},
    clear=True,
)
def test_project_hash_excluded_dirs_env_var_is_additive():
    """The env var adds to the defaults; it cannot un-exclude .git/target/dbt_packages/logs."""
    reload(settings)
    assert settings.project_hash_excluded_dirs == frozenset(
        {".git", "target", "dbt_packages", "logs", "scratch", "build"}
    )


@patch.dict(
    os.environ,
    {"AIRFLOW__COSMOS__PROJECT_HASH_EXCLUDED_DIRS": "models, scratch"},
    clear=True,
)
def test_project_hash_excluded_dirs_warns_on_dbt_project_content_dir():
    """Cosmos warns but still applies the setting when it includes a dbt project content dir."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        reload(settings)

    assert any(issubclass(w.category, UserWarning) and "models" in str(w.message) for w in caught)
    assert settings.project_hash_excluded_dirs == frozenset(
        {".git", "target", "dbt_packages", "logs", "models", "scratch"}
    )
