import os
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from jinja2 import TemplateAssertionError
from packaging.version import Version

from cosmos.constants import DBT_DEFAULT_PACKAGES_FOLDER, DBT_PROJECT_FILENAME, PACKAGE_LOCKFILE_YML
from cosmos.dbt.project import (
    _resolve_dags_folder,
    _resolve_env_var,
    _resolve_profiles_yml_env_var,
    change_working_directory,
    compute_parent_depth,
    copy_dbt_packages,
    copy_manifest_file_if_exists,
    create_symlinks,
    create_symlinks_for_paths_outside_project,
    dbt_project_path_bundle_hint,
    environ,
    exclude_dags_folder_from_sys_path,
    find_paths_outside_project,
    find_relative_path_references,
    get_dbt_packages_subpath,
    has_non_empty_dependencies_file,
    prepare_dbt_project_clone_dir,
    remove_dags_folder_from_pythonpath,
)
from cosmos.dbt.runner import is_dbt_v2
from cosmos.exceptions import CosmosValueError

DBT_PROJECTS_ROOT_DIR = Path(__file__).parent.parent.parent / "dev/dags/dbt"


def test_copy_manifest_file_if_exists(tmpdir):
    source_manifest = tmpdir / "manifest.json"
    source_manifest.write_text('{"mock_key": "mock_value"}', encoding="utf-8")

    dbt_project_folder = tmpdir / "dbt_project"

    target_manifest_path = dbt_project_folder / "target/manifest.json"
    assert not target_manifest_path.exists()

    copy_manifest_file_if_exists(source_manifest, dbt_project_folder)

    assert target_manifest_path.exists()
    assert target_manifest_path.read_text(encoding="utf-8") == '{"mock_key": "mock_value"}'


def test_does_nothing_if_manifest_missing(tmpdir):
    source_manifest = tmpdir / "nonexistent_manifest.json"
    dbt_project_folder = tmpdir / "dbt_project"

    copy_manifest_file_if_exists(source_manifest, dbt_project_folder)

    target_folder = dbt_project_folder / "target"
    assert not target_folder.exists()


def write_dbt_project_yml(path: Path, content: dict):
    with open(path / "dbt_project.yml", "w") as fp:
        yaml.dump(content, fp)
    return path


def test_returns_default_when_file_missing(tmpdir):
    result = get_dbt_packages_subpath(tmpdir)
    assert result == "dbt_packages"


def test_returns_default_when_key_missing(tmpdir):
    write_dbt_project_yml(tmpdir, {"name": "test_project"})
    result = get_dbt_packages_subpath(tmpdir)
    assert result == "dbt_packages"


def test_returns_default_on_invalid_yaml(tmpdir, caplog):
    # Write malformed YAML
    bad_content = ":\nbad_yaml: [::"
    path = tmpdir / DBT_PROJECT_FILENAME
    path.write_text(bad_content, "utf-8")

    result = get_dbt_packages_subpath(tmpdir)
    assert result == DBT_DEFAULT_PACKAGES_FOLDER
    assert "Unable to read" in caplog.text


def test_returns_custom_path_when_defined(tmpdir):
    write_dbt_project_yml(tmpdir, {"packages-install-path": "custom_dbt_packages"})
    result = get_dbt_packages_subpath(tmpdir)
    assert result == "custom_dbt_packages"


@patch.dict(os.environ, {"MY_PATH": "custom_packages"})
def test_resolve_env_var_with_simple_env_var():
    """Test _resolve_env_var with and without a simple env_var reference."""

    result = _resolve_env_var("dbt_packages")
    assert result == "dbt_packages"

    result = _resolve_env_var('{{ env_var("MY_PATH") }}')
    assert result == "custom_packages"


@patch.dict(os.environ, {}, clear=False)
def test_resolve_env_var_with_default_value():
    """Test _resolve_env_var with env_var default when variable is not set."""
    # Ensure the variable is not set
    os.environ.pop("NONEXISTENT_VAR", None)
    result = _resolve_env_var('{{ env_var("NONEXISTENT_VAR", "default_path") }}')
    assert result == "default_path"


@patch.dict(os.environ, {"dbt_packages_suffix": "test"})
def test_resolve_env_var_with_complex_template():
    """Test _resolve_env_var with complex conditional templates."""
    template = 'dbt_packages{{ "_" + env_var("dbt_packages_suffix","") if env_var("dbt_packages_suffix","")!="" }}'
    result = _resolve_env_var(template)
    assert result == "dbt_packages_test"

    os.environ.pop("dbt_packages_suffix", None)
    template = 'dbt_packages{{ "_" + env_var("dbt_packages_suffix","") if env_var("dbt_packages_suffix","")!="" }}'
    result = _resolve_env_var(template)
    assert result == "dbt_packages"


@patch.dict(os.environ, {}, clear=False)
def test_resolve_env_var_with_complex_template_unset_var():
    """Test _resolve_env_var with a complex conditional template when variable is not set."""
    if "dbt_packages_suffix" in os.environ:
        del os.environ["dbt_packages_suffix"]
    template = 'dbt_packages{{ "_" + env_var("dbt_packages_suffix","") if env_var("dbt_packages_suffix","")!="" }}'
    result = _resolve_env_var(template)
    assert result == "dbt_packages"


@patch.dict(os.environ, {"DBT_THREADS": "8"})
def test_resolve_profiles_yml_env_var_with_dbt_filters():
    """dbt's documented profiles.yml filters (as_number, as_bool, as_text, as_native) are
    registered as identity no-ops, matching dbt's text-mode Jinja environment (#2948)."""
    assert _resolve_profiles_yml_env_var("{{ env_var('DBT_THREADS', 4) | as_number }}") == "8"
    assert _resolve_profiles_yml_env_var("{{ env_var('UNSET_DBT_THREADS', 4) | as_number }}") == "4"
    assert _resolve_profiles_yml_env_var("{{ env_var('UNSET_DBT_SSL', 'true') | as_bool }}") == "true"
    assert _resolve_profiles_yml_env_var("{{ 'raw' | as_text }}") == "raw"
    assert _resolve_profiles_yml_env_var("{{ '[1, 2]' | as_native }}") == "[1, 2]"


def test_resolve_env_var_does_not_use_profiles_yml_filters():
    """Profiles-only filters must not change rendering of dbt_project.yml values."""
    with pytest.raises(TemplateAssertionError, match="No filter named 'as_number'"):
        _resolve_env_var("{{ env_var('DBT_THREADS', 4) | as_number }}")


@patch.dict(os.environ, {"ENV_SUFFIX": "prod"})
def test_get_dbt_packages_subpath_with_env_var_template(tmpdir):
    """Test get_dbt_packages_subpath with env_var in packages-install-path."""
    write_dbt_project_yml(tmpdir, {"packages-install-path": 'dbt_packages_{{ env_var("ENV_SUFFIX") }}'})
    result = get_dbt_packages_subpath(tmpdir)
    assert result == "dbt_packages_prod"


def test_create_symlinks(tmp_path):
    """Tests that symlinks are created for expected files in the dbt project directory."""
    tmp_dir = tmp_path / "dbt-project"
    tmp_dir.mkdir()

    create_symlinks(DBT_PROJECTS_ROOT_DIR / "altered_jaffle_shop", tmp_dir, False)
    for child in tmp_dir.iterdir():
        assert child.is_symlink()
        assert child.name not in ("logs", "target", "profiles.yml", "dbt_packages")


def test_create_symlinks_missing_project_raises_cosmos_value_error(tmp_path):
    """A missing project path raises an actionable CosmosValueError instead of a bare FileNotFoundError."""
    tmp_dir = tmp_path / "dbt-project"
    tmp_dir.mkdir()
    missing_project = tmp_path / "does-not-exist"
    with pytest.raises(CosmosValueError) as err_info:
        create_symlinks(missing_project, tmp_dir, False)
    assert f"Could not find the dbt project at {missing_project}" in str(err_info.value)


def test_create_symlinks_missing_project_includes_bundle_hint_on_airflow3(tmp_path):
    """On Airflow 3, the missing-project error for an absolute path carries the DAG-bundle relocation hint."""
    tmp_dir = tmp_path / "dbt-project"
    tmp_dir.mkdir()
    missing_project = Path("/absolute/does-not-exist")
    with patch("cosmos.dbt.project.AIRFLOW_VERSION", Version("3.0.0")), patch("cosmos.settings.in_astro", False):
        with pytest.raises(CosmosValueError) as err_info:
            create_symlinks(missing_project, tmp_dir, False)
    assert "Path(__file__).parent" in str(err_info.value)


@pytest.mark.parametrize(
    "airflow_version, project_path, expect_hint",
    [
        (Version("3.0.0"), "/absolute/dbt/project", True),
        (Version("3.1.2"), "/absolute/dbt/project", True),
        (Version("2.11.0"), "/absolute/dbt/project", False),  # Airflow 2 has no DAG bundles
        (Version("3.0.0"), "relative/dbt/project", False),  # relative paths are unaffected by bundle relocation
        (Version("3.0.0"), None, False),  # no path configured
    ],
)
def test_dbt_project_path_bundle_hint_gating(airflow_version, project_path, expect_hint):
    """The hint is emitted only on Airflow 3 for an absolute path, and stays empty otherwise."""
    with patch("cosmos.dbt.project.AIRFLOW_VERSION", airflow_version), patch("cosmos.settings.in_astro", False):
        hint = dbt_project_path_bundle_hint(project_path)
    assert bool(hint) is expect_hint
    if expect_hint:
        assert "Path(__file__).parent" in hint


def test_dbt_project_path_bundle_hint_is_incisive_on_astro():
    """On Astronomer, the hint definitively attributes the failure to the versioned DAG bundle."""
    with patch("cosmos.dbt.project.AIRFLOW_VERSION", Version("3.0.0")), patch("cosmos.settings.in_astro", True):
        hint = dbt_project_path_bundle_hint("/absolute/dbt/project")
    assert "running on Astronomer" in hint
    assert "Path(__file__).parent" in hint


def test_dbt_project_path_bundle_hint_is_conditional_off_astro():
    """Off Astronomer, the hint is worded conditionally so it stays accurate on non-versioned bundles."""
    with patch("cosmos.dbt.project.AIRFLOW_VERSION", Version("3.0.0")), patch("cosmos.settings.in_astro", False):
        hint = dbt_project_path_bundle_hint("/absolute/dbt/project")
    assert "If you are using a versioned Airflow 3 DAG bundle" in hint
    assert "Path(__file__).parent" in hint


@patch.dict(os.environ, {"VAR1": "value1", "VAR2": "value2"})
def test_environ_context_manager():
    # Define the expected environment variables
    expected_env_vars = {"VAR2": "new_value2", "VAR3": "value3"}
    # Use the environ context manager
    with environ(expected_env_vars):
        # Check if the environment variables are set correctly
        for key, value in expected_env_vars.items():
            assert value == os.environ.get(key)
        # Check if the original non-overlapping environment variable is still set
        assert "value1" == os.environ.get("VAR1")
    # Check if the environment variables are unset after exiting the context manager
    assert os.environ.get("VAR3") is None
    # Check if the original environment variables are still set
    assert "value1" == os.environ.get("VAR1")
    assert "value2" == os.environ.get("VAR2")


def test_environ_stringifies_values(monkeypatch):
    """``ProjectConfig.env_vars`` can hold non-string values, which ``os.environ`` rejects."""
    monkeypatch.delenv("COSMOS_TEST_INT_VAR", raising=False)
    with environ({"COSMOS_TEST_INT_VAR": 2}):
        assert os.environ["COSMOS_TEST_INT_VAR"] == "2"
    assert "COSMOS_TEST_INT_VAR" not in os.environ


def test_environ_does_not_fail_when_a_new_variable_was_removed_inside(monkeypatch):
    monkeypatch.delenv("COSMOS_TEST_NEW_VAR", raising=False)
    with environ({"COSMOS_TEST_NEW_VAR": "value"}):
        del os.environ["COSMOS_TEST_NEW_VAR"]
    assert "COSMOS_TEST_NEW_VAR" not in os.environ


def test_environ_restores_the_environment_when_a_value_is_rejected(monkeypatch):
    monkeypatch.delenv("COSMOS_TEST_VALID_VAR", raising=False)
    with pytest.raises(ValueError):
        with environ({"COSMOS_TEST_VALID_VAR": "value", "COSMOS_TEST_INVALID_VAR": "null\x00byte"}):
            pass
    assert "COSMOS_TEST_VALID_VAR" not in os.environ


@patch("os.chdir")
def test_change_working_directory(mock_chdir):
    """Tests that the working directory is changed and then restored correctly."""
    # Define the path to change the working directory to
    path = "/path/to/directory"

    # Use the change_working_directory context manager
    with change_working_directory(path):
        # Check if os.chdir is called with the correct path
        mock_chdir.assert_called_once_with(path)

    # Check if os.chdir is called with the previous working directory
    mock_chdir.assert_called_with(os.getcwd())


@pytest.mark.parametrize("filename", ["packages.yml", "dependencies.yml"])
def test_has_non_empty_dependencies_file_is_true(tmpdir, filename):
    filepath = Path(tmpdir) / filename
    filepath.write_text("content")
    assert has_non_empty_dependencies_file(tmpdir)


@pytest.mark.parametrize("filename", ["packages.yml", "dependencies.yml"])
def test_has_non_empty_dependencies_file_is_false(tmpdir, filename):
    filepath = Path(tmpdir) / filename
    filepath.touch()
    assert not has_non_empty_dependencies_file(tmpdir)


def test_has_non_empty_dependencies_file_is_false_in_empty_dir(tmpdir):
    assert not has_non_empty_dependencies_file(tmpdir)


@patch("cosmos.dbt.project.shutil.copy2")
@patch("cosmos.dbt.project.shutil.copytree")
@patch("cosmos.dbt.project.os.makedirs")
@patch("cosmos.dbt.project.Path.is_dir", side_effect=[True, False])
@patch("cosmos.dbt.project.logger")
def test_copy_dbt_packages_all_cases(mock_logger, mock_dir, mock_makedirs, mock_copytree, mock_copy2):
    source_folder = Path("/fake/source")
    target_folder = Path("/fake/target")

    copy_dbt_packages(source_folder, target_folder)

    assert mock_makedirs.call_count == 2

    mock_copytree.assert_called_once_with(
        source_folder / DBT_DEFAULT_PACKAGES_FOLDER, target_folder / DBT_DEFAULT_PACKAGES_FOLDER, dirs_exist_ok=True
    )
    mock_copy2.assert_called_once_with(source_folder / PACKAGE_LOCKFILE_YML, target_folder / PACKAGE_LOCKFILE_YML)

    mock_logger.info.assert_any_call("Copying dbt packages to temporary folder...")
    mock_logger.info.assert_any_call("Completed copying dbt packages to temporary folder.")


# Tests for the helpers that keep the Airflow DAGs folder out of dbt's plugin discovery (#1673).


def test_resolve_dags_folder_returns_realpath(tmp_path):
    with patch("airflow.settings.DAGS_FOLDER", str(tmp_path)):
        assert _resolve_dags_folder() == os.path.realpath(str(tmp_path))


def test_resolve_dags_folder_returns_none_when_unset():
    with patch("airflow.settings.DAGS_FOLDER", ""):
        assert _resolve_dags_folder() is None


def test_resolve_dags_folder_returns_none_when_airflow_settings_unimportable():
    with patch.dict(sys.modules, {"airflow.settings": None}):
        assert _resolve_dags_folder() is None


def test_resolve_dags_folder_resolves_relative_path(tmp_path, monkeypatch):
    # Airflow only ``expanduser``s DAGS_FOLDER, so a user-configured relative path stays relative.
    # _resolve_dags_folder must still return an absolute realpath so it matches realpath'd path entries.
    (tmp_path / "my_dags").mkdir()
    monkeypatch.chdir(tmp_path)
    with patch("airflow.settings.DAGS_FOLDER", "my_dags"):
        assert _resolve_dags_folder() == os.path.realpath(tmp_path / "my_dags")


def test_exclude_dags_folder_from_sys_path_removes_and_restores(tmp_path):
    dags_folder = str(tmp_path)
    original_sys_path = list(sys.path)
    sys.path.insert(0, dags_folder)

    try:
        with patch("airflow.settings.DAGS_FOLDER", dags_folder):
            with exclude_dags_folder_from_sys_path():
                assert dags_folder not in sys.path
            assert dags_folder in sys.path
    finally:
        sys.path[:] = original_sys_path


def test_exclude_dags_folder_from_sys_path_restores_even_on_exception(tmp_path):
    dags_folder = str(tmp_path)
    original_sys_path = list(sys.path)
    sys.path.insert(0, dags_folder)

    try:
        with patch("airflow.settings.DAGS_FOLDER", dags_folder):
            with pytest.raises(ValueError):
                with exclude_dags_folder_from_sys_path():
                    assert dags_folder not in sys.path
                    raise ValueError("boom")
            assert dags_folder in sys.path
    finally:
        sys.path[:] = original_sys_path


def test_exclude_dags_folder_from_sys_path_preserves_order_with_multiple_entries(tmp_path):
    """When the DAGs folder appears more than once in sys.path (e.g. once via PYTHONPATH and once
    inserted directly), restoring must put each occurrence back at its original index rather than
    always at position 0, or it would reverse their relative order and could shadow unrelated
    entries sitting between them."""
    dags_folder = str(tmp_path)
    original_sys_path = list(sys.path)
    # Two occurrences of the DAGs folder, with an unrelated entry sitting between them.
    sys.path.insert(0, "/unrelated/entry")
    sys.path.insert(0, dags_folder)
    sys.path.insert(0, dags_folder)
    expected_sys_path = list(sys.path)

    try:
        with patch("airflow.settings.DAGS_FOLDER", dags_folder):
            with exclude_dags_folder_from_sys_path():
                assert dags_folder not in sys.path
            assert sys.path == expected_sys_path
    finally:
        sys.path[:] = original_sys_path


def test_exclude_dags_folder_from_sys_path_noop_when_folder_not_on_path(tmp_path):
    with patch("airflow.settings.DAGS_FOLDER", str(tmp_path)):
        original_sys_path = list(sys.path)
        with exclude_dags_folder_from_sys_path():
            assert sys.path == original_sys_path
        assert sys.path == original_sys_path


def test_exclude_dags_folder_from_sys_path_noop_when_dags_folder_unresolvable(tmp_path):
    dags_folder = str(tmp_path)
    original_sys_path = list(sys.path)
    sys.path.insert(0, dags_folder)

    try:
        with patch("airflow.settings.DAGS_FOLDER", ""):
            with exclude_dags_folder_from_sys_path():
                assert dags_folder in sys.path
    finally:
        sys.path[:] = original_sys_path


def test_remove_dags_folder_from_pythonpath_strips_only_matching_entry(tmp_path):
    dags_folder = str(tmp_path)
    other_entry = "/usr/local/astronomer-cosmos"
    env = {"PYTHONPATH": os.pathsep.join([other_entry, dags_folder]), "OTHER_VAR": "unchanged"}

    with patch("airflow.settings.DAGS_FOLDER", dags_folder):
        result = remove_dags_folder_from_pythonpath(env)

    assert result["PYTHONPATH"] == other_entry
    assert result["OTHER_VAR"] == "unchanged"
    # the input env is not mutated in place
    assert env["PYTHONPATH"] == os.pathsep.join([other_entry, dags_folder])


def test_remove_dags_folder_from_pythonpath_returns_unchanged_when_pythonpath_missing(tmp_path):
    env = {"OTHER_VAR": "value"}
    with patch("airflow.settings.DAGS_FOLDER", str(tmp_path)):
        result = remove_dags_folder_from_pythonpath(env)
    assert result == env
    # always a copy, even on the no-op path, per the docstring's contract
    assert result is not env


def test_remove_dags_folder_from_pythonpath_returns_unchanged_when_dags_folder_unresolvable(tmp_path):
    env = {"PYTHONPATH": str(tmp_path)}
    with patch("airflow.settings.DAGS_FOLDER", ""):
        result = remove_dags_folder_from_pythonpath(env)
    assert result == env
    # always a copy, even on the no-op path, per the docstring's contract
    assert result is not env


def test_exclude_dags_folder_from_sys_path_noop_when_flag_disabled(tmp_path):
    dags_folder = str(tmp_path)
    original_sys_path = list(sys.path)
    sys.path.insert(0, dags_folder)

    try:
        with (
            patch("airflow.settings.DAGS_FOLDER", dags_folder),
            patch("cosmos.settings.enable_dags_folder_exclusion_from_dbt", False),
        ):
            with exclude_dags_folder_from_sys_path():
                assert dags_folder in sys.path
    finally:
        sys.path[:] = original_sys_path


def test_remove_dags_folder_from_pythonpath_noop_when_flag_disabled(tmp_path):
    dags_folder = str(tmp_path)
    env = {"PYTHONPATH": dags_folder}
    with (
        patch("airflow.settings.DAGS_FOLDER", dags_folder),
        patch("cosmos.settings.enable_dags_folder_exclusion_from_dbt", False),
    ):
        result = remove_dags_folder_from_pythonpath(env)
    assert result["PYTHONPATH"] == dags_folder
    # still a copy, per the docstring's contract
    assert result is not env


def _prepare_dbt_leak_repro(tmp_path):
    """Set up a #1673 reproduction: a minimal non-connecting dbt project plus a ``dbt_*.py`` DAG file
    in a separate DAGs folder that records (via a sentinel file) whether it got imported.

    Returns ``(project_dir, dags_folder, sentinel, parse_command)``.
    """
    project_dir = tmp_path / "proj"
    project_dir.mkdir()
    (project_dir / "dbt_project.yml").write_text("name: probe\nprofile: probe\nconfig-version: 2\nversion: '1.0'\n")
    (project_dir / "profiles.yml").write_text(
        "probe:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: postgres\n"
        "      host: localhost\n"
        "      user: u\n"
        "      password: p\n"
        "      port: 5432\n"
        "      dbname: db\n"
        "      schema: public\n"
        "      threads: 1\n"
    )
    dags_folder = tmp_path / "dags"
    dags_folder.mkdir()
    sentinel = tmp_path / "imported.txt"
    (dags_folder / "dbt_victim.py").write_text(f"open({str(sentinel)!r}, 'w').close()\n")
    parse_command = ["dbt", "parse", "--project-dir", str(project_dir), "--profiles-dir", str(project_dir)]
    return project_dir, dags_folder, sentinel, parse_command


def _reset_dbt_plugin_discovery_cache():
    """Reset dbt-core's process-global plugin-discovery caches so a subsequent in-process invocation
    re-runs discovery (dbt memoizes discovered ``dbt_*`` modules for the lifetime of the process)."""
    import dbt.plugins
    import dbt.plugins.manager as manager

    if hasattr(manager._get_dbt_modules, "cache_clear"):
        manager._get_dbt_modules.cache_clear()
    manager._MODULES_CACHE = None
    dbt.plugins.PLUGIN_MANAGER = None
    sys.modules.pop("dbt_victim", None)


@pytest.mark.skipif(is_dbt_v2(), reason="Uses the dbt-core 1.x dbt.plugins module")
def test_run_command_dbt_runner_excludes_dags_folder_dbt_module(tmp_path):
    """#1673, in-process ``InvocationMode.DBT_RUNNER`` path.

    Drives Cosmos's own ``cosmos.dbt.runner.run_command`` (which wraps the dbt invocation with
    :func:`exclude_dags_folder_from_sys_path`) against a real ``dbtRunner``. Toggling
    ``enable_dags_folder_exclusion_from_dbt`` shows the leak (disabled: dbt's plugin discovery imports
    the DAG file off ``sys.path``) and the fix (enabled: the DAGs folder is stripped for the invocation).
    """
    from cosmos.dbt import runner as dbt_runner

    project_dir, dags_folder, sentinel, cmd = _prepare_dbt_leak_repro(tmp_path)

    sys.path.insert(0, str(dags_folder))  # mimic Airflow putting the DAGs folder on sys.path
    try:
        # Exclusion disabled: dbt's in-process plugin discovery imports the DAG file.
        _reset_dbt_plugin_discovery_cache()
        with (
            patch("airflow.settings.DAGS_FOLDER", str(dags_folder)),
            patch("cosmos.settings.enable_dags_folder_exclusion_from_dbt", False),
        ):
            dbt_runner.run_command(command=cmd, env=dict(os.environ), cwd=str(project_dir))
        assert sentinel.exists(), "expected dbt plugin discovery to import the dbt_*.py DAG file"

        sentinel.unlink()

        # Exclusion enabled (default): run_command keeps the DAGs folder off sys.path for the invocation.
        _reset_dbt_plugin_discovery_cache()
        with (
            patch("airflow.settings.DAGS_FOLDER", str(dags_folder)),
            patch("cosmos.settings.enable_dags_folder_exclusion_from_dbt", True),
        ):
            dbt_runner.run_command(command=cmd, env=dict(os.environ), cwd=str(project_dir))
        assert not sentinel.exists(), "DAGs folder should have been kept off sys.path"
    finally:
        _reset_dbt_plugin_discovery_cache()
        if str(dags_folder) in sys.path:
            sys.path.remove(str(dags_folder))


@pytest.mark.skipif(is_dbt_v2(), reason="dbt-oss has no dbt_* plugin discovery, so the #1673 leak does not apply")
def test_run_command_with_subprocess_excludes_dags_folder_dbt_module(tmp_path):
    """#1673, ``InvocationMode.SUBPROCESS`` path.

    Drives Cosmos's own ``cosmos.dbt.graph.run_command_with_subprocess`` (which sanitizes the env via
    :func:`remove_dags_folder_from_pythonpath`) against a real ``dbt`` subprocess. Toggling
    ``enable_dags_folder_exclusion_from_dbt`` shows the leak (disabled: the subprocess imports the DAG
    file off ``PYTHONPATH``) and the fix (enabled: the DAGs folder is stripped from ``PYTHONPATH``).
    """
    from cosmos.dbt.graph import run_command_with_subprocess

    project_dir, dags_folder, sentinel, cmd = _prepare_dbt_leak_repro(tmp_path)
    base_env = {**os.environ, "PYTHONPATH": str(dags_folder)}

    # Exclusion disabled: the dbt subprocess imports the DAG file via PYTHONPATH.
    with (
        patch("airflow.settings.DAGS_FOLDER", str(dags_folder)),
        patch("cosmos.settings.enable_dags_folder_exclusion_from_dbt", False),
    ):
        run_command_with_subprocess(cmd, tmp_dir=project_dir, env_vars=dict(base_env))
    assert sentinel.exists(), "expected the dbt subprocess to import the dbt_*.py DAG file"

    sentinel.unlink()

    # Exclusion enabled (default): the DAGs folder is stripped from the subprocess PYTHONPATH.
    with (
        patch("airflow.settings.DAGS_FOLDER", str(dags_folder)),
        patch("cosmos.settings.enable_dags_folder_exclusion_from_dbt", True),
    ):
        run_command_with_subprocess(cmd, tmp_dir=project_dir, env_vars=dict(base_env))
    assert not sentinel.exists(), "DAGs folder should have been kept off PYTHONPATH"


def _make_project(root: Path, dbt_project_yml: str, packages_yml: str | None = None) -> Path:
    """Create ``root/projects/my_project`` with the given project files and return its path."""
    project_path = root / "projects" / "my_project"
    (project_path / "models").mkdir(parents=True)
    (project_path / "dbt_project.yml").write_text(dbt_project_yml)
    if packages_yml is not None:
        (project_path / "packages.yml").write_text(packages_yml)
    return project_path


def test_find_relative_path_references_reads_paths_and_local_packages(tmp_path):
    project_path = _make_project(
        tmp_path,
        "name: my_project\n"
        'model-paths: ["models", "../shared_models", "models/../../shared_sources"]\n'
        'macro-paths: ["macros", "/abs/macros"]\n'
        'seed-paths: ["../../shared_seeds"]\n'
        "packages-install-path: ../not_a_paths_list\n",
        "packages:\n"
        "  - local: ../../packages/my_utils\n"
        "  - package: dbt-labs/dbt_utils\n"
        "    version: 1.0.0\n"
        "  - local: local_inside\n",
    )
    (project_path / "dependencies.yml").write_text("packages:\n  - local: ../dep_package\n")

    assert find_relative_path_references(project_path) == sorted(
        [
            "../../packages/my_utils",
            "../../shared_seeds",
            "../dep_package",
            "../shared_models",
            "local_inside",
            "macros",
            "models",
            "models/../../shared_sources",
        ]
    )


def test_find_paths_outside_project_keeps_references_starting_above_the_project(tmp_path):
    project_path = _make_project(
        tmp_path,
        'model-paths: ["models", "./../shared_models", "models/../../shared_sources", "../shared/subdir/../models"]\n',
        "packages:\n  - local: ../../packages/my_utils\n",
    )
    # ``models/../../shared_sources`` goes through the ``models`` link of the copy into the real project, so the
    # operating system resolves it without help.
    assert find_paths_outside_project(project_path) == [
        "../../packages/my_utils",
        "../shared/subdir/../models",
        "./../shared_models",
    ]


def test_find_paths_outside_project_without_outside_references(tmp_path):
    project_path = _make_project(tmp_path, 'name: my_project\nmodel-paths: ["models"]\n')
    assert find_paths_outside_project(project_path) == []


@pytest.mark.parametrize(
    "dbt_project_yml",
    [
        None,
        "name: [unclosed\n",
        "- just\n- a list\n",
        "model-paths: ../shared\n",
        'model-paths: [1, {"a": "b"}, null, ""]\n',
    ],
    ids=["missing", "invalid-yaml", "not-a-mapping", "not-a-list", "non-string-entries"],
)
def test_find_paths_outside_project_ignores_unusable_project_files(tmp_path, dbt_project_yml):
    project_path = tmp_path / "project"
    project_path.mkdir()
    if dbt_project_yml is not None:
        (project_path / "dbt_project.yml").write_text(dbt_project_yml)
    assert find_paths_outside_project(project_path) == []


def test_find_paths_outside_project_renders_env_var(tmp_path, monkeypatch):
    monkeypatch.setenv("SHARED_DIR", "team_a")
    project_path = _make_project(tmp_path, "model-paths: [\"models\", \"../{{ env_var('SHARED_DIR', 'default') }}\"]\n")
    assert find_paths_outside_project(project_path) == ["../team_a"]


def test_find_paths_outside_project_renders_env_var_with_given_env_only(tmp_path, monkeypatch):
    """With an explicit environment, as for a dbt subprocess, variables of the worker process are not used."""
    monkeypatch.setenv("SHARED_DIR", "team_a")
    project_path = _make_project(
        tmp_path, "model-paths: [\"../{{ env_var('SHARED_DIR', 'team_b') }}\", \"../{{ env_var('OTHER') }}\"]\n"
    )
    assert find_paths_outside_project(project_path, env={"OTHER": "team_c"}) == ["../team_b", "../team_c"]


def test_find_paths_outside_project_skips_values_it_cannot_render(tmp_path, caplog):
    """Values using dbt context Cosmos does not have, such as ``var()`` or ``target``, never stop loading the project."""
    project_path = _make_project(
        tmp_path,
        "model-paths:\n"
        "  - \"{{ var('model_dir', 'models') }}\"\n"
        '  - "../{{ target.name }}_models"\n'
        '  - "{{ unknown_macro() }}"\n'
        "  - ../shared_models\n",
    )
    assert find_paths_outside_project(project_path) == ["../shared_models"]
    assert "cannot evaluate the dbt project path" in caplog.text


def test_find_paths_outside_project_skips_parent_of_project(tmp_path, caplog):
    project_path = _make_project(tmp_path, 'model-paths: ["..", "../.."]\n')
    assert find_paths_outside_project(project_path) == []
    assert "it is a parent of the project" in caplog.text


@pytest.mark.parametrize(
    "paths,expected",
    [([], 0), (["../shared"], 1), (["../shared", "../../packages/my_utils"], 2), (["./../shared/../../x"], 1)],
)
def test_compute_parent_depth(paths, expected):
    assert compute_parent_depth(paths) == expected


def test_prepare_dbt_project_clone_dir_without_outside_paths(tmp_path):
    assert prepare_dbt_project_clone_dir(tmp_path, []) == tmp_path


def test_prepare_dbt_project_clone_dir_nests_clone(tmp_path):
    clone_dir = prepare_dbt_project_clone_dir(tmp_path, ["../shared", "../../packages/my_utils"])
    assert clone_dir.is_dir()
    assert clone_dir.parent.parent == tmp_path


def _assert_resolves_like_project(project_path: Path, clone_dir: Path, reference: str) -> None:
    """The reference must reach the same file or directory from the clone as from the project."""
    assert os.path.realpath(os.path.join(clone_dir, reference)) == os.path.realpath(
        os.path.join(project_path, reference)
    )
    assert os.path.exists(os.path.join(clone_dir, reference))


def test_create_symlinks_for_paths_outside_project(tmp_path):
    (tmp_path / "shared_models").mkdir()
    (tmp_path / "shared_models" / "shared.sql").write_text("select 1")
    (tmp_path / "packages" / "my_utils").mkdir(parents=True)
    project_path = _make_project(tmp_path, "")
    references = ["../../packages/my_utils", "../../shared_models"]
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", references)

    create_symlinks_for_paths_outside_project(project_path, clone_dir, references)

    assert (clone_dir / "../../shared_models/shared.sql").read_text() == "select 1"
    for reference in references:
        _assert_resolves_like_project(project_path, clone_dir, reference)
    # Only the first component after the ``..`` components is linked, inside the temporary directory.
    assert sorted(os.listdir(tmp_path / "tmp")) == ["__cosmos_parent_0__", "packages", "shared_models"]
    assert (tmp_path / "tmp" / "packages").is_symlink()


def test_create_symlinks_for_paths_outside_project_keeps_traversal_through_subdirectories(tmp_path):
    """``../shared/subdir/../models`` needs ``shared/subdir`` to exist, as it does for dbt in the project."""
    (tmp_path / "projects" / "shared" / "subdir").mkdir(parents=True)
    (tmp_path / "projects" / "shared" / "models").mkdir()
    project_path = _make_project(tmp_path, "")
    reference = "../shared/subdir/../models"
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", [reference])

    create_symlinks_for_paths_outside_project(project_path, clone_dir, [reference])

    _assert_resolves_like_project(project_path, clone_dir, reference)


def test_create_symlinks_for_paths_outside_project_follows_symlinks_like_the_project(tmp_path):
    """With a symbolic link inside the reference, ``..`` after it resolves from the link target, as for dbt."""
    (tmp_path / "elsewhere" / "target").mkdir(parents=True)
    (tmp_path / "elsewhere" / "models").mkdir()
    (tmp_path / "projects" / "shared").mkdir(parents=True)
    os.symlink(tmp_path / "elsewhere" / "target", tmp_path / "projects" / "shared" / "link")
    project_path = _make_project(tmp_path, "")
    reference = "../shared/link/../models"
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", [reference])

    create_symlinks_for_paths_outside_project(project_path, clone_dir, [reference])

    _assert_resolves_like_project(project_path, clone_dir, reference)
    assert os.path.realpath(os.path.join(clone_dir, reference)) == str((tmp_path / "elsewhere" / "models").resolve())


def test_create_symlinks_for_paths_outside_project_keeps_symlinked_reference_in_place(tmp_path):
    """A reference that is itself a symbolic link is reproduced where it is written, not where the link points."""
    (tmp_path / "elsewhere" / "real_shared").mkdir(parents=True)
    (tmp_path / "elsewhere" / "real_shared" / "shared.sql").write_text("select 1")
    project_path = _make_project(tmp_path, "")
    os.symlink(tmp_path / "elsewhere" / "real_shared", tmp_path / "projects" / "shared")
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", ["../shared"])

    create_symlinks_for_paths_outside_project(project_path, clone_dir, ["../shared"])

    assert (clone_dir.parent / "shared" / "shared.sql").read_text() == "select 1"


def test_create_symlinks_for_paths_outside_project_with_symlinked_project_dir(tmp_path):
    """With a symlinked project directory, ``..`` resolves from the real project location, as it does for dbt."""
    real_root = tmp_path / "real"
    (real_root / "shared").mkdir(parents=True)
    (real_root / "shared" / "shared.sql").write_text("select 1")
    real_project = _make_project(real_root, "")
    (tmp_path / "linked").mkdir()
    os.symlink(real_project, tmp_path / "linked" / "my_project")
    linked_project = tmp_path / "linked" / "my_project"
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", ["../../shared"])

    create_symlinks_for_paths_outside_project(linked_project, clone_dir, ["../../shared"])

    assert (clone_dir.parent.parent / "shared" / "shared.sql").read_text() == "select 1"
    _assert_resolves_like_project(linked_project, clone_dir, "../../shared")


def test_create_symlinks_for_paths_outside_project_skips_missing_source(tmp_path, caplog):
    project_path = _make_project(tmp_path, "")
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", ["../missing"])

    create_symlinks_for_paths_outside_project(project_path, clone_dir, ["../missing"])

    assert not (clone_dir.parent / "missing").exists()
    assert "does not exist" in caplog.text


def test_create_symlinks_for_paths_outside_project_existing_link_to_same_source_is_a_no_op(tmp_path, caplog):
    """A destination that already points at the source (for example a repeated call) is reused without a warning."""
    (tmp_path / "projects" / "shared").mkdir(parents=True)
    project_path = _make_project(tmp_path, "")
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", ["../shared"])

    create_symlinks_for_paths_outside_project(project_path, clone_dir, ["../shared"])
    create_symlinks_for_paths_outside_project(project_path, clone_dir, ["../shared/models", "../shared"])

    assert (clone_dir.parent / "shared").is_symlink()
    assert "already exists" not in caplog.text


def test_create_symlinks_for_paths_outside_project_does_not_replace_other_content(tmp_path, caplog):
    (tmp_path / "projects" / "shared").mkdir(parents=True)
    project_path = _make_project(tmp_path, "")
    clone_dir = prepare_dbt_project_clone_dir(tmp_path / "tmp", ["../shared"])
    conflict = clone_dir.parent / "shared"
    conflict.mkdir()
    (conflict / "unrelated.txt").write_text("keep me")

    create_symlinks_for_paths_outside_project(project_path, clone_dir, ["../shared"])

    assert "already exists" in caplog.text
    assert (conflict / "unrelated.txt").read_text() == "keep me"
