from airflow import __version__ as airflow_version
from packaging import version

from cosmos.constants import _AIRFLOW3_MAJOR_VERSION

# TODO: Enable and make tests functional in the module for AF 3. Disabling to due to DB access code in this module.
#  Issue: https://github.com/astronomer/astronomer-cosmos/issues/1711
if version.parse(airflow_version).major >= _AIRFLOW3_MAJOR_VERSION:
    import pytest

    pytest.skip("Skipping Cache tests on Airflow 3.0+", allow_module_level=True)

import errno
import logging
import os
import shutil
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest
from airflow import DAG
from airflow.models import DagRun, Variable
from airflow.utils.db import create_session
from airflow.utils.task_group import TaskGroup

from cosmos.cache import (
    VAR_KEY_SEED_CHECKSUM_PREFIX,
    _calculate_yaml_selectors_cache_current_version,
    _configure_remote_cache_dir,
    _copy_partial_parse_to_project,
    _create_cache_identifier,
    _create_seed_checksum_key,
    _get_latest_cached_package_lockfile,
    _get_latest_partial_parse,
    _get_or_create_profile_cache_dir,
    _get_sha1_hash,
    _update_partial_parse_cache,
    create_cache_profile,
    delete_unused_dbt_cache,
    delete_unused_dbt_cache_dirs,
    get_cache_seed_checksum,
    get_cached_profile,
    is_cache_package_lockfile_enabled,
    is_profile_cache_enabled,
    store_cache_seed_checksum,
    were_yaml_selectors_modified,
)
from cosmos.constants import (
    DBT_MANIFEST_FILE_NAME,
    DBT_PARTIAL_PARSE_FILE_NAME,
    DBT_TARGET_DIR_NAME,
    DEFAULT_PROFILES_FILE_NAME,
    _default_s3_conn,
)
from cosmos.dbt.project import get_partial_parse_path
from cosmos.settings import dbt_profile_cache_dir_name

START_DATE = datetime(2024, 4, 16)
example_dag = DAG("dag", start_date=START_DATE)
example_dag_with_dots = DAG("dag.with.dots", start_date=START_DATE)

SAMPLE_PARTIAL_PARSE_FILEPATH = Path(__file__).parent / "sample/partial_parse.msgpack"


@pytest.mark.parametrize(
    "dag, task_group, result_identifier",
    [
        (example_dag, None, "dag"),
        (example_dag_with_dots, None, "dag___with___dots"),
        (None, TaskGroup(dag=example_dag, group_id="inner_tg"), "dag__inner_tg"),
        (
            None,
            TaskGroup(
                dag=example_dag, group_id="child_tg", parent_group=TaskGroup(dag=example_dag, group_id="parent_tg")
            ),
            "dag__parent_tg__child_tg",
        ),
        (
            None,
            TaskGroup(
                dag=example_dag,
                group_id="child_tg",
                parent_group=TaskGroup(
                    dag=example_dag, group_id="mum_tg", parent_group=TaskGroup(dag=example_dag, group_id="nana_tg")
                ),
            ),
            "dag__nana_tg__mum_tg__child_tg",
        ),
    ],
)
def test_create_cache_identifier(dag, task_group, result_identifier):
    assert _create_cache_identifier(dag, task_group) == result_identifier


def test_get_latest_partial_parse(tmp_path):
    old_tmp_dir = tmp_path / "old"
    old_tmp_target_dir = old_tmp_dir / DBT_TARGET_DIR_NAME
    old_tmp_target_dir.mkdir(parents=True, exist_ok=True)
    old_partial_parse_filepath = old_tmp_target_dir / DBT_PARTIAL_PARSE_FILE_NAME
    old_partial_parse_filepath.touch()

    # This is necessary in the CI, but not on local MacOS dev env, since the files
    # were being created too quickly and sometimes had the same st_mtime
    time.sleep(1)

    new_tmp_dir = tmp_path / "new"
    new_tmp_target_dir = new_tmp_dir / DBT_TARGET_DIR_NAME
    new_tmp_target_dir.mkdir(parents=True, exist_ok=True)
    new_partial_parse_filepath = new_tmp_target_dir / DBT_PARTIAL_PARSE_FILE_NAME
    new_partial_parse_filepath.touch()

    assert _get_latest_partial_parse(old_tmp_dir, new_tmp_dir) == new_partial_parse_filepath
    assert _get_latest_partial_parse(new_tmp_dir, old_tmp_dir) == new_partial_parse_filepath
    assert _get_latest_partial_parse(old_tmp_dir, old_tmp_dir) == old_partial_parse_filepath
    assert _get_latest_partial_parse(old_tmp_dir, tmp_path) == old_partial_parse_filepath
    assert _get_latest_partial_parse(tmp_path, old_tmp_dir) == old_partial_parse_filepath
    assert _get_latest_partial_parse(tmp_path, tmp_path) is None


@patch("cosmos.cache.msgpack.unpack", side_effect=ValueError)
def test__copy_partial_parse_to_project_msg_fails_msgpack(mock_unpack, tmp_path, caplog):
    caplog.set_level(logging.INFO)
    source_dir = tmp_path / DBT_TARGET_DIR_NAME
    source_dir.mkdir()
    partial_parse_filepath = source_dir / DBT_PARTIAL_PARSE_FILE_NAME
    shutil.copy(str(SAMPLE_PARTIAL_PARSE_FILEPATH), str(partial_parse_filepath))

    # actual test
    with tempfile.TemporaryDirectory() as tmp_dir:
        _copy_partial_parse_to_project(partial_parse_filepath, Path(tmp_dir))

    assert "Unable to patch the partial_parse.msgpack file due to ValueError()" in caplog.text


# ``errno.ESTALE`` is not defined on every platform, so referencing it directly in the parametrize
# list would break test collection where it is missing. Look it up safely and skip that case instead.
_ESTALE = getattr(errno, "ESTALE", None)


@pytest.mark.parametrize(
    "errno_value, expected_level, expected_message",
    [
        # ESTALE is an expected transient race (a concurrent task atomically replaced the cache on a
        # shared network filesystem mid-copy); info.
        pytest.param(
            _ESTALE,
            logging.INFO,
            "Partial parse cache was replaced concurrently",
            marks=pytest.mark.skipif(_ESTALE is None, reason="errno.ESTALE is not available on this platform"),
        ),
        # A non-transient error (e.g. EACCES on a misconfigured cache_dir) likely persists and
        # should not silently disable partial parse — surface it at warning.
        (errno.EACCES, logging.WARNING, "Skipping partial parse"),
    ],
)
@patch("cosmos.cache.safe_copy")
def test__copy_partial_parse_to_project_falls_back_on_oserror(
    mock_safe_copy, tmp_path, caplog, errno_value, expected_level, expected_message
):
    # Partial parse is a best-effort optimisation, so any OSError copying the cache must be swallowed
    # (letting dbt do a full parse) instead of raising — but the log level distinguishes the cause.
    caplog.set_level(logging.INFO)
    mock_safe_copy.side_effect = OSError(errno_value, "boom")

    source_dir = tmp_path / DBT_TARGET_DIR_NAME
    source_dir.mkdir()
    partial_parse_filepath = source_dir / DBT_PARTIAL_PARSE_FILE_NAME
    partial_parse_filepath.write_bytes(b"")

    with tempfile.TemporaryDirectory() as tmp_dir:
        # Must not raise.
        _copy_partial_parse_to_project(partial_parse_filepath, Path(tmp_dir))

    matching = [r for r in caplog.records if expected_message in r.getMessage()]
    assert matching, f"expected a log containing {expected_message!r}"
    assert matching[0].levelno == expected_level


@patch("cosmos.cache.patch_partial_parse_content")
@patch("cosmos.cache.safe_copy")
def test__copy_partial_parse_to_project_removes_leftover_msgpack_on_oserror(
    mock_safe_copy, mock_patch_content, tmp_path
):
    # If the partial_parse copy succeeds but a later step fails (e.g. the manifest copy), the target would
    # otherwise be left holding a lone partial_parse.msgpack and dbt would still partial-parse despite the
    # "full parse" fallback message. The msgpack must be removed so the advertised fallback really happens.
    # The target manifest must be left untouched: it may be a pre-existing user manifest copied by
    # ``_clone_project`` that this function never wrote.
    def fake_safe_copy(src, dst):
        if src.name == DBT_MANIFEST_FILE_NAME:
            raise OSError(errno.ENOSPC, "no space")
        Path(dst).write_bytes(b"copied")

    mock_safe_copy.side_effect = fake_safe_copy

    source_dir = tmp_path / DBT_TARGET_DIR_NAME
    source_dir.mkdir()
    partial_parse_filepath = source_dir / DBT_PARTIAL_PARSE_FILE_NAME
    partial_parse_filepath.write_bytes(b"")
    (source_dir / DBT_MANIFEST_FILE_NAME).write_bytes(b"")

    with tempfile.TemporaryDirectory() as tmp_dir:
        project_path = Path(tmp_dir)
        target_partial_parse_file = get_partial_parse_path(project_path)
        target_manifest_file = target_partial_parse_file.parent / DBT_MANIFEST_FILE_NAME
        # Simulate the user manifest that _clone_project copies into the tmp project before this call.
        target_manifest_file.parent.mkdir(parents=True)
        target_manifest_file.write_bytes(b"user-manifest")

        # Must not raise.
        _copy_partial_parse_to_project(partial_parse_filepath, project_path)

        assert not target_partial_parse_file.exists()
        assert target_manifest_file.read_bytes() == b"user-manifest"


@patch("cosmos.cache.safe_copy")
def test__copy_partial_parse_to_project_cleanup_is_best_effort(mock_safe_copy, tmp_path):
    # The error-path cleanup must not itself fail the task: if unlink raises something other than a
    # missing file (e.g. a permission error or a concurrent process), it must be suppressed so the
    # cleanup error cannot mask the original OSError and crash the task.
    mock_safe_copy.side_effect = OSError(errno.EACCES, "denied")

    source_dir = tmp_path / DBT_TARGET_DIR_NAME
    source_dir.mkdir()
    partial_parse_filepath = source_dir / DBT_PARTIAL_PARSE_FILE_NAME
    partial_parse_filepath.write_bytes(b"")

    with tempfile.TemporaryDirectory() as tmp_dir:
        with patch("cosmos.cache.Path.unlink", side_effect=OSError(errno.EACCES, "denied")):
            # Must not raise, even though the cleanup unlink itself fails.
            _copy_partial_parse_to_project(partial_parse_filepath, Path(tmp_dir))


@patch("cosmos.cache.safe_copy")
@patch("cosmos.cache.get_partial_parse_path")
def test_update_partial_parse_cache(mock_get_partial_parse_path, mock_safe_copy, tmp_path):
    mock_get_partial_parse_path.side_effect = lambda cache_dir: cache_dir / "partial_parse.yml"

    latest_partial_parse_filepath = tmp_path / "latest" / "latest_partial_parse.yml"
    cache_dir = tmp_path / "cache_directory"

    # Expected paths
    cache_path = cache_dir / "partial_parse.yml"
    manifest_path = cache_dir / "manifest.json"

    _update_partial_parse_cache(latest_partial_parse_filepath, cache_dir)

    # Assert safe_copy was called twice with the correct Path arguments
    calls = [
        call(latest_partial_parse_filepath, cache_path),
        call(latest_partial_parse_filepath.parent / "manifest.json", manifest_path),
    ]
    mock_safe_copy.assert_has_calls(calls)


def test_update_partial_parse_cache_writes_files_atomically(tmp_path):
    """End-to-end regression: cache files end up with the expected content and no
    temp artefacts are left behind, exercising the safe_copy (temp-file + rename)
    path that protects concurrent readers from observing partial writes
    (see #971/#972).
    """
    src_target_dir = tmp_path / "src" / DBT_TARGET_DIR_NAME
    src_target_dir.mkdir(parents=True)
    src_partial = src_target_dir / DBT_PARTIAL_PARSE_FILE_NAME
    src_manifest = src_target_dir / DBT_MANIFEST_FILE_NAME
    src_partial.write_bytes(b"partial-content")
    src_manifest.write_bytes(b"manifest-content")

    cache_dir = tmp_path / "cache"

    _update_partial_parse_cache(src_partial, cache_dir)

    cached_partial = get_partial_parse_path(cache_dir)
    cached_manifest = cached_partial.parent / DBT_MANIFEST_FILE_NAME

    assert cached_partial.read_bytes() == b"partial-content"
    assert cached_manifest.read_bytes() == b"manifest-content"
    # safe_copy must clean up its temp files even on the happy path.
    assert sorted(p.name for p in cached_partial.parent.iterdir()) == [
        DBT_MANIFEST_FILE_NAME,
        DBT_PARTIAL_PARSE_FILE_NAME,
    ]


@pytest.fixture
def vars_session():
    with create_session() as session:
        var1 = Variable(key="cosmos_cache__dag_a", val='{"dag_id": "dag_a"}')
        var2 = Variable(key="cosmos_cache__dag_b", val='{"dag_id": "dag_b"}')
        var3 = Variable(key="cosmos_cache__dag_c__task_group_1", val='{"dag_id": "dag_c"}')

        dag_run_a = DagRun(
            dag_id="dag_a",
            run_id="dag_a_run_a_week_ago",
            execution_date=datetime.now(timezone.utc) - timedelta(days=7),
            state="success",
            run_type="manual",
        )
        dag_run_b = DagRun(
            dag_id="dag_b",
            run_id="dag_b_run_yesterday",
            execution_date=datetime.now(timezone.utc) - timedelta(days=1),
            state="failed",
            run_type="manual",
        )
        dag_run_c = DagRun(
            dag_id="dag_c",
            run_id="dag_c_run_on_hour_ago",
            execution_date=datetime.now(timezone.utc) - timedelta(hours=1),
            state="running",
            run_type="manual",
        )

        session.add(var1)
        session.add(var2)
        session.add(var3)
        session.add(dag_run_a)
        session.add(dag_run_b)
        session.add(dag_run_c)
        session.commit()

        yield session

        session.query(Variable).filter_by(key="cosmos_cache__dag_a").delete()
        session.query(Variable).filter_by(key="cosmos_cache__dag_b").delete()
        session.query(Variable).filter_by(key="cosmos_cache__dag_c__task_group_1").delete()

        session.query(DagRun).filter_by(dag_id="dag_a", run_id="dag_a_run_a_week_ago").delete()
        session.query(DagRun).filter_by(dag_id="dag_b", run_id="dag_b_run_yesterday").delete()
        session.query(DagRun).filter_by(dag_id="dag_c", run_id="dag_c_run_on_hour_ago").delete()
        session.commit()


@pytest.mark.integration
def test_delete_unused_dbt_cache_deletes_a_week_ago_cache(vars_session):
    assert vars_session.query(Variable).filter_by(key="cosmos_cache__dag_a").first()
    assert delete_unused_dbt_cache(max_age_last_usage=timedelta(days=5), session=vars_session) == 1
    assert not vars_session.query(Variable).filter_by(key="cosmos_cache__dag_a").first()


@pytest.mark.integration
def test_delete_unused_dbt_cache_deletes_all_cache_five_minutes_ago(vars_session):
    assert vars_session.query(Variable).filter_by(key="cosmos_cache__dag_a").first()
    assert vars_session.query(Variable).filter_by(key="cosmos_cache__dag_b").first()
    assert vars_session.query(Variable).filter_by(key="cosmos_cache__dag_c__task_group_1").first()
    assert delete_unused_dbt_cache(max_age_last_usage=timedelta(minutes=5), session=vars_session) == 3
    assert not vars_session.query(Variable).filter_by(key="cosmos_cache__dag_a").first()
    assert not vars_session.query(Variable).filter_by(key="cosmos_cache__dag_b").first()
    assert not vars_session.query(Variable).filter_by(key="cosmos_cache__dag_c__task_group_1").first()


@pytest.mark.parametrize(
    "enable_cache, enable_cache_profile, expected_result",
    [(True, True, True), (True, False, False), (False, True, False), (False, False, False)],
)
def test_is_profile_cache_enabled(enable_cache, enable_cache_profile, expected_result):
    with (
        patch("cosmos.cache.enable_cache", enable_cache),
        patch("cosmos.cache.enable_cache_profile", enable_cache_profile),
    ):
        assert is_profile_cache_enabled() == expected_result


def test_get_or_create_profile_cache_dir():
    # Create a temporary directory for cache_dir
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir_path = Path(temp_dir)

        # Test case 1: Directory does not exist, should create it
        with patch("cosmos.cache.cache_dir", temp_dir_path):
            profile_cache_dir = _get_or_create_profile_cache_dir()
            expected_dir = temp_dir_path / dbt_profile_cache_dir_name
            assert profile_cache_dir == expected_dir
            assert expected_dir.exists()

        # Test case 2: Directory already exists, should return existing path
        with patch("cosmos.cache.cache_dir", temp_dir_path):
            profile_cache_dir_again = _get_or_create_profile_cache_dir()
            expected_dir = temp_dir_path / dbt_profile_cache_dir_name
            assert profile_cache_dir_again == expected_dir
            assert expected_dir.exists()


def test_get_cached_profile_not_exists():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir)
        # Mock cache_dir to use the temporary directory
        with patch("cosmos.cache.cache_dir", temp_dir):
            # Create a dummy profile YAML file for version 'v1'
            version = "592906f650558ce1dadb75fcce84a2ec09e444441e6af6069f19204d59fe428b"
            result = get_cached_profile(version)
            assert result is None


def test_get_cached_profile():
    profile_content = """
        default:
          target: dev
          outputs:
            dev:
              type: postgres
              host: localhost
              user: myuser
              pass: mypassword
              dbname: mydatabase
        """
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir)
        with patch("cosmos.cache.cache_dir", temp_dir):
            # Setup DBT profile
            version = "592906f650558ce1dadb75fcce84a2ec09e444441e6af6069f19204d59fe428b"
            create_cache_profile(version, profile_content)

            expected_yml_path = temp_dir / dbt_profile_cache_dir_name / version / DEFAULT_PROFILES_FILE_NAME
            result = get_cached_profile(version)
            assert result == expected_yml_path


def test_create_cache_profile():
    version = "592906f650558ce1dadb75fcce84a2ec09e444441e6af6069f19204d59fe428b"
    profile_content = """
    default:
      target: dev
      outputs:
        dev:
          type: postgres
          host: localhost
          user: myuser
          pass: mypassword
          dbname: mydatabase
    """

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir)
        with patch("cosmos.cache.cache_dir", temp_dir):
            profile_yml_path = create_cache_profile(version, profile_content)

            expected_dir = temp_dir / dbt_profile_cache_dir_name / version
            expected_path = expected_dir / DEFAULT_PROFILES_FILE_NAME

            # Check if the directory and file were created
            assert expected_dir.exists()
            assert expected_path.exists()

            # Check content of the created file
            assert expected_path.read_text() == profile_content
            assert profile_yml_path == expected_path


@patch("pathlib.Path.is_file")
def test_cache_package_lockfile_enabled(mock_path_is_file):
    # Mocking the return value of Path.is_file()
    mock_path_is_file.return_value = True

    # Test case where lockfile exists
    project_dir = Path("/path/to/your/project")
    result = is_cache_package_lockfile_enabled(project_dir)
    assert result is True

    # Test case where lockfile doesn't exist
    mock_path_is_file.return_value = False
    result = is_cache_package_lockfile_enabled(project_dir)
    assert result is False


@pytest.fixture
def mock_package_lockfile():
    # Create a temporary YAML file with test data
    yaml_data = """
    packages:
      - package: dbt-labs/dbt_utils
        version: 1.1.1
    sha1_hash: a158c48c59c2bb7d729d2a4e215aabe5bb4f3353
    """
    tmp_file = Path("test_package-lock.yml")
    with open(tmp_file, "w") as file:
        file.write(yaml_data)
    yield tmp_file
    # Clean up: delete the temporary file after the test
    tmp_file.unlink()


def test_get_sha1_hash():
    profile_lock_content = """
    packages:
      - package: dbt-labs/dbt_utils
        version: 1.1.1
    sha1_hash: a158c48c59c2bb7d729d2a4e215aabe5bb4f3353
    """
    tmp_file = Path("package-lock.yml")
    with open(tmp_file, "w") as file:
        file.write(profile_lock_content)

    sha1_hash = _get_sha1_hash(tmp_file)
    assert sha1_hash == "a158c48c59c2bb7d729d2a4e215aabe5bb4f3353"
    tmp_file.unlink()


def _test_tmp_dir(dir_name: str):
    # Create a temporary directory for cache_dir
    with tempfile.TemporaryDirectory() as temp_dir:
        cache_dir = Path(temp_dir) / "test_cache"
        cache_dir.mkdir()
        return cache_dir


@patch("cosmos.cache.cache_dir")
@patch("cosmos.cache._get_sha1_hash")
def test_get_latest_cached_package_lockfile_with_cache(mock_get_sha, cache_dir):
    # Create a fake cached lockfile
    project_dir = _test_tmp_dir("test_project")
    cache_dir.return_value = _test_tmp_dir("test_cache")
    cache_identifier = project_dir.name
    cached_profile_lockfile = cache_dir / cache_identifier / "package-lock.yml"
    cached_profile_lockfile.parent.mkdir(parents=True, exist_ok=True)
    cached_profile_lockfile.touch()

    # Test case where there is a cached file
    result = _get_latest_cached_package_lockfile(project_dir)
    assert result == cached_profile_lockfile
    assert cached_profile_lockfile.exists()


@patch("cosmos.cache._get_sha1_hash")
def test_get_latest_cached_lockfile_with_no_cache(mock_get_sha):
    project_dir = _test_tmp_dir("test_project")
    project_package_lockfile = project_dir / "package-lock.yml"
    project_package_lockfile.parent.mkdir(parents=True, exist_ok=True)
    project_package_lockfile.touch()

    # Test case where there is a cached file
    result = _get_latest_cached_package_lockfile(project_dir)
    assert result.exists()


@patch("cosmos.cache.settings_remote_cache_dir", new=None)
def test_remote_cache_path_initialization_no_remote_cache_dir():
    configured_remote_cache_dir = _configure_remote_cache_dir()
    assert configured_remote_cache_dir is None


@patch("cosmos.cache.settings_remote_cache_dir", new="s3://some-bucket/cache")
@patch("airflow.io.path.ObjectStoragePath")
def test_remote_cache_path_initialization_path_available_default_connection(mock_object_storage_path):
    mock_cache_dir_path = MagicMock()
    mock_cache_dir_path.exists.return_value = True
    mock_object_storage_path.return_value = mock_cache_dir_path

    configured_remote_cache_dir = _configure_remote_cache_dir()
    mock_object_storage_path.assert_called_with("s3://some-bucket/cache", conn_id=_default_s3_conn)
    assert configured_remote_cache_dir == mock_cache_dir_path


@patch("cosmos.cache.settings_remote_cache_dir", new="s3://some-bucket/cache")
@patch("airflow.io.path.ObjectStoragePath")
def test_remote_cache_dir_initialization_path_not_exist_creates_path(mock_object_storage_path):
    mock_cache_dir_path = MagicMock()
    mock_cache_dir_path.exists.return_value = False
    mock_object_storage_path.return_value = mock_cache_dir_path

    _ = _configure_remote_cache_dir()
    mock_cache_dir_path.mkdir.assert_called_once_with(parents=True, exist_ok=True)


@patch("cosmos.cache.settings_remote_cache_dir", new="s3://some-bucket/cache")
@patch("cosmos.cache.remote_cache_dir_conn_id", new="my_conn_id")
@patch("airflow.io.path.ObjectStoragePath")
def test_remote_cache_path_initialization_with_conn_id(mock_object_storage_path):
    mock_cache_path = MagicMock()
    mock_cache_path.exists.return_value = True
    mock_object_storage_path.return_value = mock_cache_path

    configured_remote_cache_dir = _configure_remote_cache_dir()
    mock_object_storage_path.assert_called_with("s3://some-bucket/cache", conn_id="my_conn_id")
    assert configured_remote_cache_dir == mock_cache_path


def test_calculate_yaml_selectors_cache_current_version_equals():
    mock_create_dbt_folder_version_hash = MagicMock()
    mock_create_dbt_folder_version_hash.return_value = "dbt_project_hash_v1"
    selector_definitions = {
        "core_models": {
            "definition": {"method": "tag", "value": "core"},
            "description": "Select core business logic models (non-staging)",
            "name": "core_models",
        },
    }

    with patch("cosmos.cache._create_folder_version_hash", mock_create_dbt_folder_version_hash):
        result = _calculate_yaml_selectors_cache_current_version(
            "cosmos_cache__dag_a", Path("/path/to/project"), selector_definitions, ["yamlselectors_hash_v1"]
        )

        parts = result.split(",")

        assert len(parts) == 3

        assert parts[0] == "dbt_project_hash_v1"
        assert parts[1] == "d424de5f9a889bd3afee43a5012f1c65"
        assert parts[2] == "fbbaca69581c53891710fed3d53badcb"


def test_were_yaml_selectors_modified_true():
    previous_version = "dbt_project_hash_v1, yamlselectors_hash_v1, impl_hash_v1"
    current_version = "dbt_project_hash_v1, yamlselectors_hash_v2, impl_hash_v1"
    assert were_yaml_selectors_modified(previous_version, current_version) is True


def test_were_yaml_selectors_modified_false():
    previous_version = "dbt_project_hash_v1, yamlselectors_hash_v1, impl_hash_v1"
    current_version = "dbt_project_hash_v1, yamlselectors_hash_v1, impl_hash_v1"
    assert were_yaml_selectors_modified(previous_version, current_version) is False


def test_create_seed_checksum_key_is_bounded_prefixed_and_scoped():
    key = _create_seed_checksum_key("a" * 500, "seed.pkg." + "b" * 500)
    assert key.startswith(VAR_KEY_SEED_CHECKSUM_PREFIX)
    assert len(key) <= 250
    # Different DAG/task-group identifier or seed -> different key.
    assert key != _create_seed_checksum_key("other_dag", "seed.pkg.b" * 500)
    assert _create_seed_checksum_key("dag", "seed.pkg.a") != _create_seed_checksum_key("dag", "seed.pkg.b")
    # Stable across calls for the same inputs.
    assert _create_seed_checksum_key("dag", "seed.pkg.a") == _create_seed_checksum_key("dag", "seed.pkg.a")


@patch("cosmos.cache.Variable")
def test_get_cache_seed_checksum_returns_stored_value(mock_variable):
    mock_variable.get.return_value = "stored-checksum"
    assert get_cache_seed_checksum("my_dag", "seed.pkg.my_seed") == "stored-checksum"
    mock_variable.get.assert_called_once_with(_create_seed_checksum_key("my_dag", "seed.pkg.my_seed"), default_var=None)


@patch("cosmos.cache.Variable")
def test_get_cache_seed_checksum_swallows_backend_errors(mock_variable, caplog):
    from sqlalchemy.exc import SQLAlchemyError

    mock_variable.get.side_effect = SQLAlchemyError("db down")
    caplog.set_level(logging.WARNING)
    assert get_cache_seed_checksum("my_dag", "seed.pkg.my_seed") is None
    assert "Failed to read seed checksum" in caplog.text


@patch("cosmos.cache.Variable")
def test_store_cache_seed_checksum_persists_value(mock_variable):
    store_cache_seed_checksum("my_dag", "seed.pkg.my_seed", "new-checksum")
    mock_variable.set.assert_called_once_with(_create_seed_checksum_key("my_dag", "seed.pkg.my_seed"), "new-checksum")


@patch("cosmos.cache.Variable")
def test_store_cache_seed_checksum_swallows_backend_errors(mock_variable, caplog):
    from airflow.exceptions import AirflowException

    mock_variable.set.side_effect = AirflowException("cannot write")
    caplog.set_level(logging.WARNING)
    store_cache_seed_checksum("my_dag", "seed.pkg.my_seed", "new-checksum")  # must not raise
    assert "Failed to persist seed checksum" in caplog.text


def _make_cache_dir(base: Path, name: str, age: timedelta) -> Path:
    directory = base / name / "target"
    directory.mkdir(parents=True)
    (directory / "partial_parse.msgpack").write_text("x")
    old = (datetime.now(timezone.utc) - age).timestamp()
    for path in (directory / "partial_parse.msgpack", directory, directory.parent):
        os.utime(path, (old, old))
    return directory.parent


def _mock_session_with_runs(runs):
    session = MagicMock()
    session.execute.return_value.all.return_value = runs
    return session


def test_delete_unused_dbt_cache_dirs_deletes_only_old_entries(tmp_path):
    old = _make_cache_dir(tmp_path, "old_dag", timedelta(days=10))
    fresh = _make_cache_dir(tmp_path, "fresh_dag", timedelta(hours=1))

    with patch("cosmos.cache.cache_dir", tmp_path):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs([])) == 1

    assert not old.exists()
    assert fresh.exists()


def test_delete_unused_dbt_cache_dirs_keeps_entry_with_recent_dag_run(tmp_path):
    task_group = _make_cache_dir(tmp_path, "my___dag__tg", timedelta(days=10))
    unrelated = _make_cache_dir(tmp_path, "other", timedelta(days=10))
    recent = datetime.now(timezone.utc) - timedelta(hours=1)

    with patch("cosmos.cache.cache_dir", tmp_path):
        deleted = delete_unused_dbt_cache_dirs(
            timedelta(days=5), session=_mock_session_with_runs([("my.dag", recent, None, 0)])
        )

    assert deleted == 1
    assert task_group.exists()
    assert not unrelated.exists()


def _make_profile_version_dir(profile_dir: Path, name: str, age: timedelta) -> Path:
    version_dir = profile_dir / name
    version_dir.mkdir(parents=True)
    profile = version_dir / DEFAULT_PROFILES_FILE_NAME
    profile.write_text("x")
    old = (datetime.now(timezone.utc) - age).timestamp()
    for path in (profile, version_dir):
        os.utime(path, (old, old))
    return version_dir


def test_delete_unused_dbt_cache_dirs_deletes_old_profile_versions_but_not_profile_dir(tmp_path):
    profile_dir = tmp_path / dbt_profile_cache_dir_name
    old_version = _make_profile_version_dir(profile_dir, "abc", timedelta(days=10))
    new_version = _make_profile_version_dir(profile_dir, "def", timedelta(hours=1))
    # A recent run of a DAG named like the profile version does not apply to profile versions
    recent = datetime.now(timezone.utc) - timedelta(hours=1)
    with patch("cosmos.cache.cache_dir", tmp_path):
        session = _mock_session_with_runs([("abc", recent, None, 0)])
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=session) == 1

    assert profile_dir.exists()
    assert not old_version.exists()
    assert new_version.exists()


def test_delete_unused_dbt_cache_dirs_without_session_deletes_nothing(tmp_path):
    # Without the metadata database it is unknown whether a DAG is running
    old = _make_cache_dir(tmp_path, "old_dag", timedelta(days=10))

    with patch("cosmos.cache.cache_dir", tmp_path):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=None) == 0

    assert old.exists()


def test_delete_unused_dbt_cache_dirs_keeps_directories_with_files_not_written_by_cosmos(tmp_path):
    # e.g. cache_dir pointing to a shared location such as /tmp
    unrelated = tmp_path / "reports" / "2024"
    unrelated.mkdir(parents=True)
    old = (datetime.now(timezone.utc) - timedelta(days=10)).timestamp()
    (unrelated / "data.csv").write_text("x")
    mixed = _make_cache_dir(tmp_path, "mixed", timedelta(days=10))
    (mixed / "notes.txt").write_text("x")
    profile_dir = tmp_path / dbt_profile_cache_dir_name
    profile_version = _make_profile_version_dir(profile_dir, "abc", timedelta(days=10))
    (profile_version / "other.txt").write_text("x")
    for path in (
        unrelated / "data.csv",
        unrelated,
        unrelated.parent,
        mixed / "notes.txt",
        profile_version / "other.txt",
    ):
        os.utime(path, (old, old))

    with patch("cosmos.cache.cache_dir", tmp_path):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs([])) == 0

    assert (unrelated / "data.csv").exists()
    assert (mixed / "notes.txt").exists()
    assert (profile_version / "other.txt").exists()


def test_delete_unused_dbt_cache_dirs_dry_run_keeps_everything(tmp_path):
    old = _make_cache_dir(tmp_path, "old_dag", timedelta(days=10))

    with patch("cosmos.cache.cache_dir", tmp_path):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs([]), dry_run=True) == 1

    assert old.exists()


def test_delete_unused_dbt_cache_dirs_skips_entries_it_cannot_delete(tmp_path):
    old = _make_cache_dir(tmp_path, "old_dag", timedelta(days=10))

    with patch("cosmos.cache.cache_dir", tmp_path), patch("cosmos.cache.shutil.rmtree", side_effect=OSError("boom")):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs([])) == 0

    assert old.exists()


def test_delete_unused_dbt_cache_dirs_ignores_symlinks_and_files(tmp_path):
    # An old directory that looks like a Cosmos cache, so only the symlink check keeps it from being a candidate
    outside = _make_cache_dir(tmp_path, "outside", timedelta(days=10))
    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / "link").symlink_to(outside, target_is_directory=True)
    (cache / "file.txt").write_text("x")

    with patch("cosmos.cache.cache_dir", cache):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs([]), dry_run=True) == 0

    assert (outside / "target").exists()


def test_delete_unused_dbt_cache_dirs_missing_cache_dir(tmp_path):
    with patch("cosmos.cache.cache_dir", tmp_path / "missing"):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs([])) == 0


def test_delete_unused_dbt_cache_dirs_keeps_entry_of_running_dag_run(tmp_path):
    # A backfill started long ago but still running must keep its cache
    cache = _make_cache_dir(tmp_path, "backfill_dag", timedelta(days=10))
    started = datetime.now(timezone.utc) - timedelta(days=10)

    with patch("cosmos.cache.cache_dir", tmp_path):
        assert (
            delete_unused_dbt_cache_dirs(
                timedelta(days=5), session=_mock_session_with_runs([("backfill_dag", started, None, 1)])
            )
            == 0
        )

    assert cache.exists()


@pytest.mark.parametrize("reverse", [False, True])
def test_delete_unused_dbt_cache_dirs_dag_ids_with_same_identifier_keep_newest_run(tmp_path, reverse):
    cache = _make_cache_dir(tmp_path, "my___dag", timedelta(days=10))
    old = datetime.now(timezone.utc) - timedelta(days=30)
    recent = datetime.now(timezone.utc) - timedelta(hours=1)
    rows = [("my.dag", recent, None, 0), ("my___dag", old, None, 0)]
    if reverse:
        rows.reverse()

    with patch("cosmos.cache.cache_dir", tmp_path):
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs(rows)) == 0

    assert cache.exists()


def test_get_cached_profile_refreshes_modification_time(tmp_path):
    with patch("cosmos.cache.cache_dir", tmp_path):
        profile = create_cache_profile("v1", "content")
        old = (datetime.now(timezone.utc) - timedelta(days=10)).timestamp()
        os.utime(profile, (old, old))
        os.utime(profile.parent, (old, old))

        assert get_cached_profile("v1") == profile

    assert profile.stat().st_mtime > old + 86400
    assert profile.parent.stat().st_mtime > old + 86400


@pytest.mark.integration
def test_delete_unused_dbt_cache_dirs_with_airflow_metadata_database(vars_session, tmp_path):
    # Runs the real query against the metadata database, which mocks cannot validate across Airflow versions
    old_a = _make_cache_dir(tmp_path, "dag_a", timedelta(days=10))
    old_b = _make_cache_dir(tmp_path, "dag_b", timedelta(days=10))
    old_c = _make_cache_dir(tmp_path, "dag_c__task_group_1", timedelta(days=10))
    unrelated = _make_cache_dir(tmp_path, "unrelated", timedelta(days=10))
    # Airflow sets end_date to "now" when a finished DagRun is created, so set the real activity dates
    now = datetime.now(timezone.utc)
    for dag_id, age in (("dag_a", timedelta(days=7)), ("dag_b", timedelta(days=1))):
        vars_session.query(DagRun).filter_by(dag_id=dag_id).update({"start_date": now - age, "end_date": now - age})
    vars_session.commit()

    with patch("cosmos.cache.cache_dir", tmp_path):
        deleted = delete_unused_dbt_cache_dirs(timedelta(days=5), session=vars_session)

    assert not old_a.exists()  # dag_a last ran a week ago
    assert old_b.exists()  # dag_b ran yesterday
    assert old_c.exists()  # dag_c ran an hour ago
    assert not unrelated.exists()
    assert deleted == 2


def test_delete_unused_dbt_cache_dirs_dag_named_like_profile_dir_keeps_cache_while_active(tmp_path):
    cache = _make_cache_dir(tmp_path, dbt_profile_cache_dir_name, timedelta(days=10))
    running = datetime.now(timezone.utc) - timedelta(days=10)

    with patch("cosmos.cache.cache_dir", tmp_path):
        session = _mock_session_with_runs([(dbt_profile_cache_dir_name, running, None, 1)])
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=session) == 0
        assert cache.exists()

        # Once the DAG is idle, its cache is deleted like any other
        assert delete_unused_dbt_cache_dirs(timedelta(days=5), session=_mock_session_with_runs([])) == 1
    assert not cache.exists()


def test_get_latest_cached_package_lockfile_refreshes_modification_time(tmp_path):
    project_dir = tmp_path / "my_project"
    project_dir.mkdir()
    (project_dir / "package-lock.yml").write_text("packages: []")
    cache = tmp_path / "cache"

    with patch("cosmos.cache.cache_dir", cache):
        cached = _get_latest_cached_package_lockfile(project_dir)  # miss: creates the cache
        old = (datetime.now(timezone.utc) - timedelta(days=10)).timestamp()
        os.utime(cached, (old, old))
        os.utime(cached.parent, (old, old))

        assert _get_latest_cached_package_lockfile(project_dir) == cached  # hit

    assert cached.stat().st_mtime > old + 86400
    assert cached.parent.stat().st_mtime > old + 86400
