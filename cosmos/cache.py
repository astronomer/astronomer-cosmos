from __future__ import annotations

import contextlib
import errno
import functools
import hashlib
import json
import os
import shutil
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import msgpack
import yaml
from airflow.exceptions import AirflowException
from airflow.models import DagRun, Variable

try:
    from airflow.sdk import DAG
except ImportError:
    from airflow.models.dag import DAG  # type: ignore[assignment]
from airflow.utils.session import provide_session
from airflow.utils.state import DagRunState
from sqlalchemy import case, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from cosmos import settings
from cosmos.fs import safe_copy

if TYPE_CHECKING:
    try:
        # Airflow 3 onwards
        from airflow.sdk import ObjectStoragePath
        from airflow.utils.task_group import TaskGroup
    except ImportError:
        from airflow.io.path import ObjectStoragePath
        from airflow.utils.task_group import TaskGroup

from cosmos.constants import (
    DBT_MANIFEST_FILE_NAME,
    DBT_TARGET_DIR_NAME,
    DEFAULT_PROFILES_FILE_NAME,
    FILE_SCHEME_AIRFLOW_DEFAULT_CONN_ID_MAP,
    PACKAGE_LOCKFILE_YML,
)
from cosmos.dbt.project import get_partial_parse_path
from cosmos.log import get_logger
from cosmos.settings import (
    cache_dir,
    dbt_profile_cache_dir_name,
    enable_cache,
    enable_cache_package_lockfile,
    enable_cache_profile,
    remote_cache_dir_conn_id,
)
from cosmos.settings import remote_cache_dir as settings_remote_cache_dir
from cosmos.versioning import _create_folder_version_hash

logger = get_logger(__name__)
VAR_KEY_CACHE_PREFIX = "cosmos_cache__"
# Seeds rendered with ``SeedRenderingBehavior.WHEN_SEED_CHANGES`` persist the last-run CSV checksum as an
# Airflow Variable, scoped per ``DbtDag``/``DbtTaskGroup`` and seed, so the same seed rendered in different
# DAGs tracks its state independently (a DAG never wrongly skips a seed because a different DAG ran it).
VAR_KEY_SEED_CHECKSUM_PREFIX = "cosmos_seed_checksum__"


def _configure_remote_cache_dir() -> Path | ObjectStoragePath | None:
    """Configure the remote cache dir if it is provided."""
    if not settings_remote_cache_dir:
        return None

    _configured_cache_dir: Path | ObjectStoragePath | None = None

    cache_dir_str = str(settings_remote_cache_dir)

    remote_cache_conn_id = remote_cache_dir_conn_id
    if not remote_cache_conn_id:
        cache_dir_schema = cache_dir_str.split("://")[0]
        remote_cache_conn_id = FILE_SCHEME_AIRFLOW_DEFAULT_CONN_ID_MAP.get(cache_dir_schema, None)
    if remote_cache_conn_id is None:
        return _configured_cache_dir

    try:
        from airflow.sdk import ObjectStoragePath
    except ImportError:
        from airflow.io.path import ObjectStoragePath

    _configured_cache_dir = ObjectStoragePath(cache_dir_str, conn_id=remote_cache_conn_id)

    if not _configured_cache_dir.exists():
        # TODO: Check if we should raise an error instead in case the provided path does not exist.
        _configured_cache_dir.mkdir(parents=True, exist_ok=True)

        # raise CosmosValueError(
        #     f"remote_cache_path `{cache_dir_str}` does not exist or is not accessible using "
        #     f"remote_cache_conn_id `{remote_cache_conn_id}`"
        # )

    return _configured_cache_dir


def _get_airflow_metadata(dag: DAG, task_group: TaskGroup | None) -> dict[str, str | None]:
    dag_id = None
    task_group_id = None
    cosmos_type = "DbtDag"

    if task_group:
        if task_group.dag_id is not None:
            dag_id = task_group.dag_id
        if task_group.group_id is not None:
            task_group_id = task_group.group_id
            cosmos_type = "DbtTaskGroup"
    else:
        dag_id = dag.dag_id

    return {"cosmos_type": cosmos_type, "dag_id": dag_id, "task_group_id": task_group_id}


# It was considered to create a cache identifier based on the dbt project path, as opposed
# to where it is used in Airflow. However, we could have concurrency issues if the same
# dbt cached directory was being used by different dbt task groups or DAGs within the same
# node. For this reason, as a starting point, the cache is identified by where it is used.
# This can be reviewed in the future.
def _create_cache_identifier(dag: DAG, task_group: TaskGroup | None) -> str:
    """
    Given a DAG name and a (optional) task_group_name, create the identifier for caching.

    :param dag_name: Name of the Cosmos DbtDag being cached
    :param task_group_name: (optional) Name of the Cosmos DbtTaskGroup being cached
    :return: Unique identifier representing the cache
    """
    metadata = _get_airflow_metadata(dag, task_group)
    cache_identifiers_list = []
    dag_id = metadata.get("dag_id")
    task_group_id = metadata.get("task_group_id")

    if dag_id:
        cache_identifiers_list.append(dag_id.replace(".", "___"))
    if task_group_id:
        cache_identifiers_list.append(task_group_id.replace(".", "__"))

    return "__".join(cache_identifiers_list)


def create_cache_key(cache_identifier: str) -> str:
    return f"{VAR_KEY_CACHE_PREFIX}{cache_identifier}"


def _create_seed_checksum_key(dag_task_group_identifier: str, unique_id: str) -> str:
    """Return a bounded, stable Airflow Variable key scoped to a DbtDag/DbtTaskGroup and seed.

    Airflow Variable keys are length-bounded (the ``variable.key`` column is commonly 250 chars), so we
    store the checksum under a fixed-length key: a readable prefix plus a stable hash of the full
    identifier, ensuring long DAG ids / nested task groups / package+resource names never overflow it.
    """
    digest = hashlib.md5(f"{dag_task_group_identifier}:{unique_id}".encode()).hexdigest()
    return f"{VAR_KEY_SEED_CHECKSUM_PREFIX}{digest}"


def get_cache_seed_checksum(dag_task_group_identifier: str, unique_id: str) -> str | None:
    """Return the seed's last persisted checksum, or ``None`` when none is stored or it cannot be read.

    Best-effort: change detection must never fail a seed task, so a missing value or a transient
    metadatabase/Variable backend error is logged and treated as "no stored checksum" (the seed runs).
    """
    key = _create_seed_checksum_key(dag_task_group_identifier, unique_id)
    try:
        checksum: str | None = Variable.get(key, default_var=None)
    except (AirflowException, SQLAlchemyError) as exc:
        logger.warning("Failed to read seed checksum from Variable `%s`: %s", key, exc)
        return None
    return checksum


def store_cache_seed_checksum(dag_task_group_identifier: str, unique_id: str, checksum: str) -> None:
    """Persist a seed's checksum after a successful run.

    Best-effort: a failure to store the checksum must never fail a seed that already loaded successfully,
    so storage errors are logged and swallowed rather than raised.
    """
    key = _create_seed_checksum_key(dag_task_group_identifier, unique_id)
    try:
        Variable.set(key, checksum)
    except (AirflowException, SQLAlchemyError) as exc:
        logger.warning("Failed to persist seed checksum under Variable `%s`: %s", key, exc)


def _obtain_cache_dir_path(cache_identifier: str, base_dir: Path = settings.cache_dir) -> Path:
    """
    Return a directory used to cache a specific Cosmos DbtDag or DbtTaskGroup. If the directory
    does not exist, create it.

    :param cache_identifier: Unique key used as a cache identifier
    :param base_dir: Root directory where cache will be stored
    :return: Path to directory used to cache this specific Cosmos DbtDag or DbtTaskGroup
    """
    cache_dir_path = base_dir / cache_identifier
    tmp_target_dir = cache_dir_path / DBT_TARGET_DIR_NAME
    tmp_target_dir.mkdir(parents=True, exist_ok=True)
    return cache_dir_path


def _get_timestamp(path: Path) -> float:
    """
    Return the timestamp of a path or 0, if it does not exist.

    :param path: Path to the file or directory of interest
    :return: File or directory timestamp
    """
    try:
        timestamp = path.stat().st_mtime
    except FileNotFoundError:
        timestamp = 0
    return timestamp


def _get_latest_partial_parse(dbt_project_path: Path, cache_dir: Path) -> Path | None:
    """
    Return the path to the latest partial parse file, if defined.

    :param dbt_project_path: Original dbt project path
    :param cache_dir: Path to the Cosmos project cache directory
    :return: Either return the Path to the latest partial parse file, or None.
    """
    project_partial_parse_path = get_partial_parse_path(dbt_project_path)
    cosmos_cached_partial_parse_filepath = get_partial_parse_path(cache_dir)

    age_project_partial_parse = _get_timestamp(project_partial_parse_path)
    age_cosmos_cached_partial_parse_filepath = _get_timestamp(cosmos_cached_partial_parse_filepath)

    if age_project_partial_parse and age_cosmos_cached_partial_parse_filepath:
        if age_project_partial_parse > age_cosmos_cached_partial_parse_filepath:
            return project_partial_parse_path
        else:
            return cosmos_cached_partial_parse_filepath
    elif age_project_partial_parse:
        return project_partial_parse_path
    elif age_cosmos_cached_partial_parse_filepath:
        return cosmos_cached_partial_parse_filepath

    return None


def _update_partial_parse_cache(latest_partial_parse_filepath: Path, cache_dir: Path) -> None:
    """
    Update the cache to have the latest partial parse file contents.

    :param latest_partial_parse_filepath: Path to the most up-to-date partial parse file
    :param cache_dir: Path to the Cosmos project cache directory
    """
    cache_path = get_partial_parse_path(cache_dir)
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = cache_path.parent / DBT_MANIFEST_FILE_NAME
    latest_manifest_filepath = latest_partial_parse_filepath.parent / DBT_MANIFEST_FILE_NAME

    # Use safe_copy (atomic temp-file + rename) so concurrent readers of these cache files
    # never observe a partially-written state. The shared cache_dir is typically read by
    # parallel DbtLocalBaseOperator tasks (one task often runs while another is writing
    # the cache back); a non-atomic copyfile can leave the destination half-written and
    # cause msgpack to fail when the next task tries to load it (see #971/#972).
    safe_copy(latest_partial_parse_filepath, cache_path)
    safe_copy(latest_manifest_filepath, manifest_path)


def patch_partial_parse_content(partial_parse_filepath: Path, project_path: Path) -> bool:
    """
    Update, if needed, the root_path references in partial_parse.msgpack to an existing project directory.
    This is necessary because an issue is observed where on specific earlier versions of dbt-core like 1.5.4 and 1.6.5,
    the commands fail to locate project files as they are pointed to a stale directory by the root_path in the partial
    parse file.

    This issue was not observed on recent versions of dbt-core 1.5.8, 1.6.6, 1.7.0 and 1.8.0 as tested on.
    It is suspected that PR dbt-labs/dbt-core#8762 is likely the fix and the fix appears to be backported to later
    version releases of 1.5.x and 1.6.x. However, the below modification is applied to ensure that the root_path is
    correctly set to the needed project directory and the feature is compatible across all dbt-core versions.

    :param partial_parse_filepath: Path to the most up-to-date partial parse file
    :param project_path: Path to the target dbt project directory
    """
    should_patch_partial_parse_content = False

    try:
        with partial_parse_filepath.open("rb") as f:
            # Issue reported: https://github.com/astronomer/astronomer-cosmos/issues/971
            # it may be due a race condition of multiple processes trying to read/write this file
            data = msgpack.unpack(f)
    except ValueError as e:
        logger.info("Unable to patch the partial_parse.msgpack file due to %r", e)
    else:
        for node in data["nodes"].values():
            expected_filepath = node.get("root_path")
            if expected_filepath is None:
                continue
            elif expected_filepath and not Path(expected_filepath).exists():
                node["root_path"] = str(project_path)
                should_patch_partial_parse_content = True
            else:
                break
        if should_patch_partial_parse_content:
            with partial_parse_filepath.open("wb") as f:
                packed = msgpack.packb(data)
                f.write(packed)
    return should_patch_partial_parse_content


def _copy_partial_parse_to_project(partial_parse_filepath: Path, project_path: Path) -> None:
    """
    Update target dbt project directory to have the latest partial parse file contents.

    :param partial_parse_filepath: Path to the most up-to-date partial parse file
    :param project_path: Path to the target dbt project directory
    """
    target_partial_parse_file = get_partial_parse_path(project_path)
    tmp_target_dir = project_path / DBT_TARGET_DIR_NAME
    tmp_target_dir.mkdir(exist_ok=True)

    source_manifest_filepath = partial_parse_filepath.parent / DBT_MANIFEST_FILE_NAME
    target_manifest_filepath = target_partial_parse_file.parent / DBT_MANIFEST_FILE_NAME

    try:
        safe_copy(partial_parse_filepath, target_partial_parse_file)

        patch_partial_parse_content(target_partial_parse_file, project_path)

        if source_manifest_filepath.exists():
            safe_copy(source_manifest_filepath, target_manifest_filepath)
    except OSError as err:
        # Best-effort: never fail the task over the partial parse cache — fall back to a full dbt parse.
        # ESTALE means a concurrent task replaced the cache mid-copy on a shared filesystem (NFS/EFS,
        # see #2867): transient, so info; other OSErrors likely persist, so warning.
        # Remove the possibly half-written msgpack, but leave the manifest — it may be the user's,
        # copied earlier by ``_clone_project``. Suppress cleanup errors so they cannot mask ``err``.
        with contextlib.suppress(OSError):
            target_partial_parse_file.unlink(missing_ok=True)
        # ``errno.ESTALE`` is not defined on every platform.
        estale = getattr(errno, "ESTALE", None)
        if estale is not None and getattr(err, "errno", None) == estale:
            logger.info("Partial parse cache was replaced concurrently (%r); falling back to a full dbt parse", err)
        else:
            logger.warning("Skipping partial parse due to %r; falling back to a full dbt parse", err)


def _calculate_yaml_selectors_cache_current_version(
    cache_identifier: str,
    project_dir: Path,
    selector_definitions: dict[str, dict[str, Any]],
    cache_key: list[str],
) -> str:
    """
    Taking into account the project directory contents and the selectors definitions, calculate the
    hash that represents the "dbt selectors" version - to be used to decide if the cache should be refreshed or not.

    :param cache_identifier: str - Unique identifier of the cache (may include DbtDag or DbtTaskGroup information)
    :param project_dir: Path - Path to the target dbt project directory
    :param selector_definitions: dict[str, dict[str, Any]] - Dictionary containing the selectors definitions from the manifest
    :param cache_key: list[str] - List of strings used as part of the cache key hash calculation
    :return: str - Combined hash string of project, selectors, and cache_key (comma-separated)
    """

    start_time = time.perf_counter()

    # Combined value for when the dbt project directory files were last modified
    # This is fast (e.g. 0.01s for jaffle shop, 0.135s for a 5k models dbt folder)
    dbt_project_hash = _create_folder_version_hash(project_dir)

    # Use JSON with sorted keys for deterministic hashing, resilient to dict ordering changes
    yaml_selector_hash = hashlib.md5(
        json.dumps(selector_definitions, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    cache_key_hash = hashlib.md5("".join(sorted(cache_key)).encode()).hexdigest()

    elapsed_time = time.perf_counter() - start_time
    logger.info(
        "Cosmos performance: time to calculate cache identifier %s for current version: %s",
        cache_identifier,
        elapsed_time,
    )
    return f"{dbt_project_hash},{yaml_selector_hash},{cache_key_hash}"


def _calculate_dbt_ls_cache_current_version(cache_identifier: str, project_dir: Path, cmd_args: list[str]) -> str:
    """
    Taking into account the project directory contents and the command arguments, calculate the
    hash that represents the "dbt ls" command version - to be used to decide if the cache should be refreshed or not.

    :param cache_identifier: Unique identifier of the cache (may include DbtDag or DbtTaskGroup information)
    :param project_path: Path to the target dbt project directory
    :param cmd_args: List containing the arguments passed to the dbt ls command that would affect its output
    """
    start_time = time.perf_counter()

    # Combined value for when the dbt project directory files were last modified
    # This is fast (e.g. 0.01s for jaffle shop, 0.135s for a 5k models dbt folder)
    dbt_project_hash = _create_folder_version_hash(project_dir)

    # The performance for the following will depend on the user's configuration
    hash_args = hashlib.md5("".join(cmd_args).encode()).hexdigest()

    elapsed_time = time.perf_counter() - start_time
    logger.info(
        "Cosmos performance: time to calculate cache identifier %s for current version: %s",
        cache_identifier,
        elapsed_time,
    )
    return f"{dbt_project_hash},{hash_args}"


@functools.lru_cache
def was_project_modified(previous_version: str, current_version: str) -> bool:
    """
    Given the cache version of a project and the latest version of the project,
    decides if the project was modified or not.
    """
    return previous_version != current_version


@functools.lru_cache
def were_yaml_selectors_modified(previous_version: str, current_version: str) -> bool:
    """
    Given the cache version of a project's selectors.yaml and the latest version
    of the project's selectors.yaml, decides if the selectors.yaml was modified or not.
    """
    return previous_version != current_version


@provide_session
def delete_unused_dbt_cache(
    max_age_last_usage: timedelta = timedelta(days=30), session: Session | None = None, cache_type: str = "cosmos"
) -> int:
    """
    Delete Cosmos cache stored in Airflow Variables based on the last execution of their associated DAGs.

    This function handles all types of Cosmos cache (dbt ls, YAML selectors, etc.) and is used by
    specific wrapper functions for backwards compatibility.

    :param max_age_last_usage: Delete cache for DAGs not run within this timeframe
    :param session: SQLAlchemy session for Airflow metadata database (automatically provided by @provide_session)
    :param cache_type: Type of cache being deleted, used in log messages (default: "cosmos")
    :return: Number of Airflow Variables deleted

    Example usage:

    There are three Cosmos cache Airflow Variables:
    1. ``cosmos_cache__basic_cosmos_dag``
    2. ``cosmos_cache__basic_cosmos_task_group__orders``
    3. ``cosmos_cache__basic_cosmos_task_group__customers``

    The first relates to the ``DbtDag`` ``basic_cosmos_dag`` and the two last ones relate to the DAG
    ``basic_cosmos_task_group`` that has two ``DbtTaskGroups``: ``orders`` and ``customers``.

    Let's assume the last DAG run of ``basic_cosmos_dag`` was a week ago and the last DAG run of
    ``basic_cosmos_task_group`` was an hour ago.

    To delete the cache related to ``DbtDags`` and ``DbtTaskGroup`` that were run more than 5 days ago:

    ..code: python
        >>> delete_unused_dbt_cache(max_age_last_usage=timedelta(days=5))
        INFO - Removing the cosmos cache cosmos_cache__basic_cosmos_dag

    To delete the cache related to ``DbtDags`` and ``DbtTaskGroup`` that were run more than 10 minutes ago:

    ..code: python
        >>> delete_unused_dbt_cache(max_age_last_usage=timedelta(minutes=10))
        INFO - Removing the cosmos cache cosmos_cache__basic_cosmos_dag
        INFO - Removing the cosmos cache cosmos_cache__basic_cosmos_task_group__orders
        INFO - Removing the cosmos cache cosmos_cache__basic_cosmos_task_group__customers

    To delete the cache related to ``DbtDags`` and ``DbtTaskGroup`` that were run more than 10 days ago:

    ..code: python
        >>> delete_unused_dbt_cache(max_age_last_usage=timedelta(days=10))

    In this last example, nothing is deleted.
    """
    if session is None:
        return 0

    logger.info("Delete the Cosmos cache stored in Airflow Variables that hasn't been used for %s", max_age_last_usage)
    cosmos_dags_ids = defaultdict(list)
    all_variables = session.scalars(select(Variable)).all()
    total_cosmos_variables = 0
    deleted_cosmos_variables = 0

    # Identify Cosmos-related cache in Airflow variables
    for var in all_variables:
        if var.key.startswith(VAR_KEY_CACHE_PREFIX):
            var_value = json.loads(var.val)
            cosmos_dags_ids[var_value["dag_id"]].append(var.key)
            total_cosmos_variables += 1

    # Delete DAGs that have not been run in the last X time
    for dag_id, vars_keys in cosmos_dags_ids.items():
        last_dag_run = (
            session.query(DagRun)
            .filter(
                DagRun.dag_id == dag_id,
            )
            .order_by(DagRun.execution_date.desc())
            .first()
        )
        if last_dag_run and last_dag_run.execution_date < (datetime.now(timezone.utc) - max_age_last_usage):
            for var_key in vars_keys:
                logger.info("Removing the %s cache %s", cache_type, var_key)
                Variable.delete(var_key)
                deleted_cosmos_variables += 1

    logger.info(
        "Deleted %s/%s Airflow Variables used to store Cosmos cache.",
        deleted_cosmos_variables,
        total_cosmos_variables,
    )
    return deleted_cosmos_variables


# TODO: Add integration tests once remote cache is supported in the CI pipeline
@provide_session
def delete_unused_dbt_remote_cache_files(  # pragma: no cover
    max_age_last_usage: timedelta = timedelta(days=30), session: Session | None = None, cache_type: str = "cosmos"
) -> int:
    """
    Delete Cosmos cache stored in remote storage based on the last execution of their associated DAGs.

    This function handles all types of Cosmos cache (dbt ls, YAML selectors, etc.) stored in remote
    storage and is used by specific wrapper functions for backwards compatibility.

    :param max_age_last_usage: Delete cache for DAGs not run within this timeframe
    :param session: SQLAlchemy session for Airflow metadata database (automatically provided by @provide_session)
    :param cache_type: Type of cache being deleted, used in log messages (default: "cosmos")
    :return: Number of remote cache files deleted
    """
    if session is None:
        return 0

    logger.info("Delete the Cosmos cache stored remotely that hasn't been used for %s", max_age_last_usage)
    cosmos_dags_ids_remote_cache_files = defaultdict(list)

    configured_remote_cache_dir = _configure_remote_cache_dir()
    if not configured_remote_cache_dir:
        logger.info(
            "No remote cache directory configured. Skipping the deletion of the %s cache files in remote storage.",
            cache_type,
        )
        return 0

    dirs = [obj for obj in configured_remote_cache_dir.iterdir() if obj.is_dir()]
    files = [f for label in dirs for f in label.iterdir() if f.is_file()]

    total_cosmos_remote_cache_files = 0
    for file in files:
        prefix_path = (configured_remote_cache_dir / VAR_KEY_CACHE_PREFIX).as_uri()
        if file.as_uri().startswith(prefix_path):
            with file.open("r") as fp:
                cache_dict = json.load(fp)
            cosmos_dags_ids_remote_cache_files[cache_dict["dag_id"]].append(file)
            total_cosmos_remote_cache_files += 1

    deleted_cosmos_remote_cache_files = 0

    for dag_id, files in cosmos_dags_ids_remote_cache_files.items():
        last_dag_run = (
            session.query(DagRun)
            .filter(
                DagRun.dag_id == dag_id,
            )
            .order_by(DagRun.execution_date.desc())
            .first()
        )
        if last_dag_run and last_dag_run.execution_date < (datetime.now(timezone.utc) - max_age_last_usage):
            for file in files:
                logger.info("Removing the %s cache remote file %s", cache_type, file)
                file.unlink()
                deleted_cosmos_remote_cache_files += 1
    logger.info(
        "Deleted %s/%s %s cache files in remote storage.",
        deleted_cosmos_remote_cache_files,
        total_cosmos_remote_cache_files,
        cache_type,
    )

    return deleted_cosmos_remote_cache_files


@provide_session
def delete_unused_dbt_ls_cache(
    max_age_last_usage: timedelta = timedelta(days=30), session: Session | None = None
) -> int:
    """
    Delete all Cosmos cache stored in Airflow Variables (dbt ls, YAML selectors, etc.).

    This function is maintained for backwards compatibility and API stability. It has identical behavior
    to delete_unused_dbt_cache() and deletes all types of Cosmos cache, not just dbt ls cache.

    :param max_age_last_usage: Delete cache for DAGs not run within this timeframe
    :param session: SQLAlchemy session for Airflow metadata database (automatically provided by @provide_session)
    :return: Number of Airflow Variables deleted
    """
    return delete_unused_dbt_cache(max_age_last_usage, session, cache_type="dbt ls")


@provide_session
def delete_unused_dbt_ls_remote_cache_files(  # pragma: no cover
    max_age_last_usage: timedelta = timedelta(days=30), session: Session | None = None
) -> int:
    """
    Delete all Cosmos cache stored in remote storage (dbt ls, YAML selectors, etc.).

    This function is maintained for backwards compatibility and API stability. It has identical behavior
    to delete_unused_dbt_remote_cache_files() and deletes all types of Cosmos cache, not just dbt ls cache.

    :param max_age_last_usage: Delete cache for DAGs not run within this timeframe
    :param session: SQLAlchemy session for Airflow metadata database (automatically provided by @provide_session)
    :return: Number of remote cache files deleted
    """
    return delete_unused_dbt_remote_cache_files(max_age_last_usage, session, cache_type="dbt ls")


@provide_session
def delete_unused_dbt_yaml_selectors_cache(
    max_age_last_usage: timedelta = timedelta(days=30), session: Session | None = None
) -> int:
    """
    Delete all Cosmos cache stored in Airflow Variables (dbt ls, YAML selectors, etc.).

    This function is maintained for backwards compatibility and API stability. It has identical behavior
    to delete_unused_dbt_cache() and deletes all types of Cosmos cache, not just YAML selectors cache.

    :param max_age_last_usage: Delete cache for DAGs not run within this timeframe
    :param session: SQLAlchemy session for Airflow metadata database (automatically provided by @provide_session)
    :return: Number of Airflow Variables deleted
    """
    return delete_unused_dbt_cache(max_age_last_usage, session, cache_type="dbt yaml selectors")


@provide_session
def delete_unused_dbt_yaml_selectors_remote_cache_files(  # pragma: no cover
    max_age_last_usage: timedelta = timedelta(days=30), session: Session | None = None
) -> int:
    """
    Delete all Cosmos cache stored in remote storage (dbt ls, YAML selectors, etc.).

    This function is maintained for backwards compatibility and API stability. It has identical behavior
    to delete_unused_dbt_remote_cache_files() and deletes all types of Cosmos cache, not just YAML selectors cache.

    :param max_age_last_usage: Delete cache for DAGs not run within this timeframe
    :param session: SQLAlchemy session for Airflow metadata database (automatically provided by @provide_session)
    :return: Number of remote cache files deleted
    """
    return delete_unused_dbt_remote_cache_files(max_age_last_usage, session, cache_type="dbt yaml selectors")


def _get_latest_mtime(path: Path) -> float:
    """
    Return the most recent modification time among a directory and everything inside it.

    :param path: Directory (or file) of interest
    :return: Latest ``st_mtime``, or 0 if the path cannot be read
    """
    latest = _get_timestamp(path)
    if path.is_dir():
        for child in path.rglob("*"):
            try:
                latest = max(latest, child.lstat().st_mtime)
            except OSError:
                continue
    return latest


def _get_last_run_per_cache_identifier(session: Session) -> dict[str, datetime]:
    """
    Map each Cosmos cache identifier to the date of the latest run of its DAG.

    The identifier cannot be reversed to a ``dag_id`` (``.`` and ``_`` are ambiguous), so it is
    computed from every ``dag_id`` that has runs, as ``_create_cache_identifier`` does.
    """
    # Actual run activity is used, not the logical/execution date, which identifies the data interval:
    # a backfill running today for last year's interval must still protect its cache.
    active = case((DagRun.state.in_([DagRunState.RUNNING, DagRunState.QUEUED]), 1), else_=0)
    rows = session.execute(
        select(DagRun.dag_id, func.max(DagRun.start_date), func.max(DagRun.end_date), func.max(active)).group_by(
            DagRun.dag_id
        )
    ).all()
    now = datetime.now(timezone.utc)
    last_runs: dict[str, datetime] = {}
    for dag_id, last_start, last_end, is_active in rows:
        dates = [d if d.tzinfo else d.replace(tzinfo=timezone.utc) for d in (last_start, last_end) if d is not None]
        if is_active:
            dates.append(now)
        if not dates:
            continue
        identifier = dag_id.replace(".", "___")
        # Different DAG ids can normalize to the same identifier (``my.dag`` and ``my___dag``): keep the newest
        last_runs[identifier] = max([*dates, last_runs[identifier]] if identifier in last_runs else dates)
    return last_runs


def _was_dag_run_recently(identifier: str, last_runs: dict[str, datetime], threshold: datetime) -> bool:
    """
    Return True if any DAG that could own the cache directory ``identifier`` ran after ``threshold``.

    A directory is named ``<dag_id>`` or ``<dag_id>__<task_group_id>``. Since this is ambiguous, every DAG
    whose identifier equals the name or is a ``__``-separated prefix of it is considered, to err on keeping cache.
    """
    for dag_identifier, last_run in last_runs.items():
        if (identifier == dag_identifier or identifier.startswith(dag_identifier + "__")) and last_run >= threshold:
            return True
    return False


def _contains_only_cosmos_files(directory: Path, allowed_names: set[str]) -> bool:
    """
    Return True if ``directory`` is not empty and only holds entries Cosmos writes, as named in ``allowed_names``.

    This protects unrelated data when ``cache_dir`` points to a shared location (e.g. ``/tmp``).
    """
    try:
        entries = list(directory.iterdir())
    except OSError:
        return False
    return bool(entries) and all(entry.name in allowed_names and not entry.is_symlink() for entry in entries)


def _list_disk_cache_candidates() -> list[tuple[Path, bool]]:
    """
    List the directories inside ``cache_dir`` that are eligible for deletion.

    Symlinks and files are ignored, and so are directories holding anything Cosmos does not write: only
    ``target/`` and ``package-lock.yml`` for a DAG/project directory, and ``profiles.yml`` for a profile version.
    The profile cache directory is not a candidate itself, only the profile version directories inside it,
    unless a DAG named like it stores its cache there.

    :return: Tuples of (path, is_profile_version_dir)
    """
    project_names = {DBT_TARGET_DIR_NAME, PACKAGE_LOCKFILE_YML}
    profile_names = {DEFAULT_PROFILES_FILE_NAME}
    candidates: list[tuple[Path, bool]] = []
    for entry in cache_dir.iterdir():
        if entry.is_symlink() or not entry.is_dir():
            continue
        if entry.name != dbt_profile_cache_dir_name or (entry / DBT_TARGET_DIR_NAME).is_dir():
            # A DAG whose id equals the profile directory name stores its partial parse cache in it too:
            # treat the whole directory as that DAG's cache, so its activity is checked
            if _contains_only_cosmos_files(entry, project_names):
                candidates.append((entry, False))
        else:
            candidates.extend(
                (version_dir, True)
                for version_dir in entry.iterdir()
                if not version_dir.is_symlink()
                and version_dir.is_dir()
                and _contains_only_cosmos_files(version_dir, profile_names)
            )
    return candidates


@provide_session
def delete_unused_dbt_cache_dirs(
    max_age_last_usage: timedelta = timedelta(days=30),
    session: Session | None = None,
    dry_run: bool = False,
) -> int:
    """
    Delete Cosmos cache stored in the local disk (``[cosmos] cache_dir``) that has not been used recently.

    This covers the partial parse, manifest and package lockfile cache (one directory per DbtDag, DbtTaskGroup
    or dbt project) and the profile cache (one directory per profile version). The dbt ls and YAML selectors
    cache are stored in Airflow Variables or remote storage, so they are not affected, see
    ``delete_unused_dbt_ls_cache`` and ``delete_unused_dbt_ls_remote_cache_files``.

    A directory is deleted when nothing inside it was modified within ``max_age_last_usage`` and, if it belongs to
    a DAG that was run (as per the Airflow metadata database), that DAG was not run within that timeframe either.

    Only directories that hold nothing but files written by Cosmos (``target/`` and ``package-lock.yml``, or
    ``profiles.yml`` for a profile version) are deleted, so unrelated data is safe if ``cache_dir`` is shared.
    Nothing is deleted if there is no Airflow metadata database session.

    Only the disk of the node where this function runs is cleaned up.

    :param max_age_last_usage: Delete cache that has not been used within this timeframe
    :param session: SQLAlchemy session for Airflow metadata database (automatically provided by @provide_session)
    :param dry_run: If True, only log what would be deleted
    :return: Number of cache directories deleted (or that would be deleted, if ``dry_run``)
    """
    logger.info("Delete the Cosmos cache stored in %s that hasn't been used for %s", cache_dir, max_age_last_usage)
    if not cache_dir.is_dir():
        logger.info("Cosmos cache directory %s does not exist. Nothing to delete.", cache_dir)
        return 0

    if session is None:
        # Without the metadata database we cannot tell whether a DAG is running: delete nothing
        return 0

    threshold = datetime.now(timezone.utc) - max_age_last_usage
    last_runs = _get_last_run_per_cache_identifier(session)

    candidates = _list_disk_cache_candidates()

    deleted = 0
    for path, is_profile in candidates:
        if not path.is_dir():
            continue
        if _get_latest_mtime(path) >= threshold.timestamp():
            continue
        if not is_profile and _was_dag_run_recently(path.name, last_runs, threshold):
            continue
        if dry_run:
            logger.info("Would remove the Cosmos cache directory %s", path)
        else:
            logger.info("Removing the Cosmos cache directory %s", path)
            try:
                shutil.rmtree(path)
            except OSError as exc:
                logger.warning("Failed to remove the Cosmos cache directory %s: %s", path, exc)
                continue
        deleted += 1

    logger.info("Deleted %s/%s Cosmos cache directories in %s.", deleted, len(candidates), cache_dir)
    return deleted


def is_profile_cache_enabled() -> bool:
    """Return True if global and profile cache is enable"""
    return enable_cache and enable_cache_profile


def _get_or_create_profile_cache_dir() -> Path:
    """
    Get or create the directory path for caching DBT profiles.

    - Constructs the profile cache directory path based on cache_dir and dbt_profile_cache_dir.
    - Checks if the directory exists; if not, creates it
    - Return profile cache directory
    """
    profile_cache_dir = cache_dir / dbt_profile_cache_dir_name
    if not profile_cache_dir.exists():
        profile_cache_dir.mkdir(parents=True, exist_ok=True)
    return profile_cache_dir


def get_cached_profile(version: str) -> Path | None:
    """
    Retrieve the path to a cached DBT profile YML file if it exists for the given version.

    - Constructs the DBT profile YML Path based on version and profile cache directory
    - Checks if the profile YML exists
    - Return the profile YML Path
    """
    profile_yml_path = _get_or_create_profile_cache_dir() / version / DEFAULT_PROFILES_FILE_NAME
    if profile_yml_path.exists() and profile_yml_path.is_file():
        # Record the use, so the disk cleanup (delete_unused_dbt_cache_dirs) does not remove a profile in use
        with contextlib.suppress(OSError):
            os.utime(profile_yml_path.parent)
            os.utime(profile_yml_path)
        return profile_yml_path
    return None


def create_cache_profile(version: str, profile_content: str) -> Path:
    """
    Create a cached DBT profile YAML file with the provided content for the given version.

    - Constructs the path for profile YML  based on the version in the profile cache directory
    - Creates the profile directory if it does not exist
    - Writes the profile content to the profile YML file
    - Return the profile YML Path
    """
    profile_yml_dir = _get_or_create_profile_cache_dir() / version
    profile_yml_dir.mkdir(parents=True, exist_ok=True)
    profile_yml_path = profile_yml_dir / DEFAULT_PROFILES_FILE_NAME
    profile_yml_path.write_text(profile_content)
    return profile_yml_path


def is_cache_package_lockfile_enabled(project_dir: Path) -> bool:
    if not enable_cache_package_lockfile:
        return False
    package_lockfile = project_dir / PACKAGE_LOCKFILE_YML
    return package_lockfile.is_file()


def _get_sha1_hash(yaml_file: Path) -> str:
    """Read package-lock.yml file and return sha1_hash"""
    with open(yaml_file) as file:
        yaml_content = file.read()
    data = yaml.safe_load(yaml_content)
    sha1_hash: str = data.get("sha1_hash", "")
    return sha1_hash


def _get_latest_cached_package_lockfile(project_dir: Path) -> Path | None:
    """
    Retrieves the latest cached package-lock.yml for the specified project directory,
    or creates and caches it if not already cached and hashes match.
    """
    cache_identifier = project_dir.name
    package_lockfile = project_dir / PACKAGE_LOCKFILE_YML
    cached_package_lockfile = cache_dir / cache_identifier / PACKAGE_LOCKFILE_YML

    if cached_package_lockfile.exists() and cached_package_lockfile.is_file():
        project_sha1_hash = _get_sha1_hash(package_lockfile)
        cached_sha1_hash = _get_sha1_hash(cached_package_lockfile)
        if project_sha1_hash == cached_sha1_hash:
            # Record the use, so the disk cleanup (delete_unused_dbt_cache_dirs) does not remove a cache in use
            with contextlib.suppress(OSError):
                os.utime(cached_package_lockfile.parent)
                os.utime(cached_package_lockfile)
            return cached_package_lockfile
    cached_lockfile_dir = cache_dir / cache_identifier
    cached_lockfile_dir.mkdir(parents=True, exist_ok=True)
    safe_copy(package_lockfile, cached_package_lockfile)
    return cached_package_lockfile


def _copy_cached_package_lockfile_to_project(cached_package_lockfile: Path, project_dir: Path) -> None:
    """Copy the cached package-lock.yml to tmp project dir"""
    package_lockfile = project_dir / PACKAGE_LOCKFILE_YML
    safe_copy(cached_package_lockfile, package_lockfile)
