from __future__ import annotations

import json
import urllib.parse
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml
from jinja2.exceptions import TemplateError
from packaging.version import Version

from cosmos import settings
from cosmos.constants import _DATASET_EMITTING_RESOURCE_TYPES, AIRFLOW_VERSION
from cosmos.dbt.project import _resolve_profiles_yml_env_var
from cosmos.log import get_logger

if TYPE_CHECKING:
    from cosmos.config import ProfileConfig

    try:
        from airflow.sdk import DAG

        # Airflow 3.1 onwards
        from airflow.utils.task_group import TaskGroup
    except ImportError:
        from airflow import DAG  # type: ignore[assignment]
        from airflow.utils.task_group import TaskGroup

    try:
        from airflow.sdk import ObjectStoragePath
    except ImportError:
        from airflow.io.path import ObjectStoragePath

logger = get_logger(__name__)


def _resolve_snowflake_account(account: str) -> str:
    """Normalize a Snowflake account name, delegating to the OL helper when available."""
    try:
        from openlineage.common.provider.snowflake import fix_account_name

        return str(fix_account_name(account))
    except ImportError:
        return account


def _resolve_spark_namespace(profile: dict[str, Any]) -> str:
    """Derive the Spark namespace, matching OL's port-by-method logic."""
    host = profile.get("host", "localhost")
    if "port" in profile:
        port = profile["port"]
    elif profile.get("method") in ("http", "odbc"):
        port = 443
    elif profile.get("method") == "thrift":
        port = 10001
    else:
        port = 10000
    return f"spark://{host}:{port}"


def _resolve_glue_namespace(profile: dict[str, Any]) -> str:
    """Derive the AWS Glue namespace, matching OL's ARN logic.

    Returns an empty string when the account ID cannot be determined,
    which causes ``get_dataset_namespace`` to treat it as a failed resolution.
    """
    region = profile.get("region", "us-east-1")
    if "account_id" in profile and profile["account_id"]:
        return f"arn:aws:glue:{region}:{profile['account_id']}"
    role_arn = profile.get("role_arn")
    if isinstance(role_arn, str) and role_arn:
        parts = role_arn.split(":")
        if len(parts) > 4 and parts[4]:
            return f"arn:aws:glue:{region}:{parts[4]}"
    return ""


# Mapping of dbt adapter type to a callable that derives the OL-compatible dataset namespace
# from the profile dict. Each callable receives the profile dict and returns the namespace string.
#
# Only adapters supported by the OpenLineage dbt integration are included so that URIs produced
# by WATCHER mode match those from LOCAL mode (which delegates to the OL library).
#
# Source: https://openlineage.io/docs/spec/naming/
# Reference impl: openlineage.common.provider.dbt.processor.DbtArtifactProcessor.extract_namespace
_ADAPTER_NAMESPACE_RESOLVERS: dict[str, Any] = {
    "postgres": lambda p: f"postgres://{p.get('host', 'localhost')}:{p.get('port', 5432)}",
    "redshift": lambda p: f"redshift://{p.get('host', 'localhost')}:{p.get('port', 5439)}",
    "bigquery": lambda _: "bigquery",
    "snowflake": lambda p: f"snowflake://{_resolve_snowflake_account(p.get('account', ''))}",
    "databricks": lambda p: f"databricks://{p.get('host', '')}",
    "spark": _resolve_spark_namespace,
    "trino": lambda p: f"trino://{p.get('host', 'localhost')}:{p.get('port', 8080)}",
    "clickhouse": lambda p: f"clickhouse://{p.get('host', 'localhost')}:{p.get('port', 8123)}",
    "sqlserver": lambda p: f"mssql://{p.get('server', 'localhost')}:{p.get('port', 1433)}",
    "dremio": lambda p: f"dremio://{p.get('software_host', 'localhost')}:{p.get('port', 443)}",
    "athena": lambda p: f"awsathena://athena.{p.get('region_name', 'us-east-1')}.amazonaws.com",
    "glue": _resolve_glue_namespace,
    "duckdb": lambda p: f"duckdb://{p.get('path', '')}",
}


def get_dataset_alias_name(dag: DAG | None, task_group: TaskGroup | None, task_id: str) -> str:
    """
    Given the Airflow DAG, Airflow TaskGroup and the Airflow Task ID, return the name of the
    Airflow DatasetAlias associated to that task.
    """
    dag_id = None
    task_group_id = None

    if task_group:
        if task_group.dag_id is not None:
            dag_id = task_group.dag_id
        if task_group.group_id is not None:
            task_group_id = task_group.group_id
            task_group_id = task_group_id.split(".")[-1]
    elif dag:
        dag_id = dag.dag_id

    identifiers_list = []

    if dag_id:
        identifiers_list.append(dag_id)
    if task_group_id:
        identifiers_list.append(task_group_id)

    identifiers_list.append(task_id.split(".")[-1])

    return "__".join(identifiers_list)


def _render_profile_field(field: str, value: str) -> str:
    """Render one profiles.yml field, falling back to the raw value on unsupported Jinja.

    Every field gets the raw-value fallback so that one unrenderable field cannot
    abort derivation for the whole profile.  Validation of the final namespace
    string in ``get_dataset_namespace`` catches any residual problems (unrendered
    Jinja, empty components) in a single place.
    """
    try:
        return _resolve_profiles_yml_env_var(value)
    except TemplateError:
        logger.debug("Could not render Jinja in profiles.yml field '%s'; using the raw value", field, exc_info=True)
        return value


def _get_profile_dict(profile_config: ProfileConfig) -> tuple[str, dict[str, Any]]:
    """
    Extract the adapter type and profile dict from a ProfileConfig.

    Supports both profile_mapping and profiles_yml_filepath modes.

    :returns: Tuple of (adapter_type, profile_dict)
    """
    if profile_config.profile_mapping:
        adapter_type = profile_config.profile_mapping.dbt_profile_type
        profile_dict = profile_config.profile_mapping.profile
        return adapter_type, profile_dict

    if profile_config.profiles_yml_filepath:
        with open(profile_config.profiles_yml_filepath) as f:
            profiles = yaml.safe_load(f)
        target = profiles[profile_config.profile_name]["outputs"][profile_config.target_name]
        raw_adapter_type = target.get("type", "")
        adapter_type = (
            _render_profile_field("type", raw_adapter_type) if isinstance(raw_adapter_type, str) else raw_adapter_type
        )
        # dbt renders env_var() Jinja in profiles.yml; replicate that since we read the file directly.
        # Render per field so one unrenderable field cannot abort the whole profile (#2948).
        target = {
            key: (
                (adapter_type if key == "type" else _render_profile_field(key, value))
                if isinstance(value, str)
                else value
            )
            for key, value in target.items()
        }
        return adapter_type, target

    return "", {}


def get_dataset_namespace(profile_config: ProfileConfig) -> str | None:
    """
    Derive an OpenLineage-compatible dataset namespace from a Cosmos ProfileConfig.

    The namespace is adapter-specific: e.g. ``postgres://host:5432``, ``bigquery``,
    ``snowflake://account``.

    If the adapter type is recognised in ``_ADAPTER_NAMESPACE_RESOLVERS``, the
    corresponding resolver builds the namespace from connection details in the
    profile dict.

    Returns ``None`` if the namespace cannot be determined (e.g. missing or
    invalid profile configuration, or an unsupported adapter type). When
    ``None`` is returned, dataset emission is skipped for the run.
    """
    try:
        adapter_type, profile_dict = _get_profile_dict(profile_config)
    except (AttributeError, KeyError, TypeError, OSError, yaml.YAMLError, TemplateError) as error:
        logger.warning(
            "Unable to extract profile info for dataset namespace derivation (%s); dataset emission will be skipped.",
            error,
            exc_info=True,
        )
        return None

    if not adapter_type:
        return None

    resolver = _ADAPTER_NAMESPACE_RESOLVERS.get(adapter_type)
    if resolver:
        namespace = str(resolver(profile_dict))
        # Reject empty or scheme-only namespaces (e.g. "snowflake://", "databricks://")
        # that result from missing required profile fields.
        if not namespace or namespace.endswith("://"):
            logger.debug(
                "Resolved namespace '%s' for adapter '%s' is incomplete; skipping dataset emission.",
                namespace,
                adapter_type,
            )
            return None
        # Reject namespaces that still contain unrendered Jinja syntax.  Individual
        # fields fall back to their raw value when the renderer does not support the
        # Jinja they use, so the final namespace is the single place to catch this.
        if "{{" in namespace or "{%" in namespace:
            logger.warning(
                "Resolved namespace '%s' for adapter '%s' contains unrendered Jinja; skipping dataset emission.",
                namespace,
                adapter_type,
            )
            return None
        # Reject namespaces with an empty host component (e.g. "postgres://:5432"
        # from a missing or empty host field).
        if "://" in namespace:
            authority = namespace.split("://", 1)[1].split("/")[0]
            if authority and ":" in authority and not authority.rsplit(":", 1)[0]:
                logger.warning(
                    "Resolved namespace '%s' for adapter '%s' has an empty host; skipping dataset emission.",
                    namespace,
                    adapter_type,
                )
                return None
        return namespace

    # Unknown adapters: return None so dataset emission is skipped.
    # Only adapters supported by the OpenLineage dbt integration are in
    # _ADAPTER_NAMESPACE_RESOLVERS; emitting URIs for unsupported adapters
    # would produce URIs that don't match LOCAL/VIRTUALENV behavior.
    logger.debug(
        "Adapter type '%s' is not supported for dataset namespace resolution; skipping dataset emission.", adapter_type
    )
    return None


def construct_dataset_uri(namespace: str, name: str, warn_uri_migration: bool = True) -> str:
    """
    Construct an Airflow Asset/Dataset URI from an OL-compatible namespace and
    dataset name.

    On Airflow 2, dots in the name are preserved (``namespace/db.schema.table``).
    On Airflow 3 (or when ``use_dataset_airflow3_uri_standard`` is enabled),
    dots are replaced with slashes (``namespace/db/schema/table``).

    :param namespace: The OL-compatible dataset namespace (e.g. ``postgres://host:5432``).
    :param name: The dot-delimited dataset name (e.g. ``database.schema.table``).
    :param warn_uri_migration: Whether to emit the Airflow 3 URI migration warning for this URI.
        Callers that create multiple URIs in one task run should pass ``False`` after
        the first generated URI.
    """
    airflow_2_uri = namespace + "/" + urllib.parse.quote(name)
    airflow_3_uri = namespace + "/" + urllib.parse.quote(name).replace(".", "/")

    if AIRFLOW_VERSION < Version("3.0.0"):
        if settings.use_dataset_airflow3_uri_standard:
            return airflow_3_uri
        if warn_uri_migration:
            logger.warning(
                "Airflow 3.0.0 Asset (Dataset) URIs validation rules changed and OpenLineage URIs "
                "(standard used by Cosmos) will no longer be valid. "
                "Therefore, if using Cosmos with Airflow 3, the Airflow Dataset URIs will be changed to <%s>. "
                "Previously, with Airflow 2.x, the URI was <%s>. "
                "If you want to use the Airflow 3 URI standard while still using Airflow 2, please set: "
                "export AIRFLOW__COSMOS__USE_DATASET_AIRFLOW3_URI_STANDARD=1 "
                "Remember to update any DAGs that are scheduled using this dataset.",
                airflow_3_uri,
                airflow_2_uri,
            )
        return airflow_2_uri

    if warn_uri_migration and not settings.use_dataset_airflow3_uri_standard:
        logger.warning(
            "Airflow 3.0.0 Asset (Dataset) URIs validation rules changed and OpenLineage URIs "
            "(standard used by Cosmos) are no longer accepted. "
            "Therefore, if using Cosmos with Airflow 3, the Airflow Asset (Dataset) URI is now <%s>. "
            "Before, with Airflow 2.x, the URI used to be <%s>. "
            "Please, change any DAGs that were scheduled using the old standard to the new one.",
            airflow_3_uri,
            airflow_2_uri,
        )
    return airflow_3_uri


def make_dataset_uri_builder() -> Callable[[str, str], str]:
    """Return a :func:`construct_dataset_uri` wrapper that emits the Airflow 3 URI
    migration warning only for the first URI it builds.

    A single task run can generate many dataset URIs -- one per dbt
    model/seed/snapshot, plus OpenLineage inputs/outputs -- and emitting the
    migration warning for every one floods the logs (#2778). Callers that build
    URIs in bulk should route them all through one builder so the guidance is
    logged once instead of once per dataset.

    The "already warned" state lives in the returned closure rather than at
    module level, so each new builder (i.e. each task run) warns once again
    instead of being silenced permanently for the lifetime of the worker process.
    """
    warned = False

    def build(namespace: str, name: str) -> str:
        nonlocal warned
        uri = construct_dataset_uri(namespace, name, warn_uri_migration=not warned)
        warned = True
        return uri

    return build


def compute_model_outlet_uris(manifest_path: str | Path | ObjectStoragePath, namespace: str) -> dict[str, list[str]]:
    """
    Read a dbt manifest and compute per-model outlet URIs.

    :param manifest_path: Path to the ``manifest.json`` file. May be a local ``str``/``Path`` or an
        Airflow ``ObjectStoragePath`` pointing at a remote manifest (e.g. ``s3://``, ``gs://``).
    :param namespace: The OL-compatible dataset namespace (e.g. ``postgres://host:5432``).
    :returns: Mapping of ``{unique_id: [uri]}`` for model, seed, and snapshot nodes.
    """
    # A plain ``str`` is only ever a local path (the subprocess watcher and tests); remote manifests
    # arrive as an ObjectStoragePath. Normalising str -> Path lets us read every case via ``.open()``,
    # mirroring DbtGraph._load_manifest_from_file and preserving remote schemes (s3://, gs://, ...).
    path = Path(manifest_path) if isinstance(manifest_path, str) else manifest_path

    # The manifest may not exist if dbt failed before completing compilation,
    # or if the temp project directory was cleaned up before this function ran.
    # In those cases we gracefully return an empty dict — consumers simply
    # won't emit datasets for the affected run.
    try:
        # json.load accepts both text and binary streams, so Path.open() ("r") and
        # ObjectStoragePath.open() ("rb") defaults are both fine.
        with path.open() as f:
            manifest = json.load(f)
    except (OSError, json.JSONDecodeError):
        logger.warning(
            "Unable to read manifest at %s for dataset URI computation. Dataset emission will be skipped.",
            manifest_path,
            exc_info=True,
        )
        return {}

    result: dict[str, list[str]] = {}
    build_uri = make_dataset_uri_builder()
    for unique_id, node in manifest.get("nodes", {}).items():
        resource_type = node.get("resource_type", "")
        if resource_type not in _DATASET_EMITTING_RESOURCE_TYPES:
            continue

        database = node.get("database", "")
        schema = node.get("schema", "")
        alias = node.get("alias") or node.get("name", "")

        if not all([database, schema, alias]):
            continue

        result[unique_id] = [build_uri(namespace, f"{database}.{schema}.{alias}")]

    return result


def compute_node_outlet_uris(
    *,
    profile_config: ProfileConfig | None,
    resource_type: str | None = None,
    unique_id: str | None = None,
    database: str | None = None,
    schema: str | None = None,
    alias: str | None = None,
    manifest_filepath: str | Path | ObjectStoragePath | None = None,
) -> list[str]:
    """Compute Airflow Asset/Dataset outlet URIs for a single dbt node."""
    if resource_type is not None and resource_type not in _DATASET_EMITTING_RESOURCE_TYPES:
        return []
    if profile_config is None:
        return []

    namespace = get_dataset_namespace(profile_config)
    if not namespace:
        return []

    if database and schema and alias:
        return [construct_dataset_uri(namespace, f"{database}.{schema}.{alias}")]

    if manifest_filepath and unique_id:
        return compute_model_outlet_uris(manifest_filepath, namespace).get(unique_id, [])

    # Without a unique_id there is no dbt node to emit for (e.g. an operator used on its own, or the watcher producer).
    if unique_id:
        logger.warning(
            "Skipping Airflow Asset/Dataset emission for dbt node '%s': a dbt manifest is required in this execution "
            "mode and none was supplied. Set ProjectConfig.manifest_path to enable it, or emit_datasets=False to "
            "silence this warning.",
            unique_id,
        )
    return []


def build_airflow2_dataset_alias_outlets(
    dag: Any,
    task_group: Any,
    task_id: str,
    existing_outlets: list[Any] | None = None,
) -> list[Any]:
    """Build Airflow 2 DatasetAlias outlets preserving user-supplied outlets."""
    from airflow.datasets import Dataset, DatasetAlias
    from airflow.models.dataset import DatasetAliasModel

    outlets: list[DatasetAlias] = []
    for outlet in existing_outlets or []:
        if isinstance(outlet, DatasetAlias):
            outlets.append(outlet)
        elif isinstance(outlet, Dataset):
            outlets.append(DatasetAlias(name=outlet.uri))
        elif isinstance(outlet, DatasetAliasModel):
            outlets.append(DatasetAlias(name=outlet.name))
        else:
            logger.warning("Unknown outlet type %s", outlet)

    outlets.append(DatasetAlias(name=get_dataset_alias_name(dag, task_group, task_id)))
    return outlets


# Keys of a dbt ``adapter_response`` copied to the asset event ``extra``. Adapters report different subsets.
_ADAPTER_RESPONSE_EXTRA_KEYS = {
    "_message": "dbt_adapter_message",
    "code": "dbt_adapter_code",
    "rows_affected": "dbt_rows_affected",
    "bytes_processed": "dbt_bytes_processed",
    "bytes_billed": "dbt_bytes_billed",
    "slot_ms": "dbt_slot_ms",
    "query_id": "dbt_query_id",
    "job_id": "dbt_job_id",
}


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _scalar_items(items: dict[str, Any]) -> dict[str, str | int | float | bool]:
    # Airflow 3.0 to 3.1.2 hash each alias event's ``extra`` items, so a list or dict value fails the task.
    return {key: value for key, value in items.items() if isinstance(value, (str, int, float, bool))}


def _normalize_relation_name(relation_name: str) -> str:
    """``"db"."schema"."table"`` (or the backtick or bracket quoting of other adapters) as ``db.schema.table``."""
    return relation_name.translate(str.maketrans("", "", '"`[]')).lower()


def _asset_event_extra_from_run_result(
    result: dict[str, Any], unique_id: str, invocation_id: Any, materialization: str | None
) -> dict[str, str | int | float | bool]:
    adapter_response = _as_dict(result.get("adapter_response"))
    extra: dict[str, Any] = {
        "dbt_unique_id": unique_id,
        "dbt_resource_type": unique_id.split(".")[0],
        "dbt_materialization": materialization,
        "dbt_relation_name": result.get("relation_name"),
        "dbt_execution_time_seconds": result.get("execution_time"),
        "dbt_invocation_id": invocation_id,
    }
    for response_key, extra_key in _ADAPTER_RESPONSE_EXTRA_KEYS.items():
        extra[extra_key] = adapter_response.get(response_key)
    # Adapters report -1 when they do not know how many rows a statement changed (e.g. a view).
    if isinstance(extra["dbt_rows_affected"], int) and extra["dbt_rows_affected"] < 0:
        del extra["dbt_rows_affected"]
    return _scalar_items(extra)


def get_asset_event_extras_from_run_results(
    run_results_path: Path, materializations: dict[str, str] | None = None
) -> dict[str, dict[str, str | int | float | bool]]:
    """
    Read ``run_results.json`` and return the asset event ``extra`` of each model, seed and snapshot that succeeded.

    :param run_results_path: Path to the ``run_results.json`` file dbt wrote.
    :param materializations: Materialization of nodes by ``unique_id``, since ``run_results.json`` does not have it.
    :returns: Mapping of the relation name, as ``database.schema.alias`` in lowercase, to its ``extra``. Relations
        whose names differ only by case or quoting are left out, since an outlet cannot be matched to one of them.
    """
    try:
        run_results = _as_dict(json.loads(run_results_path.read_text()))
    except (OSError, ValueError):
        logger.debug("Unable to read %s; asset events will have no dbt metadata.", run_results_path, exc_info=True)
        return {}

    invocation_id = _as_dict(run_results.get("metadata")).get("invocation_id")
    results = run_results.get("results")
    extras: dict[str, dict[str, str | int | float | bool]] = {}
    ambiguous_relations = set()
    for result in results if isinstance(results, list) else []:
        result = _as_dict(result)
        unique_id = result.get("unique_id")
        relation_name = result.get("relation_name")
        if (
            not isinstance(unique_id, str)
            or unique_id.split(".")[0] not in _DATASET_EMITTING_RESOURCE_TYPES
            or not isinstance(relation_name, str)
            or result.get("status") != "success"
        ):
            continue
        materialization = (materializations or {}).get(unique_id)
        relation = _normalize_relation_name(relation_name)
        if relation in extras:
            ambiguous_relations.add(relation)
        extras[relation] = _asset_event_extra_from_run_result(result, unique_id, invocation_id, materialization)
    for relation in ambiguous_relations:
        logger.debug("Several dbt run results match %s; its asset events will have no dbt metadata.", relation)
        del extras[relation]
    return extras


def get_asset_event_extra_from_dbt_event(log_line: dict[str, Any]) -> dict[str, str | int | float | bool]:
    """
    Return the asset event ``extra`` of the node that a dbt JSON log event reports as finished successfully.

    Only fields of the info-level result events (``LogModelResult`` and the like) are used, so the ``extra`` is the
    same whether the watcher producer reads dbt's stdout or receives every event from the dbt runner. A node that did
    not succeed gets no ``extra``.
    """
    data = _as_dict(log_line.get("data"))
    node_info = _as_dict(data.get("node_info"))
    if node_info.get("node_status") != "success":
        return {}
    run_result = _as_dict(data.get("run_result"))
    extra = {
        "dbt_unique_id": node_info.get("unique_id"),
        "dbt_resource_type": node_info.get("resource_type"),
        "dbt_materialization": node_info.get("materialized"),
        "dbt_relation_name": _as_dict(node_info.get("node_relation")).get("relation_name"),
        "dbt_execution_time_seconds": data.get("execution_time", run_result.get("execution_time")),
        "dbt_invocation_id": _as_dict(log_line.get("info")).get("invocation_id"),
    }
    return _scalar_items(extra)


def register_dataset_on_task(
    task: Any,
    new_inlets: list[Any],
    new_outlets: list[Any],
    context: Any,
    outlet_extras: dict[str, dict[str, Any]] | None = None,
) -> None:
    """
    Register a list of datasets as outlets of the given task at execution time.

    Extracted from ``LocalDbtBaseOperator.register_dataset`` so operators in
    other execution modes (e.g. ``WATCHER_KUBERNETES``) can reuse the same
    logic without inheriting from the local operator class.

    Picks one of three code paths based on Airflow version and the
    ``enable_dataset_alias`` Cosmos setting:

    1. **Airflow 3 with ``enable_dataset_alias=True`` (default)** — uses
       ``AssetAlias`` with ``context["outlet_events"]``. This is the
       recommended path and the one Cosmos tests against.
    2. **Airflow 2 with ``enable_dataset_alias=True``** — uses the
       Airflow 2 ``DatasetAlias`` equivalent with ``context["outlet_events"]``.
    3. **Airflow 2 with ``enable_dataset_alias=False``** — mutates
       ``task.outlets`` / ``task.inlets`` directly and persists the DAG.
       Carries the limitations described in
       https://github.com/astronomer/astronomer-cosmos/issues/522.

    Raises
    ------
    AirflowCompatibilityError
        When running on Airflow 3 with ``enable_dataset_alias=False``. That
        configuration isn't supported by Airflow 3's asset model.

    Parameters
    ----------
    task
        The Airflow task (operator or sensor instance) to attach outlets to.
        Typed as ``Any`` because the Airflow 2 and 3 operator base classes
        diverge and Cosmos supports both.
    new_inlets
        Airflow ``Asset`` / ``Dataset`` instances to add as inlets. Unused on
        the ``outlet_events`` path (Airflow 2 and 3 with ``enable_dataset_alias=True``); used by the legacy
        direct-mutation path.
    new_outlets
        Airflow ``Asset`` / ``Dataset`` instances to add as outlets.
    context
        The Airflow task execution context. Must contain ``outlet_events``
        on the ``outlet_events`` path.
    outlet_extras
        The asset event ``extra`` of outlets, by URI. Only used on Airflow 3.
    """
    try:
        from airflow.sdk import DAG
    except ImportError:
        from airflow.models.dag import DAG  # type: ignore[assignment]

    from cosmos.exceptions import AirflowCompatibilityError

    if AIRFLOW_VERSION.major >= 3 and not settings.enable_dataset_alias:
        logger.error("To emit datasets with Airflow 3, the setting `enable_dataset_alias` must be True (default).")
        raise AirflowCompatibilityError(
            "To emit datasets with Airflow 3, the setting `enable_dataset_alias` must be True (default)."
        )
    # A watcher consumer that builds its node itself emits here first, and must not emit these assets again.
    task._emitted_outlet_uris = {*getattr(task, "_emitted_outlet_uris", ()), *(outlet.uri for outlet in new_outlets)}

    if not settings.enable_dataset_alias:
        from airflow.utils.session import create_session

        logger.info("Assigning inlets/outlets without DatasetAlias")
        with create_session() as session:
            task.outlets.extend(new_outlets)
            task.inlets.extend(new_inlets)
            for dag_task in task.dag.tasks:
                if dag_task.task_id == task.task_id:
                    dag_task.outlets.extend(new_outlets)
                    dag_task.inlets.extend(new_inlets)
            DAG.bulk_write_to_db([task.dag], session=session)  # type: ignore[attr-defined]
            session.commit()
        return

    dataset_alias_name = get_dataset_alias_name(task.dag, task.task_group, task.task_id)

    if AIRFLOW_VERSION.major == 2:
        logger.info("Assigning inlets/outlets with DatasetAlias in Airflow 2")
        from airflow.datasets import DatasetAlias

        alias_names = {dataset_alias_name} | {
            outlet.name
            for outlet in task.outlets
            if isinstance(outlet, DatasetAlias) and outlet.name != dataset_alias_name
        }

        for alias_name in alias_names:
            for outlet in new_outlets:
                context["outlet_events"][alias_name].add(outlet)
    else:  # Airflow 3
        logger.info("Assigning outlets with DatasetAlias in Airflow 3")
        from airflow.sdk.definitions.asset import AssetAlias

        # AssetAlias is registered on the task outlets as well as the
        # outlet_events. This was required in Airflow 3.0.0; later releases
        # may make it automatic, at which point this line becomes a no-op.
        task.outlets.append(AssetAlias(dataset_alias_name))
        for outlet in new_outlets:
            extra = (outlet_extras or {}).get(outlet.uri)
            context["outlet_events"][AssetAlias(dataset_alias_name)].add(outlet, extra=extra)
