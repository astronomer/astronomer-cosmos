from __future__ import annotations

import base64
import time
import zlib
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

import jinja2
import yaml

from cosmos.operators.base import _sanitize_xcom_key, resolve_templated_bool

try:
    from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
except ImportError:
    raise ImportError(
        "Could not import BigQueryInsertJobOperator. Ensure you've installed the Google Cloud provider separately or "
        "with with `pip install apache-airflow-providers-google`."
    )

try:  # Airflow 3
    from airflow.sdk.definitions.asset import Asset
except (ModuleNotFoundError, ImportError):  # Airflow 2
    from airflow.datasets import Dataset as Asset  # type: ignore[no-redef]

try:
    from airflow.sdk.definitions.context import Context
except ImportError:
    from airflow.utils.context import Context  # type: ignore[attr-defined]

from cosmos import settings
from cosmos.config import ProfileConfig
from cosmos.constants import AIRFLOW_VERSION, DBT_PROJECT_FILENAME
from cosmos.dataset import get_dataset_alias_name
from cosmos.exceptions import CosmosValueError
from cosmos.operators.local import AbstractDbtLocalBase, render_templated_conn_id
from cosmos.settings import remote_target_path, remote_target_path_conn_id

DEFAULT_PRODUCER_ASYNC_TASK_ID = "dbt_setup_async"


def _dbt_project_name(project_dir: str | None) -> str | None:
    """Return the ``name`` from ``dbt_project.yml``, or None when it cannot be read."""
    if not project_dir:
        return None
    project_file = Path(project_dir) / DBT_PROJECT_FILENAME
    try:
        loaded = yaml.safe_load(project_file.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return None
    if not isinstance(loaded, dict):
        return None
    name = loaded.get("name")
    if isinstance(name, str) and name:
        return name
    return None


def _async_run_sql_relative_path(project_dir: str | None, node_config: dict[str, Any], package_name: object) -> str:
    """Path of this model's SQL under ``target/run``, as dbt writes it and the setup task uploads it.

    dbt writes ``<package>/<original file path>``. For a model in the root project, ``<package>`` is
    the ``name`` in ``dbt_project.yml``, which can differ from the project directory.
    """
    original_file_path = node_config.get("original_file_path")
    resolved_package = package_name if isinstance(package_name, str) and package_name else None
    if resolved_package is None:
        resolved_package = _dbt_project_name(project_dir)
    if original_file_path and resolved_package:
        relative_model_path = Path(str(original_file_path).replace("\\", "/")).as_posix().lstrip("/")
        return f"{resolved_package}/{relative_model_path}"

    file_path = str(node_config["file_path"])
    if not project_dir:
        return file_path.lstrip("/")
    project_dir_parent = str(Path(project_dir).parent)
    return file_path.replace(project_dir_parent, "").lstrip("/")


def _mock_bigquery_adapter() -> None:

    import agate
    from dbt.adapters.bigquery.connections import BigQueryAdapterResponse, BigQueryConnectionManager

    try:
        from dbt_common.clients.agate_helper import empty_table
    except (ModuleNotFoundError, ImportError):  # pragma: no cover
        from dbt.clients.agate_helper import empty_table

    def execute(  # type: ignore[no-untyped-def]
        self, sql, auto_begin=False, fetch=None, limit: int | None = None
    ) -> tuple[BigQueryAdapterResponse, agate.Table]:
        return BigQueryAdapterResponse("mock_bigquery_adapter_response"), empty_table()

    BigQueryConnectionManager.execute = execute


def _configure_bigquery_async_op_args(async_op_obj: Any, **kwargs: Any) -> Any:
    sql = kwargs.get("sql")
    if not sql:
        raise CosmosValueError("Keyword argument 'sql' is required for BigQuery Async operator")
    async_op_obj.configuration = {
        "query": {
            "query": sql,
            "useLegacySql": False,
        }
    }
    return async_op_obj


class DbtRunAirflowAsyncBigqueryOperator(BigQueryInsertJobOperator, AbstractDbtLocalBase):  # type: ignore[misc]

    template_fields: Sequence[str] = (
        "gcp_project",
        "dataset",
        "location",
        "compiled_sql",
        "full_refresh",
        "emit_datasets",
    )
    template_fields_renderers = {
        "compiled_sql": "sql",
    }
    producer_task_id: str = DEFAULT_PRODUCER_ASYNC_TASK_ID

    def __init__(
        self,
        project_dir: str,
        profile_config: ProfileConfig,
        extra_context: dict[str, Any] | None = None,
        dbt_kwargs: dict[str, Any] | None = None,
        **kwargs: Any,
    ):
        self.project_dir = project_dir
        self.profile_config = profile_config
        self.gcp_conn_id = self.profile_config.profile_mapping.conn_id  # type: ignore[union-attr]
        self.extra_context = extra_context or {}
        self.configuration: dict[str, Any] = {}
        self.dbt_kwargs = dbt_kwargs or {}
        task_id = self.dbt_kwargs.pop("task_id")
        self.full_refresh = self.dbt_kwargs.pop("full_refresh", False)

        # This path forwards dbt_kwargs raw and never routes through
        # DbtLocalBaseOperator.__init__, so apply the same output-only guard here.
        self._reject_output_only_template_fields(self.dbt_kwargs)

        AbstractDbtLocalBase.__init__(
            self, task_id=task_id, project_dir=project_dir, profile_config=profile_config, **self.dbt_kwargs
        )
        if kwargs.get("emit_datasets", settings.emit_assets) and settings.enable_dataset_alias:
            try:
                from airflow.sdk.definitions.asset import AssetAlias as DatasetAlias
            except ImportError:
                from airflow.datasets import DatasetAlias  # type: ignore[no-redef]

            dag_id = kwargs.get("dag")
            task_group_id = kwargs.get("task_group")
            kwargs["outlets"] = [DatasetAlias(name=get_dataset_alias_name(dag_id, task_group_id, self.task_id))]

        # This is a workaround for Airflow 3 compatibility. In Airflow 2, the super().__init__() call worked correctly,
        # but in Airflow 3, it attempts to re-initialize AbstractDbtLocalBase with filtered kwargs that only include
        # BigQueryInsertJobOperator parameters and hence fails to initialise the operator due to missing arguments.
        # To fix this, we temporarily set the base class to only BigQueryInsertJobOperator during initialization,
        # then restore the full inheritance chain afterward.
        if kwargs.pop("deferrable", True) is False:
            self.log.warning(
                "DbtRunAirflowAsyncBigqueryOperator requires deferrable=True. "
                "The provided value of False has been ignored."
            )
        DbtRunAirflowAsyncBigqueryOperator.__bases__ = (BigQueryInsertJobOperator,)
        super().__init__(
            gcp_conn_id=self.gcp_conn_id,
            configuration=self.configuration,
            deferrable=True,
            **kwargs,
        )
        self.async_context = extra_context or {}
        self.async_context["profile_type"] = self.profile_config.get_profile_type()
        self.async_context["async_operator"] = BigQueryInsertJobOperator
        self.compiled_sql = ""
        self.gcp_project = ""
        self.dataset = ""

        # Restore the full inheritance chain after initialization that was temporarily set to BigQueryInsertJobOperator
        # above for adding compatibility with Airflow 3 operator initialisation. This ensures that:
        # 1. Subsequent class initializations have access to AbstractDbtLocalBase methods
        # 2. Operator instances can properly access AbstractDbtLocalBase functionality during execution
        DbtRunAirflowAsyncBigqueryOperator.__bases__ = (
            BigQueryInsertJobOperator,
            AbstractDbtLocalBase,
        )

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        super()._do_render_template_fields(parent, template_fields, context, jinja_env, seen_oids)
        if parent is self:
            self.profile_config = render_templated_conn_id(self, self.profile_config, context)
            assert self.profile_config.profile_mapping is not None
            self.gcp_conn_id = self.profile_config.profile_mapping.conn_id

    @property
    def base_cmd(self) -> list[str]:
        return ["run"]

    def get_sql_from_xcom(self, context: Context) -> str:
        start_time = time.time()
        sql_model_path = _async_run_sql_relative_path(
            self.project_dir,
            self.async_context["dbt_node_config"],
            self.async_context.get("package_name"),
        )
        compressed_b64_sql = context["ti"].xcom_pull(
            task_ids=self.producer_task_id, key=_sanitize_xcom_key(sql_model_path)
        )
        compressed_b64_sql = base64.b64decode(compressed_b64_sql)
        sql_query = zlib.decompress(compressed_b64_sql).decode("utf-8")

        elapsed_time = time.time() - start_time
        self.log.info("SQL file download completed in %.2f seconds.", elapsed_time)
        return sql_query

    def get_remote_sql(self) -> str:
        start_time = time.time()

        try:
            from airflow.sdk import ObjectStoragePath
        except ImportError:
            from airflow.io.path import ObjectStoragePath

        dbt_dag_task_group_identifier = self.async_context["dbt_dag_task_group_identifier"]
        run_id = self.async_context["run_id"]

        remote_target_path_str = str(remote_target_path).rstrip("/")

        relative_file_path = _async_run_sql_relative_path(
            self.project_dir,
            self.async_context["dbt_node_config"],
            self.async_context.get("package_name"),
        )
        remote_model_path = (
            f"{remote_target_path_str}/{dbt_dag_task_group_identifier}/{run_id}/run/{relative_file_path}"
        )

        object_storage_path = ObjectStoragePath(remote_model_path, conn_id=remote_target_path_conn_id)
        with object_storage_path.open() as fp:  # type: ignore[no-untyped-call]
            sql = fp.read()
            elapsed_time = time.time() - start_time
            self.log.info("SQL file download completed in %.2f seconds.", elapsed_time)
            return sql  # type: ignore[no-any-return]

    def execute(self, context: Context, **kwargs: Any) -> None:
        if self.async_context.get("run_id") is None:
            self.async_context["run_id"] = context["run_id"]
        if settings.enable_setup_async_task:

            if settings.upload_sql_to_xcom:
                sql_query = self.get_sql_from_xcom(context)
            else:
                sql_query = self.get_remote_sql()

            self.configuration = {
                "query": {
                    "query": sql_query,
                    "useLegacySql": False,
                }
            }
            super().execute(context=context)
        else:
            self.build_and_run_cmd(context=context, run_as_async=True, async_context=self.async_context)
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)

    def _store_template_fields(self, context: Context) -> None:
        if not settings.enable_setup_async_task:
            self.log.info("SQL cannot be made available, skipping registration of compiled_sql template field")
            return
        if settings.upload_sql_to_xcom:
            sql = self.get_sql_from_xcom(context)
        else:
            sql = self.get_remote_sql().strip()
        self.log.debug("Executed SQL is: %s", sql)
        self.compiled_sql = sql

        if self.profile_config.profile_mapping is not None:
            profile = self.profile_config.profile_mapping.profile
        else:
            raise CosmosValueError(
                "The `profile_config.profile`_mapping attribute must be defined to use `ExecutionMode.AIRFLOW_ASYNC`"
            )
        self.gcp_project = profile["project"]
        self.dataset = profile["dataset"]

        self._override_rtif(context=context)

    def execute_complete(self, context: Context, event: dict[str, Any]) -> Any:
        """
        Act as a callback for when the trigger fires.

        This returns immediately. It relies on trigger to throw an exception,
        otherwise it assumes execution was successful.
        """
        if self.async_context.get("run_id") is None:
            self.async_context["run_id"] = context["run_id"]

        job_id = super().execute_complete(context=context, event=event)
        self.log.info("Configuration is %s", str(self.configuration))
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)
        return job_id

    def _register_event(self, context: Context) -> None:
        dbt_node_config = self.async_context.get("dbt_node_config", {})
        unique_id = dbt_node_config.get("unique_id", f"unknown_model_{self.task_id}")
        table_name = unique_id.split(".")[-1]

        if AIRFLOW_VERSION.major >= 3:
            asset_uri = f"bigquery://{self.gcp_project}/{self.dataset}/{table_name}"
        else:
            asset_uri = f"bigquery://{self.gcp_project}.{self.dataset}.{table_name}"

        output = [Asset(uri=asset_uri)]
        self.register_dataset([], output, context)
