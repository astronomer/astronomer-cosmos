import json
import logging
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
from airflow import DAG
from packaging.version import Version

try:
    # Airflow 3.1 onwards
    from airflow.sdk import TaskGroup
except ImportError:
    from airflow.utils.task_group import TaskGroup

from cosmos.dataset import (
    compute_model_outlet_uris,
    construct_dataset_uri,
    get_asset_event_extra_from_dbt_event,
    get_asset_event_extras_from_run_results,
    get_dataset_alias_name,
    get_dataset_namespace,
    make_dataset_uri_builder,
    register_dataset_on_task,
)
from tests.utils import AIRFLOW_VERSION

START_DATE = datetime(2024, 4, 16)
example_dag = DAG("dag", start_date=START_DATE)


@pytest.mark.parametrize(
    "dag, task_group,task_id,result_identifier",
    [
        (example_dag, None, "task_id", "dag__task_id"),
        (None, TaskGroup(dag=example_dag, group_id="inner_tg"), "task_id", "dag__inner_tg__task_id"),
        (
            None,
            TaskGroup(
                dag=example_dag, group_id="child_tg", parent_group=TaskGroup(dag=example_dag, group_id="parent_tg")
            ),
            "task_id",
            "dag__child_tg__task_id",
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
            "task_id",
            "dag__child_tg__task_id",
        ),
        (
            None,
            TaskGroup(
                dag=example_dag,
                group_id="another_tg",
            ),
            "another_tg.task_id",  # Airflow injects this during task execution time when outside of standalone
            "dag__another_tg__task_id",
        ),
    ],
)
def test_get_dataset_alias_name(dag, task_group, task_id, result_identifier):
    assert get_dataset_alias_name(dag, task_group, task_id) == result_identifier


# --- Tests for get_dataset_namespace ---


class TestGetDatasetNamespace:
    def test_postgres_with_profile_mapping(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "postgres"
        profile_config.profile_mapping.profile = {"host": "myhost", "port": 5432}
        assert get_dataset_namespace(profile_config) == "postgres://myhost:5432"

    def test_bigquery_with_profile_mapping(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "bigquery"
        profile_config.profile_mapping.profile = {"project": "my-project"}
        assert get_dataset_namespace(profile_config) == "bigquery"

    def test_snowflake_with_profile_mapping(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "snowflake"
        profile_config.profile_mapping.profile = {"account": "xy12345.us-east-1"}
        # fix_account_name normalizes account locator format (appends cloud suffix)
        assert get_dataset_namespace(profile_config) == "snowflake://xy12345.us-east-1.aws"

    def test_unknown_adapter_returns_none(self):
        """Unsupported adapters return None so dataset emission is skipped."""
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "custom_adapter"
        profile_config.profile_mapping.profile = {}
        assert get_dataset_namespace(profile_config) is None

    def test_incomplete_namespace_returns_none(self):
        """Adapters with missing required fields produce scheme-only namespaces; should return None."""
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "databricks"
        profile_config.profile_mapping.profile = {}  # no host
        assert get_dataset_namespace(profile_config) is None

    def test_profiles_yml_filepath(self, tmp_path):
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: dbhost
      port: 5433
      user: user
      pass: pass
      dbname: mydb
      schema: public
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "postgres://dbhost:5433"

    def test_profiles_yml_filepath_renders_env_var(self, tmp_path, monkeypatch):
        """profiles.yml may use dbt's env_var() Jinja; it must be rendered, not passed through literally."""
        monkeypatch.setenv("DB_HOST", "dbhost")
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('DB_HOST') }}"
      port: 5433
      user: user
      pass: pass
      dbname: mydb
      schema: public
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "postgres://dbhost:5433"

    def test_profiles_yml_filepath_env_var_default(self, tmp_path, monkeypatch):
        """env_var()'s dbt-style default argument is honored when the variable is unset."""
        monkeypatch.delenv("DB_HOST", raising=False)
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('DB_HOST', 'db.prod.internal') }}"
      port: 5433
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "postgres://db.prod.internal:5433"

    def test_profiles_yml_filepath_env_var_with_jinja_filters(self, tmp_path, monkeypatch):
        """env_var() used inside other Jinja constructs (concatenation, filters) renders correctly,
        matching dbt's own rendering semantics rather than a bare env_var(...) substitution."""
        monkeypatch.setenv("DB_HOST", "dbhost")
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('DB_HOST') ~ '.internal' }}"
      port: 5433
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "postgres://dbhost.internal:5433"

    def test_profiles_yml_filepath_unrenderable_namespace_field_returns_none(self, tmp_path, caplog):
        """An unrenderable resolver-read field must not leak literal Jinja into the namespace."""
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: "db-{{ this.is_not_env_var }}.prod.internal"
      port: 5433
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        with caplog.at_level(logging.WARNING):
            assert get_dataset_namespace(profile_config) is None
        assert "unrendered Jinja" in caplog.text

    def test_profiles_yml_filepath_empty_namespace_field_returns_none(self, tmp_path, caplog, monkeypatch):
        """A missing env_var without a default must not emit an empty namespace component."""
        monkeypatch.delenv("COSMOS_MISSING_NAMESPACE_HOST", raising=False)
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('COSMOS_MISSING_NAMESPACE_HOST') }}"
      port: 5433
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        with caplog.at_level(logging.WARNING):
            assert get_dataset_namespace(profile_config) is None
        assert "empty host" in caplog.text

    def test_profiles_yml_filepath_glue_empty_role_arn_with_account_id(self, tmp_path):
        """role_arn is never read when account_id is set, so an empty role_arn is irrelevant
        to the namespace and must not disable dataset emission."""
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: glue
      region: us-east-1
      account_id: "123456789012"
      role_arn: "{{ env_var('GLUE_ROLE_ARN', '') }}"
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "arn:aws:glue:us-east-1:123456789012"

    def test_profiles_yml_filepath_glue_empty_account_id_falls_through_to_role_arn(self, tmp_path):
        """An empty account_id falls through to the role_arn fallback in the glue resolver."""
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: glue
      region: us-east-1
      account_id: "{{ env_var('GLUE_ACCOUNT_ID', '') }}"
      role_arn: "arn:aws:iam::999888777666:role/my-role"
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "arn:aws:glue:us-east-1:999888777666"

    def test_profiles_yml_filepath_spark_empty_method_with_port(self, tmp_path):
        """method is only used for the default port; an empty method must not disable emission
        when port is explicitly set."""
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: spark
      host: sparkhost
      port: 10000
      method: "{{ env_var('SPARK_METHOD', '') }}"
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "spark://sparkhost:10000"

    def test_profiles_yml_filepath_with_dbt_jinja_filters(self, tmp_path, monkeypatch):
        """Regression test for #2948: dbt's documented profiles.yml filters (as_number, as_bool)
        on fields the namespace resolvers never read must not disable dataset emission."""
        monkeypatch.setenv("DB_HOST", "dbhost")
        monkeypatch.setenv("DBT_THREADS", "8")
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('DB_HOST') }}"
      port: 5433
      user: user
      pass: pass
      dbname: mydb
      schema: public
      threads: "{{ env_var('DBT_THREADS', 4) | as_number }}"
      connect_timeout: "{{ env_var('DBT_CONNECT_TIMEOUT', 10) | as_number }}"
      use_ssl: "{{ env_var('DBT_USE_SSL', 'true') | as_bool }}"
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "postgres://dbhost:5433"

    def test_profiles_yml_filepath_unknown_filter_on_irrelevant_field(self, tmp_path):
        """A field using a Jinja filter this renderer does not know keeps its raw value; the
        namespace is still derived from the remaining fields (#2948)."""
        profiles_yml = tmp_path / "profiles.yml"
        profiles_yml.write_text("""
my_profile:
  outputs:
    dev:
      type: postgres
      host: dbhost
      port: 5433
      threads: "{{ env_var('DBT_THREADS', 4) | no_such_filter }}"
""")
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = str(profiles_yml)
        profile_config.profile_name = "my_profile"
        profile_config.target_name = "dev"
        assert get_dataset_namespace(profile_config) == "postgres://dbhost:5433"

    def test_returns_none_on_error(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = "/nonexistent/path.yml"
        assert get_dataset_namespace(profile_config) is None

    def test_returns_none_on_error_logs_warning(self, caplog):
        """A profile that cannot be read at all must surface as a WARNING, not a DEBUG line (#2948)."""
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = "/nonexistent/path.yml"
        with caplog.at_level(logging.WARNING):
            assert get_dataset_namespace(profile_config) is None
        assert "Unable to extract profile info for dataset namespace derivation" in caplog.text

    def test_returns_none_when_no_profile_info(self):
        """When neither profile_mapping nor profiles_yml_filepath is set, returns None."""
        profile_config = MagicMock()
        profile_config.profile_mapping = None
        profile_config.profiles_yml_filepath = None
        assert get_dataset_namespace(profile_config) is None

    def test_spark_with_thrift_method(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "spark"
        profile_config.profile_mapping.profile = {"host": "spark-host", "method": "thrift"}
        assert get_dataset_namespace(profile_config) == "spark://spark-host:10001"

    def test_spark_with_http_method(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "spark"
        profile_config.profile_mapping.profile = {"host": "spark-host", "method": "http"}
        assert get_dataset_namespace(profile_config) == "spark://spark-host:443"

    def test_spark_with_explicit_port(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "spark"
        profile_config.profile_mapping.profile = {"host": "spark-host", "port": 9999}
        assert get_dataset_namespace(profile_config) == "spark://spark-host:9999"

    def test_spark_with_unknown_method(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "spark"
        profile_config.profile_mapping.profile = {"host": "spark-host", "method": "session"}
        assert get_dataset_namespace(profile_config) == "spark://spark-host:10000"

    def test_glue_with_account_id(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "glue"
        profile_config.profile_mapping.profile = {"region": "eu-west-1", "account_id": "123456789"}
        assert get_dataset_namespace(profile_config) == "arn:aws:glue:eu-west-1:123456789"

    def test_glue_with_role_arn(self):
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "glue"
        profile_config.profile_mapping.profile = {
            "region": "us-east-1",
            "role_arn": "arn:aws:iam::987654321:role/my-role",
        }
        assert get_dataset_namespace(profile_config) == "arn:aws:glue:us-east-1:987654321"

    def test_glue_without_account_id_or_role_arn(self):
        """When neither account_id nor role_arn is available, returns None."""
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "glue"
        profile_config.profile_mapping.profile = {"region": "us-east-1"}
        assert get_dataset_namespace(profile_config) is None

    @patch("cosmos.dataset._resolve_snowflake_account")
    def test_snowflake_calls_resolve(self, mock_resolve):
        mock_resolve.return_value = "normalized-account"
        profile_config = MagicMock()
        profile_config.profile_mapping = MagicMock()
        profile_config.profile_mapping.dbt_profile_type = "snowflake"
        profile_config.profile_mapping.profile = {"account": "raw-account"}
        result = get_dataset_namespace(profile_config)
        assert result == "snowflake://normalized-account"
        mock_resolve.assert_called_once_with("raw-account")


class TestResolveSnowflakeAccount:
    def test_with_openlineage_available(self):
        from cosmos.dataset import _resolve_snowflake_account

        # OL is installed in test env, so fix_account_name should be used
        result = _resolve_snowflake_account("xy12345.us-east-1")
        assert result == "xy12345.us-east-1.aws"

    def test_without_openlineage(self):
        """Falls back to returning the raw account when OL is not installed."""
        from cosmos.dataset import _resolve_snowflake_account

        original_import = __import__

        def import_raising_for_openlineage(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "openlineage.common.provider.snowflake":
                raise ImportError("No module named 'openlineage.common.provider.snowflake'")
            return original_import(name, globals, locals, fromlist, level)

        with patch("builtins.__import__", side_effect=import_raising_for_openlineage):
            result = _resolve_snowflake_account("xy12345")

        assert result == "xy12345"


# --- Tests for construct_dataset_uri ---


class TestConstructDatasetUri:
    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("2.11.0"))
    @patch("cosmos.dataset.settings")
    def test_airflow2_default_uri(self, mock_settings):
        mock_settings.use_dataset_airflow3_uri_standard = False
        uri = construct_dataset_uri("postgres://host:5432", "mydb.public.customers")
        assert uri == "postgres://host:5432/mydb.public.customers"

    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("2.11.0"))
    @patch("cosmos.dataset.settings")
    def test_airflow2_with_airflow3_standard(self, mock_settings):
        mock_settings.use_dataset_airflow3_uri_standard = True
        uri = construct_dataset_uri("postgres://host:5432", "mydb.public.customers")
        assert uri == "postgres://host:5432/mydb/public/customers"

    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("3.0.0"))
    def test_airflow3_uri(self):
        # warn_uri_migration=False: this test only asserts the returned URI, so suppress the
        # migration warning to keep logs quiet and independent of the env's Cosmos settings.
        uri = construct_dataset_uri("postgres://host:5432", "mydb.public.customers", warn_uri_migration=False)
        assert uri == "postgres://host:5432/mydb/public/customers"

    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("3.0.0"))
    @patch("cosmos.dataset.settings")
    def test_airflow3_with_airflow3_standard_does_not_warn(self, mock_settings, caplog):
        mock_settings.use_dataset_airflow3_uri_standard = True
        with caplog.at_level(logging.WARNING):
            uri = construct_dataset_uri("postgres://host:5432", "mydb.public.customers")

        assert uri == "postgres://host:5432/mydb/public/customers"
        assert "Airflow 3.0.0 Asset (Dataset) URIs validation rules changed" not in caplog.text

    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("3.0.0"))
    @patch("cosmos.dataset.settings")
    def test_airflow3_warning_can_be_suppressed_by_caller(self, mock_settings, caplog):
        mock_settings.use_dataset_airflow3_uri_standard = False
        with caplog.at_level(logging.WARNING):
            uri = construct_dataset_uri("postgres://host:5432", "mydb.public.customers", warn_uri_migration=False)

        assert uri == "postgres://host:5432/mydb/public/customers"
        assert "Airflow 3.0.0 Asset (Dataset) URIs validation rules changed" not in caplog.text


# --- Tests for make_dataset_uri_builder ---


class TestMakeDatasetUriBuilder:
    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("3.0.0"))
    @patch("cosmos.dataset.settings")
    def test_warns_once_across_many_builds(self, mock_settings, caplog):
        mock_settings.use_dataset_airflow3_uri_standard = False
        build_uri = make_dataset_uri_builder()

        with caplog.at_level(logging.WARNING):
            uris = [build_uri("postgres://host:5432", f"db.public.t{i}") for i in range(5)]

        assert len(uris) == 5
        assert caplog.text.count("Airflow 3.0.0 Asset (Dataset) URIs validation rules changed") == 1

    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("3.0.0"))
    @patch("cosmos.dataset.settings")
    def test_each_builder_warns_again(self, mock_settings, caplog):
        """State is per-builder, so a later builder (e.g. a later task run) warns once more."""
        mock_settings.use_dataset_airflow3_uri_standard = False

        with caplog.at_level(logging.WARNING):
            make_dataset_uri_builder()("postgres://host:5432", "db.public.t1")
            make_dataset_uri_builder()("postgres://host:5432", "db.public.t2")

        assert caplog.text.count("Airflow 3.0.0 Asset (Dataset) URIs validation rules changed") == 2


# --- Tests for compute_model_outlet_uris ---


class TestComputeModelOutletUris:
    @staticmethod
    def _manifest_with_two_emitting_nodes():
        return {
            "nodes": {
                "model.jaffle_shop.customers": {
                    "resource_type": "model",
                    "database": "postgres",
                    "schema": "public",
                    "alias": "customers",
                },
                "seed.jaffle_shop.raw_orders": {
                    "resource_type": "seed",
                    "database": "postgres",
                    "schema": "public",
                    "alias": "raw_orders",
                },
            }
        }

    def test_reads_manifest_and_computes_uris(self, tmp_path):
        manifest = {
            "nodes": {
                "model.jaffle_shop.customers": {
                    "resource_type": "model",
                    "database": "postgres",
                    "schema": "public",
                    "alias": "customers",
                },
                "seed.jaffle_shop.raw_orders": {
                    "resource_type": "seed",
                    "database": "postgres",
                    "schema": "public",
                    "alias": "raw_orders",
                },
                "test.jaffle_shop.not_null": {
                    "resource_type": "test",
                    "database": "postgres",
                    "schema": "public",
                    "alias": "not_null",
                },
            }
        }
        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(json.dumps(manifest))

        result = compute_model_outlet_uris(str(manifest_path), "postgres://host:5432")
        # Models and seeds should have URIs, tests should not
        assert "model.jaffle_shop.customers" in result
        assert "seed.jaffle_shop.raw_orders" in result
        assert "test.jaffle_shop.not_null" not in result

    @patch("cosmos.dataset.AIRFLOW_VERSION", new=Version("3.0.0"))
    @patch("cosmos.dataset.settings")
    def test_warns_once_per_manifest_computation_not_globally(self, mock_settings, tmp_path, caplog):
        mock_settings.use_dataset_airflow3_uri_standard = False
        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(json.dumps(self._manifest_with_two_emitting_nodes()))

        with caplog.at_level(logging.WARNING):
            result = compute_model_outlet_uris(str(manifest_path), "postgres://host:5432")
            compute_model_outlet_uris(str(manifest_path), "postgres://host:5432")

        assert caplog.text.count("Airflow 3.0.0 Asset (Dataset) URIs validation rules changed") == 2
        assert len(result) == 2

    def test_missing_manifest_returns_empty(self):
        result = compute_model_outlet_uris("/nonexistent/manifest.json", "postgres://host:5432")
        assert result == {}

    def test_reads_manifest_via_object_storage_path(self, tmp_path):
        """A manifest given as an Airflow ``ObjectStoragePath`` is read via ``.open()`` -- the same
        path type ``ProjectConfig.manifest_path`` stores for remote manifests (``s3://``, ...)."""
        try:
            from airflow.sdk import ObjectStoragePath
        except ImportError:
            from airflow.io.path import ObjectStoragePath

        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(json.dumps(self._manifest_with_two_emitting_nodes()))
        object_storage_path = ObjectStoragePath(manifest_path.as_uri())

        result = compute_model_outlet_uris(object_storage_path, "postgres://host:5432")

        assert "model.jaffle_shop.customers" in result
        assert "seed.jaffle_shop.raw_orders" in result

    def test_skips_nodes_with_missing_fields(self, tmp_path):
        manifest = {
            "nodes": {
                "model.pkg.incomplete": {
                    "resource_type": "model",
                    "database": "",
                    "schema": "public",
                    "alias": "incomplete",
                },
            }
        }
        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(json.dumps(manifest))

        result = compute_model_outlet_uris(str(manifest_path), "postgres://host:5432")
        assert result == {}


def _run_result(unique_id: str, relation_name: str | None, adapter_response: dict) -> dict:
    return {
        "status": "success",
        "execution_time": 0.25,
        "adapter_response": adapter_response,
        "unique_id": unique_id,
        "relation_name": relation_name,
        "timing": [{"name": "execute", "started_at": "2026-01-01T00:00:00Z", "completed_at": "2026-01-01T00:00:01Z"}],
        "compiled_code": "select 1",
    }


class TestGetAssetEventExtrasFromRunResults:
    @staticmethod
    def _write(tmp_path, results: list[dict]):
        path = tmp_path / "run_results.json"
        path.write_text(json.dumps({"metadata": {"invocation_id": "inv-1"}, "results": results}))
        return path

    @pytest.mark.parametrize(
        "relation_name, adapter_response, expected_relation, expected_adapter_extra",
        [
            pytest.param(
                '"postgres"."public"."customers"',
                {"_message": "SELECT 100", "code": "SELECT", "rows_affected": 100},
                "postgres.public.customers",
                {"dbt_adapter_message": "SELECT 100", "dbt_adapter_code": "SELECT", "dbt_rows_affected": 100},
                id="postgres-table",
            ),
            pytest.param(
                '"postgres"."public"."stg_customers"',
                {"_message": "CREATE VIEW", "code": "CREATE VIEW", "rows_affected": -1},
                "postgres.public.stg_customers",
                {"dbt_adapter_message": "CREATE VIEW", "dbt_adapter_code": "CREATE VIEW"},
                id="unknown-rows-affected-left-out",
            ),
            pytest.param(
                "`my-project`.`analytics`.`orders`",
                {
                    "_message": "CREATE TABLE (99.0 rows, 2.1 KiB processed)",
                    "code": "CREATE TABLE",
                    "rows_affected": 99,
                    "bytes_processed": 2150,
                    "bytes_billed": 10485760,
                    "slot_ms": 120,
                    "job_id": "job-1",
                    "location": "US",
                },
                "my-project.analytics.orders",
                {
                    "dbt_adapter_message": "CREATE TABLE (99.0 rows, 2.1 KiB processed)",
                    "dbt_adapter_code": "CREATE TABLE",
                    "dbt_rows_affected": 99,
                    "dbt_bytes_processed": 2150,
                    "dbt_bytes_billed": 10485760,
                    "dbt_slot_ms": 120,
                    "dbt_job_id": "job-1",
                },
                id="bigquery",
            ),
            pytest.param(
                "[DB].[dbo].[Orders]",
                {"_message": "SUCCESS 1", "code": "SUCCESS", "rows_affected": 1, "query_id": "01b2"},
                "db.dbo.orders",
                {
                    "dbt_adapter_message": "SUCCESS 1",
                    "dbt_adapter_code": "SUCCESS",
                    "dbt_rows_affected": 1,
                    "dbt_query_id": "01b2",
                },
                id="bracket-quoting-and-query-id",
            ),
        ],
    )
    def test_extra_by_relation(
        self, tmp_path, relation_name, adapter_response, expected_relation, expected_adapter_extra
    ):
        path = self._write(tmp_path, [_run_result("model.pkg.orders", relation_name, adapter_response)])

        result = get_asset_event_extras_from_run_results(path, {"model.pkg.orders": "table"})

        assert result == {
            expected_relation: {
                "dbt_unique_id": "model.pkg.orders",
                "dbt_resource_type": "model",
                "dbt_materialization": "table",
                "dbt_relation_name": relation_name,
                "dbt_execution_time_seconds": 0.25,
                "dbt_invocation_id": "inv-1",
                **expected_adapter_extra,
            }
        }

    @pytest.mark.parametrize(
        "unique_id, relation_name",
        [
            pytest.param("test.pkg.not_null_orders_id", '"db"."public"."not_null_orders_id"', id="test"),
            pytest.param("model.pkg.ephemeral", None, id="no-relation"),
        ],
    )
    def test_skips_nodes_without_asset(self, tmp_path, unique_id, relation_name):
        path = self._write(tmp_path, [_run_result(unique_id, relation_name, {})])

        assert get_asset_event_extras_from_run_results(path) == {}

    def test_materialization_left_out_when_unknown(self, tmp_path):
        path = self._write(tmp_path, [_run_result("seed.pkg.raw", '"db"."public"."raw"', {})])

        extra = get_asset_event_extras_from_run_results(path)["db.public.raw"]

        assert "dbt_materialization" not in extra
        assert extra["dbt_resource_type"] == "seed"

    @pytest.mark.parametrize("content", [None, "not json"], ids=["missing", "invalid"])
    def test_unreadable_run_results(self, tmp_path, content):
        path = tmp_path / "run_results.json"
        if content is not None:
            path.write_text(content)

        assert get_asset_event_extras_from_run_results(path) == {}

    @pytest.mark.parametrize("status", ["error", "skipped", "partial success", None])
    def test_skips_nodes_that_did_not_succeed(self, tmp_path, status):
        result = {**_run_result("model.pkg.orders", '"db"."public"."orders"', {}), "status": status}
        path = self._write(tmp_path, [result])

        assert get_asset_event_extras_from_run_results(path) == {}

    def test_leaves_out_relations_that_differ_only_by_case(self, tmp_path):
        path = self._write(
            tmp_path,
            [
                _run_result("model.pkg.customers_upper", '"db"."public"."Customers"', {"rows_affected": 1}),
                _run_result("model.pkg.customers_lower", '"db"."public"."customers"', {"rows_affected": 2}),
                _run_result("model.pkg.customers_caps", '"db"."public"."CUSTOMERS"', {"rows_affected": 3}),
                _run_result("model.pkg.orders", '"db"."public"."orders"', {"rows_affected": 4}),
            ],
        )

        result = get_asset_event_extras_from_run_results(path)

        assert list(result) == ["db.public.orders"]
        assert result["db.public.orders"]["dbt_unique_id"] == "model.pkg.orders"

    @pytest.mark.parametrize(
        "run_results, expected",
        [
            pytest.param({"metadata": None, "results": None}, {}, id="null-metadata-and-results"),
            pytest.param([1, 2], {}, id="not-an-object"),
            pytest.param({"results": ["text", None]}, {}, id="results-not-objects"),
            pytest.param(
                {"results": [{**_run_result(None, '"db"."public"."orders"', {}), "unique_id": None}]},
                {},
                id="null-unique-id",
            ),
            pytest.param({"results": [_run_result("model.pkg.orders", 7, {})]}, {}, id="relation-not-a-string"),
            pytest.param(
                {"metadata": None, "results": [_run_result("model.pkg.orders", '"db"."public"."orders"', ["SELECT"])]},
                {
                    "db.public.orders": {
                        "dbt_unique_id": "model.pkg.orders",
                        "dbt_resource_type": "model",
                        "dbt_relation_name": '"db"."public"."orders"',
                        "dbt_execution_time_seconds": 0.25,
                    }
                },
                id="adapter-response-not-an-object",
            ),
        ],
    )
    def test_unexpected_shapes(self, tmp_path, run_results, expected):
        path = tmp_path / "run_results.json"
        path.write_text(json.dumps(run_results))

        assert get_asset_event_extras_from_run_results(path) == expected


class TestGetAssetEventExtraFromDbtEvent:
    _NODE_INFO = {
        "unique_id": "model.pkg.customers",
        "resource_type": "model",
        "materialized": "table",
        "node_status": "success",
        "node_relation": {"relation_name": '"db"."public"."customers"', "database": "db"},
        "meta": {"owner": "data"},
    }
    _EXPECTED = {
        "dbt_unique_id": "model.pkg.customers",
        "dbt_resource_type": "model",
        "dbt_materialization": "table",
        "dbt_relation_name": '"db"."public"."customers"',
        "dbt_execution_time_seconds": 0.5,
        "dbt_invocation_id": "inv-1",
    }

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param({"status": "SELECT 100", "execution_time": 0.5}, id="LogModelResult"),
            pytest.param(
                {
                    "run_result": {
                        "execution_time": 0.5,
                        "adapter_response": {"rows_affected": 100.0},
                        "timing_info": [{"name": "execute"}],
                    }
                },
                id="NodeFinished",
            ),
        ],
    )
    def test_same_extra_from_info_and_debug_events(self, data):
        log_line = {"data": {"node_info": self._NODE_INFO, **data}, "info": {"invocation_id": "inv-1"}}

        assert get_asset_event_extra_from_dbt_event(log_line) == self._EXPECTED

    def test_missing_fields_left_out(self):
        log_line = {"data": {"node_info": {"unique_id": "seed.pkg.raw", "node_status": "success"}}}

        assert get_asset_event_extra_from_dbt_event(log_line) == {
            "dbt_unique_id": "seed.pkg.raw",
        }

    @pytest.mark.parametrize("node_status", ["skipped", "error", "failed", None])
    def test_no_extra_for_a_node_that_did_not_succeed(self, node_status):
        log_line = {"data": {"node_info": {**self._NODE_INFO, "node_status": node_status}, "execution_time": 0.5}}

        assert get_asset_event_extra_from_dbt_event(log_line) == {}

    @pytest.mark.parametrize(
        "log_line",
        [
            pytest.param({"data": None, "info": None}, id="null-data"),
            pytest.param({"data": {"node_info": ["x"]}}, id="node-info-not-an-object"),
            pytest.param(
                {"data": {"node_info": {"node_status": "success", "node_relation": "x"}, "run_result": 3}, "info": 1},
                id="nested-values-not-objects",
            ),
        ],
    )
    def test_unexpected_shapes(self, log_line):
        assert get_asset_event_extra_from_dbt_event(log_line) == {}


@pytest.mark.skipif(AIRFLOW_VERSION.major < 3, reason="Asset event extra is only emitted on Airflow 3")
@patch("cosmos.settings.enable_dataset_alias", True)
def test_register_dataset_on_task_adds_outlet_extras():
    from airflow.sdk.definitions.asset import Asset, AssetAlias
    from airflow.sdk.execution_time.context import OutletEventAccessors

    task = MagicMock(spec=["dag", "task_group", "task_id", "outlets"])
    task.dag = example_dag
    task.task_group = None
    task.task_id = "run"
    task.outlets = []
    context = {"outlet_events": OutletEventAccessors()}
    with_extra = Asset("postgres://host:5432/db/public/customers")
    without_extra = Asset("postgres://host:5432/db/public/orders")

    register_dataset_on_task(
        task, [], [with_extra, without_extra], context, {with_extra.uri: {"dbt_rows_affected": 100}}
    )

    events = context["outlet_events"][AssetAlias("dag__run")].asset_alias_events
    assert [(event.dest_asset_key.uri, event.extra) for event in events] == [
        (with_extra.uri, {"dbt_rows_affected": 100}),
        (without_extra.uri, {}),
    ]


def test_compute_node_outlet_uris_from_relation(tmp_path):
    from cosmos.config import ProfileConfig
    from cosmos.dataset import compute_node_outlet_uris

    profiles_yml = tmp_path / "profiles.yml"
    profiles_yml.write_text(
        "jaffle_shop:\n  outputs:\n    dev:\n      type: postgres\n      host: db.local\n      port: 5432\n"
    )
    profile_config = ProfileConfig(
        profile_name="jaffle_shop",
        target_name="dev",
        profiles_yml_filepath=profiles_yml,
    )

    uris = compute_node_outlet_uris(
        profile_config=profile_config,
        resource_type="model",
        unique_id="model.jaffle_shop.orders",
        database="analytics",
        schema="public",
        alias="orders_v1",
    )
    expected = [construct_dataset_uri("postgres://db.local:5432", "analytics.public.orders_v1")]
    assert uris == expected


def test_compute_node_outlet_uris_falls_back_to_manifest(tmp_path):
    import json

    from cosmos.config import ProfileConfig
    from cosmos.dataset import compute_node_outlet_uris

    profiles_yml = tmp_path / "profiles.yml"
    profiles_yml.write_text(
        "jaffle_shop:\n  outputs:\n    dev:\n      type: postgres\n      host: db.local\n      port: 5432\n"
    )
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "nodes": {
                    "model.jaffle_shop.customers": {
                        "resource_type": "model",
                        "database": "postgres",
                        "schema": "public",
                        "alias": "customers",
                    }
                }
            }
        )
    )
    profile_config = ProfileConfig(
        profile_name="jaffle_shop",
        target_name="dev",
        profiles_yml_filepath=profiles_yml,
    )

    uris = compute_node_outlet_uris(
        profile_config=profile_config,
        resource_type="model",
        unique_id="model.jaffle_shop.customers",
        manifest_filepath=manifest,
    )
    assert uris == [construct_dataset_uri("postgres://db.local:5432", "postgres.public.customers")]


@pytest.mark.parametrize("unique_id,should_warn", [("model.jaffle_shop.customers", True), (None, False)])
def test_compute_node_outlet_uris_without_manifest_warns_only_for_dbt_nodes(tmp_path, caplog, unique_id, should_warn):
    from cosmos.config import ProfileConfig
    from cosmos.dataset import compute_node_outlet_uris

    profiles_yml = tmp_path / "profiles.yml"
    profiles_yml.write_text(
        "jaffle_shop:\n  outputs:\n    dev:\n      type: postgres\n      host: db.local\n      port: 5432\n"
    )
    profile_config = ProfileConfig(profile_name="jaffle_shop", target_name="dev", profiles_yml_filepath=profiles_yml)

    with caplog.at_level(logging.WARNING):
        assert compute_node_outlet_uris(profile_config=profile_config, unique_id=unique_id) == []

    assert ("a dbt manifest is required" in caplog.text) is should_warn


def test_compute_node_outlet_uris_skips_non_emitting_and_missing_profile():
    from cosmos.dataset import compute_node_outlet_uris

    assert (
        compute_node_outlet_uris(profile_config=None, resource_type="model", database="d", schema="s", alias="a") == []
    )
    assert (
        compute_node_outlet_uris(
            profile_config=MagicMock(),
            resource_type="test",
            database="d",
            schema="s",
            alias="a",
        )
        == []
    )
