"""Maps Airflow DuckDB on AWS connections to dbt profiles that read and write S3."""

from __future__ import annotations

from functools import cached_property
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from ..base import BaseProfileMapping

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.duckdb import AwsDuckDBHook
    from botocore.credentials import ReadOnlyCredentials


class DuckDBAwsProfileMapping(BaseProfileMapping):
    """
    Maps Airflow ``duckdb_aws`` connections to dbt-duckdb profiles with an S3 secret.
    https://docs.getdbt.com/docs/local/connect-data-platform/duckdb-setup
    https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/connections/duckdb_aws.html

    Requires ``apache-airflow-providers-amazon[duckdb]>=9.38.0``, whose ``AwsDuckDBHook`` resolves the connection.

    The DuckDB options of the connection, such as ``memory_limit`` and ``threads``, become ``config_options``.
    The S3 secret takes its region and endpoint from the AWS connection that ``aws_conn_id`` names.
    Its credentials follow the ``credential_strategy`` of the connection, as in the hook.
    With ``config`` they come from the AWS connection, through environment variables and never in the profile.
    With ``credential_chain``, the default, DuckDB resolves them itself. With ``none`` there is no secret.

    The ``extensions`` of the connection are not mapped, because dbt-duckdb runs ``INSTALL`` for each of them.
    DuckDB loads ``httpfs`` and ``aws`` by itself. Set others in ``profile_args``.
    """

    airflow_connection_type: str = "duckdb_aws"
    dbt_profile_type: str = "duckdb"
    is_community: bool = True

    # Not AwsDuckDBHook.get_database(), which can return a MotherDuck URL with the token in plain text.
    # Without a path, dbt-duckdb opens an in-memory database, as the hook does.
    airflow_param_mapping = {"path": ["extra.database", "host"]}

    @cached_property
    def hook(self) -> AwsDuckDBHook:
        """The hook that resolves the DuckDB options and the AWS connection."""
        from airflow.providers.amazon.aws.hooks.duckdb import AwsDuckDBHook

        # self.conn raises while conn_id is an unrendered template, so no hook is cached for it.
        return AwsDuckDBHook(duckdb_conn_id=self.conn.conn_id)

    @cached_property
    def credentials(self) -> ReadOnlyCredentials | None:
        """
        The credentials of the AWS connection, with the ``config`` strategy only.

        Cached so that the profile and the environment variables hold the same temporary credentials.
        """
        if self.hook.credential_strategy != "config":
            return None
        return self.hook.aws_hook.get_credentials(region_name=self.hook.get_region_name())

    @property
    def profile(self) -> dict[str, Any]:
        """Gets profile. The credentials are stored in environment variables."""
        profile = {
            **self.mapped_params,
            # Applied when the database opens. dbt-duckdb issues ``settings`` as SET on every cursor instead,
            # which DuckDB refuses for ``temp_directory`` once it has spilled there.
            "config_options": self.hook.get_connect_config(),
            "secrets": self._get_secrets(),
            **self.profile_args,
        }
        return self.filter_null(profile)

    @property
    def env_vars(self) -> dict[str, str]:
        """Returns the environment variables the S3 secret in the profile reads its credentials from."""
        credentials = {self.get_env_var_name(field): value for field, value in self._get_credential_values().items()}
        return {**super().env_vars, **credentials}

    def _get_credential_values(self) -> dict[str, str]:
        """Return the credentials by the name of their field in a DuckDB S3 secret."""
        if self.credentials is None:
            return {}
        return self.filter_null(
            {
                "key_id": self.credentials.access_key,
                "secret": self.credentials.secret_key,
                "session_token": self.credentials.token,
            }
        )

    def _get_secrets(self) -> list[dict[str, Any]]:
        """Return the S3 secret that ``AwsDuckDBHook`` creates, in the form dbt-duckdb expects."""
        strategy = self.hook.credential_strategy
        if strategy == "none":
            return []
        secret = {
            "type": "s3",
            "provider": strategy,
            "region": self.hook.get_region_name(),
            **{field: self.get_env_var_format(field) for field in self._get_credential_values()},
            **self._get_endpoint_options(),
        }
        if strategy == "credential_chain":
            secret["chain"] = self.hook.credential_chain
            # Without it, DuckDB keeps the credentials it first resolved for the life of the secret.
            secret["refresh"] = "auto"
        return [self.filter_null(secret)]

    def _get_endpoint_options(self) -> dict[str, Any]:
        """Return the options for an S3-compatible endpoint: a bare host, path-style, and TLS unless it is http."""
        endpoint_url = self.hook.get_s3_endpoint_url()
        if not endpoint_url:
            return {}
        url = urlsplit(endpoint_url if "//" in endpoint_url else f"//{endpoint_url}")
        options: dict[str, Any] = {"endpoint": url.netloc, "url_style": "path"}
        if url.scheme == "http":
            options["use_ssl"] = False
        return options
