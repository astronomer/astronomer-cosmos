"""Tests for the DuckDB on AWS profile."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import pytest
from airflow.models.connection import Connection

from cosmos.exceptions import CosmosValueError
from cosmos.profiles import get_automatic_profile_mapping
from cosmos.profiles.duckdb import DuckDBAwsProfileMapping

CONNECT_CONFIG = {"memory_limit": "1GB", "threads": 2, "temp_directory": "/tmp/duckdb"}
HOOK_MODULE = "airflow.providers.amazon.aws.hooks.duckdb"


class FakeAwsHook:
    """The part of ``AwsBaseHook`` the mapping uses. Every call returns new temporary credentials, as STS does."""

    def __init__(self, token: str | None) -> None:
        self.token = token
        self.calls = 0

    def get_credentials(self, region_name: str | None = None) -> SimpleNamespace:
        self.calls += 1
        return SimpleNamespace(
            access_key=f"test-key-{self.calls}", secret_key=f"test-secret-{self.calls}", token=self.token
        )


class FakeAwsDuckDBHook:
    """The part of ``AwsDuckDBHook`` the mapping uses: the supported Airflow versions do not all have the real one."""

    def __init__(
        self,
        duckdb_conn_id: str = "duckdb_aws",
        credential_strategy: str = "config",
        credential_chain: str | None = None,
        endpoint_url: str | None = None,
        token: str | None = None,
    ) -> None:
        self.duckdb_conn_id = duckdb_conn_id
        self.credential_strategy = credential_strategy
        self.credential_chain = credential_chain
        self.endpoint_url = endpoint_url
        self.aws_hook = FakeAwsHook(token)

    def get_connect_config(self) -> dict[str, object]:
        return dict(CONNECT_CONFIG)

    def get_region_name(self) -> str:
        return "eu-west-1"

    def get_s3_endpoint_url(self) -> str | None:
        return self.endpoint_url


@pytest.fixture(autouse=True)
def hook_module():
    """Make the fake hook importable from the Amazon provider, whichever version is installed."""
    module = ModuleType(HOOK_MODULE)
    module.AwsDuckDBHook = FakeAwsDuckDBHook  # type: ignore[attr-defined]
    parents = {
        name: sys.modules.get(name) or ModuleType(name)
        for name in ("airflow.providers.amazon", "airflow.providers.amazon.aws", "airflow.providers.amazon.aws.hooks")
    }
    with patch.dict(sys.modules, {**parents, HOOK_MODULE: module}):
        yield


@pytest.fixture()
def mock_duckdb_aws_conn():
    """Sets the connection Airflow returns."""
    conn = Connection(conn_id="duckdb_aws", conn_type="duckdb_aws", host="/tmp/jaffle_shop.duckdb")
    with patch("cosmos.profiles.base.BaseHook.get_connection", autospec=True, return_value=conn):
        yield conn


def create_mapping(profile_args: dict[str, object] | None = None, **hook_args: str | None) -> DuckDBAwsProfileMapping:
    """Create a mapping whose hook is configured with ``hook_args``."""
    mapping = DuckDBAwsProfileMapping("duckdb_aws", profile_args=profile_args)
    mapping.hook = FakeAwsDuckDBHook(**hook_args)  # type: ignore
    return mapping


def test_profile_mapping_selected(mock_duckdb_aws_conn: Connection) -> None:
    mapping = get_automatic_profile_mapping(mock_duckdb_aws_conn.conn_id)

    assert isinstance(mapping, DuckDBAwsProfileMapping)
    assert mapping.hook.duckdb_conn_id == "duckdb_aws"


def test_other_connection_types_are_not_claimed(mock_duckdb_aws_conn: Connection) -> None:
    mock_duckdb_aws_conn.conn_type = "duckdb"

    assert not DuckDBAwsProfileMapping("duckdb_aws").can_claim_connection()


def test_profile_with_config_strategy(mock_duckdb_aws_conn: Connection) -> None:
    mapping = create_mapping()

    assert mapping.profile == {
        "type": "duckdb",
        "path": "/tmp/jaffle_shop.duckdb",
        "config_options": CONNECT_CONFIG,
        "secrets": [
            {
                "type": "s3",
                "provider": "config",
                "region": "eu-west-1",
                "key_id": "{{ env_var('COSMOS_CONN_DUCKDB_AWS_KEY_ID') }}",
                "secret": "{{ env_var('COSMOS_CONN_DUCKDB_AWS_SECRET') }}",
            }
        ],
    }
    # The same credentials as the profile was made with: a second lookup would return test-key-2.
    assert mapping.env_vars == {
        "COSMOS_CONN_DUCKDB_AWS_KEY_ID": "test-key-1",
        "COSMOS_CONN_DUCKDB_AWS_SECRET": "test-secret-1",
    }


def test_session_token_is_read_from_the_environment(mock_duckdb_aws_conn: Connection) -> None:
    mapping = create_mapping(token="test-token")

    assert mapping.profile["secrets"][0]["session_token"] == "{{ env_var('COSMOS_CONN_DUCKDB_AWS_SESSION_TOKEN') }}"
    assert mapping.env_vars["COSMOS_CONN_DUCKDB_AWS_SESSION_TOKEN"] == "test-token"


@pytest.mark.parametrize("chain", [None, "env;sts"])
def test_credential_chain_strategy_leaves_the_credentials_to_duckdb(
    mock_duckdb_aws_conn: Connection, chain: str | None
) -> None:
    mapping = create_mapping(credential_strategy="credential_chain", credential_chain=chain)

    expected = {"type": "s3", "provider": "credential_chain", "region": "eu-west-1", "refresh": "auto"}
    assert mapping.profile["secrets"] == [expected | ({"chain": chain} if chain else {})]
    assert mapping.env_vars == {}
    assert mapping.hook.aws_hook.calls == 0


def test_none_strategy_creates_no_secret(mock_duckdb_aws_conn: Connection) -> None:
    mapping = create_mapping(credential_strategy="none")

    assert mapping.profile["secrets"] == []
    assert mapping.env_vars == {}


@pytest.mark.parametrize(
    "endpoint_url, expected",
    [
        (None, {}),
        ("https://s3.example.com", {"endpoint": "s3.example.com", "url_style": "path"}),
        ("s3.example.com:9000", {"endpoint": "s3.example.com:9000", "url_style": "path"}),
        ("http://minio:9000", {"endpoint": "minio:9000", "url_style": "path", "use_ssl": False}),
    ],
)
def test_endpoint(mock_duckdb_aws_conn: Connection, endpoint_url: str | None, expected: dict[str, object]) -> None:
    secret = create_mapping(endpoint_url=endpoint_url).profile["secrets"][0]

    assert {key: secret[key] for key in ("endpoint", "url_style", "use_ssl") if key in secret} == expected


def test_database_in_extra_wins_over_host(mock_duckdb_aws_conn: Connection) -> None:
    mock_duckdb_aws_conn.extra = '{"database": "/tmp/extra.duckdb"}'

    assert create_mapping().profile["path"] == "/tmp/extra.duckdb"


def test_in_memory_database_has_no_path(mock_duckdb_aws_conn: Connection) -> None:
    mock_duckdb_aws_conn.host = None

    assert "path" not in create_mapping().profile


def test_profile_args_overrides(mock_duckdb_aws_conn: Connection) -> None:
    profile = create_mapping(profile_args={"path": "other.duckdb", "external_root": "s3://bucket/run"}).profile

    assert profile["path"] == "other.duckdb"
    assert profile["external_root"] == "s3://bucket/run"


def test_templated_conn_id_caches_no_hook(mock_duckdb_aws_conn: Connection) -> None:
    mapping = DuckDBAwsProfileMapping("{{ params.conn_id }}")
    with pytest.raises(CosmosValueError, match="is a Jinja template"):
        mapping.profile

    # What Cosmos does when the task runs.
    mapping.conn_id = "duckdb_aws"

    assert mapping.hook.duckdb_conn_id == "duckdb_aws"
