"""Tests for the BigQuery profile."""

import json
from unittest.mock import patch

import pytest
from airflow.models.connection import Connection

from cosmos.profiles import get_automatic_profile_mapping
from cosmos.profiles.bigquery.oauth import (
    GoogleCloudOauthProfileMapping,
)


@pytest.fixture()
def mock_bigquery_conn(request):
    """
    Mocks and returns an Airflow BigQuery connection.
    """
    extra = {"project": "my_project", "dataset": "my_dataset"} if not hasattr(request, "param") else request.param
    conn = Connection(
        conn_id="my_bigquery_connection",
        conn_type="google_cloud_platform",
        extra=json.dumps(extra),
    )

    with patch("cosmos.profiles.base.BaseHook.get_connection", return_value=conn):
        yield conn


@pytest.fixture()
def mock_bigquery_conn_extra_gcp():
    """
    Mocks and returns an Airflow BigQuery connection with:
        - extra__google_cloud_platform__dataset
        - extra__google_cloud_platform__project
    """
    extra = {
        "extra__google_cloud_platform__project": "my_project",
        "extra__google_cloud_platform__dataset": "my_dataset",
    }
    conn = Connection(
        conn_id="my_bigquery_connection",
        conn_type="google_cloud_platform",
        extra=json.dumps(extra),
    )
    with patch("cosmos.profiles.base.BaseHook.get_connection", return_value=conn):
        yield conn


def test_bigquery_mapping_selected(mock_bigquery_conn: Connection):
    profile_mapping = get_automatic_profile_mapping(mock_bigquery_conn.conn_id, {})
    assert isinstance(profile_mapping, GoogleCloudOauthProfileMapping)


@pytest.mark.parametrize(
    "mock_bigquery_conn", [{"project": "my_project"}, {"dataset": "my_dataset"}, {}], indirect=True
)
def test_connection_claiming_fails(mock_bigquery_conn: Connection) -> None:
    """
    Tests that the BigQuery profile mapping claims the correct connection type.
    """
    profile_mapping = GoogleCloudOauthProfileMapping(mock_bigquery_conn)
    assert not profile_mapping.can_claim_connection()


def test_connection_claiming_succeeds(mock_bigquery_conn: Connection):
    profile_mapping = GoogleCloudOauthProfileMapping(mock_bigquery_conn, {})
    assert profile_mapping.can_claim_connection()


def test_profile(mock_bigquery_conn: Connection):
    profile_mapping = GoogleCloudOauthProfileMapping(mock_bigquery_conn, {})
    expected = {
        "type": "bigquery",
        "method": "oauth",
        "project": "my_project",
        "dataset": "my_dataset",
        "threads": 1,
    }
    assert profile_mapping.profile == expected


def test_extra_gcp_fields(mock_bigquery_conn_extra_gcp: Connection):
    """
    Validate that using extra__google_cloud_platform__project properly sets the project and dataset fields.
    """
    profile_mapping = GoogleCloudOauthProfileMapping(mock_bigquery_conn_extra_gcp, {})
    expected = {
        "type": "bigquery",
        "method": "oauth",
        "project": "my_project",
        "dataset": "my_dataset",
        "threads": 1,
    }
    assert profile_mapping.profile == expected


def test_execution_project(mock_bigquery_conn: Connection):
    """execution_project is optional, read from the connection extra and overridden by profile_args."""
    conn = mock_bigquery_conn
    profile_mapping = GoogleCloudOauthProfileMapping(conn, {})
    assert "execution_project" not in profile_mapping.profile

    conn.extra = json.dumps({**conn.extra_dejson, "execution_project": "exec_project"})
    assert profile_mapping.profile["execution_project"] == "exec_project"

    profile_mapping.profile_args = {"execution_project": "args_project"}
    assert profile_mapping.profile["execution_project"] == "args_project"


def test_execution_project_missing_from_param_mapping(mock_bigquery_conn: Connection):
    """A subclass may override ``airflow_param_mapping`` without ``execution_project``."""

    class CustomProfileMapping(GoogleCloudOauthProfileMapping):
        airflow_param_mapping = {"project": "extra.project", "dataset": "extra.dataset"}

    assert "execution_project" not in CustomProfileMapping(mock_bigquery_conn, {}).profile
