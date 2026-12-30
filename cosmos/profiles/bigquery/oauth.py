"""Maps Airflow GCP connections to dbt BigQuery profiles that uses oauth via gcloud, if they don't use key file or JSON."""

from __future__ import annotations

from typing import Any

from cosmos.profiles.base import BaseProfileMapping


class GoogleCloudOauthProfileMapping(BaseProfileMapping):
    """
    Maps Airflow GCP connections to dbt BigQuery profiles that uses oauth via gcloud,
    if they don't use key file or JSON.

    https://docs.getdbt.com/docs/local/connect-data-platform/bigquery-setup
    https://airflow.apache.org/docs/apache-airflow-providers-google/stable/connections/gcp.html
    """

    airflow_connection_type: str = "google_cloud_platform"
    dbt_profile_type: str = "bigquery"
    dbt_profile_method: str = "oauth"

    required_fields = [
        "project",
        "dataset",
    ]

    # Providing parity with other profile types for BigQuery
    airflow_param_mapping = {
        "project": ["extra.project", "extra__google_cloud_platform__project"],
        "dataset": ["extra.dataset", "extra__google_cloud_platform__dataset"],
        "execution_project": "extra.execution_project",
    }

    @property
    def profile(self) -> dict[str, Any | None]:
        """Generates profile. Defaults `threads` to 1."""
        profile = {
            **self.mapped_params,
            "method": "oauth",
            "threads": 1,
            **self.profile_args,
        }
        # Optional field: dbt falls back to ``project`` when it is not set
        if profile.get("execution_project") is None:
            profile.pop("execution_project", None)
        return profile

    @property
    def mock_profile(self) -> dict[str, Any | None]:
        """Generates mock profile. Defaults `threads` to 1."""
        parent_mock_profile = super().mock_profile

        return {
            **parent_mock_profile,
            "threads": 1,
        }
