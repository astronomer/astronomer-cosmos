"""Duckdb Airflow connection -> dbt profile mappings"""

from .aws import DuckDBAwsProfileMapping
from .user_pass import DuckDBUserPasswordProfileMapping

__all__ = ["DuckDBAwsProfileMapping", "DuckDBUserPasswordProfileMapping"]
