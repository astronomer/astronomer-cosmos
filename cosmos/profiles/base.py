"""
This module contains a base class that other profile mappings should
inherit from to ensure consistency.
"""

from __future__ import annotations

import hashlib
import json
import re
import warnings
from abc import ABC, abstractmethod
from dataclasses import dataclass, fields
from typing import TYPE_CHECKING, Any, Literal

import yaml

try:
    from airflow.sdk.bases.hook import BaseHook
except ImportError:  # Since Airflow 3.1, the BaseHook is in the airflow.sdk.bases.hook module
    from airflow.hooks.base import BaseHook

from cosmos.exceptions import CosmosValueError
from cosmos.log import get_logger

if TYPE_CHECKING:
    from airflow.models import Connection

DBT_PROFILE_TYPE_FIELD = "type"
DBT_PROFILE_METHOD_FIELD = "method"

logger = get_logger(__name__)

_UNPARSABLE_PROFILE_PLACEHOLDER = "<profile contents not logged, could not be parsed for redaction>"
_SENSITIVE_KEY_PATTERN = re.compile(r"password|secret|token|key|passphrase", re.IGNORECASE)
_ENV_VAR_REFERENCE_PATTERN = re.compile(r"\{\{-?\s*env_var\(\s*(?:'[^']+'|\"[^\"]+\")\s*\)\s*-?\}\}")


def _is_env_var_reference(value: Any) -> bool:
    return isinstance(value, str) and bool(_ENV_VAR_REFERENCE_PATTERN.fullmatch(value.strip()))


def _redact_profile_value(value: Any, secret_fields: set[str]) -> Any:
    if isinstance(value, dict):
        redacted: dict[Any, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            is_sensitive = key_str in secret_fields or bool(_SENSITIVE_KEY_PATTERN.search(key_str))
            if isinstance(v, dict):
                redacted[k] = _redact_profile_value(v, secret_fields)
            elif isinstance(v, list):
                redacted[k] = [
                    (
                        _redact_profile_value(item, secret_fields)
                        if isinstance(item, (dict, list))
                        else (
                            "***" if (is_sensitive and item is not None and not _is_env_var_reference(item)) else item
                        )
                    )
                    for item in v
                ]
            elif is_sensitive and v is not None and not _is_env_var_reference(v):
                redacted[k] = "***"
            else:
                redacted[k] = v
        return redacted
    if isinstance(value, list):
        return [_redact_profile_value(item, secret_fields) for item in value]
    return value


LOG_FORMAT_VALUES = ("text", "json", "default")


def is_jinja_template(value: Any) -> bool:
    return isinstance(value, str) and ("{{" in value or "{%" in value)


@dataclass
class DbtProfileConfigVars:
    send_anonymous_usage_stats: bool | None = False
    partial_parse: bool | None = None
    use_experimental_parser: bool | None = None
    static_parser: bool | None = None
    printer_width: int | None = None
    write_json: bool | None = None
    warn_error: bool | None = None
    warn_error_options: dict[Literal["include", "exclude"], Any] | None = None
    log_format: Literal["text", "json", "default"] | None = None
    debug: bool | None = None
    version_check: bool | None = None

    def __post_init__(self) -> None:
        if self.send_anonymous_usage_stats is not None and not isinstance(self.send_anonymous_usage_stats, bool):
            raise ValueError(
                "send_anonymous_usage_stats must be a boolean or None, "
                f"got {type(self.send_anonymous_usage_stats).__name__}"
            )
        if self.log_format is not None and self.log_format not in LOG_FORMAT_VALUES:
            raise ValueError(f"log_format must be one of {LOG_FORMAT_VALUES}, got {self.log_format!r}")

    def as_dict(self) -> dict[str, Any] | None:
        result = {f.name: getattr(self, f.name) for f in fields(self) if getattr(self, f.name) is not None}
        if result != {}:
            return result
        return None


class BaseProfileMapping(ABC):
    """
    A base class that other profile mappings should inherit from to ensure consistency.
    Responsible for mapping Airflow connections to dbt profiles.
    """

    airflow_connection_type: str = "unset"
    dbt_profile_type: str = "unset"
    dbt_profile_method: str | None = None
    is_community: bool = False

    required_fields: list[str] = []
    secret_fields: list[str] = []
    airflow_param_mapping: dict[str, str | list[str]] = {}

    _conn: Connection | None = None

    def __init__(
        self,
        conn_id: str,
        profile_args: dict[str, Any] | None = None,
        disable_event_tracking: bool | None = None,
        dbt_config_vars: DbtProfileConfigVars | None = None,
    ):
        self.conn_id = conn_id
        self.profile_args = profile_args or {}
        self._validate_profile_args()
        self.disable_event_tracking = disable_event_tracking
        self.dbt_config_vars = dbt_config_vars
        self._validate_disable_event_tracking()

    def version(self, profile_name: str, target_name: str, mock_profile: bool = False) -> str:
        """
        Generate SHA-256 hash digest based on the provided profile, profile and target names.

        :param profile_name: Name of the DBT profile.
        :param target_name: Name of the DBT target
        :param mock_profile: If True, use a mock profile.
        """
        if mock_profile:
            profile = self.mock_profile
        else:
            profile = self.profile
        profile["profile_name"] = profile_name
        profile["target_name"] = target_name
        hash_object = hashlib.sha256(json.dumps(profile, sort_keys=True).encode())
        return hash_object.hexdigest()

    def _validate_profile_args(self) -> None:
        """
        Check if profile_args contains keys that should not be overridden from the
        class variables when creating the profile.
        """
        for profile_field in [DBT_PROFILE_TYPE_FIELD, DBT_PROFILE_METHOD_FIELD]:
            if profile_field in self.profile_args and self.profile_args.get(profile_field) != getattr(
                self, f"dbt_profile_{profile_field}"
            ):
                raise CosmosValueError(
                    "`profile_args` for {0} has {1}='{2}' that will override the dbt profile required value of '{3}'. "
                    "To fix this, remove {1} from `profile_args`.".format(
                        self.__class__.__name__,
                        profile_field,
                        self.profile_args.get(profile_field),
                        getattr(self, f"dbt_profile_{profile_field}"),
                    )
                )

    def _validate_disable_event_tracking(self) -> None:
        """
        Check if disable_event_tracking is set and warn that it is deprecated.
        """
        if self.disable_event_tracking:
            warnings.warn(
                "Disabling dbt event tracking is deprecated since Cosmos 1.3 and will be removed in Cosmos 2.0. "
                "Use dbt_config_vars=DbtProfileConfigVars(send_anonymous_usage_stats=False) instead.",
                DeprecationWarning,
            )
            if (
                isinstance(self.dbt_config_vars, DbtProfileConfigVars)
                and self.dbt_config_vars.send_anonymous_usage_stats is not None
            ):
                raise CosmosValueError(
                    "Cannot set both disable_event_tracking and "
                    "dbt_config_vars=DbtProfileConfigVars(send_anonymous_usage_stats ..."
                )

    @property
    def conn(self) -> Connection:
        """Returns the Airflow connection."""
        if is_jinja_template(self.conn_id):
            raise CosmosValueError(
                f"conn_id {self.conn_id!r} is a Jinja template, rendered only when a task runs. "
                "Enable the mock profile or use LoadMode.DBT_MANIFEST."
            )
        if self._conn is None or self._conn.conn_id != self.conn_id:
            conn = BaseHook.get_connection(self.conn_id)
            if not conn:
                raise CosmosValueError(f"Could not find connection {self.conn_id}.")

            self._conn = conn

        return self._conn

    def can_claim_connection(self) -> bool:
        """
        Return whether the connection is valid for this profile mapping.
        """
        if self.conn.conn_type != self.airflow_connection_type:
            return False

        generated_profile = self.profile

        for field in self.required_fields:
            # if it's a secret field, check if we can get it
            if field in self.secret_fields:
                if not self.get_dbt_value(field):
                    logger.info(
                        "Not using mapping %s because %s is not set",
                        self.__class__.__name__,
                        field,
                    )
                    return False

            # otherwise, check if it's in the generated profile
            if not generated_profile.get(field):
                logger.info(
                    "Not using mapping %s because %s is not set",
                    self.__class__.__name__,
                    field,
                )
                return False

        return True

    @property
    @abstractmethod
    def profile(self) -> dict[str, Any]:
        """
        Return a dbt profile based on the Airflow connection.
        """
        raise NotImplementedError

    @property
    def mock_profile(self) -> dict[str, Any]:
        """
        Mocks a dbt profile based on the required parameters. Useful for testing and parsing,
        where live connection values don't matter.
        """
        mock_profile = {
            DBT_PROFILE_TYPE_FIELD: self.dbt_profile_type,
        }

        if self.dbt_profile_method:
            mock_profile[DBT_PROFILE_METHOD_FIELD] = self.dbt_profile_method

        for field in self.required_fields:
            # if someone has passed in a value for this field, use it
            if self.profile_args.get(field):
                mock_profile[field] = self.profile_args[field]

            # otherwise, use the default value
            else:
                mock_profile[field] = "mock_value"

        return mock_profile

    @property
    def env_vars(self) -> dict[str, str]:
        """Returns a dictionary of environment variables that should be set based on self.secret_fields."""
        env_vars = {}

        for field in self.secret_fields:
            env_var_name = self.get_env_var_name(field)
            value = self.get_dbt_value(field)

            if value is None:
                airflow_fields = self.airflow_param_mapping.get(field, [])
                if isinstance(airflow_fields, str):
                    airflow_fields = [airflow_fields]
                connection_fields = ", ".join(repr(item) for item in airflow_fields) or "none"
                raise CosmosValueError(
                    f"{type(self).__name__} could not resolve required dbt profile field {field!r} from profile_args "
                    f"or Airflow connection {self.conn_id!r} (connection fields: {connection_fields}). "
                    "Check that the connection uses the authentication method expected by this profile mapping."
                )

            env_vars[env_var_name] = str(value)

        if self.disable_event_tracking:
            env_vars["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "False"
            env_vars["DO_NOT_TRACK"] = "1"

        return env_vars

    def get_profile_file_contents(
        self, profile_name: str, target_name: str = "cosmos_target", use_mock_values: bool = False
    ) -> str:
        """
        Translates the profile into a string that can be written to a profiles.yml file.
        """
        if use_mock_values:
            profile_vars = self.mock_profile
            logger.info("Using mock values for profile %s", profile_name)
        else:
            profile_vars = self.profile
            logger.info("Using real values for profile %s", profile_name)

        # filter out any null values
        profile_vars = {k: v for k, v in profile_vars.items() if v is not None}

        profile_contents: dict[str, Any] = {
            profile_name: {
                "target": target_name,
                "outputs": {target_name: profile_vars},
            }
        }

        if self.dbt_config_vars:
            profile_contents[profile_name]["config"] = self.dbt_config_vars.as_dict()

        return str(yaml.dump(profile_contents, indent=4))

    def get_redacted_profile_file_contents(
        self,
        profile_name: str,
        target_name: str = "cosmos_target",
        use_mock_values: bool = False,
        profile_contents: str | None = None,
    ) -> str:
        """
        Translates the profile into a string that can be written to a profiles.yml file,
        or redacts an already-rendered profiles.yml string, redacting literal values for
        secret_fields and sensitive keys with '***' while keeping env_var(...) references.
        """
        if profile_contents is None:
            profile_contents = self.get_profile_file_contents(
                profile_name=profile_name, target_name=target_name, use_mock_values=use_mock_values
            )

        try:
            profile_data = yaml.safe_load(profile_contents)
        except yaml.YAMLError:
            return _UNPARSABLE_PROFILE_PLACEHOLDER

        if not isinstance(profile_data, dict):
            return _UNPARSABLE_PROFILE_PLACEHOLDER

        profile_entry = profile_data.get(profile_name)
        if not isinstance(profile_entry, dict):
            return _UNPARSABLE_PROFILE_PLACEHOLDER

        outputs = profile_entry.get("outputs")
        if not isinstance(outputs, dict):
            return _UNPARSABLE_PROFILE_PLACEHOLDER

        target_outputs = outputs.get(target_name)
        if not isinstance(target_outputs, dict):
            return _UNPARSABLE_PROFILE_PLACEHOLDER

        redacted_profile = _redact_profile_value(profile_data, set(self.secret_fields))
        return str(yaml.dump(redacted_profile, indent=4))

    def _get_airflow_conn_field(self, airflow_field: str) -> Any:
        # make sure there's no "extra." prefix
        if airflow_field.startswith("extra."):
            airflow_field = airflow_field.replace("extra.", "", 1)
            value = self.conn.extra_dejson.get(airflow_field)
        elif airflow_field.startswith("extra__"):
            value = self.conn.extra_dejson.get(airflow_field)
        else:
            value = getattr(self.conn, airflow_field, None)

        return value

    def get_dbt_value(self, name: str) -> Any:
        """
        Gets values for the dbt profile based on the required_by_dbt and required_in_profile_args lists.
        Precedence is:
        1. profile_args
        2. conn
        """
        # if it's in profile_args, return that
        if self.profile_args.get(name):
            return self.profile_args[name]

        # if it has an entry in airflow_param_mapping, we can get it from conn
        if name in self.airflow_param_mapping:
            airflow_fields = self.airflow_param_mapping[name]

            if isinstance(airflow_fields, str):
                airflow_fields = [airflow_fields]

            for airflow_field in airflow_fields:
                value = self._get_airflow_conn_field(airflow_field)
                if not value:
                    continue
                # if there's a transform method, use it
                if hasattr(self, f"transform_{name}"):
                    return getattr(self, f"transform_{name}")(value)

                return value

        # otherwise, we don't have it - return None
        return None

    @property
    def mapped_params(self) -> dict[str, Any]:
        """Turns the self.airflow_param_mapping into a dictionary of dbt fields and their values."""
        mapped_params = {
            DBT_PROFILE_TYPE_FIELD: self.dbt_profile_type,
        }

        if self.dbt_profile_method:
            mapped_params[DBT_PROFILE_METHOD_FIELD] = self.dbt_profile_method

        for dbt_field in self.airflow_param_mapping:
            mapped_params[dbt_field] = self.get_dbt_value(dbt_field)

        return mapped_params

    @classmethod
    def filter_null(cls, args: dict[str, Any]) -> dict[str, Any]:
        """
        Filters out null values from a dictionary.
        """
        return {k: v for k, v in args.items() if v is not None}

    @classmethod
    def get_env_var_name(cls, field_name: str) -> str:
        """
        Return the name of an environment variable.
        """
        return f"COSMOS_CONN_{cls.airflow_connection_type.upper()}_{field_name.upper()}"

    @classmethod
    def get_env_var_format(cls, field_name: str) -> str:
        """
        Return the format for an environment variable name.
        """
        env_var_name = cls.get_env_var_name(field_name)
        # need to double the brackets to escape them in the template
        return f"{{{{ env_var('{env_var_name}') }}}}"
