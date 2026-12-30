from __future__ import annotations

import base64
import inspect
import json
import re
import time
import zlib
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import jinja2

from cosmos.operators.base import _sanitize_xcom_key, resolve_templated_bool

# Marker written by the setup-async mock into flushed run SQL (must stay in sync
# with ``_COSMOS_ASYNC_RELATION_PREFIX`` inside ``_SNOWFLAKE_SETUP_ASYNC_MOCK_SCRIPT``).
_COSMOS_ASYNC_RELATION_PREFIX = "-- cosmos_async_relation:"
_MOCK_PROFILE_SENTINEL = "mock_value"
_QUERY_TAG_RE = re.compile(
    r"alter\s+session\s+set\s+query_tag\s*=\s*(?:'(?P<sq>(?:\\'|[^'])*)'|\"(?P<dq>(?:\\\"|[^\"])*)\")",
    re.IGNORECASE,
)
# Session directives that can sit between a query_tag set and model work (USE WAREHOUSE,
# other ALTER SESSION). Not treated as "model work" for query_tag selection.
_SESSION_OR_EMPTY_STMT_RE = re.compile(r"^(?:alter\s+session|use)\b", re.IGNORECASE)

try:
    from airflow.providers.snowflake.operators.snowflake import SnowflakeSqlApiOperator
except ImportError:
    raise ImportError(
        "Could not import SnowflakeSqlApiOperator. Ensure you've installed the Snowflake provider "
        "separately or with `pip install 'astronomer-cosmos[snowflake]'` "
        "(requires apache-airflow-providers-snowflake)."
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
from cosmos.constants import AIRFLOW_VERSION
from cosmos.dataset import get_dataset_alias_name
from cosmos.exceptions import CosmosValueError
from cosmos.operators.local import AbstractDbtLocalBase, render_templated_conn_id
from cosmos.settings import remote_target_path, remote_target_path_conn_id

DEFAULT_PRODUCER_ASYNC_TASK_ID = "dbt_setup_async"

# Self-contained source installed into the setup-async virtualenv next to the dbt
# entrypoint. The venv has dbt-snowflake but not Cosmos, so this script cannot import
# cosmos. SetupAsyncOperator writes the file and inserts ``install()`` into the dbt
# script; ``_mock_snowflake_adapter`` execs the same source for in-process use.
#
# Design (vs call-stack inspection):
# - ModelRunner.execute sets a thread-local with the current model unique_id, so writes
#   are attributed without walking frames for a jinja ``context``.
# - Unsupported materializations / strategies / on_schema_change values raise clearly
#   during setup instead of shipping incomplete or silently wrong SQL.
_SNOWFLAKE_SETUP_ASYNC_MOCK_SCRIPT = r'''
"""Cosmos setup-async mock for dbt-snowflake (installed next to the dbt entrypoint)."""

from __future__ import annotations

import atexit
import json
import re
import threading
from pathlib import Path

_SUPPORTED_MATERIALIZATIONS = frozenset({"table", "view", "incremental"})
_SUPPORTED_INCREMENTAL_STRATEGIES = frozenset({"merge", "delete+insert", "append", "insert_overwrite"})
_DEFAULT_ON_SCHEMA_CHANGE = "ignore"
# Written into flushed run SQL so async model tasks can emit Asset URIs without
# relying on ``dbt ls`` (which uses mock_value for connection-sourced fields).
_COSMOS_ASYNC_RELATION_PREFIX = "-- cosmos_async_relation:"

_METADATA_STARTS = ("show", "describe", "desc", "select", "explain", "list", "ls")
_SESSION_STARTS = ("use", "alter session")
_WRITE_KEYWORDS = re.compile(
    r"\b(insert|update|delete|merge|create|drop|alter|truncate|copy|put|remove|undrop|"
    r"grant|revoke|call|execute|begin|commit|rollback)\b"
)

_installed = False


def split_sql_statements(sql: str) -> list[str]:
    """Split SQL on top-level semicolons, respecting quotes and comments.

    Matches the practical behaviour of snowflake-connector ``split_statements`` for
    hooks that mix session/metadata statements with writes.
    """
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(sql)
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                i += 2
                in_block_comment = False
                continue
            i += 1
            continue

        if in_single:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_single = False
            i += 1
            continue

        if in_double:
            buf.append(ch)
            if ch == '"' and nxt == '"':
                buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_double = False
            i += 1
            continue

        if ch == "-" and nxt == "-":
            buf.append(ch)
            buf.append(nxt)
            i += 2
            in_line_comment = True
            continue

        if ch == "/" and nxt == "*":
            buf.append(ch)
            buf.append(nxt)
            i += 2
            in_block_comment = True
            continue

        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue

        if ch == '"':
            in_double = True
            buf.append(ch)
            i += 1
            continue

        if ch == ";":
            buf.append(ch)
            statement = "".join(buf).strip()
            if statement:
                statements.append(statement)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    trailing = "".join(buf).strip()
    if trailing:
        statements.append(trailing)
    return statements


def strip_comments(sql: str) -> str:
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
    sql = re.sub(r"--[^\n]*", " ", sql)
    return " ".join(sql.lower().split())


def _normalized_statement(sql: str) -> str:
    return strip_comments(sql).lstrip("( ")


def is_session_statement(sql: str) -> bool:
    """True for USE / ALTER SESSION directives (including warehouse and query_tag)."""
    statement = _normalized_statement(sql)
    return bool(statement) and statement.startswith(_SESSION_STARTS)


def is_metadata_read(sql: str) -> bool:
    """True for single-statement metadata reads safe to run during setup.

    ``SELECT`` that calls ``SYSTEM$`` is treated as not metadata: those can have
    side effects (wait/cancel) and must not run against the warehouse during setup.
    """
    statement = _normalized_statement(sql)
    if not statement:
        return False
    if statement.startswith("with"):
        return _WRITE_KEYWORDS.search(statement) is None and "system$" not in statement
    if statement.startswith("select"):
        return "system$" not in statement
    return statement.startswith(_METADATA_STARTS)


def is_read_only(sql: str) -> bool:
    """True when every statement is a metadata read or session directive.

    Multi-statement strings that mix a leading read/session statement with a write
    return False so setup mocks (and records or rejects) the whole batch.
    """
    statements = split_sql_statements(sql)
    if not statements:
        return False
    return all(is_metadata_read(statement) or is_session_statement(statement) for statement in statements)


def is_schema_ddl(sql: str) -> bool:
    """Return True for CREATE SCHEMA statements mocked during setup.

    CREATE DATABASE is intentionally not captured: dbt-snowflake does not emit it,
    and replaying ``CREATE DATABASE IF NOT EXISTS`` fails for roles without that
    privilege even when the database already exists.
    """
    statement = strip_comments(sql).lstrip("( ")
    return statement.startswith("create schema")


def _ensure_semicolon(sql: str) -> str:
    statement = sql.strip()
    if statement and not statement.endswith(";"):
        statement += ";"
    return statement


def _config_value(config: object, key: str, default: object = None) -> object:
    if config is None:
        return default
    getter = getattr(config, "get", None)
    if callable(getter):
        try:
            value = getter(key)
        except Exception:
            value = None
        if value is not None:
            return value
    try:
        return getattr(config, key)
    except Exception:
        return default


def _sql_preview(sql: str, limit: int = 200) -> str:
    preview = " ".join(str(sql).split())
    if len(preview) > limit:
        return preview[:limit] + "..."
    return preview


def require_dbt_core_1x() -> None:
    """Raise when dbt Fusion / dbt 2.x is installed instead of dbt-core 1.x."""
    try:
        from importlib.metadata import PackageNotFoundError, version as pkg_version
    except ImportError:  # pragma: no cover
        from importlib_metadata import PackageNotFoundError, version as pkg_version  # type: ignore

    found: list[tuple[str, str]] = []
    for dist in ("dbt-oss", "dbt-core", "dbt"):
        try:
            found.append((dist, pkg_version(dist)))
        except PackageNotFoundError:
            continue

    for dist, ver in found:
        major_token = ver.split(".")[0].lstrip("vV")
        digits = "".join(ch for ch in major_token if ch.isdigit())
        major = int(digits) if digits else 0
        if dist == "dbt-oss" or major >= 2:
            raise RuntimeError(
                "Cosmos ExecutionMode.AIRFLOW_ASYNC on Snowflake requires dbt-core 1.x "
                f"with dbt-snowflake. Found {dist}=={ver}, which is not supported. "
                "Use ExecutionMode.LOCAL or pin dbt-snowflake to a 1.x release."
            )


def reject_unsupported_model(model: object) -> None:
    """Raise when a model cannot be compiled safely for Snowflake AIRFLOW_ASYNC."""
    unique_id = getattr(model, "unique_id", None) or "<unknown>"
    get_materialization = getattr(model, "get_materialization", None)
    if callable(get_materialization):
        materialization = get_materialization()
    else:
        materialization = _config_value(getattr(model, "config", None), "materialized", "view")
    materialization = str(materialization or "").lower()
    if materialization not in _SUPPORTED_MATERIALIZATIONS:
        raise RuntimeError(
            f"Cosmos ExecutionMode.AIRFLOW_ASYNC on Snowflake does not support materialization "
            f"{materialization!r} for {unique_id}. Supported materializations: "
            f"{', '.join(sorted(_SUPPORTED_MATERIALIZATIONS))}."
        )

    config = getattr(model, "config", None)
    persist_docs = _config_value(config, "persist_docs", None)
    if isinstance(persist_docs, dict) and persist_docs.get("columns"):
        raise RuntimeError(
            f"Cosmos ExecutionMode.AIRFLOW_ASYNC on Snowflake does not support persist_docs "
            f"with columns enabled for {unique_id}: setup async does not create the relation, "
            "so dbt emits incomplete ALTER TABLE ... ALTER COLUMN COMMENT SQL. "
            "Disable columns in persist_docs or use ExecutionMode.LOCAL."
        )

    if materialization != "incremental":
        return

    strategy = _config_value(config, "incremental_strategy", None)
    if strategy is None or strategy == "" or strategy == "default":
        strategy = "merge"
    strategy = str(strategy).lower()
    if strategy == "microbatch" or strategy not in _SUPPORTED_INCREMENTAL_STRATEGIES:
        raise RuntimeError(
            f"Cosmos ExecutionMode.AIRFLOW_ASYNC on Snowflake does not support incremental_strategy "
            f"{strategy!r} for {unique_id}. Supported strategies: "
            f"{', '.join(sorted(_SUPPORTED_INCREMENTAL_STRATEGIES))}."
        )

    on_schema_change = _config_value(config, "on_schema_change", _DEFAULT_ON_SCHEMA_CHANGE)
    if on_schema_change is None or on_schema_change == "":
        on_schema_change = _DEFAULT_ON_SCHEMA_CHANGE
    on_schema_change = str(on_schema_change).lower()
    if on_schema_change != _DEFAULT_ON_SCHEMA_CHANGE:
        raise RuntimeError(
            f"Cosmos ExecutionMode.AIRFLOW_ASYNC on Snowflake only supports on_schema_change="
            f"{_DEFAULT_ON_SCHEMA_CHANGE!r} (got {on_schema_change!r} for {unique_id}). "
            "Other modes need columns from the temporary relation that setup async does not create, "
            "which can fail setup for the whole DAG or silently drop new columns."
        )


def install() -> None:
    """Patch dbt-snowflake so setup async compiles SQL without running model writes."""
    global _installed
    if _installed:
        return
    _installed = True

    require_dbt_core_1x()

    import agate
    from dbt.adapters.snowflake.connections import SnowflakeConnectionManager

    try:
        from dbt.contracts.graph.nodes import ParsedNode
        from dbt.task.run import ModelRunner
    except ImportError as exc:
        raise RuntimeError(
            "Cosmos ExecutionMode.AIRFLOW_ASYNC on Snowflake requires dbt-core 1.x with "
            "dbt-snowflake (ModelRunner / ParsedNode). dbt Fusion and dbt 2.x are not supported."
        ) from exc

    try:
        from dbt.adapters.contracts.connection import AdapterResponse
    except (ModuleNotFoundError, ImportError):  # pragma: no cover
        from dbt.adapters.base.connections import AdapterResponse

    try:
        from dbt_common.clients.agate_helper import empty_table
    except (ModuleNotFoundError, ImportError):  # pragma: no cover
        from dbt.clients.agate_helper import empty_table

    tls = threading.local()
    lock = threading.Lock()
    writes_by_model: dict[str, list[str]] = {}
    run_path_by_model: dict[str, str] = {}
    relation_by_model: dict[str, dict[str, str]] = {}
    schema_ddls: list[str] = []
    schema_ddl_keys: set[str] = set()
    flushed = {"done": False}

    original_execute = SnowflakeConnectionManager.execute
    original_model_runner_execute = ModelRunner.execute
    original_write_node = ParsedNode.write_node

    def _under_model() -> bool:
        unique_id = getattr(tls, "model_unique_id", None)
        return isinstance(unique_id, str) and unique_id.startswith("model.")

    def _relation_identity(model) -> dict[str, str]:  # type: ignore[no-untyped-def]
        """Capture the resolved relation while setup uses the real profile."""
        identity: dict[str, str] = {}
        for field in ("database", "schema", "alias"):
            value = getattr(model, field, None)
            if value is None:
                continue
            text = str(value).strip()
            if text and text != "mock_value":
                identity[field] = text
        return identity

    def _should_send_to_snowflake(sql_text: str) -> bool:
        """Pass through only statements that must hit Snowflake during setup.

        Outside ModelRunner: metadata reads and session directives (connection setup).
        Under ModelRunner: metadata reads only. Session directives such as
        ``USE WAREHOUSE`` / ``ALTER SESSION SET query_tag`` are mocked and recorded
        so the SQL API session replays them with the model SQL.
        """
        statements = split_sql_statements(sql_text)
        if not statements:
            return False
        if _under_model():
            return all(is_metadata_read(statement) for statement in statements)
        return all(
            is_metadata_read(statement) or is_session_statement(statement) for statement in statements
        )

    def execute(self, sql, auto_begin=False, fetch=None, limit=None):  # type: ignore[no-untyped-def]
        sql_text = str(sql)
        if _should_send_to_snowflake(sql_text):
            return original_execute(self, sql, auto_begin=auto_begin, fetch=fetch, limit=limit)

        result = (AdapterResponse("mock_snowflake_adapter_response"), empty_table())
        unique_id = getattr(tls, "model_unique_id", None)
        # CREATE SCHEMA often runs outside ModelRunner; capture it globally and
        # prepend it to each model run file so the SQL API creates the schema
        # without setup performing warehouse writes.
        if is_schema_ddl(sql_text):
            key = strip_comments(sql_text)
            with lock:
                if key not in schema_ddl_keys:
                    schema_ddl_keys.add(key)
                    schema_ddls.append(sql_text)
        elif isinstance(unique_id, str) and unique_id.startswith("model."):
            with lock:
                writes_by_model.setdefault(unique_id, []).append(sql_text)
        else:
            raise RuntimeError(
                "Cosmos ExecutionMode.AIRFLOW_ASYNC on Snowflake cannot attribute mocked SQL "
                "to a model during setup (often on-run-start / on-run-end project hooks): "
                f"{_sql_preview(sql_text)}. Remove those hooks or use ExecutionMode.LOCAL."
            )
        return result

    def model_runner_execute(self, model, adapter):  # type: ignore[no-untyped-def]
        reject_unsupported_model(model)
        unique_id = getattr(model, "unique_id", None)
        if isinstance(unique_id, str) and unique_id.startswith("model."):
            identity = _relation_identity(model)
            if identity:
                with lock:
                    relation_by_model[unique_id] = identity
        previous = getattr(tls, "model_unique_id", None)
        tls.model_unique_id = unique_id
        try:
            return original_model_runner_execute(self, model, adapter)
        finally:
            tls.model_unique_id = previous

    def write_node(self, project_root, compiled_path, compiled_code):  # type: ignore[no-untyped-def]
        path = str(compiled_path)
        if "/run/" in path or path.startswith("run/"):
            unique_id = getattr(self, "unique_id", None)
            if isinstance(unique_id, str) and unique_id.startswith("model."):
                full_path = path if Path(path).is_absolute() else str(Path(project_root) / path)
                with lock:
                    run_path_by_model[unique_id] = full_path
        return original_write_node(self, project_root, compiled_path, compiled_code)

    def flush() -> None:
        with lock:
            items = list(run_path_by_model.items())
            schema_statements = list(schema_ddls)
            relations = dict(relation_by_model)
        for unique_id, path in items:
            path_obj = Path(path)
            # Skip when the temporary project was already removed (atexit after
            # enable_setup_async_task=False). Prefer enabling the setup task.
            if not path_obj.parent.exists():
                continue
            statements = writes_by_model.get(unique_id, [])
            stored = path_obj.read_text(encoding="utf-8") if path_obj.exists() else ""
            if "__dbt_tmp" in stored.lower() and not any(
                "__dbt_tmp" in statement.lower() and "create" in statement.lower() for statement in statements
            ):
                raise RuntimeError(
                    f"Cosmos setup async could not capture the full SQL for {unique_id}: the stored statement "
                    "references a __dbt_tmp relation, but the statement that creates it was not recorded."
                )

            model_keys = {strip_comments(statement) for statement in statements}
            prefix = [
                _ensure_semicolon(ddl)
                for ddl in schema_statements
                if strip_comments(ddl) not in model_keys
            ]
            relation = relations.get(unique_id)
            if relation:
                prefix = [f"{_COSMOS_ASYNC_RELATION_PREFIX} {json.dumps(relation, sort_keys=True)}"] + prefix

            if statements:
                # Prefer captured statements (hooks, session directives, multi-statement
                # materializations) over dbt's stored run SQL, including the single-
                # statement case where the captured write differs from what dbt wrote.
                parts = prefix + [_ensure_semicolon(statement) for statement in statements]
                path_obj.write_text("\n\n".join(parts) + "\n", encoding="utf-8")
            elif prefix:
                body = stored.strip()
                if body and not body.endswith(";"):
                    body += ";"
                # Drop a prior relation marker from dbt's stored SQL if we rewrite.
                if body.startswith(_COSMOS_ASYNC_RELATION_PREFIX):
                    body = "\n".join(body.splitlines()[1:]).lstrip()
                parts = prefix + ([body] if body else [])
                if parts:
                    path_obj.write_text("\n\n".join(parts) + "\n", encoding="utf-8")
        flushed["done"] = True

    def flush_or_fail() -> None:
        """Run flush; on failure force a non-zero process exit so setup fails clearly."""
        if flushed["done"]:
            return
        try:
            flush()
        except Exception:
            import os
            import traceback

            traceback.print_exc()
            # atexit exceptions are otherwise ignored and dbt can still exit 0.
            os._exit(1)

    from dbt.task.run import RunTask

    # ``RunTask.run`` is the GraphRunnableTask entrypoint across dbt-snowflake 1.8–1.12.
    original_run_task_run = RunTask.run

    def run_task_run_with_flush(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        result = original_run_task_run(self, *args, **kwargs)
        flush()
        return result

    RunTask.run = run_task_run_with_flush

    SnowflakeConnectionManager.execute = execute
    ModelRunner.execute = model_runner_execute
    ParsedNode.write_node = write_node
    globals()["_flush_run_sql"] = flush
    atexit.register(flush_or_fail)
'''


def _load_snowflake_setup_async_mock_namespace() -> dict[str, Any]:
    """Exec the setup-async mock script and return its namespace (no install)."""
    namespace: dict[str, Any] = {"__name__": "_cosmos_snowflake_setup_async_mock"}
    exec(compile(_SNOWFLAKE_SETUP_ASYNC_MOCK_SCRIPT, "<snowflake_setup_async_mock>", "exec"), namespace)
    return namespace


def _mock_snowflake_adapter() -> None:
    """Install the Snowflake setup-async mock in the current process.

    SetupAsyncOperator prefers writing :data:`_SNOWFLAKE_SETUP_ASYNC_MOCK_SCRIPT` next
    to the dbt entrypoint in the setup virtualenv. This callable remains for unit
    tests; production Snowflake async requires ``enable_setup_async_task=True``.
    """
    namespace = _load_snowflake_setup_async_mock_namespace()
    namespace["install"]()


def _configure_snowflake_async_op_args(async_op_obj: Any, **kwargs: Any) -> Any:
    sql = kwargs.get("sql")
    if not sql:
        raise CosmosValueError("Keyword argument 'sql' is required for Snowflake Async operator")
    async_op_obj.sql = sql
    # ``statement_count=0`` tells the Snowflake SQL API that a variable number of
    # statements may be present (multi-statement in one request). Explicit overrides
    # from the caller win.
    if getattr(async_op_obj, "statement_count", None) in (None, 0) and "statement_count" not in kwargs:
        async_op_obj.statement_count = 0
    elif "statement_count" in kwargs:
        async_op_obj.statement_count = kwargs["statement_count"]
    return async_op_obj


def _query_tag_value_from_match(match: re.Match[str]) -> str | None:
    groups = match.groupdict()
    raw = groups.get("sq") if groups.get("sq") is not None else groups.get("dq")
    if raw is None:
        return None
    return raw.replace("\\'", "'").replace('\\"', '"')


def _span_has_model_work(span: str) -> bool:
    """True when ``span`` contains SQL beyond session directives / comments."""
    cleaned = re.sub(r"/\*.*?\*/", " ", span, flags=re.DOTALL)
    cleaned = re.sub(r"--[^\n]*", " ", cleaned)
    for part in cleaned.split(";"):
        statement = " ".join(part.split())
        if not statement:
            continue
        if _SESSION_OR_EMPTY_STMT_RE.match(statement):
            continue
        return True
    return False


def _extract_query_tag_from_sql(sql: str) -> str | None:
    """Return the query_tag in effect while model work runs.

    dbt's real order is ``set model_tag`` → work → ``set profile_tag`` (restore from
    ``unset_query_tag``). The SQL API accepts one ``parameters.query_tag`` per request,
    so we must not pick the trailing restore. Prefer the last tag that still has
    non-session SQL after it (covers custom ``set_query_tag`` macros that retag
    mid-model before more work).
    """
    matches = list(_QUERY_TAG_RE.finditer(sql or ""))
    if not matches:
        return None
    work_tag: str | None = None
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(sql)
        tag = _query_tag_value_from_match(match)
        if tag is not None and _span_has_model_work(sql[match.end() : end]):
            work_tag = tag
    if work_tag is not None:
        return work_tag
    # Session-only SQL (no work after any tag): keep the first set, not a trailing restore.
    return _query_tag_value_from_match(matches[0])


def _parse_relation_from_sql(sql: str) -> dict[str, str]:
    """Parse the setup-async relation marker from flushed run SQL."""
    for line in (sql or "").splitlines():
        stripped = line.strip()
        if not stripped.startswith(_COSMOS_ASYNC_RELATION_PREFIX):
            continue
        payload = stripped[len(_COSMOS_ASYNC_RELATION_PREFIX) :].strip()
        try:
            data = json.loads(payload)
        except json.JSONDecodeError:
            continue
        if not isinstance(data, dict):
            continue
        relation: dict[str, str] = {}
        for key in ("database", "schema", "alias"):
            value = data.get(key)
            if value is None:
                continue
            text = str(value).strip()
            if text and text != _MOCK_PROFILE_SENTINEL:
                relation[key] = text
        return relation
    return {}


def _non_mock_text(*candidates: Any) -> str:
    """First non-empty candidate that is not the Cosmos mock-profile sentinel."""
    for candidate in candidates:
        if candidate is None:
            continue
        text = str(candidate).strip()
        if text and text != _MOCK_PROFILE_SENTINEL:
            return text
    return ""


class DbtRunAirflowAsyncSnowflakeOperator(SnowflakeSqlApiOperator, AbstractDbtLocalBase):  # type: ignore[misc]

    template_fields: Sequence[str] = (
        "snowflake_conn_id",
        "sql",
        "compiled_sql",
        "full_refresh",
        "emit_datasets",
        "account",
        "database",
        "schema",
        "warehouse",
        "role",
    )
    template_fields_renderers = {
        "compiled_sql": "sql",
        "sql": "sql",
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
        if self.profile_config.profile_mapping is None:
            raise CosmosValueError(
                "The `profile_config.profile_mapping` attribute must be defined to use `ExecutionMode.AIRFLOW_ASYNC`"
            )
        self.snowflake_conn_id = self.profile_config.profile_mapping.conn_id
        self.extra_context = extra_context or {}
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

        profile = self.profile_config.profile_mapping.profile

        # Prefer explicit operator_args, then profile fields from ProfileMapping.
        database = kwargs.pop("database", None) or profile.get("database") or None
        schema = kwargs.pop("schema", None) or profile.get("schema") or None
        warehouse = kwargs.pop("warehouse", None) or profile.get("warehouse") or None
        role = kwargs.pop("role", None) or profile.get("role") or None
        self.account = str(kwargs.pop("account", None) or profile.get("account") or "")

        # Default statement_count=0 enables multi-statement requests (variable count).
        # Callers can pass an exact count via operator_args when they prefer.
        statement_count = kwargs.pop("statement_count", 0)

        # Profile-level query_tag is kept on session_parameters for connection-level
        # tooling, but the Snowflake SQL API hook always sends
        # ``parameters.query_tag`` (default ``""``), which overrides session tags.
        # ``execute`` / ``submit_job`` therefore pass the effective tag into
        # ``execute_query``. Per-model tags come from captured ALTER SESSION SQL.
        session_parameters = kwargs.pop("session_parameters", None)
        profile_query_tag = profile.get("query_tag")
        if session_parameters is None and profile_query_tag is not None and str(profile_query_tag) != "":
            session_parameters = {"QUERY_TAG": str(profile_query_tag)}
        self._profile_query_tag = (
            str(profile_query_tag) if profile_query_tag is not None and str(profile_query_tag) != "" else ""
        )

        if kwargs.pop("deferrable", True) is False:
            self.log.warning(
                "DbtRunAirflowAsyncSnowflakeOperator requires deferrable=True. "
                "The provided value of False has been ignored."
            )

        # Airflow 3 compatibility: temporarily inherit only from the provider operator during
        # ``super().__init__``, then restore the full inheritance chain (same pattern as BigQuery).
        DbtRunAirflowAsyncSnowflakeOperator.__bases__ = (SnowflakeSqlApiOperator,)
        super().__init__(
            sql="",  # Populated in execute() from XCom / remote target / compile
            snowflake_conn_id=self.snowflake_conn_id,
            database=database,
            schema=schema,
            warehouse=warehouse,
            role=role,
            statement_count=statement_count,
            session_parameters=session_parameters,
            deferrable=True,
            **kwargs,
        )
        self.async_context = extra_context or {}
        self.async_context["profile_type"] = self.profile_config.get_profile_type()
        self.async_context["async_operator"] = SnowflakeSqlApiOperator
        self.compiled_sql = ""
        # Keep copies for Asset URI emission / RTIF (profile may also live on hook_params).
        self.database = database or ""
        self.schema = schema or ""
        self.warehouse = warehouse or ""
        self.role = role or ""

        DbtRunAirflowAsyncSnowflakeOperator.__bases__ = (
            SnowflakeSqlApiOperator,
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
            self.snowflake_conn_id = self.profile_config.profile_mapping.conn_id

    @property
    def base_cmd(self) -> list[str]:
        return ["run"]

    def get_sql_from_xcom(self, context: Context) -> str:
        start_time = time.time()
        file_path = self.async_context["dbt_node_config"]["file_path"]
        project_dir_parent = str(Path(self.project_dir).parent)
        sql_model_path = str(file_path).replace(project_dir_parent, "").lstrip("/")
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

        file_path = self.async_context["dbt_node_config"]["file_path"]
        dbt_dag_task_group_identifier = self.async_context["dbt_dag_task_group_identifier"]
        run_id = self.async_context["run_id"]

        remote_target_path_str = str(remote_target_path).rstrip("/")

        if TYPE_CHECKING:  # pragma: no cover
            assert self.project_dir is not None

        project_dir_parent = str(Path(self.project_dir).parent)
        relative_file_path = str(file_path).replace(project_dir_parent, "").lstrip("/")
        remote_model_path = (
            f"{remote_target_path_str}/{dbt_dag_task_group_identifier}/{run_id}/run/{relative_file_path}"
        )

        object_storage_path = ObjectStoragePath(remote_model_path, conn_id=remote_target_path_conn_id)
        with object_storage_path.open() as fp:  # type: ignore[no-untyped-call]
            sql = fp.read()
            elapsed_time = time.time() - start_time
            self.log.info("SQL file download completed in %.2f seconds.", elapsed_time)
            return sql  # type: ignore[no-any-return]

    def _effective_query_tag(self) -> str:
        """Resolve the SQL API ``parameters.query_tag`` for this model task.

        apache-airflow-providers-snowflake (5.3+ through current) always includes
        ``parameters.query_tag`` on every SQL API request, defaulting to ``""``.
        That empty value overrides ``ALTER SESSION SET query_tag`` inside the
        multi-statement body and any connection ``session_parameters``. Pass the
        real tag through ``SnowflakeSqlApiHook.execute_query`` instead.
        """
        from_sql = _extract_query_tag_from_sql(str(self.sql or ""))
        if from_sql is not None:
            return from_sql
        session_parameters = getattr(self, "session_parameters", None)
        if session_parameters is None:
            hook_params = getattr(self, "hook_params", None) or {}
            session_parameters = hook_params.get("session_parameters")
        if isinstance(session_parameters, dict):
            for key in ("QUERY_TAG", "query_tag"):
                value = session_parameters.get(key)
                if value is not None and str(value) != "":
                    return str(value)
        return getattr(self, "_profile_query_tag", "") or ""

    def _call_execute_query(self) -> list[str]:
        """Invoke the SQL API hook with the effective query_tag across provider versions."""
        hook = self._hook
        tag = self._effective_query_tag()
        params = inspect.signature(hook.execute_query).parameters
        kwargs: dict[str, Any] = {
            "sql": self.sql,
            "statement_count": self.statement_count,
        }
        if "query_tag" in params:
            kwargs["query_tag"] = tag
        if "bindings" in params:
            kwargs["bindings"] = self.bindings
        if "timeout" in params and getattr(self, "timeout", None) is not None:
            kwargs["timeout"] = self.timeout
        return hook.execute_query(**kwargs)  # type: ignore[no-any-return]

    def _ensure_query_tag_on_hook(self) -> None:
        """Patch the hook so parent ``execute`` / ``submit_job`` also send the tag."""
        hook = self._hook
        tag = self._effective_query_tag()
        # Store flags on ``hook.__dict__`` so MagicMock hooks in unit tests do not
        # treat missing attributes as truthy and skip the patch.
        hook.__dict__["_cosmos_sql_api_query_tag"] = tag
        if hook.__dict__.get("_cosmos_query_tag_patch") is True:
            return

        original = hook.execute_query

        def execute_query(
            sql: str, statement_count: int, query_tag: str = "", bindings: Any = None, **kwargs: Any
        ) -> Any:
            effective = hook.__dict__.get("_cosmos_sql_api_query_tag", query_tag)
            params = inspect.signature(original).parameters
            call_kwargs: dict[str, Any] = {}
            if "bindings" in params:
                call_kwargs["bindings"] = bindings if bindings is not None else kwargs.get("bindings")
            if "timeout" in params:
                if "timeout" in kwargs:
                    call_kwargs["timeout"] = kwargs["timeout"]
                elif getattr(self, "timeout", None) is not None:
                    call_kwargs["timeout"] = self.timeout
            if "query_tag" in params:
                return original(sql, statement_count, query_tag=effective or "", **call_kwargs)
            return original(sql, statement_count, **call_kwargs)

        hook.execute_query = execute_query
        hook.__dict__["_cosmos_query_tag_patch"] = True

    def submit_job(self, context: Context) -> Any:
        """Submit SQL via the SQL API with the resolved query_tag."""
        self.log.info("Executing: %s", self.sql)
        self._ensure_query_tag_on_hook()
        self.query_ids = self._call_execute_query()
        if not self.query_ids:
            raise RuntimeError("No Snowflake SQL API query IDs returned")
        self.log.info("List of query ids %s", self.query_ids)
        return self.query_ids

    def execute(self, context: Context, **kwargs: Any) -> None:
        if not settings.enable_setup_async_task:
            raise CosmosValueError(
                "ExecutionMode.AIRFLOW_ASYNC on Snowflake requires enable_setup_async_task=True "
                "(the default). With the setup task disabled, multi-statement SQL and model hooks "
                "are not flushed before the temporary project is removed, and would be silently dropped."
            )
        if self.async_context.get("run_id") is None:
            self.async_context["run_id"] = context["run_id"]

        if settings.upload_sql_to_xcom:
            sql_query = self.get_sql_from_xcom(context)
        else:
            sql_query = self.get_remote_sql()

        self.sql = sql_query
        # Parent ``SnowflakeSqlApiOperator.execute`` calls ``execute_query`` without
        # ``query_tag``, so the provider defaults to ``""`` and clears the tag.
        self._ensure_query_tag_on_hook()
        super().execute(context=context)
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)

    def _store_template_fields(self, context: Context) -> None:
        if not settings.enable_setup_async_task:
            self.log.info("SQL cannot be made available, skipping registration of compiled_sql template field")
            self._hydrate_from_profile()
            return
        if settings.upload_sql_to_xcom:
            sql = self.get_sql_from_xcom(context)
        else:
            sql = self.get_remote_sql().strip()
        self.log.debug("Executed SQL is: %s", sql)
        self.compiled_sql = sql
        self._hydrate_from_profile()
        self._override_rtif(context=context)

    def _hydrate_from_profile(self) -> None:
        if self.profile_config.profile_mapping is not None:
            profile = self.profile_config.profile_mapping.profile
        else:
            raise CosmosValueError(
                "The `profile_config.profile_mapping` attribute must be defined to use `ExecutionMode.AIRFLOW_ASYNC`"
            )
        if not self.account:
            self.account = str(profile.get("account") or "")
        if not self.database:
            self.database = str(profile.get("database") or "")
        if not self.schema:
            self.schema = str(profile.get("schema") or "")
        if not self.warehouse:
            self.warehouse = str(profile.get("warehouse") or "")
        if not self.role:
            self.role = str(profile.get("role") or "")

    def execute_complete(self, context: Context, event: dict[str, Any] | None = None) -> Any:
        """
        Act as a callback for when the trigger fires.

        This returns immediately. It relies on trigger to throw an exception,
        otherwise it assumes execution was successful.
        """
        if self.async_context.get("run_id") is None:
            self.async_context["run_id"] = context["run_id"]

        result = super().execute_complete(context=context, event=event)
        self.log.info("SQL executed: %s", str(self.sql))
        self._store_template_fields(context=context)
        if resolve_templated_bool(self.emit_datasets):
            self._register_event(context)
        return result

    def _register_event(self, context: Context) -> None:
        dbt_node_config = self.async_context.get("dbt_node_config", {})
        unique_id = dbt_node_config.get("unique_id", f"unknown_model_{self.task_id}")
        config = dbt_node_config.get("config") or {}
        # Prefer the relation identity captured during setup (real profile), then
        # non-mock graph/config values, then the operator's real profile fields.
        # ``dbt ls`` with the default mock profile fills connection-sourced
        # database/schema with ``mock_value``; those must not enter Asset URIs.
        relation = _parse_relation_from_sql(str(self.sql or self.compiled_sql or ""))
        table_name = _non_mock_text(
            relation.get("alias"),
            dbt_node_config.get("alias"),
            config.get("alias"),
            dbt_node_config.get("name"),
            unique_id.split(".")[-1],
        )
        account = getattr(self, "account", "") or ""
        database = _non_mock_text(
            relation.get("database"),
            dbt_node_config.get("database"),
            config.get("database"),
            self.database,
        )
        schema = _non_mock_text(
            relation.get("schema"),
            dbt_node_config.get("schema"),
            config.get("schema"),
            self.schema,
        )

        # Snowflake provider Asset sanitizer requires
        # ``snowflake://{account}/{database}/{schema}/{table}`` (Airflow 3+).
        if not account or not database or not schema:
            self.log.warning(
                "Skipping dataset/asset emission for %s: Snowflake Asset URIs need account, database, and schema "
                "(got account=%r database=%r schema=%r).",
                unique_id,
                account,
                database,
                schema,
            )
            return

        if AIRFLOW_VERSION.major >= 3:
            asset_uri = f"snowflake://{account}/{database}/{schema}/{table_name}"
        else:
            # Airflow 2 Dataset has no Snowflake URI normalizer; keep a readable dotted form.
            asset_uri = f"snowflake://{account}/{database}.{schema}.{table_name}"

        output = [Asset(uri=asset_uri)]
        self.register_dataset([], output, context)
