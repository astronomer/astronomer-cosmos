from __future__ import annotations

import importlib
import inspect
import shutil
import textwrap
from pathlib import Path
from typing import TYPE_CHECKING, Any

try:
    from airflow.sdk import ObjectStoragePath
except ImportError:
    try:
        from airflow.io.path import ObjectStoragePath
    except ImportError:
        pass

from cosmos.operators.local import DbtRunLocalOperator

if TYPE_CHECKING:  # pragma: no cover
    try:
        from airflow.sdk.definitions.context import Context
    except ImportError:
        from airflow.utils.context import Context  # type: ignore[attr-defined]

from cosmos._utils.importer import load_method_from_module
from cosmos.hooks.subprocess import FullOutputSubprocessResult
from cosmos.operators.virtualenv import DbtRunVirtualenvOperator


class SetupAsyncOperator(DbtRunVirtualenvOperator):
    def __init__(self, *args: Any, **kwargs: Any):
        kwargs["emit_datasets"] = False
        super().__init__(*args, **kwargs)

    def run_subprocess(
        self, command: list[str], env: dict[str, str], cwd: str, **kwargs: Any
    ) -> FullOutputSubprocessResult:
        profile_type = self.profile_config.get_profile_type()
        if not self._py_bin:
            raise AttributeError("_py_bin attribute not set for VirtualEnv operator")
        dbt_bin_dir = Path(self._py_bin).parent
        dbt_executable_path = str(dbt_bin_dir / "dbt")
        asynchronous_operator_module = f"cosmos.operators._asynchronous.{profile_type}"

        with open(dbt_executable_path) as f:
            dbt_entrypoint_script = f.readlines()

        # Prefer a self-contained mock module script when the profile module exposes one
        # (Snowflake). Fall back to injecting the body of ``_mock_<profile>_adapter``
        # (BigQuery) so existing adapters stay unchanged.
        mock_script: str | None = None
        try:
            profile_module = importlib.import_module(asynchronous_operator_module)
            candidate = getattr(profile_module, f"_{profile_type.upper()}_SETUP_ASYNC_MOCK_SCRIPT", None)
            if isinstance(candidate, str):
                mock_script = candidate
        except ImportError:
            mock_script = None
        if mock_script is not None:
            mock_module_name = f"_cosmos_{profile_type}_setup_async_mock"
            (dbt_bin_dir / f"{mock_module_name}.py").write_text(mock_script, encoding="utf-8")
            inject_line = f"import {mock_module_name} as _cosmos_setup_async_mock; _cosmos_setup_async_mock.install()\n"
            has_shebang = bool(dbt_entrypoint_script) and dbt_entrypoint_script[0].startswith("#!")
            dbt_entrypoint_script.insert(1 if has_shebang else 0, inject_line)
            # Patch a copy: a persistent virtualenv_dir can be shared, and running its own ``dbt``
            # with model writes mocked would report success without building anything.
            self._dbt_executable_name = f"dbt_cosmos_{profile_type}_setup_async"
            original_executable_path = dbt_executable_path
            dbt_executable_path = str(dbt_bin_dir / self._dbt_executable_name)
            shutil.copy(original_executable_path, dbt_executable_path)
        else:
            mock_function_name = f"_mock_{profile_type}_adapter"
            mock_function = load_method_from_module(asynchronous_operator_module, mock_function_name)
            mock_function_full_source = inspect.getsource(mock_function)
            mock_function_body = textwrap.dedent("\n".join(mock_function_full_source.split("\n")[1:]))
            if dbt_entrypoint_script and dbt_entrypoint_script[0].startswith("#!"):
                dbt_entrypoint_script.insert(1, mock_function_body)

        with open(dbt_executable_path, "w") as f:
            f.writelines(dbt_entrypoint_script)

        return super().run_subprocess(command, env, cwd, **kwargs)

    def execute(self, context: Context, **kwargs: Any) -> None:
        async_context = {"profile_type": self.profile_config.get_profile_type(), "run_id": context["run_id"]}
        self.build_and_run_cmd(
            context=context, cmd_flags=self.dbt_cmd_flags, run_as_async=True, async_context=async_context
        )


class TeardownAsyncOperator(DbtRunLocalOperator):
    def __init__(self, *args: Any, **kwargs: Any):
        kwargs["emit_datasets"] = False
        super().__init__(*args, **kwargs)

    def execute(self, context: Context, **kwargs: Any) -> Any:

        dest_target_dir, dest_conn_id = self._configure_remote_target_path()

        dag_task_group_identifier = self.extra_context["dbt_dag_task_group_identifier"]
        run_id = context["run_id"]
        run_dir_path_str = f"{str(dest_target_dir).rstrip('/')}/{dag_task_group_identifier}/{run_id}"

        run_dir_path = ObjectStoragePath(run_dir_path_str, conn_id=dest_conn_id)

        if run_dir_path.exists():
            run_dir_path.rmdir(recursive=True)
