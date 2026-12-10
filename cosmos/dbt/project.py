from __future__ import annotations

import os
import shutil
import sys
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import yaml
from jinja2 import Environment, TemplateError

from cosmos import settings
from cosmos.constants import (
    _AIRFLOW3_MAJOR_VERSION,
    AIRFLOW_VERSION,
    DBT_DEFAULT_PACKAGES_FOLDER,
    DBT_DEPENDENCIES_FILE_NAMES,
    DBT_LOG_DIR_NAME,
    DBT_MANIFEST_FILE_NAME,
    DBT_PARTIAL_PARSE_FILE_NAME,
    DBT_PROJECT_FILENAME,
    DBT_TARGET_DIR_NAME,
    PACKAGE_LOCKFILE_YML,
)
from cosmos.exceptions import CosmosValueError
from cosmos.log import get_logger

logger = get_logger(__name__)

_JINJA_ENV = Environment()

# dbt renders profiles.yml values through a Jinja environment that registers its custom filters
# (as_number, as_bool, as_text, as_native). In dbt's text-mode environment these filters are
# identity functions. Keep them scoped to profiles.yml so they cannot affect dbt_project.yml.
_PROFILES_JINJA_ENV = Environment()
_PROFILES_JINJA_ENV.filters.update({name: lambda x: x for name in ("as_number", "as_bool", "as_text", "as_native")})


def has_non_empty_dependencies_file(project_path: Path) -> bool:
    """
    Check if the dbt project has dependencies.yml or packages.yml.

    :param project_path: Path to the project
    :returns: True or False
    """
    project_dir = Path(project_path)
    for filename in DBT_DEPENDENCIES_FILE_NAMES:
        filepath = project_dir / filename
        if filepath.exists() and filepath.stat().st_size > 0:
            return True

    logger.info("Project %s does not have %s", project_path, DBT_DEPENDENCIES_FILE_NAMES)
    return False


def _render_env_var(template_str: str, environment: Environment, env: Mapping[str, Any] | None = None) -> str:
    """
    Render a Jinja string with dbt's ``env_var`` function.

    ``env_var`` reads ``env`` when it is given, and the process environment otherwise.
    """

    def env_var(name: str, default: str = "") -> str:
        if env is not None:
            return str(env.get(name, default))
        return os.getenv(name, default)

    template = environment.from_string(template_str)
    rendered: str = template.render(env_var=env_var)
    return rendered


def _resolve_env_var(template_str: str, env: Mapping[str, Any] | None = None) -> str:
    """
    Given a Jinja template string, resolve the environment variables, declared using the dbt syntax,
    and return the rendered string.

    Example:
    - template_str = '/usr/local/airflow/dags/dbt/dbt_packages{{ "_" + env_var("env","") if env_var("env","")!="" }}'
    - environment variable `env` is set to "test"

    Then, the rendered string will be:
    '/usr/local/airflow/dags/dbt/dbt_packages_test'

    ``env_var`` reads ``env`` when it is given, and the process environment otherwise.
    """

    return _render_env_var(template_str, _JINJA_ENV, env)


def _resolve_profiles_yml_env_var(template_str: str) -> str:
    """Render a profiles.yml value with dbt's text-only filters available."""

    return _render_env_var(template_str, _PROFILES_JINJA_ENV)


def get_dbt_packages_subpath(source_folder: Path) -> str:
    """
    Return the dbt project's package installation sub path.

    By default, ``dbt deps`` installs packages in the ``dbt_packages`` directory, inside the dbt project folder.
    Users can specify a custom directory via the `packages-install-path` in the ``dbt_project.yml`` file.
    Example: ``packages-install-path: custom_dbt_packages``.

    More information:
    https://docs.getdbt.com/reference/project-configs/packages-install-path

    :param source_folder: The dbt project root directory
    :returns: A string containing the dbt_packages subpath within the source folder.
    """
    subpath = DBT_DEFAULT_PACKAGES_FOLDER
    dbt_project_yml_path = source_folder / DBT_PROJECT_FILENAME
    if dbt_project_yml_path.exists():
        with open(dbt_project_yml_path) as fp:
            try:
                dbt_project_file_content = yaml.safe_load(fp)
            except yaml.YAMLError:
                logger.info("Unable to read the %s file", DBT_PROJECT_FILENAME)
            else:
                if isinstance(dbt_project_file_content, dict):
                    subpath = dbt_project_file_content.get("packages-install-path", DBT_DEFAULT_PACKAGES_FOLDER)
    return _resolve_env_var(subpath)


def copy_dbt_packages(source_folder: Path, target_folder: Path) -> None:
    """
    Copies the dbt packages related files and directories from source_folder to target_folder.

    :param source_folder: The base directory where paths are sourced from.
    :param target_folder: The directory where paths will be copied to.
    """
    logger.info("Copying dbt packages to temporary folder...")

    dbt_packages_folder = get_dbt_packages_subpath(source_folder)
    dbt_packages_paths = [dbt_packages_folder, PACKAGE_LOCKFILE_YML]

    for relative_path in dbt_packages_paths:
        src_path = source_folder / relative_path
        dst_path = target_folder / relative_path

        os.makedirs(os.path.dirname(dst_path), exist_ok=True)

        if src_path.is_dir():
            shutil.copytree(src_path, dst_path, dirs_exist_ok=True)
        else:
            shutil.copy2(src_path, dst_path)

    logger.info("Completed copying dbt packages to temporary folder.")


def copy_manifest_file_if_exists(source_manifest: str | Path, dbt_project_folder: str | Path) -> None:
    """
    Copies the source manifest.json file, if available, to the given desired dbt project folder.

    :param source_manifest: manifest.json filepath
    :param dbt_project_folder: destination dbt project folder (it will be copied to the target folder)
    """
    dbt_project_folder = Path(dbt_project_folder)
    source_manifest = str(source_manifest)
    if source_manifest and Path(source_manifest).exists():
        logger.info("Copying the manifest from %s...", source_manifest)
        target_folder_path = dbt_project_folder / DBT_TARGET_DIR_NAME
        tmp_manifest_filepath = target_folder_path / DBT_MANIFEST_FILE_NAME
        Path(target_folder_path).mkdir(parents=True, exist_ok=True)
        shutil.copy(source_manifest, tmp_manifest_filepath)


def dbt_project_path_bundle_hint(project_path: Path | str | None) -> str:
    """Return an actionable hint for a missing dbt project path, or an empty string when not applicable.

    On Airflow 3, an absolute ``dbt_project_path`` that resolves during DAG parsing can be missing at
    task execution time when the DAG runs from a *versioned* DAG bundle (e.g. an Astronomer deployment
    or a git-based bundle), because each bundle version is checked out to a different filesystem path.
    The default ``dags-folder`` bundle is not versioned, so we only surface the hint on Airflow 3 for an
    absolute path. When running on Astronomer (``settings.in_astro``) we can be definitive; otherwise we
    word it conditionally so it stays accurate on non-versioned bundles.
    """
    if project_path is None:
        return ""
    if AIRFLOW_VERSION.major < _AIRFLOW3_MAJOR_VERSION or not Path(project_path).is_absolute():
        return ""
    fix = (
        "Set `dbt_project_path` relative to your DAG file, e.g. "
        '`ProjectConfig(dbt_project_path=(Path(__file__).parent / "dbt/my_dbt_project").absolute().as_posix())`. '
        "See https://astronomer.github.io/astronomer-cosmos/getting_started/astro.html"
    )
    if settings.in_astro:
        return (
            ". You are running on Astronomer with Airflow 3, where DAGs are deployed from a versioned DAG "
            "bundle whose filesystem path differs between DAG parsing and task execution, so a hardcoded "
            "absolute `dbt_project_path` will not exist on the worker. " + fix
        )
    return (
        ". If you are using a versioned Airflow 3 DAG bundle (for example, an Astronomer deployment or a "
        "git-based bundle), the bundle is deployed to a versioned filesystem path that can differ between "
        "DAG parsing and task execution, so a hardcoded absolute `dbt_project_path` may not exist on the "
        "worker. " + fix
    )


def create_symlinks(project_path: Path, tmp_dir: Path, ignore_dbt_packages: bool) -> None:
    """Helper function to create symlinks to the dbt project files."""
    ignore_paths = [DBT_LOG_DIR_NAME, DBT_TARGET_DIR_NAME, PACKAGE_LOCKFILE_YML, "profiles.yml"]
    if ignore_dbt_packages:
        dbt_packages_subpath = get_dbt_packages_subpath(project_path)
        # this is linked to dbt deps so if dbt deps is true then ignore existing dbt_packages folder
        ignore_paths.append(dbt_packages_subpath)
    try:
        child_names = os.listdir(project_path)
    except FileNotFoundError:
        raise CosmosValueError(
            f"Could not find the dbt project at {project_path}" + dbt_project_path_bundle_hint(project_path)
        )
    for child_name in child_names:
        if child_name not in ignore_paths:
            os.symlink(project_path / child_name, tmp_dir / child_name)


def _load_yaml_mapping(file_path: Path) -> dict[str, Any]:
    """Return the top-level mapping of a YAML file, or an empty dict when it is missing, unreadable or not a mapping."""
    if not file_path.is_file():
        return {}
    try:
        with open(file_path) as fp:
            content = yaml.safe_load(fp)
    except (OSError, yaml.YAMLError):
        logger.info("Unable to read the %s file", file_path.name)
        return {}
    return content if isinstance(content, dict) else {}


def _parent_depth(relative_path: str) -> int:
    """Return how many ``..`` components a relative path starts with (``.`` components are ignored)."""
    depth = 0
    for part in Path(relative_path).parts:
        if part != os.pardir:
            break
        depth += 1
    return depth


def find_relative_path_references(project_path: Path, env: Mapping[str, Any] | None = None) -> list[str]:
    """
    Return the relative paths the dbt project files reference, as dbt reads them.

    The references come from:

    * every ``*-paths`` list in ``dbt_project.yml`` (``model-paths``, ``macro-paths``, ``seed-paths``,
      ``snapshot-paths``, ``test-paths``, ``analysis-paths``, ``docs-paths``, ``asset-paths`` and so on);
    * every ``local:`` package in ``packages.yml`` and ``dependencies.yml``.

    ``env_var()`` in a value is rendered with ``env`` when it is given, and with the process environment otherwise.
    A value that uses anything else dbt provides at parse time, such as ``var()`` or ``target``, cannot be rendered
    here: it is skipped, so it never stops Cosmos from loading or running the project. Absolute paths are left out,
    because dbt reads them directly.

    :param project_path: The dbt project root directory.
    :param env: The environment dbt will run with, when it is not the process environment.
    :returns: The rendered references, as written apart from the rendering, without duplicates and sorted.
    """
    project_path = Path(project_path)
    references: list[str] = []

    project_file = _load_yaml_mapping(project_path / DBT_PROJECT_FILENAME)
    for key, value in project_file.items():
        if isinstance(key, str) and key.endswith("-paths") and isinstance(value, list):
            references.extend(entry for entry in value if isinstance(entry, str))

    for dependencies_file_name in sorted(DBT_DEPENDENCIES_FILE_NAMES):
        packages = _load_yaml_mapping(project_path / dependencies_file_name).get("packages")
        if isinstance(packages, list):
            references.extend(
                package["local"]
                for package in packages
                if isinstance(package, dict) and isinstance(package.get("local"), str)
            )

    rendered_references: set[str] = set()
    for reference in references:
        if "{{" in reference or "{%" in reference:
            try:
                reference = _resolve_env_var(reference, env)
            except (TemplateError, TypeError, ValueError) as error:
                logger.info(
                    "Cosmos cannot evaluate the dbt project path %s (%s), so it does not check whether it is outside "
                    "the project directory.",
                    reference,
                    error,
                )
                continue
        reference = reference.strip()
        if reference and not os.path.isabs(reference):
            rendered_references.add(reference)
    return sorted(rendered_references)


def find_paths_outside_project(project_path: Path, env: Mapping[str, Any] | None = None) -> list[str]:
    """
    Return the references of the dbt project that start above its root and so must exist next to its temporary copy.

    Cosmos runs dbt from a temporary copy of the project, made of symbolic links to the project's own files. A
    reference such as ``models/../../shared`` keeps working in the copy, because the operating system follows the
    ``models`` link into the real project before resolving ``..``. A reference that starts with ``..``, such as
    ``../shared_models`` or ``../../packages/my_utils``, starts from the copy's own directory instead, so Cosmos has to
    provide its first component next to the copy (see :func:`create_symlinks_for_paths_outside_project`).

    :param project_path: The dbt project root directory.
    :param env: The environment dbt will run with, when it is not the process environment.
    :returns: Those references, as returned by :func:`find_relative_path_references`.
    """
    outside = []
    for reference in find_relative_path_references(project_path, env):
        depth = _parent_depth(reference)
        if depth == 0:
            continue
        if depth == len(Path(reference).parts):
            # A bare ``..`` (or ``../..``) is an ancestor of the project itself, which the copy cannot reproduce.
            logger.warning(
                "Cosmos cannot include %s in the temporary dbt project copy: it is a parent of the project.", reference
            )
            continue
        outside.append(reference)
    return outside


def compute_parent_depth(paths_outside_project: list[str]) -> int:
    """
    Return how many levels above the project root the deepest of ``paths_outside_project`` starts.

    ``../shared`` starts one level up and ``../../dbt_utils`` two. The depth comes from how each reference is written,
    as dbt resolves it from the project directory, so symbolic links on disk do not change it.
    """
    return max((_parent_depth(path) for path in paths_outside_project), default=0)


def prepare_dbt_project_clone_dir(tmp_dir: Path, paths_outside_project: list[str]) -> Path:
    """
    Return the directory *inside* ``tmp_dir`` into which the dbt project should be cloned.

    References above the project root (``../shared_models``, ``- local: ../../dbt_utils``) can only keep resolving
    in the clone if the clone has enough parent directories above it. A temporary directory sits directly under the
    OS temp root (e.g. ``/tmp/tmpXXXX``), so a ``../../`` reference from there would escape to the filesystem root,
    a location that is not writable on a normal worker and is shared between concurrent tasks.

    This helper nests the clone :func:`compute_parent_depth` levels below ``tmp_dir``, using placeholder parent
    directories whose names do not matter to dbt. Every ``..`` reference then resolves to a sibling created inside
    ``tmp_dir``, which is unique per invocation, writable, and removed with the temporary directory.

    Without references above the project root the clone directory is ``tmp_dir`` itself, so behaviour is unchanged.
    """
    tmp_dir = Path(tmp_dir)
    depth = compute_parent_depth(paths_outside_project)
    if depth == 0:
        return tmp_dir
    clone_dir = tmp_dir
    for level in range(depth):
        clone_dir = clone_dir / f"__cosmos_parent_{level}__"
    clone_dir.mkdir(parents=True, exist_ok=True)
    return clone_dir


def create_symlinks_for_paths_outside_project(
    project_path: Path, clone_dir: Path, paths_outside_project: list[str]
) -> None:
    """
    Make the references in ``paths_outside_project`` resolve from the project clone as they do from the project.

    For each reference, Cosmos links only its first component after the leading ``..`` components: for
    ``../shared/subdir/../models`` that is ``../shared``. The link is created at that position relative to
    ``clone_dir`` and points at ``project_path`` joined with the same components, such as
    ``/dags/dbt/my_project/../shared``, without resolving anything first. From there on, the operating system resolves
    the rest of the reference inside the real directory, so ``..`` components and symbolic links behave exactly as
    when dbt runs in the project directory, also when the project directory is itself a symbolic link.

    ``clone_dir`` must already be nested deeply enough (see :func:`prepare_dbt_project_clone_dir`) that every link
    created here lives inside the temporary directory. Nothing is copied, so read-only sources work.

    :param project_path: The dbt project root the clone is built from.
    :param clone_dir: The directory the project was cloned into, which is the clone's project root.
    :param paths_outside_project: References returned by :func:`find_paths_outside_project`.
    """
    clone_dir = Path(clone_dir)
    project_path = Path(project_path).absolute()
    entries = sorted(
        {
            os.path.join(*([os.pardir] * _parent_depth(reference)), Path(reference).parts[_parent_depth(reference)])
            for reference in paths_outside_project
        }
    )
    for entry in entries:
        source = Path(os.path.join(project_path, entry))
        if not source.exists():
            logger.warning("Skipping %s, referenced by the dbt project, because it does not exist.", source)
            continue

        destination = Path(os.path.normpath(clone_dir / entry))
        if destination.exists() or destination.is_symlink():
            if os.path.realpath(destination) == os.path.realpath(source):
                # Already available in the clone, for example after a repeated call.
                continue
            logger.warning(
                "Skipping %s, referenced by the dbt project, because %s already exists in the temporary project copy.",
                source,
                destination,
            )
            continue

        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.symlink(source, destination)
        except FileExistsError:
            logger.debug("%s was created concurrently; reusing it.", destination)


def get_partial_parse_path(project_dir_path: Path) -> Path:
    """
    Return the partial parse (partial_parse.msgpack) path for a given dbt project directory.
    """
    return project_dir_path / DBT_TARGET_DIR_NAME / DBT_PARTIAL_PARSE_FILE_NAME


@contextmanager
def environ(env_vars: dict[str, Any]) -> Generator[None, None, None]:
    """Temporarily set environment variables inside the context manager and restore
    when exiting.
    """
    original_env = {key: os.getenv(key) for key in env_vars}
    try:
        # Inside the ``try``: if a value is rejected (e.g. it contains a null byte), the ones already set are restored.
        os.environ.update({key: str(value) for key, value in env_vars.items()})
        yield
    finally:
        for key, value in original_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


@contextmanager
def change_working_directory(path: str) -> Generator[None, None, None]:
    """Temporarily changes the working directory to the given path, and then restores
    back to the previous value on exit.
    """
    previous_cwd = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(previous_cwd)


def _resolve_dags_folder() -> str | None:
    """Return the realpath of the Airflow DAGs folder, or ``None`` if it cannot be determined.

    ``airflow.settings.DAGS_FOLDER`` is the path Airflow appends to ``sys.path`` on Airflow 2 (and the
    default local DAG bundle's path on Airflow 3). It is not guaranteed absolute (Airflow only
    ``expanduser``s it), so we ``realpath`` it here -- callers compare against ``realpath``ed path
    entries, keeping relative and absolute forms consistent. Airflow 3 custom DAG bundles that live
    outside ``DAGS_FOLDER`` are not covered.
    """
    try:
        from airflow.settings import DAGS_FOLDER
    except ImportError:
        return None
    return os.path.realpath(DAGS_FOLDER) if DAGS_FOLDER else None


# The two helpers below keep the Airflow DAGs folder out of dbt-core's plugin discovery, which imports
# every top-level ``dbt_*`` module reachable from ``sys.path``/``PYTHONPATH`` -- including DAG files named
# ``dbt_*.py`` -- as a side effect of Cosmos running dbt. See the helper docstrings and
# https://github.com/astronomer/astronomer-cosmos/issues/1673 for details. Both no-op when
# ``enable_dags_folder_exclusion_from_dbt`` is disabled.
@contextmanager
def exclude_dags_folder_from_sys_path() -> Generator[None, None, None]:
    """Temporarily remove the Airflow DAGs folder from ``sys.path`` while dbt runs in-process.

    Used around in-process ``dbtRunner`` invocations (``InvocationMode.DBT_RUNNER``) so dbt's ``dbt_*``
    plugin discovery does not import DAG files, while leaving genuinely installed dbt plugins (which live
    in site-packages, not the DAGs folder) untouched. Companion to
    :func:`remove_dags_folder_from_pythonpath`, which covers the subprocess path.
    """
    if not settings.enable_dags_folder_exclusion_from_dbt:
        yield
        return

    target = _resolve_dags_folder()

    # (original index, path) for each matching entry, so removal can't disturb the recorded
    # positions of entries found later in the scan.
    removed: list[tuple[int, str]] = []
    if target:
        removed = [(index, path) for index, path in enumerate(sys.path) if os.path.realpath(path) == target]
        for _, path in removed:
            sys.path.remove(path)
    try:
        yield
    finally:
        # Restore in ascending original-index order so each insert lands in its original slot:
        # every entry restored so far already occupies its correct position, and no not-yet-restored
        # entry sits before this index either.
        for index, path in removed:
            sys.path.insert(index, path)


def remove_dags_folder_from_pythonpath(env: dict[str, str]) -> dict[str, str]:
    """Return a copy of ``env`` with the Airflow DAGs folder removed from ``PYTHONPATH``.

    Companion to :func:`exclude_dags_folder_from_sys_path` for the subprocess code path
    (``InvocationMode.SUBPROCESS``): a dbt subprocess derives its ``sys.path`` from the inherited
    ``PYTHONPATH``, so dbt's ``dbt_*`` plugin discovery would otherwise import DAG files from the DAGs
    folder -- crashing the dbt command when the DAG file re-imports Airflow, or running DAG-file side
    effects. Only the DAGs-folder entries are dropped; every other entry (including genuinely installed
    dbt plugins) is preserved.
    """
    if not settings.enable_dags_folder_exclusion_from_dbt:
        return dict(env)

    pythonpath = env.get("PYTHONPATH")
    target = _resolve_dags_folder()
    if not pythonpath or not target:
        return dict(env)

    kept = [entry for entry in pythonpath.split(os.pathsep) if not (entry and os.path.realpath(entry) == target)]
    sanitized = dict(env)
    sanitized["PYTHONPATH"] = os.pathsep.join(kept)
    return sanitized
