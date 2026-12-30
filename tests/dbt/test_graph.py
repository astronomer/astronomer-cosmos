import base64
import functools
import importlib
import json
import logging
import os
import shutil
import sys
import tempfile
import zlib
from datetime import datetime
from pathlib import Path
from subprocess import PIPE, Popen, run
from unittest.mock import MagicMock, patch

import pytest
from airflow.models import Variable

from cosmos import settings
from cosmos.config import CosmosConfigException, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import (
    _AIRFLOW3_MAJOR_VERSION,
    AIRFLOW_VERSION,
    DBT_LOG_FILENAME,
    DBT_TARGET_DIR_NAME,
    DbtResourceType,
    ExecutionMode,
    InvocationMode,
    SourceRenderingBehavior,
)
from cosmos.dbt.graph import (
    CosmosLoadDbtException,
    DbtGraph,
    DbtNode,
    LoadMode,
    _normalize_path,
    _relative_dirs,
    parse_dbt_ls_output,
    run_command,
    run_command_with_subprocess,
)
from cosmos.dbt.runner import is_dbt_v2
from cosmos.dbt.selector import YamlSelectors
from cosmos.profiles import PostgresUserPasswordProfileMapping

DBT_PROJECTS_ROOT_DIR = Path(__file__).parent.parent.parent / "dev/dags/dbt"
DBT_PROJECT_NAME = "jaffle_shop"
ALTERED_DBT_PROJECT_NAME = "altered_jaffle_shop"
SAMPLE_MANIFEST = Path(__file__).parent.parent / "sample/manifest.json"
SAMPLE_SMALL_MANIFEST = Path(__file__).parent.parent / "sample/small_manifest.json"
SAMPLE_MANIFEST_PY = Path(__file__).parent.parent / "sample/manifest_python.json"
SAMPLE_MANIFEST_MODEL_VERSION = Path(__file__).parent.parent / "sample/manifest_model_version.json"
ALTERED_DBT_PROJECT_MANIFEST = DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME / "target/manifest.json"
SAMPLE_MANIFEST_SELECTORS = Path(__file__).parent.parent / "sample/manifest_selectors.json"
SAMPLE_DBT_LS_OUTPUT = Path(__file__).parent.parent / "sample/sample_dbt_ls.txt"
EXCLUDED_TESTS_PROJECT = DBT_PROJECTS_ROOT_DIR / "excluded_tests"
SOURCE_RENDERING_BEHAVIOR = SourceRenderingBehavior(os.getenv("SOURCE_RENDERING_BEHAVIOR", "none"))

# File and directory names to skip when copying dbt project trees in tests (keeps fixture output deterministic).
_DBT_PROJECT_COPY_IGNORED_FILE_AND_DIR_NAMES = (
    # Mirrors dbt .gitignore entries
    "target",
    "dbt_packages",
    "dbt_internal_packages",
    "logs",
    # Local/OS artifacts
    ".user.yml",
    ".DS_Store",
    "__pycache__",
    "venv",
)

if AIRFLOW_VERSION.major >= _AIRFLOW3_MAJOR_VERSION:
    object_storage_path = "airflow.sdk.ObjectStoragePath"
else:
    object_storage_path = "airflow.io.path.ObjectStoragePath"


@functools.cache
def _paths_tracked_by_git() -> frozenset[Path] | None:
    try:
        result = run(["git", "ls-files", "-z"], cwd=DBT_PROJECTS_ROOT_DIR, capture_output=True, text=True)
    except FileNotFoundError:
        return None
    if result.returncode != 0:
        return None
    tracked_files = [DBT_PROJECTS_ROOT_DIR.resolve() / path for path in result.stdout.split("\0") if path]
    return frozenset(path for tracked_file in tracked_files for path in (tracked_file, *tracked_file.parents))


def _ignore_when_copying_dbt_project(directory: str, names: list[str]) -> list[str]:
    """Names to skip in copytree so the fixture tree is deterministic: generated files and anything git does not track."""
    tracked_paths = _paths_tracked_by_git()
    return [
        name
        for name in names
        if name in _DBT_PROJECT_COPY_IGNORED_FILE_AND_DIR_NAMES
        or (tracked_paths is not None and Path(directory).resolve() / name not in tracked_paths)
    ]


@pytest.mark.skipif(_paths_tracked_by_git() is None, reason="Needs a git checkout")
def test_copying_dbt_project_skips_files_git_does_not_track():
    project_dir = DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME

    ignored = _ignore_when_copying_dbt_project(str(project_dir), ["dbt_project.yml", "untracked_by_git.sql"])

    assert ignored == ["untracked_by_git.sql"]


@pytest.mark.parametrize(
    "git_run",
    [MagicMock(side_effect=FileNotFoundError), MagicMock(return_value=MagicMock(returncode=128))],
    ids=["git_missing", "git_fails"],
)
def test_copying_dbt_project_falls_back_to_ignored_names_without_git(git_run):
    _paths_tracked_by_git.cache_clear()
    try:
        with patch(f"{__name__}.run", git_run):
            ignored = _ignore_when_copying_dbt_project("any_dir", ["target", "untracked_by_git.sql"])
    finally:
        _paths_tracked_by_git.cache_clear()

    assert ignored == ["target"]


@pytest.fixture
def tmp_dbt_project_dir():
    """
    Creates a plain dbt project structure, which does not contain logs or target folders.
    """
    source_proj_dir = DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME

    tmp_dir = Path(tempfile.mkdtemp())
    target_proj_dir = tmp_dir / DBT_PROJECT_NAME
    shutil.copytree(source_proj_dir, target_proj_dir, ignore=_ignore_when_copying_dbt_project)
    yield tmp_dir

    shutil.rmtree(tmp_dir, ignore_errors=True)  # delete directory


@pytest.fixture
def tmp_altered_dbt_project_dir():
    """
    Creates a plain dbt project structure, which does not contain logs or target folders.
    """
    source_proj_dir = DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME

    tmp_dir = Path(tempfile.mkdtemp())
    target_proj_dir = tmp_dir / ALTERED_DBT_PROJECT_NAME
    shutil.copytree(source_proj_dir, target_proj_dir, ignore=_ignore_when_copying_dbt_project)
    yield tmp_dir

    shutil.rmtree(tmp_dir, ignore_errors=True)  # delete directory


@pytest.fixture
def postgres_profile_config() -> ProfileConfig:
    return ProfileConfig(
        profile_name="default",
        target_name="default",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
        ),
    )


@pytest.mark.parametrize(
    "unique_id,expected_name, expected_select",
    [
        ("model.my_project.customers", "customers", "customers"),
        ("model.my_project.customers.v1", "customers_v1", "customers.v1"),
        ("model.my_project.orders.v2", "orders_v2", "orders.v2"),
    ],
)
def test_dbt_node_name_and_select(unique_id, expected_name, expected_select):
    node = DbtNode(
        unique_id=unique_id,
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
    )
    assert node.name == expected_name
    assert node.resource_name == expected_select


def test_dbt_node_checksum_computes_md5_of_seed_file(tmp_path):
    import hashlib

    content = b"id,name\n1,alice\n"
    (tmp_path / "my_seed.csv").write_bytes(content)
    node = DbtNode(
        unique_id="seed.my_project.my_seed",
        resource_type=DbtResourceType.SEED,
        depends_on=[],
        path_base=tmp_path,
        original_file_path=Path("my_seed.csv"),
    )
    assert node.checksum == hashlib.md5(content).hexdigest()


def test_dbt_node_checksum_is_none_for_non_seed_nodes(tmp_path):
    (tmp_path / "model.sql").write_text("select 1")
    node = DbtNode(
        unique_id="model.my_project.my_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=tmp_path,
        original_file_path=Path("model.sql"),
    )
    assert node.checksum is None


def test_dbt_node_checksum_is_none_when_seed_file_missing(tmp_path):
    node = DbtNode(
        unique_id="seed.my_project.my_seed",
        resource_type=DbtResourceType.SEED,
        depends_on=[],
        path_base=tmp_path,
        original_file_path=Path("does_not_exist.csv"),
    )
    assert node.checksum is None


class TestGetResourceNameFromUniqueId:
    def test_plain_model(self):
        assert DbtNode.get_resource_name_from_unique_id("model.my_pkg.my_model") == "my_model"

    def test_versioned_model_preserves_version_suffix(self):
        assert DbtNode.get_resource_name_from_unique_id("model.my_pkg.my_model.v1") == "my_model.v1"

    @pytest.mark.parametrize(
        "malformed",
        ["", "foo", "foo.bar", "model..name", "..", "model.pkg.", ".pkg.name"],
    )
    def test_malformed_unique_id_raises(self, malformed):
        with pytest.raises(ValueError):
            DbtNode.get_resource_name_from_unique_id(malformed)


def test_dbt_node_meta():
    valid_node = DbtNode(
        unique_id="some-id",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        config={"meta": {"cosmos": {}}},
    )
    assert valid_node.meta == {}

    invalid_node = DbtNode(
        unique_id="some-id",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        config={"meta": {"cosmos": ""}},
    )
    with pytest.raises(CosmosLoadDbtException) as exc_info:
        invalid_node.meta

    error_msg = "Error parsing dbt node <some-id>. Invalid type: 'cosmos' in meta must be a dict."
    assert error_msg in str(exc_info.value)


def test_dbt_node_operator_kwargs_to_override():
    valid_node = DbtNode(
        unique_id="some-id",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        config={"meta": {"cosmos": {"operator_kwargs": {}}}},
    )
    assert valid_node.operator_kwargs_to_override == {}

    invalid_node = DbtNode(
        unique_id="some-id",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        config={"meta": {"cosmos": {"operator_kwargs": ""}}},
    )
    with pytest.raises(CosmosLoadDbtException) as exc_info:
        invalid_node.operator_kwargs_to_override

    error_msg = "Error parsing dbt node <some-id>. Invalid type: 'operator_kwargs' in meta.cosmos must be a dict."
    assert error_msg in str(exc_info.value)


def test_dbt_profile_config_to_override():
    valid_node = DbtNode(
        unique_id="some-id",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        config={"meta": {"cosmos": {"profile_config": {}}}},
    )
    assert valid_node.profile_config_to_override == {}

    invalid_node = DbtNode(
        unique_id="some-id",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("."),
        original_file_path=Path("."),
        config={"meta": {"cosmos": {"profile_config": ""}}},
    )
    with pytest.raises(CosmosLoadDbtException) as exc_info:
        invalid_node.profile_config_to_override

    error_msg = "Error parsing dbt node <some-id>. Invalid type: 'profile_config' in meta.cosmos must be a dict."
    assert error_msg in str(exc_info.value)


@pytest.mark.parametrize(
    "unique_id,expected_dict",
    [
        (
            "model.my_project.customers",
            {
                "unique_id": "model.my_project.customers",
                "resource_type": "model",
                "depends_on": [],
                "file_path": "base_path/original_file_path",
                "original_file_path": "original_file_path",
                "tags": [],
                "config": {},
                "has_test": False,
                "has_non_detached_test": False,
                "resource_name": "customers",
                "name": "customers",
                "checksum": None,
            },
        ),
        (
            "model.my_project.customers.v1",
            {
                "unique_id": "model.my_project.customers.v1",
                "resource_type": "model",
                "depends_on": [],
                "file_path": "base_path/original_file_path",
                "original_file_path": "original_file_path",
                "tags": [],
                "config": {},
                "has_test": False,
                "has_non_detached_test": False,
                "resource_name": "customers.v1",
                "name": "customers_v1",
                "checksum": None,
            },
        ),
    ],
)
def test_dbt_node_context_dict(
    unique_id,
    expected_dict,
):
    node = DbtNode(
        unique_id=unique_id,
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=Path("base_path"),
        original_file_path=Path("original_file_path"),
    )
    assert node.context_dict == expected_dict


@pytest.mark.parametrize(
    "project_name,manifest_filepath,model_filepath",
    [(DBT_PROJECT_NAME, SAMPLE_MANIFEST, "customers.sql"), ("jaffle_shop_python", SAMPLE_MANIFEST_PY, "customers.py")],
)
def test_load_via_manifest_with_exclude(project_name, manifest_filepath, model_filepath):
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name, manifest_path=manifest_filepath
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        exclude=["config.materialized:table"],
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load_from_dbt_manifest()

    assert len(dbt_graph.nodes) == 28
    assert len(dbt_graph.filtered_nodes) == 14
    assert "model.jaffle_shop.orders" not in dbt_graph.filtered_nodes
    excluded_models = {"model.jaffle_shop.orders", "model.jaffle_shop.customers"}
    assert not [node for node in dbt_graph.filtered_nodes.values() if excluded_models & set(node.depends_on)]

    sample_node = dbt_graph.nodes["model.jaffle_shop.customers"]
    assert sample_node.name == "customers"
    assert sample_node.unique_id == "model.jaffle_shop.customers"
    assert sample_node.resource_type == DbtResourceType.MODEL
    assert sample_node.depends_on == [
        "model.jaffle_shop.stg_customers",
        "model.jaffle_shop.stg_orders",
        "model.jaffle_shop.stg_payments",
    ]
    assert sample_node.file_path == DBT_PROJECTS_ROOT_DIR / f"{project_name}/models/{model_filepath}"


def test_load_via_manifest_with_ms_windows_manifest_and_star_selector():
    # This test is based on a real user-case that in 1.9.0 and before would return an empty list of filtered nodes
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR,  # this value is not used in DAG rendering when the manifest is given
        manifest_path=SAMPLE_SMALL_MANIFEST,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(select=["path:models/edr*+"])
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load_from_dbt_manifest()

    assert len(dbt_graph.nodes) == 1
    assert len(dbt_graph.filtered_nodes) == 1


def test_load_via_manifest_skips_dbt_loom_external_nodes(tmp_path, caplog):
    """Test that nodes without original_file_path (e.g., dbt-loom external refs) are skipped."""
    # Create a manifest with one normal node and one external node (no original_file_path)
    manifest_content = {
        "nodes": {
            "model.my_project.local_model": {
                "resource_type": "model",
                "original_file_path": "models/local_model.sql",
                "package_name": "my_project",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {},
            },
            "model.upstream_project.external_model": {
                "resource_type": "model",
                "original_file_path": None,  # dbt-loom external node has no file path
                "package_name": "upstream_project",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {},
            },
        },
        "sources": {},
        "exposures": {},
    }

    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_content))

    project_path = tmp_path / "my_project"
    project_path.mkdir()

    project_config = ProjectConfig(dbt_project_path=project_path, manifest_path=manifest_path)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )

    with caplog.at_level(logging.DEBUG):
        dbt_graph.load_from_dbt_manifest()

    # Only the local model should be loaded, external node should be skipped
    assert len(dbt_graph.nodes) == 1
    assert "model.my_project.local_model" in dbt_graph.nodes
    assert "model.upstream_project.external_model" not in dbt_graph.nodes

    # Verify the skip message was logged
    assert "Skipping node `model.upstream_project.external_model` because it has no file path" in caplog.text


@pytest.mark.parametrize("statement", ["config.group:customer_mart", "group:customer_mart"])
def test_load_via_manifest_with_group_selectors(tmp_path, statement):
    """Both group selector spellings filter manifest nodes, as reported in issue #1784."""
    manifest_content = {
        "nodes": {
            "model.my_project.customer_mart_model": {
                "resource_type": "model",
                "original_file_path": "models/customer_mart_model.sql",
                "package_name": "my_project",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {"materialized": "table", "group": "customer_mart"},
            },
            "model.my_project.finance_model": {
                "resource_type": "model",
                "original_file_path": "models/finance_model.sql",
                "package_name": "my_project",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {"materialized": "table", "group": "finance"},
            },
            "model.my_project.ungrouped_model": {
                "resource_type": "model",
                "original_file_path": "models/ungrouped_model.sql",
                "package_name": "my_project",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {"materialized": "table"},
            },
        },
        "sources": {},
        "exposures": {},
    }

    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_content))

    project_path = tmp_path / "my_project"
    project_path.mkdir()

    project_config = ProjectConfig(dbt_project_path=project_path, manifest_path=manifest_path)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=RenderConfig(select=[statement]),
    )

    dbt_graph.load_from_dbt_manifest()

    assert len(dbt_graph.nodes) == 3
    assert set(dbt_graph.filtered_nodes) == {"model.my_project.customer_mart_model"}


@pytest.mark.parametrize(
    "project_name,manifest_filepath,model_filepath",
    [(DBT_PROJECT_NAME, SAMPLE_MANIFEST, "customers.sql"), ("jaffle_shop_python", SAMPLE_MANIFEST_PY, "customers.py")],
)
def test_load_via_manifest_with_select(project_name, manifest_filepath, model_filepath):
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name, manifest_path=manifest_filepath
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(select=["+customers"], source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load_from_dbt_manifest()

    expected_keys = [
        "model.jaffle_shop.customers",
        "model.jaffle_shop.orders",
        "model.jaffle_shop.stg_customers",
        "model.jaffle_shop.stg_orders",
        "model.jaffle_shop.stg_payments",
        "seed.jaffle_shop.raw_customers",
        "seed.jaffle_shop.raw_orders",
        "seed.jaffle_shop.raw_payments",
        "test.jaffle_shop.accepted_values_orders_status__placed__shipped__completed__return_pending__returned.be6b5b5ec3",
        "test.jaffle_shop.accepted_values_stg_orders_status__placed__shipped__completed__return_pending__returned.080fb20aad",
        "test.jaffle_shop.accepted_values_stg_payments_payment_method__credit_card__coupon__bank_transfer__gift_card.3c3820f278",
        "test.jaffle_shop.not_null_customers_customer_id.5c9bf9911d",
        "test.jaffle_shop.not_null_orders_amount.106140f9fd",
        "test.jaffle_shop.not_null_orders_bank_transfer_amount.7743500c49",
        "test.jaffle_shop.not_null_orders_coupon_amount.ab90c90625",
        "test.jaffle_shop.not_null_orders_credit_card_amount.d3ca593b59",
        "test.jaffle_shop.not_null_orders_customer_id.c5f02694af",
        "test.jaffle_shop.not_null_orders_gift_card_amount.413a0d2d7a",
        "test.jaffle_shop.not_null_orders_order_id.cf6c17daed",
        "test.jaffle_shop.not_null_stg_customers_customer_id.e2cfb1f9aa",
        "test.jaffle_shop.not_null_stg_orders_order_id.81cfe2fe64",
        "test.jaffle_shop.not_null_stg_payments_payment_id.c19cc50075",
        "test.jaffle_shop.relationships_orders_customer_id__customer_id__ref_customers_.c6ec7f58f2",
        "test.jaffle_shop.unique_customers_customer_id.c5af1ff4b1",
        "test.jaffle_shop.unique_orders_order_id.fed79b3a6e",
        "test.jaffle_shop.unique_stg_customers_customer_id.c7614daada",
        "test.jaffle_shop.unique_stg_orders_order_id.e3b841c71a",
        "test.jaffle_shop.unique_stg_payments_payment_id.3744510712",
    ]
    assert sorted(dbt_graph.nodes.keys()) == expected_keys

    assert len(dbt_graph.nodes) == 28
    assert len(dbt_graph.filtered_nodes) == 7
    assert "model.jaffle_shop.orders" not in dbt_graph.filtered_nodes

    sample_node = dbt_graph.nodes["model.jaffle_shop.customers"]
    assert sample_node.name == "customers"
    assert sample_node.unique_id == "model.jaffle_shop.customers"
    assert sample_node.resource_type == DbtResourceType.MODEL
    assert sample_node.depends_on == [
        "model.jaffle_shop.stg_customers",
        "model.jaffle_shop.stg_orders",
        "model.jaffle_shop.stg_payments",
    ]
    assert sample_node.file_path == DBT_PROJECTS_ROOT_DIR / f"{project_name}/models/{model_filepath}"


def test_load_from_dbt_manifest_raises_without_execution_project_path():
    """load_from_dbt_manifest raises when ExecutionConfig.dbt_project_path is not set."""
    project_config = ProjectConfig(manifest_path=SAMPLE_MANIFEST, project_name="jaffle_shop")
    execution_config = ExecutionConfig()  # project_path is None
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=ProfileConfig(
            profile_name="test",
            target_name="test",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_from_dbt_manifest()
    assert err_info.value.args[0] == "Unable to load manifest without ExecutionConfig.dbt_project_path"


def test_load_from_dbt_manifest_handles_null_manifest(tmp_path):
    """When manifest file contains JSON null, it is treated as empty dict (covers manifest = {} branch)."""
    manifest_file = tmp_path / "manifest_null.json"
    manifest_file.write_text("null")
    project_config = ProjectConfig(manifest_path=manifest_file, project_name="test")
    execution_config = ExecutionConfig(dbt_project_path=tmp_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=ProfileConfig(
            profile_name="test",
            target_name="test",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    dbt_graph.load_from_dbt_manifest()
    assert dbt_graph.nodes == {}
    assert dbt_graph.filtered_nodes == {}


def test_load_from_dbt_manifest_handles_empty_manifest(tmp_path):
    """When manifest file is empty, raises CosmosLoadDbtException."""
    manifest_file = tmp_path / "manifest_empty.json"
    manifest_file.write_text("")
    project_config = ProjectConfig(manifest_path=manifest_file, project_name="test")
    execution_config = ExecutionConfig(dbt_project_path=tmp_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=ProfileConfig(
            profile_name="test",
            target_name="test",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_from_dbt_manifest()
    assert f"Failed to load dbt manifest at `{manifest_file}`: file is empty" in str(err_info.value)


def test_load_from_dbt_manifest_handles_invalid_json_manifest(tmp_path):
    """When manifest file contains invalid JSON, raises CosmosLoadDbtException."""
    manifest_file = tmp_path / "manifest_invalid.json"
    manifest_file.write_text("{invalid")
    project_config = ProjectConfig(manifest_path=manifest_file, project_name="test")
    execution_config = ExecutionConfig(dbt_project_path=tmp_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=ProfileConfig(
            profile_name="test",
            target_name="test",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_from_dbt_manifest()
    assert f"Failed to load dbt manifest at `{manifest_file}`: file is not valid JSON" in str(err_info.value)


def test_load_from_dbt_manifest_resolves_package_path(tmp_path):
    """Package nodes get file_path under project_path/dbt_packages/<package_name>/."""
    manifest = {
        "metadata": {"project_name": "my_project"},
        "nodes": {
            "model.some_package.foo": {
                "original_file_path": "models/edr/foo.sql",
                "package_name": "some_package",
                "resource_type": "model",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {},
            },
        },
        "sources": {},
        "exposures": {},
    }
    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(json.dumps(manifest))
    project_config = ProjectConfig(manifest_path=manifest_file, project_name="my_project")
    execution_config = ExecutionConfig(dbt_project_path=tmp_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=ProfileConfig(
            profile_name="test",
            target_name="test",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    dbt_graph.load_from_dbt_manifest()
    assert "model.some_package.foo" in dbt_graph.nodes
    node = dbt_graph.nodes["model.some_package.foo"]
    assert node.package_name == "some_package"
    assert "dbt_packages" in str(node.file_path)
    assert "some_package" in node.file_path.parts
    assert node.file_path.name == "foo.sql"


@pytest.mark.parametrize(
    "env_vars,expected_packages_dir",
    [
        ({"dbt_packages_suffix": "RB"}, "dbt_packages_RB"),
        ("xcom_arg", "dbt_packages"),
    ],
    ids=["dict", "xcom_arg"],
)
def test_load_from_dbt_manifest_resolves_package_path_with_env_vars(
    tmp_path, monkeypatch, env_vars, expected_packages_dir
):
    """A packages-install-path that uses env_var() is resolved with ProjectConfig.env_vars when they are a dict."""
    if env_vars == "xcom_arg":
        try:
            from airflow.sdk import XComArg
            from airflow.sdk.bases.operator import BaseOperator
        except ImportError:
            from airflow.models import BaseOperator
            from airflow.models.xcom_arg import XComArg
        env_vars = XComArg(BaseOperator(task_id="build_env"))
    monkeypatch.delenv("dbt_packages_suffix", raising=False)
    (tmp_path / "dbt_project.yml").write_text(
        'packages-install-path: \'dbt_packages{{ "_" + env_var("dbt_packages_suffix","") '
        'if env_var("dbt_packages_suffix","")!="" }}\'\n'
    )
    manifest = {
        "metadata": {"project_name": "my_project"},
        "nodes": {
            "model.some_package.foo": {
                "original_file_path": "models/foo.sql",
                "package_name": "some_package",
                "resource_type": "model",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {},
            },
        },
        "sources": {},
        "exposures": {},
    }
    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(json.dumps(manifest))
    dbt_graph = DbtGraph(
        project=ProjectConfig(manifest_path=manifest_file, project_name="my_project", env_vars=env_vars),
        execution_config=ExecutionConfig(dbt_project_path=tmp_path),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    dbt_graph.load_from_dbt_manifest()

    node = dbt_graph.nodes["model.some_package.foo"]
    assert node.file_path == tmp_path / expected_packages_dir / "some_package" / "models" / "foo.sql"


@pytest.mark.parametrize("materialization", ["metric_view", "semantic_view"])
def test_load_from_dbt_manifest_reclassifies_semantic_metric_view_materializations(
    tmp_path, monkeypatch, materialization
):
    """Model nodes materialized as an adapter-native semantic metric view (Databricks metric views,
    Snowflake semantic views) are reclassified to DbtResourceType.SEMANTIC_METRIC_VIEW, since dbt itself
    models them as plain `model` nodes distinguished only by `config.materialized`."""
    monkeypatch.setattr("cosmos.settings.enable_semantic_metric_view_reclassification", True)
    manifest = {
        "metadata": {"project_name": "my_project"},
        "nodes": {
            "model.my_project.foo": {
                "original_file_path": "models/foo.sql",
                "package_name": "my_project",
                "resource_type": "model",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {"materialized": materialization},
            },
        },
        "sources": {},
        "exposures": {},
    }
    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(json.dumps(manifest))
    project_config = ProjectConfig(manifest_path=manifest_file, project_name="my_project")
    execution_config = ExecutionConfig(dbt_project_path=tmp_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=ProfileConfig(
            profile_name="test",
            target_name="test",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    dbt_graph.load_from_dbt_manifest()
    assert dbt_graph.nodes["model.my_project.foo"].resource_type == DbtResourceType.SEMANTIC_METRIC_VIEW


def test_load_from_dbt_manifest_reclassification_is_opt_in(tmp_path):
    """Reclassification is opt-in: unless `enable_semantic_metric_view_reclassification` is enabled,
    adapter-native semantic metric view models stay plain MODEL nodes."""
    manifest = {
        "metadata": {"project_name": "my_project"},
        "nodes": {
            "model.my_project.foo": {
                "original_file_path": "models/foo.sql",
                "package_name": "my_project",
                "resource_type": "model",
                "depends_on": {"nodes": []},
                "tags": [],
                "config": {"materialized": "metric_view"},
            },
        },
        "sources": {},
        "exposures": {},
    }
    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(json.dumps(manifest))
    project_config = ProjectConfig(manifest_path=manifest_file, project_name="my_project")
    execution_config = ExecutionConfig(dbt_project_path=tmp_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=ProfileConfig(
            profile_name="test",
            target_name="test",
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
    )
    dbt_graph.load_from_dbt_manifest()
    assert dbt_graph.nodes["model.my_project.foo"].resource_type == DbtResourceType.MODEL


def test_load_via_manifest_with_selectors_and_missing_definitions():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST_MODEL_VERSION
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        load_method=LoadMode.DBT_MANIFEST,
        selector="my_selector",
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_from_dbt_manifest()

    assert err_info.value.args[0] == f"Selectors not found in manifest file `{project_config.manifest_path}`"


@pytest.mark.parametrize("enable_lax_selector_parsing", [True, False])
def test_load_via_manifest_with_selectors_and_missing_selector(enable_lax_selector_parsing, monkeypatch):
    monkeypatch.setattr("cosmos.settings.enable_lax_selector_parsing", enable_lax_selector_parsing)
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST_SELECTORS
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        load_method=LoadMode.DBT_MANIFEST,
        selector="my_selector",
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_from_dbt_manifest()

    error_message = err_info.value.args[0]
    assert "Selector `my_selector` not found in parsed YAML selectors" in error_message

    if enable_lax_selector_parsing:
        assert "Check logs" in error_message
    else:
        assert "Check logs" not in error_message


def test_load_via_manifest_with_selectors():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST_SELECTORS
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        load_method=LoadMode.DBT_MANIFEST,
        selector="staging_models",
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )

    dbt_graph.load_from_dbt_manifest()

    expected_keys = [
        "model.jaffle_shop.customers",
        "model.jaffle_shop.orders",
        "model.jaffle_shop.stg_customers",
        "model.jaffle_shop.stg_orders",
        "model.jaffle_shop.stg_payments",
        "seed.jaffle_shop.raw_customers",
        "seed.jaffle_shop.raw_orders",
        "seed.jaffle_shop.raw_payments",
        "test.jaffle_shop.accepted_values_orders_status__placed__shipped__completed__return_pending__returned.be6b5b5ec3",
        "test.jaffle_shop.accepted_values_stg_orders_status__placed__shipped__completed__return_pending__returned.080fb20aad",
        "test.jaffle_shop.accepted_values_stg_payments_payment_method__credit_card__coupon__bank_transfer__gift_card.3c3820f278",
        "test.jaffle_shop.not_null_customers_customer_id.5c9bf9911d",
        "test.jaffle_shop.not_null_orders_amount.106140f9fd",
        "test.jaffle_shop.not_null_orders_bank_transfer_amount.7743500c49",
        "test.jaffle_shop.not_null_orders_coupon_amount.ab90c90625",
        "test.jaffle_shop.not_null_orders_credit_card_amount.d3ca593b59",
        "test.jaffle_shop.not_null_orders_customer_id.c5f02694af",
        "test.jaffle_shop.not_null_orders_gift_card_amount.413a0d2d7a",
        "test.jaffle_shop.not_null_orders_order_id.cf6c17daed",
        "test.jaffle_shop.not_null_stg_customers_customer_id.e2cfb1f9aa",
        "test.jaffle_shop.not_null_stg_orders_order_id.81cfe2fe64",
        "test.jaffle_shop.not_null_stg_payments_payment_id.c19cc50075",
        "test.jaffle_shop.relationships_orders_customer_id__customer_id__ref_customers_.c6ec7f58f2",
        "test.jaffle_shop.unique_customers_customer_id.c5af1ff4b1",
        "test.jaffle_shop.unique_orders_order_id.fed79b3a6e",
        "test.jaffle_shop.unique_stg_customers_customer_id.c7614daada",
        "test.jaffle_shop.unique_stg_orders_order_id.e3b841c71a",
        "test.jaffle_shop.unique_stg_payments_payment_id.3744510712",
    ]
    expected_filtered_keys = [
        "model.jaffle_shop.stg_customers",
        "model.jaffle_shop.stg_orders",
        "model.jaffle_shop.stg_payments",
        "test.jaffle_shop.accepted_values_stg_orders_status__placed__shipped__completed__return_pending__returned.080fb20aad",
        "test.jaffle_shop.accepted_values_stg_payments_payment_method__credit_card__coupon__bank_transfer__gift_card.3c3820f278",
        "test.jaffle_shop.not_null_stg_customers_customer_id.e2cfb1f9aa",
        "test.jaffle_shop.not_null_stg_orders_order_id.81cfe2fe64",
        "test.jaffle_shop.not_null_stg_payments_payment_id.c19cc50075",
        "test.jaffle_shop.unique_stg_customers_customer_id.c7614daada",
        "test.jaffle_shop.unique_stg_orders_order_id.e3b841c71a",
        "test.jaffle_shop.unique_stg_payments_payment_id.3744510712",
    ]

    assert sorted(dbt_graph.nodes.keys()) == expected_keys
    assert sorted(dbt_graph.filtered_nodes.keys()) == expected_filtered_keys

    assert len(dbt_graph.nodes) == 28
    assert len(dbt_graph.filtered_nodes) == 11

    sample_node = dbt_graph.nodes["model.jaffle_shop.customers"]
    assert sample_node.name == "customers"
    assert sample_node.unique_id == "model.jaffle_shop.customers"
    assert sample_node.resource_type == DbtResourceType.MODEL
    assert sample_node.depends_on == [
        "model.jaffle_shop.stg_customers",
        "model.jaffle_shop.stg_orders",
        "model.jaffle_shop.stg_payments",
    ]
    assert sample_node.file_path == DBT_PROJECTS_ROOT_DIR / f"{DBT_PROJECT_NAME}/models/customers.sql"


@patch("cosmos.dbt.graph.DbtGraph.load_from_dbt_manifest", return_value=None)
def test_load_automatic_manifest_is_available(mock_load_from_dbt_manifest):
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)
    dbt_graph.load(execution_mode=ExecutionMode.LOCAL)
    assert mock_load_from_dbt_manifest.called


@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls_file", return_value=None)
def test_load_automatic_dbt_ls_file_is_available(mock_load_via_dbt_ls_file):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        dbt_ls_path=SAMPLE_DBT_LS_OUTPUT,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config, render_config=render_config)
    dbt_graph.load(method=LoadMode.DBT_LS_FILE, execution_mode=ExecutionMode.LOCAL)
    assert mock_load_via_dbt_ls_file.called


def test_load_dbt_ls_file_without_file():
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(dbt_ls_path=None, source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config, render_config=render_config)
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load(execution_mode=ExecutionMode.LOCAL, method=LoadMode.DBT_LS_FILE)
    assert err_info.value.args[0] == "Unable to load dbt ls file using None"


def test_load_dbt_ls_file_without_project_path():
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        dbt_ls_path=SAMPLE_DBT_LS_OUTPUT,
        dbt_project_path=None,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load(execution_mode=ExecutionMode.LOCAL, method=LoadMode.DBT_LS_FILE)
    assert err_info.value.args[0] == "Unable to load dbt ls file without RenderConfig.project_path"


@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls", return_value=None)
def test_load_clears_the_exclusions_of_a_previous_load(mock_load_via_dbt_ls):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)
    dbt_graph.excluded_node_ids = {"test.jaffle_shop.left_over"}

    dbt_graph.load(method=LoadMode.DBT_LS, execution_mode=ExecutionMode.LOCAL)

    assert dbt_graph.excluded_node_ids == set()


@patch("cosmos.dbt.graph.DbtGraph.load_via_custom_parser", side_effect=None)
@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls", return_value=None)
def test_load_automatic_without_manifest_with_profile_yml(mock_load_via_dbt_ls, mock_load_via_custom_parser):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)
    dbt_graph.load(execution_mode=ExecutionMode.LOCAL)
    assert mock_load_via_dbt_ls.called
    assert not mock_load_via_custom_parser.called


@patch("cosmos.dbt.graph.DbtGraph.load_via_custom_parser", side_effect=None)
@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls", return_value=None)
def test_load_automatic_without_manifest_with_profile_mapping(mock_load_via_dbt_ls, mock_load_via_custom_parser):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
        ),
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)
    dbt_graph.load(execution_mode=ExecutionMode.LOCAL)
    assert mock_load_via_dbt_ls.called
    assert not mock_load_via_custom_parser.called


@patch("cosmos.dbt.graph.DbtGraph.load_via_custom_parser", return_value=None)
@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls", side_effect=FileNotFoundError())
def test_load_automatic_without_manifest_and_without_dbt_cmd(mock_load_via_dbt_ls, mock_load_via_custom_parser):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)
    dbt_graph.load(execution_mode=ExecutionMode.LOCAL, method=LoadMode.AUTOMATIC)
    assert mock_load_via_dbt_ls.called
    assert mock_load_via_custom_parser.called


def test_load_manifest_without_manifest():
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load(execution_mode=ExecutionMode.LOCAL, method=LoadMode.DBT_MANIFEST)
    assert err_info.value.args[0] == "Unable to load manifest using None"


@patch("cosmos.dbt.graph.DbtGraph.load_from_dbt_manifest", return_value=None)
def test_load_manifest_with_manifest(mock_load_from_dbt_manifest):
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)
    dbt_graph.load(execution_mode=ExecutionMode.LOCAL, method=LoadMode.DBT_MANIFEST)
    assert mock_load_from_dbt_manifest.called


@pytest.mark.parametrize(
    "exec_mode,method,expected_function",
    [
        (ExecutionMode.LOCAL, LoadMode.AUTOMATIC, "mock_load_via_dbt_ls"),
        (ExecutionMode.VIRTUALENV, LoadMode.AUTOMATIC, "mock_load_via_dbt_ls"),
        (ExecutionMode.KUBERNETES, LoadMode.AUTOMATIC, "mock_load_via_dbt_ls"),
        (ExecutionMode.DOCKER, LoadMode.AUTOMATIC, "mock_load_via_dbt_ls"),
        (ExecutionMode.LOCAL, LoadMode.DBT_LS, "mock_load_via_dbt_ls"),
        (ExecutionMode.LOCAL, LoadMode.CUSTOM, "mock_load_via_custom_parser"),
    ],
)
@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency")
@patch("cosmos.dbt.graph.DbtGraph.load_via_custom_parser", return_value=None)
@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls", return_value=None)
@patch("cosmos.dbt.graph.DbtGraph.load_from_dbt_manifest", return_value=None)
@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls_file", return_value=None)
def test_load(
    mock_load_from_dbt_manifest,
    mock_load_via_dbt_ls_file,
    mock_load_via_dbt_ls,
    mock_load_via_custom_parser,
    mock_update_node_dependency,
    exec_mode,
    method,
    expected_function,
):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, profile_config=profile_config)

    dbt_graph.load(method=method, execution_mode=exec_mode)
    load_function = locals()[expected_function]
    assert load_function.called
    assert mock_update_node_dependency.called


@pytest.mark.integration
@pytest.mark.parametrize(
    "runner,enable_cache_profile",
    [
        ("subprocess", True),
        ("subprocess", False),
        ("dbt_runner", True),
        ("dbt_runner", False),
    ],
)
@patch("cosmos.config.is_profile_cache_enabled")
@patch("cosmos.dbt.graph.Popen")
@patch("cosmos.dbt.graph.dbt_runner.run_command")
def test_load_via_dbt_ls_does_not_create_target_logs_in_original_folder(
    mock_dbt_runner,
    mock_popen,
    is_profile_cache_enabled,
    runner,
    enable_cache_profile,
    tmp_dbt_project_dir,
    postgres_profile_config,
):
    import_patch = None
    if runner == "subprocess":
        original_sys_modules = sys.modules
        import_patch = patch.dict(sys.modules, {"dbt.cli.main": None})
        import_patch.start()
        mock_popen().communicate.return_value = ("", "")
        mock_popen().returncode = 0

    is_profile_cache_enabled.return_value = enable_cache_profile

    assert not (tmp_dbt_project_dir / "target").exists()
    assert not (tmp_dbt_project_dir / "logs").exists()

    project_config = ProjectConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )
    # dbt 2 runs `dbt ls` through a subprocess, which would bypass the dbtRunner this test mocks.
    with patch("cosmos.dbt.graph.dbt_runner.is_dbt_v2", return_value=False):
        dbt_graph.load_via_dbt_ls()
    assert not (tmp_dbt_project_dir / "target").exists()
    assert not (tmp_dbt_project_dir / "logs").exists()

    if import_patch is not None:
        used_cwd = Path(mock_popen.call_args[0][0][5])
        import_patch.stop()
        sys.modules = original_sys_modules
    else:
        used_cwd = Path(mock_dbt_runner.call_args[1]["cwd"])
    assert used_cwd != project_config.dbt_project_path
    assert not used_cwd.exists()


@pytest.mark.integration
def test_load_via_dbt_ls_with_exclude(postgres_profile_config):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME,
        select=["*customers*"],
        exclude=["*orders*"],
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )

    dbt_graph.load_via_dbt_ls()
    assert dbt_graph.nodes == dbt_graph.filtered_nodes
    # This test is dependent upon dbt >= 1.5.4
    assert len(dbt_graph.nodes) == 11
    expected_keys = [
        "model.altered_jaffle_shop.customers",
        "model.altered_jaffle_shop.ephemeral_customers",
        "model.altered_jaffle_shop.ephemeral_customers_downstream",
        "model.altered_jaffle_shop.stg_customers",
        "seed.altered_jaffle_shop.raw_customers",
        "test.altered_jaffle_shop.not_null_customers_customer_id.5c9bf9911d",
        "test.altered_jaffle_shop.not_null_stg_customers_customer_id.e2cfb1f9aa",
        "test.altered_jaffle_shop.source_not_null_postgres_db_raw_customers_id.de3e9fff76",
        "test.altered_jaffle_shop.source_unique_postgres_db_raw_customers_id.6e5ad1d707",
        "test.altered_jaffle_shop.unique_customers_customer_id.c5af1ff4b1",
        "test.altered_jaffle_shop.unique_stg_customers_customer_id.c7614daada",
    ]
    assert sorted(dbt_graph.nodes.keys()) == expected_keys

    sample_node = dbt_graph.nodes["model.altered_jaffle_shop.customers"]
    assert sample_node.name == "customers"
    assert sample_node.unique_id == "model.altered_jaffle_shop.customers"
    assert sample_node.resource_type == DbtResourceType.MODEL
    assert sample_node.depends_on == [
        "model.altered_jaffle_shop.stg_customers",
        "model.altered_jaffle_shop.stg_orders",
        "model.altered_jaffle_shop.stg_payments",
    ]
    assert sample_node.file_path == DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME / "models/customers.sql"


@pytest.mark.integration
@pytest.mark.parametrize(
    "project_dir,node_count",
    [(DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME, 41), (DBT_PROJECTS_ROOT_DIR / "jaffle_shop_python", 28)],
)
def test_load_via_dbt_ls_without_exclude(project_dir, node_count, postgres_profile_config):
    project_config = ProjectConfig(dbt_project_path=project_dir)
    render_config = RenderConfig(
        dbt_project_path=project_dir,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=project_dir)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )
    dbt_graph.load_via_dbt_ls()

    assert dbt_graph.nodes == dbt_graph.filtered_nodes
    assert len(dbt_graph.nodes) == node_count


def test_load_via_custom_without_project_path():
    project_config = ProjectConfig(manifest_path=SAMPLE_MANIFEST, project_name="test")
    execution_config = ExecutionConfig()
    render_config = RenderConfig(
        dbt_executable_path="/inexistent/dbt",
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        render_config=render_config,
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_via_custom_parser()

    expected = "Unable to load dbt project without RenderConfig.dbt_project_path and ExecutionConfig.dbt_project_path"
    assert err_info.value.args[0] == expected


@patch("cosmos.config.RenderConfig.validate_dbt_command", return_value=None)
def test_load_via_dbt_ls_without_profile(mock_validate_dbt_command):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_executable_path="existing-dbt-cmd",
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        render_config=render_config,
    )
    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_via_dbt_ls()

    expected = "Unable to load project via dbt ls without a profile config."
    assert err_info.value.args[0] == expected


@patch("cosmos.dbt.executable.shutil.which", return_value=None)
def test_load_via_dbt_ls_with_invalid_dbt_path(mock_which):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME,
        dbt_executable_path="/inexistent/dbt",
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    with patch("pathlib.Path.exists", return_value=True):
        dbt_graph = DbtGraph(
            project=project_config,
            execution_config=execution_config,
            render_config=render_config,
            profile_config=ProfileConfig(
                profile_name="default",
                target_name="default",
                profiles_yml_filepath=Path(__file__).parent.parent / "sample/profiles.yml",
            ),
        )
        with pytest.raises(CosmosConfigException) as err_info:
            dbt_graph.load_via_dbt_ls()

    expected = "Unable to find the dbt executable, attempted: </inexistent/dbt> and <dbt>."
    assert err_info.value.args[0] == expected


@pytest.mark.parametrize("load_method", ["load_via_dbt_ls", "load_from_dbt_manifest"])
@pytest.mark.integration
def test_load_via_dbt_ls_with_sources(load_method):
    project_name = ALTERED_DBT_PROJECT_NAME
    dbt_graph = DbtGraph(
        project=ProjectConfig(
            dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name,
            manifest_path=ALTERED_DBT_PROJECT_MANIFEST if load_method == "load_from_dbt_manifest" else None,
        ),
        render_config=RenderConfig(
            dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name,
            dbt_deps=True,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
        execution_config=ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name),
        profile_config=ProfileConfig(
            profile_name="postgres_profile",
            target_name="dev",
            profiles_yml_filepath=(DBT_PROJECTS_ROOT_DIR / project_name / "profiles.yml"),
        ),
    )
    getattr(dbt_graph, load_method)()
    assert len(dbt_graph.nodes) >= 4
    assert "source.altered_jaffle_shop.postgres_db.raw_customers" in dbt_graph.nodes
    assert "exposure.altered_jaffle_shop.weekly_metrics" in dbt_graph.nodes


@pytest.mark.integration
def test_altered_jaffle_shop_manifest_is_in_sync_with_project():
    """
    The checked-in manifest must describe the same graph as the dbt project next to it.

    If this fails, the project changed without regenerating the manifest. Run `dbt parse`
    in dev/dags/dbt/altered_jaffle_shop and commit the updated target/manifest.json.
    """
    project_path = DBT_PROJECTS_ROOT_DIR / ALTERED_DBT_PROJECT_NAME

    def build_graph(manifest_path):
        return DbtGraph(
            project=ProjectConfig(dbt_project_path=project_path, manifest_path=manifest_path),
            render_config=RenderConfig(
                dbt_project_path=project_path,
                dbt_deps=True,
                source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
            ),
            execution_config=ExecutionConfig(dbt_project_path=project_path),
            profile_config=ProfileConfig(
                profile_name="postgres_profile",
                target_name="dev",
                profiles_yml_filepath=project_path / "profiles.yml",
            ),
        )

    dbt_ls_graph = build_graph(manifest_path=None)
    dbt_ls_graph.load_via_dbt_ls()
    manifest_graph = build_graph(manifest_path=ALTERED_DBT_PROJECT_MANIFEST)
    manifest_graph.load_from_dbt_manifest()

    assert set(manifest_graph.nodes) == set(dbt_ls_graph.nodes)
    for unique_id, node in dbt_ls_graph.nodes.items():
        assert sorted(manifest_graph.nodes[unique_id].depends_on) == sorted(node.depends_on), unique_id


@pytest.mark.skipif(
    is_dbt_v2(),
    reason="dbt 2 installs the missing dbt_packages itself on dbt ls, so the missing-packages error never occurs",
)
@pytest.mark.integration
@pytest.mark.parametrize("runner", ("subprocess", "dbt_runner"))
def test_load_via_dbt_ls_without_dbt_deps(runner, postgres_profile_config):
    some_patch = None
    if runner == "subprocess":
        original_sys_modules = sys.modules
        some_patch = patch.dict(sys.modules, {"dbt.cli.main": None})
        some_patch.start()

    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME,
        dbt_deps=False,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )

    with pytest.raises(CosmosLoadDbtException) as err_info:
        dbt_graph.load_via_dbt_ls_without_cache()

    expected = "Unable to run dbt ls command due to missing dbt_packages. Set RenderConfig.dbt_deps=True."
    assert err_info.value.args[0].startswith(expected)

    if some_patch is not None:
        sys.modules = original_sys_modules
        some_patch.stop()


@pytest.mark.integration
def test_load_via_dbt_ls_without_dbt_deps_and_preinstalled_dbt_packages(
    tmp_dbt_project_dir, postgres_profile_config, caplog
):
    local_flags = [
        "--project-dir",
        tmp_dbt_project_dir / DBT_PROJECT_NAME,
        "--profiles-dir",
        tmp_dbt_project_dir / DBT_PROJECT_NAME,
        "--profile",
        "default",
        "--target",
        "dev",
    ]

    deps_command = ["dbt", "deps"]
    deps_command.extend(local_flags)
    process = Popen(
        deps_command,
        stdout=PIPE,
        stderr=PIPE,
        cwd=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        universal_newlines=True,
    )
    stdout, stderr = process.communicate()

    project_config = ProjectConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        dbt_deps=False,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )

    assert dbt_graph.load_via_dbt_ls() is None  # Doesn't raise any exceptions


@pytest.mark.integration
@pytest.mark.parametrize("enable_cache_profile", (True, False))
@patch("cosmos.config.is_profile_cache_enabled")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_caching_partial_parsing_subprocess(
    is_profile_cache_enabled,
    enable_cache_profile,
    tmp_dbt_project_dir,
    postgres_profile_config,
    caplog,
    tmp_path,
):

    caplog.set_level(logging.DEBUG)

    is_profile_cache_enabled.return_value = enable_cache_profile

    project_config = ProjectConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        dbt_deps=True,
        enable_mock_profile=False,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
        cache_dir=tmp_path,
    )

    (tmp_path / DBT_TARGET_DIR_NAME).mkdir(parents=True, exist_ok=True)

    # First time dbt ls is run, partial parsing was not cached, so we don't benefit from this
    dbt_graph.load_via_dbt_ls_without_cache()
    assert "Unable to do partial parsing" in caplog.text

    # From the second time we run dbt ls onwards, we benefit from partial parsing
    caplog.clear()
    dbt_graph.load_via_dbt_ls_without_cache()  # should not not raise exception
    assert not "Unable to do partial parsing" in caplog.text


@pytest.mark.integration
def test_load_via_dbt_ls_uses_partial_parse_when_cache_is_disabled(
    tmp_dbt_project_dir, postgres_profile_config, caplog, tmp_path
):
    """
    When using RenderConfig.enable_mock_profile=False and defining DbtGraph.cache_dir,
    Cosmos should leverage dbt partial parsing.
    """
    target_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME / DBT_TARGET_DIR_NAME
    target_dir.mkdir(parents=True, exist_ok=True)

    partial_parse_cache_dir = Path("/tmp/cosmos")
    partial_parse_cache_dir.mkdir(parents=True, exist_ok=True)

    caplog.set_level(logging.DEBUG)
    project_config = ProjectConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        dbt_deps=True,
        enable_mock_profile=False,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
        cache_dir=partial_parse_cache_dir,
    )
    # Creates partial parse file with the expected version
    dbt_graph.load_via_dbt_ls_without_cache()  # should not not raise exception

    caplog.clear()

    # We copy a valid partial parse to the project directory
    shutil.copy(partial_parse_cache_dir / "target/partial_parse.msgpack", target_dir / "partial_parse.msgpack")

    # Run dbt ls without cache_dir, which disables cache:
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
        cache_dir="",  # Cache is disabled
    )
    # Should use the partial parse available in the original project folder
    dbt_graph.load_via_dbt_ls_without_cache()  # should not not raise exception

    assert not "Unable to do partial parsing" in caplog.text


@pytest.mark.integration
@patch("cosmos.dbt.graph.Popen")
def test_load_via_dbt_ls_with_zero_returncode_and_non_empty_stderr(
    mock_popen, tmp_dbt_project_dir, postgres_profile_config
):
    mock_popen().communicate.return_value = ("", "Some stderr warnings")
    mock_popen().returncode = 0

    project_config = ProjectConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )

    dbt_graph.load_via_dbt_ls()  # does not raise exception


@pytest.mark.integration
@patch("cosmos.dbt.graph.Popen")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_with_non_zero_returncode(mock_popen, postgres_profile_config):
    mock_popen().communicate.return_value = ("", "Some stderr message")
    mock_popen().returncode = 1

    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )
    expected = r"Unable to run \['.+dbt', 'deps', .*\] due to the error:\nExit code: 1\nstderr: Some stderr message\nstdout: <no stdout captured>"
    with pytest.raises(CosmosLoadDbtException, match=expected):
        dbt_graph.load_via_dbt_ls()


@pytest.mark.integration
@patch("cosmos.dbt.graph.Popen.communicate", return_value=("Some Runtime Error", ""))
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_with_runtime_error_in_stdout(mock_popen_communicate, postgres_profile_config):
    # It may seem strange, but at least until dbt 1.6.0, there are circumstances when it outputs errors to stdout
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )
    expected = r"Unable to run \['.+dbt', 'deps', .*\] due to the error:\nExit code: .*\nstderr: <no stderr captured>\nstdout: Some Runtime Error"
    with pytest.raises(CosmosLoadDbtException, match=expected):
        dbt_graph.load_via_dbt_ls()

    mock_popen_communicate.assert_called_once()


@pytest.mark.parametrize("project_name,nodes_count", [("altered_jaffle_shop", 30), ("jaffle_shop_python", 28)])
def test_load_via_load_via_custom_parser(project_name, nodes_count):
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name)
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / project_name / "profiles.yml",
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
    )

    dbt_graph.load_via_custom_parser()

    assert dbt_graph.nodes == dbt_graph.filtered_nodes
    assert len(dbt_graph.nodes) == nodes_count


def test_load_via_custom_parser_with_nested_model_dir(tmp_path):
    """
    A nested models_relative_paths dir (e.g. "custom/models") should still be crawled under
    LoadMode.CUSTOM, not silently dropped by truncating the configured path to its last component.
    """
    project_dir = tmp_path / "nested_project"
    (project_dir / "custom" / "models").mkdir(parents=True)
    (project_dir / "custom" / "models" / "my_model.sql").write_text("select 1")
    (project_dir / "profiles.yml").write_text(
        "test:\n"
        "  target: test\n"
        "  outputs:\n"
        "    test:\n"
        "      type: postgres\n"
        "      host: localhost\n"
        "      user: user\n"
        "      password: pass\n"
        "      port: 5432\n"
        "      dbname: db\n"
        "      schema: public\n"
        "      threads: 1\n"
    )

    project_config = ProjectConfig(dbt_project_path=project_dir, models_relative_paths="custom/models")
    execution_config = ExecutionConfig(dbt_project_path=project_dir)
    render_config = RenderConfig(dbt_project_path=project_dir, source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=project_dir / "profiles.yml",
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
    )

    dbt_graph.load_via_custom_parser()

    assert "my_model" in dbt_graph.nodes
    assert dbt_graph.nodes["my_model"].unique_id == "model.nested_project.my_model"


def test_load_via_custom_parser_with_nested_model_dir_and_split_project_path(tmp_path):
    """
    The project root may come from RenderConfig/ExecutionConfig rather than ProjectConfig. In that case
    ProjectConfig cannot build absolute models_paths, and the relative dirs the user configured must
    still be honoured instead of falling back to LegacyDbtProject's default "models" directory.
    """
    project_dir = tmp_path / "split_project"
    (project_dir / "custom" / "models").mkdir(parents=True)
    (project_dir / "custom" / "models" / "my_model.sql").write_text("select 1")
    (project_dir / "profiles.yml").write_text(
        "test:\n"
        "  target: test\n"
        "  outputs:\n"
        "    test:\n"
        "      type: postgres\n"
        "      host: localhost\n"
        "      user: user\n"
        "      password: pass\n"
        "      port: 5432\n"
        "      dbname: db\n"
        "      schema: public\n"
        "      threads: 1\n"
    )

    # No dbt_project_path here: the project root is supplied by RenderConfig/ExecutionConfig below,
    # so ProjectConfig has no root to build absolute paths from.
    project_config = ProjectConfig(
        manifest_path=project_dir / "target" / "manifest.json",
        project_name="split_project",
        models_relative_paths="custom/models",
    )
    assert project_config.models_paths == []

    execution_config = ExecutionConfig(dbt_project_path=project_dir)
    render_config = RenderConfig(dbt_project_path=project_dir, source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=project_dir / "profiles.yml",
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
    )

    dbt_graph.load_via_custom_parser()

    assert "my_model" in dbt_graph.nodes
    assert dbt_graph.nodes["my_model"].unique_id == "model.split_project.my_model"


def test_load_via_custom_parser_with_explicit_empty_models_relative_paths(tmp_path):
    """
    models_relative_paths=[] means "no model directories" and must not fall back to crawling the
    default "models" dir under LoadMode.CUSTOM, even if one happens to exist on disk.
    """
    project_dir = tmp_path / "empty_list_project"
    (project_dir / "models").mkdir(parents=True)
    (project_dir / "models" / "should_not_be_found.sql").write_text("select 1")
    (project_dir / "profiles.yml").write_text(
        "test:\n"
        "  target: test\n"
        "  outputs:\n"
        "    test:\n"
        "      type: postgres\n"
        "      host: localhost\n"
        "      user: user\n"
        "      password: pass\n"
        "      port: 5432\n"
        "      dbname: db\n"
        "      schema: public\n"
        "      threads: 1\n"
    )

    project_config = ProjectConfig(dbt_project_path=project_dir, models_relative_paths=[])
    execution_config = ExecutionConfig(dbt_project_path=project_dir)
    render_config = RenderConfig(dbt_project_path=project_dir, source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=project_dir / "profiles.yml",
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
    )

    dbt_graph.load_via_custom_parser()

    assert dbt_graph.nodes == {}


@pytest.mark.parametrize("project_name", [("altered_jaffle_shop"), ("jaffle_shop_python")])
def test_validate_load_via_load_via_custom_parser_deprecated(project_name):
    """Deprecating warnings should be raised when using load_mode CUSTOM."""
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name)
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / project_name / "profiles.yml",
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
    )

    with pytest.deprecated_call():
        dbt_graph.load_via_custom_parser()


def test_load_via_load_via_custom_parser_select_rendering_config():
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / "jaffle_shop")
    execution_config = ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME,
        select=["customers"],
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
        execution_config=execution_config,
    )

    dbt_graph.load_via_custom_parser()

    assert len(dbt_graph.filtered_nodes) == 1
    for model_name in dbt_graph.filtered_nodes:
        assert model_name == "customers"
        filter_node = dbt_graph.filtered_nodes.get(model_name)
        assert filter_node.file_path == DBT_PROJECTS_ROOT_DIR / "jaffle_shop/models/customers.sql"
        assert filter_node.tags == ["tags:customers"]


@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency", return_value=None)
def test_update_node_dependency_called(mock_update_node_dependency):
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    dbt_graph = DbtGraph(project=project_config, execution_config=execution_config, profile_config=profile_config)
    dbt_graph.load()

    assert mock_update_node_dependency.called


def test_update_node_dependency_target_exist():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )
    dbt_graph.load()

    for _, nodes in dbt_graph.nodes.items():
        if nodes.resource_type == DbtResourceType.TEST:
            for node_id in nodes.depends_on:
                assert dbt_graph.nodes[node_id].has_test is True
                assert dbt_graph.nodes[node_id].has_non_detached_test is True


def test_update_node_dependency_test_not_exist():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        exclude=["config.materialized:test"],
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load_from_dbt_manifest()

    for _, nodes in dbt_graph.filtered_nodes.items():
        assert nodes.has_test is False
        assert nodes.has_non_detached_test is False


@pytest.mark.parametrize(
    "render_config_args",
    [
        {"select": ["path:models"], "exclude": ["tag:excluded"]},
        {"exclude": ["tag:excluded"]},
        {"selector": "models_without_excluded_tests"},
    ],
)
def test_update_node_dependency_does_not_add_back_excluded_tests(render_config_args):
    dbt_graph = DbtGraph(
        project=ProjectConfig(
            dbt_project_path=EXCLUDED_TESTS_PROJECT,
            manifest_path=EXCLUDED_TESTS_PROJECT / "target/manifest.json",
        ),
        execution_config=ExecutionConfig(dbt_project_path=EXCLUDED_TESTS_PROJECT),
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profiles_yml_filepath=EXCLUDED_TESTS_PROJECT / "profiles.yml",
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST, **render_config_args),
    )
    dbt_graph.load()

    rendered_tests = {
        node_id for node_id, node in dbt_graph.filtered_nodes.items() if node.resource_type == DbtResourceType.TEST
    }
    assert rendered_tests == {
        "test.excluded_tests.kept_singular_test",
        "test.excluded_tests.not_null_model_a_id.1e928b9f1f",
    }
    assert dbt_graph.tests_per_model["model.excluded_tests.model_a"] == [
        "test.excluded_tests.kept_singular_test",
        "test.excluded_tests.not_null_model_a_id.1e928b9f1f",
    ]


def test_select_by_test_tag_selects_the_tests_without_their_parents():
    dbt_graph = DbtGraph(
        project=ProjectConfig(
            dbt_project_path=EXCLUDED_TESTS_PROJECT,
            manifest_path=EXCLUDED_TESTS_PROJECT / "target/manifest.json",
        ),
        execution_config=ExecutionConfig(dbt_project_path=EXCLUDED_TESTS_PROJECT),
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profiles_yml_filepath=EXCLUDED_TESTS_PROJECT / "profiles.yml",
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST, select=["tag:excluded"]),
    )
    dbt_graph.load()

    assert set(dbt_graph.filtered_nodes) == {
        "test.excluded_tests.excluded_singular_test",
        "test.excluded_tests.unique_model_a_id.94b83a3ca6",
    }
    assert dbt_graph.tests_per_model == {}


def test_apply_manifest_node_selection_exclude_does_not_widen_select():
    def build_node(unique_id, resource_type, depends_on, tags, original_file_path):
        return DbtNode(
            unique_id=unique_id,
            resource_type=resource_type,
            depends_on=depends_on,
            path_base=EXCLUDED_TESTS_PROJECT,
            original_file_path=Path(original_file_path),
            tags=tags,
            config={},
        )

    nodes = {
        "model.p.a": build_node("model.p.a", DbtResourceType.MODEL, [], ["chosen"], "models/a.sql"),
        "model.p.b": build_node("model.p.b", DbtResourceType.MODEL, [], [], "models/b.sql"),
        "test.p.t": build_node("test.p.t", DbtResourceType.TEST, ["model.p.a", "model.p.b"], [], "tests/t.sql"),
    }
    dbt_graph = DbtGraph(
        project=ProjectConfig(dbt_project_path=EXCLUDED_TESTS_PROJECT),
        execution_config=ExecutionConfig(dbt_project_path=EXCLUDED_TESTS_PROJECT),
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profiles_yml_filepath=EXCLUDED_TESTS_PROJECT / "profiles.yml",
        ),
        render_config=RenderConfig(select=["+tag:chosen"], exclude=["tag:unused"]),
    )

    dbt_graph._apply_manifest_node_selection(nodes, {})

    assert set(dbt_graph.filtered_nodes) == {"model.p.a"}
    assert dbt_graph.excluded_node_ids == set()
    assert nodes["test.p.t"].tags == []


def test_tests_per_model_populated():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )
    dbt_graph.load()

    # Every model that has_test should appear in tests_per_model
    for node_id, node in dbt_graph.filtered_nodes.items():
        if node.resource_type == DbtResourceType.MODEL and node.has_test:
            assert node_id in dbt_graph.tests_per_model
            assert len(dbt_graph.tests_per_model[node_id]) > 0

    # Spot-check: customers model should have known tests
    customers_id = "model.jaffle_shop.customers"
    assert customers_id in dbt_graph.tests_per_model
    customers_tests = dbt_graph.tests_per_model[customers_id]
    assert any("not_null_customers_customer_id" in t for t in customers_tests)
    assert any("unique_customers_customer_id" in t for t in customers_tests)


def test_tests_per_model_lists_multi_parent_test_under_every_parent():
    """A test with multiple parents (e.g. a relationships test) is listed under each parent.

    This is the graph-level fact the watcher test-aggregation logic relies on: a shared
    test must be recorded/aggregated for every parent model, not just one. Asserting it
    against a real loaded graph keeps the aggregation unit tests honest — they hand-build
    ``tests_per_model``, and this guards that the builder actually produces that shape.
    """
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )
    dbt_graph.load()

    # jaffle_shop's relationships test on orders.customer_id depends on both orders and
    # customers, so it must appear in tests_per_model under BOTH.
    shared_test_id = "test.jaffle_shop.relationships_orders_customer_id__customer_id__ref_customers_.c6ec7f58f2"
    orders_id = "model.jaffle_shop.orders"
    customers_id = "model.jaffle_shop.customers"
    assert shared_test_id in dbt_graph.tests_per_model[orders_id]
    assert shared_test_id in dbt_graph.tests_per_model[customers_id]


def test_tests_per_model_empty_when_no_tests():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        exclude=["config.materialized:test"],
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load_from_dbt_manifest()

    assert dbt_graph.tests_per_model == {}


def test_tag_selected_node_test_exist():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(select=["tag:test_tag"], source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load()
    assert len(dbt_graph.filtered_nodes) > 0

    for _, node in dbt_graph.filtered_nodes.items():
        if node.resource_type == DbtResourceType.TEST:
            assert any("test_tag" in dbt_graph.nodes[parent_id].tags for parent_id in node.depends_on)
        else:
            assert node.tags == ["test_tag"]
        if node.resource_type == DbtResourceType.MODEL:
            assert node.has_test is True
            assert node.has_non_detached_test is True


@pytest.mark.integration
@pytest.mark.parametrize("load_method", ["load_via_dbt_ls", "load_from_dbt_manifest"])
def test_load_dbt_ls_and_manifest_with_model_version(load_method, postgres_profile_config):
    dbt_graph = DbtGraph(
        project=ProjectConfig(
            dbt_project_path=DBT_PROJECTS_ROOT_DIR / "model_version",
            manifest_path=SAMPLE_MANIFEST_MODEL_VERSION if load_method == "load_from_dbt_manifest" else None,
        ),
        render_config=RenderConfig(
            dbt_project_path=DBT_PROJECTS_ROOT_DIR / "model_version",
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
        execution_config=ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / "model_version"),
        profile_config=postgres_profile_config,
    )
    getattr(dbt_graph, load_method)()
    expected_dbt_nodes = {
        "seed.model_version.raw_customers": "raw_customers",
        "seed.model_version.raw_orders": "raw_orders",
        "seed.model_version.raw_payments": "raw_payments",
        "model.model_version.stg_customers.v1": "stg_customers_v1",
        "model.model_version.stg_customers.v2": "stg_customers_v2",
        "model.model_version.customers.v1": "customers_v1",
        "model.model_version.customers.v2": "customers_v2",
        "model.model_version.stg_orders.v1": "stg_orders_v1",
        "model.model_version.stg_payments": "stg_payments",
        "model.model_version.orders": "orders",
    }

    for unique_id, name in expected_dbt_nodes.items():
        assert unique_id in dbt_graph.nodes
        assert name == dbt_graph.nodes[unique_id].name

    # Test dependencies
    assert {
        "model.model_version.stg_customers.v1",
        "model.model_version.stg_orders.v1",
        "model.model_version.stg_payments",
    } == set(dbt_graph.nodes["model.model_version.customers.v1"].depends_on)
    assert {
        "model.model_version.stg_customers.v2",
        "model.model_version.stg_orders.v1",
        "model.model_version.stg_payments",
    } == set(dbt_graph.nodes["model.model_version.customers.v2"].depends_on)
    assert {
        "model.model_version.stg_orders.v1",
        "model.model_version.stg_payments",
    } == set(dbt_graph.nodes["model.model_version.orders"].depends_on)


@pytest.mark.integration
def test_load_via_dbt_ls_file():
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME)
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        dbt_ls_path=SAMPLE_DBT_LS_OUTPUT,
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    dbt_graph = DbtGraph(
        project=project_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load(method=LoadMode.DBT_LS_FILE, execution_mode=ExecutionMode.LOCAL)

    expected_dbt_nodes = {
        "model.jaffle_shop.stg_customers": "stg_customers",
        "model.jaffle_shop.stg_orders": "stg_orders",
        "model.jaffle_shop.stg_payments": "stg_payments",
    }
    for unique_id, name in expected_dbt_nodes.items():
        assert unique_id in dbt_graph.nodes
        assert name == dbt_graph.nodes[unique_id].name
    # Test dependencies
    assert {"seed.jaffle_shop.raw_customers"} == set(dbt_graph.nodes["model.jaffle_shop.stg_customers"].depends_on)
    assert {"seed.jaffle_shop.raw_orders"} == set(dbt_graph.nodes["model.jaffle_shop.stg_orders"].depends_on)
    assert {"seed.jaffle_shop.raw_payments"} == set(dbt_graph.nodes["model.jaffle_shop.stg_payments"].depends_on)


@pytest.mark.parametrize(
    "stdout,returncode",
    [
        ("all good", 0),
        ("WarnErrorOptions", 0),
        pytest.param("fail", 599, marks=pytest.mark.xfail(raises=CosmosLoadDbtException)),
        pytest.param("Error", None, marks=pytest.mark.xfail(raises=CosmosLoadDbtException)),
    ],
)
@patch("cosmos.dbt.graph.Popen")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_run_command(mock_popen, stdout, returncode):
    fake_command = ["fake", "command"]
    fake_dir = Path("fake_dir")
    env_vars = {"fake": "env_var"}

    mock_popen.return_value.communicate.return_value = (stdout, "")
    mock_popen.return_value.returncode = returncode

    return_value = run_command(fake_command, fake_dir, env_vars, InvocationMode.DBT_RUNNER)
    args, kwargs = mock_popen.call_args
    assert args[0] == fake_command
    assert kwargs["cwd"] == fake_dir
    assert kwargs["env"] == env_vars

    assert return_value == stdout


def test_run_command_with_subprocess_strips_dags_folder_from_pythonpath(tmp_path):
    """run_command_with_subprocess must strip the Airflow DAGs folder from the subprocess's
    PYTHONPATH so dbt's dbt_* plugin discovery does not import (and crash on) DAG files.
    See https://github.com/astronomer/astronomer-cosmos/issues/1673"""
    dags_folder = str(tmp_path)
    other_entry = "/usr/local/astronomer-cosmos"
    env_vars = {"PYTHONPATH": os.pathsep.join([other_entry, dags_folder])}

    with patch("cosmos.dbt.graph.Popen") as mock_popen, patch("airflow.settings.DAGS_FOLDER", dags_folder):
        mock_popen.return_value.communicate.return_value = ("all good", "")
        mock_popen.return_value.returncode = 0

        run_command_with_subprocess(["dbt", "ls"], Path("fake_dir"), env_vars)

    passed_env = mock_popen.call_args.kwargs["env"]
    assert passed_env["PYTHONPATH"] == other_entry
    # the caller's env dict must not be mutated in place
    assert env_vars["PYTHONPATH"] == os.pathsep.join([other_entry, dags_folder])


@pytest.mark.integration
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_run_command_success_with_log(tmp_dbt_project_dir):
    project_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME
    (project_dir / DBT_LOG_FILENAME).touch()
    response = run_command(
        command=["dbt", "deps"],
        env_vars=os.environ,
        tmp_dir=project_dir,
        invocation_mode=InvocationMode.SUBPROCESS,
        log_dir=project_dir,
    )
    assert "Installing dbt-labs/dbt_utils" in response


@patch("cosmos.dbt.graph.run_command_with_subprocess")
@patch("cosmos.dbt.graph.run_command_with_dbt_runner")
def test_run_command_forcing_subprocess(mock_dbt_runner, mock_subprocess, tmp_dbt_project_dir):
    project_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME
    run_command(
        command=["dbt", "deps"],
        env_vars=os.environ,
        tmp_dir=project_dir,
        invocation_mode=InvocationMode.SUBPROCESS,
        log_dir=project_dir,
    )
    assert mock_subprocess.called
    assert not mock_dbt_runner.called


@patch("cosmos.dbt.graph.dbt_runner.is_available", return_value=True)
@patch("cosmos.dbt.graph.run_command_with_subprocess")
@patch("cosmos.dbt.graph.run_command_with_dbt_runner")
def test_run_command_forcing_dbt_runner(mock_dbt_runner, mock_subprocess, tmp_dbt_project_dir):
    project_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME
    run_command(
        command=["dbt", "deps"],
        env_vars=os.environ,
        tmp_dir=project_dir,
        invocation_mode=InvocationMode.DBT_RUNNER,
        log_dir=project_dir,
    )
    assert not mock_subprocess.called
    assert mock_dbt_runner.called


@patch("cosmos.dbt.graph.run_command_with_subprocess", return_value='{"unique_id": "model.probe.a"}')
@patch("cosmos.dbt.graph.dbt_runner.run_command")
@patch("cosmos.dbt.graph.dbt_runner.is_dbt_v2", return_value=True)
@patch("cosmos.dbt.graph.dbt_runner.is_available", return_value=True)
def test_run_command_uses_subprocess_for_dbt_v2_ls(
    mock_is_available, mock_is_dbt_v2, mock_dbt_runner, mock_subprocess, tmp_dbt_project_dir, caplog
):
    command = ["dbt", "ls", "--output", "json"]
    project_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME
    caplog.set_level(logging.INFO)

    response = run_command(command, project_dir, {}, InvocationMode.DBT_RUNNER)

    assert response == '{"unique_id": "model.probe.a"}'
    mock_is_available.assert_called_once_with()
    mock_is_dbt_v2.assert_called_once_with()
    assert not mock_dbt_runner.called
    mock_subprocess.assert_called_once_with(command, project_dir, {})
    assert "dbt 2 does not return JSON records for `dbt ls` through dbtRunner" in caplog.text
    assert "Running command with Python subprocess: `dbt ls --output json`" in caplog.text
    assert "dbt Runner" not in caplog.text


@patch("cosmos.dbt.graph.run_command_with_subprocess")
@patch("cosmos.dbt.graph.run_command_with_dbt_runner", return_value="")
@patch("cosmos.dbt.graph.dbt_runner.is_dbt_v2", return_value=True)
@patch("cosmos.dbt.graph.dbt_runner.is_available", return_value=True)
def test_run_command_uses_dbt_runner_for_dbt_v2_deps(
    mock_is_available, mock_is_dbt_v2, mock_dbt_runner, mock_subprocess, tmp_dbt_project_dir
):
    command = ["dbt", "deps"]
    project_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME

    run_command(command, project_dir, {}, InvocationMode.DBT_RUNNER)

    mock_is_available.assert_called_once_with()
    assert not mock_is_dbt_v2.called
    mock_dbt_runner.assert_called_once_with(command, project_dir, {})
    assert not mock_subprocess.called


@patch("cosmos.dbt.graph.run_command_with_subprocess")
@patch("cosmos.dbt.graph.run_command_with_dbt_runner", return_value='{"unique_id": "model.probe.a"}')
@patch("cosmos.dbt.graph.dbt_runner.is_dbt_v2", return_value=False)
@patch("cosmos.dbt.graph.dbt_runner.is_available", return_value=True)
def test_run_command_uses_dbt_runner_for_dbt_v1_ls(
    mock_is_available, mock_is_dbt_v2, mock_dbt_runner, mock_subprocess, tmp_dbt_project_dir
):
    command = ["dbt", "ls", "--output", "json"]
    project_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME

    response = run_command(command, project_dir, {}, InvocationMode.DBT_RUNNER)

    assert response == '{"unique_id": "model.probe.a"}'
    mock_is_available.assert_called_once_with()
    mock_is_dbt_v2.assert_called_once_with()
    mock_dbt_runner.assert_called_once_with(command, project_dir, {})
    assert not mock_subprocess.called


@pytest.mark.skipif(
    is_dbt_v2(),
    reason="run_command runs dbt ls as a subprocess on dbt 2, which installs the missing dbt_packages itself, "
    "so the missing-packages error never occurs",
)
@pytest.mark.integration
def test_run_command_with_dbt_runner_exception(tmp_dbt_project_dir):
    with pytest.raises(CosmosLoadDbtException) as err_info:
        run_command(
            command=["dbt", "ls"],
            env_vars=os.environ,
            invocation_mode=InvocationMode.DBT_RUNNER,
            tmp_dir=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        )
    err_msg = "Unable to run dbt ls command due to missing dbt_packages"
    assert err_msg in str(err_info.value)


@pytest.mark.integration
def test_run_command_with_dbt_runner_error(tmp_dbt_project_dir):
    project_dir = tmp_dbt_project_dir / DBT_PROJECT_NAME
    file_to_be_deleted = project_dir / "packages.yml"
    file_to_be_deleted.unlink()

    file_to_be_changed = project_dir / "models/staging/stg_orders.sql"
    with open(str(file_to_be_changed), "w") as fp:
        fp.writelines("select 1 as id")

    with pytest.raises(CosmosLoadDbtException) as err_info:
        run_command(
            command=["dbt", "run"], env_vars=os.environ, invocation_mode=InvocationMode.DBT_RUNNER, tmp_dir=project_dir
        )
    assert "Unable to run ['dbt', 'run']" in str(err_info.value)


@patch("cosmos.dbt.graph.Popen")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_run_command_none_argument(mock_popen, caplog):
    fake_command = ["invalid-cmd", None]
    fake_dir = Path("fake_dir")
    env_vars = {"fake": "env_var"}

    mock_popen.return_value.communicate.return_value = ("Invalid None argument", None)
    mock_popen.return_value.returncode = None
    with pytest.raises(CosmosLoadDbtException) as exc_info:
        run_command(fake_command, fake_dir, env_vars, InvocationMode.SUBPROCESS)

    expected = "Unable to run ['invalid-cmd', '<None>'] due to the error:\nExit code: None\nstderr: <no stderr captured>\nstdout: Invalid None argument"
    assert str(exc_info.value) == expected


@patch("cosmos.dbt.graph.Popen")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_run_command_surfaces_stderr_in_exception(mock_popen):
    fake_command = ["dbt", "ls"]
    fake_dir = Path("fake_dir")
    env_vars = {"fake": "env_var"}

    mock_popen.return_value.communicate.return_value = ("", "Some stderr output")
    mock_popen.return_value.returncode = 1
    with pytest.raises(CosmosLoadDbtException) as exc_info:
        run_command(fake_command, fake_dir, env_vars, InvocationMode.SUBPROCESS)

    expected = "Unable to run ['dbt', 'ls'] due to the error:\nExit code: 1\nstderr: Some stderr output\nstdout: <no stdout captured>"
    assert str(exc_info.value) == expected


@patch("cosmos.dbt.graph.Popen")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_run_command_surfaces_stdout_in_exception(mock_popen):
    fake_command = ["dbt", "ls"]
    fake_dir = Path("fake_dir")
    env_vars = {"fake": "env_var"}

    mock_popen.return_value.communicate.return_value = ("Some stdout output", "")
    mock_popen.return_value.returncode = 1
    with pytest.raises(CosmosLoadDbtException) as exc_info:
        run_command(fake_command, fake_dir, env_vars, InvocationMode.SUBPROCESS)

    expected = "Unable to run ['dbt', 'ls'] due to the error:\nExit code: 1\nstderr: <no stderr captured>\nstdout: Some stdout output"
    assert str(exc_info.value) == expected


def test_parse_dbt_ls_output_real_life_customer_bug(caplog):
    dbt_ls_output = """
11:20:43  Running with dbt=1.7.6
11:20:45  Registered adapter: bigquery=1.7.2
11:20:45  Unable to do partial parsing because saved manifest not found. Starting full parse.
/***************************/
Values returned by mac_get_values:
{}
/***************************/
{"name": "some_model", "resource_type": "model", "package_name": "some_package", "original_file_path": "models/some_model.sql", "unique_id": "model.some_package.some_model", "alias": "some_model_some_package_1_8_0", "config": {"enabled": true, "alias": "some_model_some_package-1.8.0", "schema": "some_schema", "database": null, "tags": [], "meta": {}, "group": null, "materialized": "view", "incremental_strategy": null, "persist_docs": {}, "post-hook": [], "pre-hook": [], "quoting": {}, "column_types": {}, "full_refresh": null, "unique_key": null, "on_schema_change": "ignore", "on_configuration_change": "apply", "grants": {}, "packages": [], "docs": {"show": true, "node_color": null}, "contract": {"enforced": false, "alias_types": true}, "access": "protected"}, "tags": [], "depends_on": {"macros": [], "nodes": ["source.some_source"]}}"""

    expected_nodes = {
        "model.some_package.some_model": DbtNode(
            unique_id="model.some_package.some_model",
            resource_type=DbtResourceType.MODEL,
            depends_on=["source.some_source"],
            path_base=Path("some_package"),
            original_file_path=Path("models/some_model.sql"),
            tags=[],
            config={
                "access": "protected",
                "alias": "some_model_some_package-1.8.0",
                "column_types": {},
                "contract": {
                    "alias_types": True,
                    "enforced": False,
                },
                "database": None,
                "docs": {
                    "node_color": None,
                    "show": True,
                },
                "enabled": True,
                "full_refresh": None,
                "grants": {},
                "group": None,
                "incremental_strategy": None,
                "materialized": "view",
                "meta": {},
                "on_configuration_change": "apply",
                "on_schema_change": "ignore",
                "packages": [],
                "persist_docs": {},
                "post-hook": [],
                "pre-hook": [],
                "quoting": {},
                "schema": "some_schema",
                "tags": [],
                "unique_key": None,
            },
            package_name="some_package",
        ),
    }
    nodes = parse_dbt_ls_output(Path("fake-project"), dbt_ls_output)

    assert expected_nodes == nodes
    assert "Could not parse following the dbt ls line even though it was a valid JSON `{}" in caplog.text


def test_parse_dbt_ls_output():
    fake_ls_stdout = '{"resource_type": "model", "name": "fake-name", "package_name": "fake-project", "original_file_path": "fake-file-path.sql", "unique_id": "fake-unique-id", "tags": [], "config": {}}'

    expected_nodes = {
        "fake-unique-id": DbtNode(
            unique_id="fake-unique-id",
            resource_type=DbtResourceType.MODEL,
            depends_on=[],
            path_base=Path("fake-project"),
            original_file_path=Path("fake-file-path.sql"),
            tags=[],
            config={},
            package_name="fake-project",
        ),
    }
    nodes = parse_dbt_ls_output(Path("fake-project"), fake_ls_stdout)

    assert expected_nodes == nodes


def test_parse_dbt_ls_output_with_json_without_tags_or_config():
    some_ls_stdout = '{"resource_type": "model", "name": "some-name", "package_name": "some-project", "original_file_path": "some-file-path.sql", "unique_id": "some-unique-id", "config": {}}'

    expected_nodes = {
        "some-unique-id": DbtNode(
            unique_id="some-unique-id",
            resource_type=DbtResourceType.MODEL,
            depends_on=[],
            path_base=Path("some-project"),
            original_file_path=Path("some-file-path.sql"),
            tags=[],
            config={},
            package_name="some-project",
        ),
    }
    nodes = parse_dbt_ls_output(Path("some-project"), some_ls_stdout)

    assert expected_nodes == nodes


@pytest.mark.parametrize("materialization", ["metric_view", "semantic_view"])
def test_parse_dbt_ls_output_reclassifies_semantic_metric_view_materializations(monkeypatch, materialization):
    """Model nodes materialized as an adapter-native semantic metric view (Databricks metric views,
    Snowflake semantic views) are reclassified to DbtResourceType.SEMANTIC_METRIC_VIEW, since dbt itself
    models them as plain `model` nodes distinguished only by `config.materialized`."""
    monkeypatch.setattr("cosmos.settings.enable_semantic_metric_view_reclassification", True)
    fake_ls_stdout = json.dumps(
        {
            "resource_type": "model",
            "name": "fake-name",
            "package_name": "fake-project",
            "original_file_path": "fake-file-path.sql",
            "unique_id": "fake-unique-id",
            "tags": [],
            "config": {"materialized": materialization},
        }
    )

    nodes = parse_dbt_ls_output(Path("fake-project"), fake_ls_stdout)

    assert nodes["fake-unique-id"].resource_type == DbtResourceType.SEMANTIC_METRIC_VIEW


def test_parse_dbt_ls_output_does_not_reclassify_regular_materializations(monkeypatch):
    monkeypatch.setattr("cosmos.settings.enable_semantic_metric_view_reclassification", True)
    fake_ls_stdout = json.dumps(
        {
            "resource_type": "model",
            "name": "fake-name",
            "package_name": "fake-project",
            "original_file_path": "fake-file-path.sql",
            "unique_id": "fake-unique-id",
            "tags": [],
            "config": {"materialized": "view"},
        }
    )

    nodes = parse_dbt_ls_output(Path("fake-project"), fake_ls_stdout)

    assert nodes["fake-unique-id"].resource_type == DbtResourceType.MODEL


def test_parse_dbt_ls_output_reclassification_is_opt_in():
    fake_ls_stdout = json.dumps(
        {
            "resource_type": "model",
            "name": "fake-name",
            "package_name": "fake-project",
            "original_file_path": "fake-file-path.sql",
            "unique_id": "fake-unique-id",
            "tags": [],
            "config": {"materialized": "metric_view"},
        }
    )

    nodes = parse_dbt_ls_output(Path("fake-project"), fake_ls_stdout)

    assert nodes["fake-unique-id"].resource_type == DbtResourceType.MODEL


def test_parse_dbt_ls_output_skips_dbt_loom_external_nodes(caplog):
    """Test that parse_dbt_ls_output skips external nodes (e.g., from dbt-loom) that have no file path."""
    # Simulates dbt ls output with:
    # 1. A local model with file path
    # 2. A dbt-loom injected model with empty file path
    local_model = '{"resource_type": "model", "name": "local_model", "package_name": "my_project", "original_file_path": "models/local_model.sql", "unique_id": "model.my_project.local_model", "tags": [], "config": {}}'
    external_model = '{"resource_type": "model", "name": "external_model", "package_name": "upstream", "original_file_path": "", "unique_id": "model.upstream.external_model", "tags": [], "config": {}}'

    dbt_ls_output = f"{local_model}\n{external_model}"

    with caplog.at_level(logging.DEBUG):
        nodes = parse_dbt_ls_output(Path("my_project"), dbt_ls_output)

    # Only local model should be parsed, external nodes should be skipped
    assert len(nodes) == 1
    assert "model.my_project.local_model" in nodes
    assert "model.upstream.external_model" not in nodes

    # Verify skip messages were logged
    assert "Skipping model `model.upstream.external_model` because it has no file path" in caplog.text


def test_parse_dbt_ls_output_does_not_skip_non_model_without_path(caplog):
    """Test that non-model resource types without file paths are not skipped (they would fail later with a clearer error)."""
    # This tests that only models are skipped - other resource types would fail during DbtNode creation
    # which is the expected behavior (fail fast with a clear error)
    source_without_path = '{"resource_type": "source", "name": "my_source", "package_name": "my_project", "original_file_path": "", "unique_id": "source.my_project.my_source", "tags": [], "config": {}}'

    with caplog.at_level(logging.DEBUG):
        _ = parse_dbt_ls_output(Path("my_project"), source_without_path)

    # Source without path should NOT be skipped by the dbt-loom node check
    assert "Skipping model" not in caplog.text


def test_parse_dbt_ls_output_returns_empty_when_project_path_is_none():
    """Test that parse_dbt_ls_output returns an empty dict when project_path is None (skips all lines)."""
    valid_node_line = '{"resource_type": "model", "name": "some-model", "package_name": "my_project", "original_file_path": "models/some_model.sql", "unique_id": "model.my_project.some_model", "tags": [], "config": {}}'
    ls_stdout = f"{valid_node_line}\n"

    nodes = parse_dbt_ls_output(project_path=None, ls_stdout=ls_stdout)

    assert nodes == {}


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=False)
@patch("cosmos.dbt.graph.Popen")
@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency")
@patch("cosmos.config.RenderConfig.validate_dbt_command")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_project_config_env_vars(
    mock_validate, mock_update_nodes, mock_popen, mock_enable_cache, tmp_dbt_project_dir
):
    """Tests that the dbt ls command in the subprocess has the project config env vars set."""
    mock_popen().communicate.return_value = ("", "")
    mock_popen().returncode = 0
    env_vars = {"MY_ENV_VAR": "my_value"}
    project_config = ProjectConfig(env_vars=env_vars)
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )
    dbt_graph.load_via_dbt_ls()

    assert "MY_ENV_VAR" in mock_popen.call_args.kwargs["env"]
    assert mock_popen.call_args.kwargs["env"]["MY_ENV_VAR"] == "my_value"


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=False)
@patch("cosmos.config.is_profile_cache_enabled", return_value=False)
@patch("cosmos.dbt.graph.Popen")
@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency")
@patch("cosmos.config.RenderConfig.validate_dbt_command")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_profile_created_correctly_with_profile_mapping(
    mock_validate,
    mock_update_nodes,
    mock_popen,
    mock_enable_profile_cache,
    mock_enable_cache,
    tmp_dbt_project_dir,
    postgres_profile_config,
):
    """Tests that the temporary profile is created without errors."""
    mock_popen().communicate.return_value = ("", "")
    mock_popen().returncode = 0
    project_config = ProjectConfig(env_vars={})
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = postgres_profile_config
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )

    assert dbt_graph.load_via_dbt_ls() is None


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=False)
@patch("cosmos.dbt.graph.Popen")
@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency")
@patch("cosmos.config.RenderConfig.validate_dbt_command")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_project_config_dbt_vars(
    mock_validate, mock_update_nodes, mock_popen, mock_use_case, tmp_dbt_project_dir
):
    """Tests that the dbt ls command in the subprocess has "--vars" with the project config dbt_vars."""
    mock_popen().communicate.return_value = ("", "")
    mock_popen().returncode = 0
    project_config = ProjectConfig(dbt_vars={"my_var1": "my_value1", "my_var2": "my_value2"})
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )
    dbt_graph.load_via_dbt_ls()
    ls_command = mock_popen.call_args.args[0]
    assert "--vars" not in ls_command


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=False)
@patch("cosmos.dbt.graph.Popen")
@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency")
@patch("cosmos.config.RenderConfig.validate_dbt_command")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_dbt_graph_dbt_vars(
    mock_validate, mock_update_nodes, mock_popen, mock_use_case, tmp_dbt_project_dir
):
    """Tests that the dbt ls command in the subprocess has "--vars" with the DbtGraph dbt_vars."""
    mock_popen().communicate.return_value = ("", "")
    mock_popen().returncode = 0
    dbt_vars = {"my_var3": "my_value3"}
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = ExecutionConfig(dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME)
    dbt_graph = DbtGraph(
        project=ProjectConfig(),
        render_config=render_config,
        execution_config=execution_config,
        profile_config=profile_config,
        dbt_vars=dbt_vars,
    )
    dbt_graph.load_via_dbt_ls()
    ls_command = mock_popen.call_args.args[0]
    assert "--vars" in ls_command
    assert ls_command[ls_command.index("--vars") + 1] == json.dumps(dbt_vars, sort_keys=True)


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=False)
@patch("cosmos.dbt.graph.Popen")
@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency")
@patch("cosmos.config.RenderConfig.validate_dbt_command")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_render_config_selector_arg_is_used(
    mock_validate, mock_update_nodes, mock_popen, mock_enable_cache, tmp_dbt_project_dir
):
    """Tests that the dbt ls command in the subprocess has "--selector" with the RenderConfig.selector."""
    mock_popen().communicate.return_value = ("", "")
    mock_popen().returncode = 0
    selector = "my_selector"
    project_config = ProjectConfig()
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        load_method=LoadMode.DBT_LS,
        selector=selector,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = MagicMock()
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )
    dbt_graph.load_via_dbt_ls()
    ls_command = mock_popen.call_args.args[0]
    assert "--selector" in ls_command
    assert ls_command[ls_command.index("--selector") + 1] == selector


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=False)
@patch("cosmos.dbt.graph.Popen")
@patch("cosmos.dbt.graph.DbtGraph.update_node_dependency")
@patch("cosmos.config.RenderConfig.validate_dbt_command")
@patch.dict(sys.modules, {"dbt.cli.main": None})
def test_load_via_dbt_ls_render_config_no_partial_parse(
    mock_validate, mock_update_nodes, mock_popen, mock_enable_cache, tmp_dbt_project_dir
):
    """Tests that --no-partial-parse appears when partial_parse=False."""
    mock_popen().communicate.return_value = ("", "")
    mock_popen().returncode = 0
    project_config = ProjectConfig(partial_parse=False)
    render_config = RenderConfig(
        dbt_project_path=tmp_dbt_project_dir / DBT_PROJECT_NAME,
        load_method=LoadMode.DBT_LS,
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    execution_config = MagicMock()
    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=profile_config,
    )
    dbt_graph.load_via_dbt_ls()
    ls_command = mock_popen.call_args.args[0]
    assert "--no-partial-parse" in ls_command


@pytest.mark.parametrize("load_method", [LoadMode.CUSTOM])
def test_load_method_with_unsupported_render_config_selector_arg(load_method):
    """Tests that error is raised when RenderConfig.selector is used with LoadMode.CUSTOM."""

    expected_error_msg = (
        f"RenderConfig.selector is not yet supported when loading dbt projects using the {load_method} parser."
    )
    dbt_graph = DbtGraph(
        render_config=RenderConfig(
            load_method=load_method,
            selector="my_selector",
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
        project=MagicMock(),
    )
    with pytest.raises(CosmosLoadDbtException, match=expected_error_msg):
        dbt_graph.load(method=load_method)


@pytest.mark.integration
def test_load_via_dbt_ls_with_project_config_vars():
    """
    Integration that tests that the dbt ls command is successful and that the node affected by the dbt_vars is
    rendered correctly.
    """
    project_name = ALTERED_DBT_PROJECT_NAME
    dbt_graph = DbtGraph(
        project=ProjectConfig(
            dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name,
            dbt_vars={"orders_alias": "orders"},
        ),
        render_config=RenderConfig(
            dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name,
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
        execution_config=ExecutionConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR / project_name),
        profile_config=ProfileConfig(
            profile_name="postgres_profile",
            target_name="dev",
            profiles_yml_filepath=(DBT_PROJECTS_ROOT_DIR / project_name / "profiles.yml"),
        ),
    )
    dbt_graph.load_via_dbt_ls()
    assert dbt_graph.nodes["model.altered_jaffle_shop.orders"].config["alias"] == "orders"


@pytest.mark.integration
def test_load_via_dbt_ls_with_selector_arg(tmp_altered_dbt_project_dir, postgres_profile_config):
    """
    Tests that the dbt ls load method is successful if a selector arg is used with RenderConfig
    and that the filtered nodes are expected.
    """
    # Add a selectors yaml file to the project that will select the stg_customers model and all
    # parents (raw_customers)
    selectors_yaml = """
    selectors:
      - name: stage_customers
        definition:
          method: fqn
          value: stg_customers
          parents: true
    """
    with open(tmp_altered_dbt_project_dir / ALTERED_DBT_PROJECT_NAME / "selectors.yml", "w") as f:
        f.write(selectors_yaml)

    project_config = ProjectConfig(dbt_project_path=tmp_altered_dbt_project_dir / ALTERED_DBT_PROJECT_NAME)
    execution_config = ExecutionConfig(dbt_project_path=tmp_altered_dbt_project_dir / ALTERED_DBT_PROJECT_NAME)
    render_config = RenderConfig(
        dbt_project_path=tmp_altered_dbt_project_dir / ALTERED_DBT_PROJECT_NAME,
        selector="stage_customers",
        source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
    )

    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
        profile_config=postgres_profile_config,
    )
    dbt_graph.load_via_dbt_ls()

    filtered_nodes = dbt_graph.filtered_nodes.keys()
    assert len(filtered_nodes) == 7
    assert "model.altered_jaffle_shop.stg_customers" in filtered_nodes
    assert "seed.altered_jaffle_shop.raw_customers" in filtered_nodes
    if SOURCE_RENDERING_BEHAVIOR == SourceRenderingBehavior.ALL:
        assert "source.altered_jaffle_shop.postgres_db.raw_customers" in filtered_nodes
    # Four tests should be filtered
    assert sum(node.startswith("test.altered_jaffle_shop") for node in filtered_nodes) == 4


@pytest.mark.parametrize(
    "render_config,project_config,expected_envvars",
    [
        (RenderConfig(), ProjectConfig(), {}),
        (RenderConfig(env_vars={"a": 1}), ProjectConfig(), {"a": 1}),
        (RenderConfig(), ProjectConfig(env_vars={"b": 2}), {"b": 2}),
        (RenderConfig(env_vars={"a": 1}), ProjectConfig(env_vars={"b": 2}), {"a": 1}),
    ],
)
def test_env_vars(render_config, project_config, expected_envvars):
    graph = DbtGraph(
        project=project_config,
        render_config=render_config,
    )
    assert graph.env_vars == expected_envvars


def test_project_path_fails():
    graph = DbtGraph(project=ProjectConfig())
    with pytest.raises(CosmosLoadDbtException) as e:
        graph.project_path

    expected = "Unable to load project via dbt ls without RenderConfig.dbt_project_path, ProjectConfig.dbt_project_path or ExecutionConfig.dbt_project_path"
    assert e.value.args[0] == expected


@pytest.mark.parametrize(
    "render_config,project_config,dbt_vars,expected_dbt_ls_args",
    [
        (RenderConfig(), ProjectConfig(), None, []),
        (RenderConfig(exclude=["package:snowplow"]), ProjectConfig(), None, ["--exclude", "package:snowplow"]),
        (
            RenderConfig(select=["tag:prod", "config.materialized:incremental"]),
            ProjectConfig(),
            None,
            ["--select", "tag:prod", "config.materialized:incremental"],
        ),
        (RenderConfig(selector="nightly"), ProjectConfig(), None, ["--selector", "nightly"]),
        (RenderConfig(), ProjectConfig(dbt_vars={"a": 1}), {"k": "v"}, ["--vars", '{"k": "v"}']),
        (RenderConfig(), ProjectConfig(partial_parse=False), None, ["--no-partial-parse"]),
        (
            RenderConfig(exclude=["1", "2"], select=["a", "b"], selector="nightly"),
            ProjectConfig(dbt_vars={"a": 1}, partial_parse=False),
            {"k": "v"},
            [
                "--exclude",
                "1",
                "2",
                "--select",
                "a",
                "b",
                "--vars",
                '{"k": "v"}',
                "--selector",
                "nightly",
                "--no-partial-parse",
            ],
        ),
    ],
)
def test_dbt_ls_args(render_config, project_config, dbt_vars, expected_dbt_ls_args):
    graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        dbt_vars=dbt_vars,
    )
    assert graph.dbt_ls_args == expected_dbt_ls_args


def test_dbt_ls_cache_key_args_sorts_envvars():
    project_config = ProjectConfig(env_vars={11: "November", 12: "December", 5: "May"})
    graph = DbtGraph(project=project_config)
    assert graph.dbt_ls_cache_key_args == [
        *graph.dbt_ls_output_args,
        '{"5": "May", "11": "November", "12": "December"}',
    ]


DBT_LS_OUTPUT_ARGS_WITH_KEYS = [
    "--output",
    "json",
    "--output-keys",
    "name",
    "unique_id",
    "resource_type",
    "depends_on",
    "original_file_path",
    "tags",
    "config",
    "freshness",
    "fqn",
]
DBT_LS_OUTPUT_ARGS_WITHOUT_KEYS = ["--output", "json"]


@pytest.mark.parametrize(
    "pre_dbt_fusion,source_rendering_behavior,expected_output_args",
    [
        (True, SourceRenderingBehavior.NONE, DBT_LS_OUTPUT_ARGS_WITHOUT_KEYS),
        (True, SourceRenderingBehavior.ALL, DBT_LS_OUTPUT_ARGS_WITH_KEYS),
        (False, SourceRenderingBehavior.NONE, DBT_LS_OUTPUT_ARGS_WITH_KEYS),
        (False, SourceRenderingBehavior.ALL, DBT_LS_OUTPUT_ARGS_WITH_KEYS),
    ],
)
def test_dbt_ls_cache_key_args_include_dbt_ls_output_args(
    pre_dbt_fusion, source_rendering_behavior, expected_output_args
):
    with patch.object(settings, "pre_dbt_fusion", pre_dbt_fusion):
        graph = DbtGraph(
            project=ProjectConfig(), render_config=RenderConfig(source_rendering_behavior=source_rendering_behavior)
        )
        assert graph.dbt_ls_output_args == expected_output_args
        assert graph.dbt_ls_cache_key_args[: len(expected_output_args)] == expected_output_args


@pytest.mark.parametrize("pre_dbt_fusion", [True, False])
@patch("cosmos.dbt.graph.run_command")
def test_run_dbt_ls_builds_command_from_dbt_ls_output_args(mock_run_command, pre_dbt_fusion):
    with patch.object(settings, "pre_dbt_fusion", pre_dbt_fusion):
        graph = DbtGraph(
            project=ProjectConfig(dbt_project_path="/tmp"),
            render_config=RenderConfig(source_rendering_behavior=SourceRenderingBehavior.NONE),
        )
        graph.local_flags = []
        graph.run_dbt_ls(dbt_cmd="dbt", project_path=Path("/tmp"), tmp_dir=Path("/tmp"), env_vars={})
        ls_command = mock_run_command.call_args[0][0]
        assert ls_command[:2] == ["dbt", "ls"]
        assert ls_command[2 : 2 + len(graph.dbt_ls_output_args)] == graph.dbt_ls_output_args


def _profile_config(profile_name: str = "default", target_name: str = "dev") -> ProfileConfig:
    return ProfileConfig(
        profile_name=profile_name,
        target_name=target_name,
        profile_mapping=PostgresUserPasswordProfileMapping(
            conn_id="example_conn",
            profile_args={"schema": "public"},
        ),
    )


def _contains_contiguous(args: list[str], sublist: list[str]) -> bool:
    n = len(sublist)
    return any(args[i : i + n] == sublist for i in range(len(args) - n + 1))


def test_dbt_ls_cache_key_args_includes_profile_and_target():
    """A target or profile change must invalidate the dbt ls cache (e.g. models enabled only in prod)."""
    graph_dev = DbtGraph(project=ProjectConfig(), profile_config=_profile_config(target_name="dev"))
    graph_prod = DbtGraph(project=ProjectConfig(), profile_config=_profile_config(target_name="prod"))
    graph_dev_again = DbtGraph(project=ProjectConfig(), profile_config=_profile_config(target_name="dev"))
    graph_other_profile = DbtGraph(
        project=ProjectConfig(), profile_config=_profile_config(profile_name="other", target_name="dev")
    )
    graph_without_profile = DbtGraph(project=ProjectConfig())

    assert _contains_contiguous(graph_dev.dbt_ls_cache_key_args, ["--profile", "default", "--target", "dev"])
    assert _contains_contiguous(graph_prod.dbt_ls_cache_key_args, ["--profile", "default", "--target", "prod"])
    assert graph_dev.dbt_ls_cache_key_args == graph_dev_again.dbt_ls_cache_key_args
    assert graph_dev.dbt_ls_cache_key_args != graph_prod.dbt_ls_cache_key_args
    assert graph_dev.dbt_ls_cache_key_args != graph_other_profile.dbt_ls_cache_key_args
    assert "--profile" not in graph_without_profile.dbt_ls_cache_key_args
    assert "--target" not in graph_without_profile.dbt_ls_cache_key_args


@patch("cosmos.dbt.graph.run_command")
def test_run_dbt_deps(run_command_mock):
    project_config = ProjectConfig()
    graph = DbtGraph(project=project_config, dbt_vars={"var-key": "var-value"})
    graph.local_flags = []
    graph.run_dbt_deps("dbt", "/some/path", {})
    run_command_mock.assert_called_with(
        ["dbt", "deps", "--vars", '{"var-key": "var-value"}'], "/some/path", {}, InvocationMode.DBT_RUNNER, None
    )


@pytest.fixture()
def airflow_variable():
    key = "cosmos_cache__undefined"
    value = "some_value"
    Variable.set(key, value)

    yield key, value

    Variable.delete(key)


@pytest.mark.integration
def test_dbt_ls_cache_key_args_uses_airflow_vars_to_purge_dbt_ls_cache(airflow_variable):
    key, value = airflow_variable
    graph = DbtGraph(
        project=ProjectConfig(),
        render_config=RenderConfig(
            airflow_vars_to_purge_dbt_ls_cache=[key],
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
    )
    assert graph.dbt_ls_cache_key_args == [*graph.dbt_ls_output_args, key, value]


@pytest.mark.integration
def test_get_dbt_yaml_selectors_cache_key_args_uses_airflow_vars_to_purge_dbt_cache(airflow_variable):
    key, value = airflow_variable
    graph = DbtGraph(
        project=ProjectConfig(),
        render_config=RenderConfig(
            airflow_vars_to_purge_dbt_yaml_selectors_cache=[key],
            source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR,
        ),
    )
    impl_version = "yamlselectors_hash_v1"
    assert graph.get_dbt_yaml_selectors_cache_key_args(impl_version) == [impl_version, key, value]


@patch("cosmos.dbt.graph.datetime")
@patch("cosmos.dbt.graph.Variable.set")
def test_save_dbt_ls_cache(mock_variable_set, mock_datetime, tmp_dbt_project_dir, monkeypatch):
    # The expected args hash below assumes the default pre_dbt_fusion, whatever AIRFLOW__COSMOS__PRE_DBT_FUSION says.
    monkeypatch.setattr(settings, "pre_dbt_fusion", False)
    mock_datetime.datetime.now.return_value = datetime(2022, 1, 1, 12, 0, 0)
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))
    dbt_ls_output = "some output"
    graph.save_dbt_ls_cache(dbt_ls_output)
    assert mock_variable_set.call_args[0][0] == "cosmos_cache__something"
    assert mock_variable_set.call_args[0][1]["dbt_ls_compressed"] == "eJwrzs9NVcgvLSkoLQEAGpAEhg=="
    assert mock_variable_set.call_args[0][1]["last_modified"] == "2022-01-01T12:00:00"
    version = mock_variable_set.call_args[0][1].get("version")
    hash_dir, hash_args = version.split(",")
    assert hash_args == "88f09ee63edd34344108412d0f05f7d3"
    if sys.platform == "darwin":
        # macOS has historically produced a different directory hash than Linux; the hash below is the
        # Linux value, which recent macOS versions also produce. Adjust if a macOS release diverges again.
        assert hash_dir in ("2d097245d349c223f22168661a90248f",)
    else:
        assert hash_dir == "2d097245d349c223f22168661a90248f"


@patch("cosmos.dbt.graph.datetime")
@patch("cosmos.dbt.graph.Variable.set")
def test_save_yaml_selectors_cache(mock_variable_set, mock_datetime, tmp_dbt_project_dir):
    mock_datetime.datetime.now.return_value = datetime(2022, 1, 1, 12, 0, 0)
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))
    selectors = YamlSelectors(
        {"staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}},
        {"select": ["tag:tag_a"], "exclude": None},
    )
    graph.save_yaml_selectors_cache(selectors)
    assert mock_variable_set.call_args[0][0] == "cosmos_cache__something"

    cache_dict = mock_variable_set.call_args[0][1]

    assert "raw_selectors_compressed" in cache_dict
    assert "parsed_selectors_compressed" in cache_dict

    raw_decoded = base64.b64decode(cache_dict["raw_selectors_compressed"].encode())
    raw_decompressed = json.loads(zlib.decompress(raw_decoded).decode())
    assert raw_decompressed == selectors.raw

    parsed_decoded = base64.b64decode(cache_dict["parsed_selectors_compressed"].encode())
    parsed_decompressed = json.loads(zlib.decompress(parsed_decoded).decode())
    assert parsed_decompressed == selectors.parsed

    assert cache_dict["last_modified"] == "2022-01-01T12:00:00"

    version = cache_dict.get("version")
    hash_dir, hash_selectors, hash_impl = version.split(",")

    assert hash_selectors == "43303af03e84e3b51fbfcf598261fae4"
    assert hash_impl == "a1e31b091e296f4a3884016e52333dc2"

    if sys.platform == "darwin":
        # macOS has historically produced a different directory hash than Linux; the hash below is the
        # Linux value, which recent macOS versions also produce. Adjust if a macOS release diverges again.
        assert hash_dir in ("2d097245d349c223f22168661a90248f",)
    else:
        assert hash_dir == "2d097245d349c223f22168661a90248f"


@pytest.mark.skipif(AIRFLOW_VERSION.major < _AIRFLOW3_MAJOR_VERSION, reason="AirflowRuntimeError is Airflow 3+ only")
@patch("cosmos.dbt.graph.Variable.set")
def test_save_dbt_ls_cache_variable_set_failure(mock_variable_set, tmp_dbt_project_dir, caplog):
    from airflow.sdk.exceptions import AirflowRuntimeError

    mock_variable_set.side_effect = AirflowRuntimeError(MagicMock())
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))
    with caplog.at_level(logging.WARNING, logger="cosmos.dbt.graph"):
        graph.save_dbt_ls_cache("some output")
    assert "Failed to save Cosmos dbt ls cache" in caplog.text
    assert "cosmos_cache__something" in caplog.text
    assert "AIRFLOW__COSMOS__REMOTE_CACHE_DIR" in caplog.text


@pytest.mark.skipif(AIRFLOW_VERSION.major < _AIRFLOW3_MAJOR_VERSION, reason="AirflowRuntimeError is Airflow 3+ only")
@patch("cosmos.dbt.graph.Variable.set")
def test_save_yaml_selectors_cache_variable_set_failure(mock_variable_set, tmp_dbt_project_dir, caplog):
    from airflow.sdk.exceptions import AirflowRuntimeError

    mock_variable_set.side_effect = AirflowRuntimeError(MagicMock())
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))
    selectors = YamlSelectors(
        {"staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}},
        {"select": ["tag:tag_a"], "exclude": None},
    )
    with caplog.at_level(logging.WARNING, logger="cosmos.dbt.graph"):
        graph.save_yaml_selectors_cache(selectors)
    assert "Failed to save Cosmos YAML selectors cache" in caplog.text
    assert "cosmos_cache__something" in caplog.text
    assert "AIRFLOW__COSMOS__REMOTE_CACHE_DIR" in caplog.text


@patch("cosmos.dbt.graph.Variable.set")
def test_save_dbt_ls_cache_concurrent_integrity_error(mock_variable_set, tmp_dbt_project_dir, caplog):
    from sqlalchemy.exc import IntegrityError

    mock_variable_set.side_effect = IntegrityError("INSERT INTO variable", {}, Exception("duplicate key"))
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))
    with caplog.at_level(logging.DEBUG, logger="cosmos.dbt.graph"):
        graph.save_dbt_ls_cache("some output")
    assert "Failed to save Cosmos" not in caplog.text
    assert "concurrently written by another parser" in caplog.text
    assert "cosmos_cache__something" in caplog.text


@patch("cosmos.dbt.graph.Variable.set")
def test_save_yaml_selectors_cache_concurrent_integrity_error(mock_variable_set, tmp_dbt_project_dir, caplog):
    from sqlalchemy.exc import IntegrityError

    mock_variable_set.side_effect = IntegrityError("INSERT INTO variable", {}, Exception("duplicate key"))
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))
    selectors = YamlSelectors(
        {"staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}},
        {"select": ["tag:tag_a"], "exclude": None},
    )
    with caplog.at_level(logging.DEBUG, logger="cosmos.dbt.graph"):
        graph.save_yaml_selectors_cache(selectors)
    assert "Failed to save Cosmos" not in caplog.text
    assert "concurrently written by another parser" in caplog.text
    assert "cosmos_cache__something" in caplog.text


@pytest.mark.integration
def test_get_dbt_ls_cache_returns_empty_if_non_json_var(airflow_variable):
    graph = DbtGraph(project=ProjectConfig())
    assert graph.get_dbt_ls_cache() == {}


@pytest.mark.integration
def test_get_yaml_selectors_cache_returns_empty_if_non_json_var(airflow_variable):
    graph = DbtGraph(project=ProjectConfig())
    assert graph.get_yaml_selectors_cache() == {}


@patch("cosmos.dbt.graph.Variable.get", return_value={"dbt_ls_compressed": "eJwrzs9NVcgvLSkoLQEAGpAEhg=="})
def test_get_dbt_ls_cache_returns_decoded_and_decompressed_value(mock_variable_get):
    graph = DbtGraph(project=ProjectConfig())
    assert graph.get_dbt_ls_cache() == {"dbt_ls": "some output"}


@patch(
    "cosmos.dbt.graph.Variable.get",
    return_value={
        # Compressed and encoded versions of the selectors
        # raw_selectors: {"staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}}
        # parsed_selectors: {"select": ["tag:tag_a"], "exclude": None}
        "raw_selectors_compressed": "eJyrViouSUzPzEuPzy9KSS0qVrJSqFZKSU3LzMssyczPA3NzU0sy8lOATCWgUiUdBaWyxJzSVCg/PlGpFiiUl5gLFkEzrbYWAFRnILk=",
        "parsed_selectors_compressed": "eJyrVkqtSM4pTUlVslLIK83J0VFQKk7NSU0uAfKjlUoS062AOD5RKbYWADB2DhQ=",
    },
)
def test_get_yaml_selectors_cache_returns_decoded_and_decompressed_value(mock_variable_get):
    graph = DbtGraph(project=ProjectConfig())
    selectors = YamlSelectors(
        {"staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}},
        {"select": ["tag:tag_a"], "exclude": None},
    )
    result = graph.get_yaml_selectors_cache().get("yaml_selectors")

    assert result.raw == selectors.raw
    assert result.parsed == selectors.parsed
    assert result.impl_version == selectors.impl_version


@patch("cosmos.dbt.graph.Variable.get", return_value={})
def test_get_dbt_ls_cache_returns_empty_dict_if_empty_dict_var(mock_variable_get):
    graph = DbtGraph(project=ProjectConfig())
    assert graph.get_dbt_ls_cache() == {}


@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls_without_cache")
@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls_cache", return_value=True)
def test_load_via_dbt_ls_does_not_call_without_cache(mock_cache, mock_without_cache):
    graph = DbtGraph(project=ProjectConfig())
    graph.load_via_dbt_ls()
    assert mock_cache.called
    assert not mock_without_cache.called


@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls_without_cache")
@patch("cosmos.dbt.graph.DbtGraph.load_via_dbt_ls_cache", return_value=False)
def test_load_via_dbt_ls_calls_without_cache(mock_cache, mock_without_cache):
    graph = DbtGraph(project=ProjectConfig())
    graph.load_via_dbt_ls()
    assert mock_cache.called
    assert mock_without_cache.called


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=False)
def test_load_via_dbt_ls_cache_is_false_if_disabled(mock_should_use_dbt_ls_cache):
    graph = DbtGraph(project=ProjectConfig())
    assert not graph.load_via_dbt_ls_cache()
    assert mock_should_use_dbt_ls_cache.called


@patch("cosmos.dbt.graph.DbtGraph.get_dbt_ls_cache", return_value={})
@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=True)
def test_load_via_dbt_ls_cache_is_false_if_no_cache(mock_should_use_dbt_ls_cache, mock_get_dbt_ls_cache):
    graph = DbtGraph(project=ProjectConfig(dbt_project_path="/tmp"))
    assert not graph.load_via_dbt_ls_cache()
    assert mock_should_use_dbt_ls_cache.called
    assert mock_get_dbt_ls_cache.called


@patch("cosmos.dbt.graph.cache._calculate_dbt_ls_cache_current_version", return_value=1)
@patch("cosmos.dbt.graph.DbtGraph.get_dbt_ls_cache", return_value={"version": 2, "dbt_ls": "output"})
@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=True)
def test_load_via_dbt_ls_cache_is_false_if_cache_is_outdated(
    mock_should_use_dbt_ls_cache, mock_get_dbt_ls_cache, mock_calculate_current_version
):
    graph = DbtGraph(project=ProjectConfig(dbt_project_path="/tmp"))
    assert not graph.load_via_dbt_ls_cache()
    assert mock_should_use_dbt_ls_cache.called
    assert mock_get_dbt_ls_cache.called
    assert mock_calculate_current_version.called


@patch("cosmos.dbt.graph.parse_dbt_ls_output", return_value={"some-node": {}})
@patch("cosmos.dbt.graph.cache._calculate_dbt_ls_cache_current_version", return_value=1)
@patch("cosmos.dbt.graph.DbtGraph.get_dbt_ls_cache", return_value={"version": 1, "dbt_ls": "output"})
@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=True)
def test_load_via_dbt_ls_cache_is_true(
    mock_should_use_dbt_ls_cache, mock_get_dbt_ls_cache, mock_calculate_current_version, mock_parse_dbt_ls_output
):
    graph = DbtGraph(project=ProjectConfig(dbt_project_path="/tmp"))
    assert graph.load_via_dbt_ls_cache()
    assert graph.load_method == LoadMode.DBT_LS_CACHE
    assert graph.nodes == {"some-node": {}}
    assert graph.filtered_nodes == {"some-node": {}}
    assert mock_should_use_dbt_ls_cache.called
    assert mock_get_dbt_ls_cache.called
    assert mock_calculate_current_version.called
    assert mock_parse_dbt_ls_output.called


@pytest.mark.parametrize(
    "enable_cache,enable_cache_dbt_ls,cache_id,should_use",
    [
        (False, True, "id", False),
        (True, False, "id", False),
        (False, False, "id", False),
        (True, True, "", False),
        (True, True, "id", True),
    ],
)
def test_should_use_dbt_ls_cache(enable_cache, enable_cache_dbt_ls, cache_id, should_use):
    with patch.dict(
        os.environ,
        {
            "AIRFLOW__COSMOS__ENABLE_CACHE": str(enable_cache),
            "AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS": str(enable_cache_dbt_ls),
        },
    ):
        importlib.reload(settings)
        graph = DbtGraph(cache_identifier=cache_id, project=ProjectConfig(dbt_project_path="/tmp"))
        graph.should_use_dbt_ls_cache.cache_clear()
        assert graph.should_use_dbt_ls_cache() == should_use


@pytest.mark.parametrize(
    "enable_cache,enable_cache_yaml_selectors,cache_id,should_use",
    [
        (False, True, "id", False),
        (True, False, "id", False),
        (False, False, "id", False),
        (True, True, "", False),
        (True, True, "id", True),
    ],
)
def test_should_use_yaml_selectors_cache(enable_cache, enable_cache_yaml_selectors, cache_id, should_use):
    with patch.dict(
        os.environ,
        {
            "AIRFLOW__COSMOS__ENABLE_CACHE": str(enable_cache),
            "AIRFLOW__COSMOS__ENABLE_CACHE_DBT_YAML_SELECTORS": str(enable_cache_yaml_selectors),
        },
    ):
        importlib.reload(settings)
        graph = DbtGraph(cache_identifier=cache_id, project=ProjectConfig(dbt_project_path="/tmp"))
        graph.should_use_yaml_selectors_cache.cache_clear()
        assert graph.should_use_yaml_selectors_cache() == should_use


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=True)
@patch("cosmos.dbt.graph.DbtGraph.should_use_yaml_selectors_cache", return_value=True)
@patch("cosmos.dbt.graph.Variable.get")
def test_cache_miss_when_loading_dbt_ls_cache_as_yaml_selectors_cache(
    mock_variable_get, mock_should_use_yaml_selectors_cache, mock_should_use_dbt_ls_cache, tmp_dbt_project_dir
):
    """
    Test that loading a dbt ls cache as a yaml selectors cache causes a cache miss.

    This ensures that when both cache types use the same Airflow Variable key, attempting to load
    a dbt ls cache as a yaml selectors cache will fail gracefully and return a cache miss instead of corrupted data.
    """
    graph = DbtGraph(cache_identifier="test_swap", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))

    dbt_ls_cache_data = {
        "version": "hash_dir,hash_args",  # dbt ls version format (2 parts)
        "dbt_ls_compressed": "eJwrzs9NVcgvLSkoLQEAGpAEhg==",
        "last_modified": "2022-01-01T12:00:00",
    }
    mock_variable_get.return_value = dbt_ls_cache_data

    yaml_cache_result = graph.get_yaml_selectors_cache()

    assert yaml_cache_result == {}, "Expected cache miss when loading dbt ls cache as yaml selectors cache"


@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=True)
@patch("cosmos.dbt.graph.DbtGraph.should_use_yaml_selectors_cache", return_value=True)
@patch("cosmos.dbt.graph.Variable.get")
def test_cache_miss_when_loading_yaml_selectors_cache_as_dbt_ls_cache(
    mock_variable_get, mock_should_use_yaml_selectors_cache, mock_should_use_dbt_ls_cache, tmp_dbt_project_dir
):
    """
    Test that loading a yaml selectors cache as a dbt ls cache causes a cache miss.

    This ensures that when both cache types use the same Airflow Variable key, attempting to load
    a yaml selectors cache as a dbt ls cache will fail gracefully and return a cache miss instead of corrupted data.
    """
    graph = DbtGraph(cache_identifier="test_swap", project=ProjectConfig(dbt_project_path=tmp_dbt_project_dir))

    yaml_selectors_cache_data = {
        "version": "hash_dir,hash_selectors,hash_impl",  # yaml selectors version format (3 parts)
        "raw_selectors_compressed": "eJyrViouSUzPzEuPzy9KSS0qVrJSqFZKSU3LzMssyczPA3NzU0sy8lOATCWgUiUdBaWyxJzSVCg/PlGpFiiUl5gLFkEzrbYWAFRnILk=",
        "parsed_selectors_compressed": "eJyrVkqtSM4pTUlVslLIK83J0VFQKk7NSU0uAfKjlUoS062AOD5RKbYWADB2DhQ=",
        "last_modified": "2022-01-01T12:00:00",
    }
    mock_variable_get.return_value = yaml_selectors_cache_data

    dbt_ls_cache_result = graph.get_dbt_ls_cache()

    assert dbt_ls_cache_result == {}, "Expected cache miss when loading yaml selectors cache as dbt ls cache"


@patch(object_storage_path)
@patch("cosmos.config.ProjectConfig")
@patch("cosmos.dbt.graph._configure_remote_cache_dir")
def test_save_dbt_ls_cache_remote_cache_dir(
    mock_configure_remote_cache_dir, mock_project_config, mock_object_storage_path
):
    mock_remote_cache_dir_path = mock_object_storage_path.return_value
    mock_remote_cache_dir_path.exists.return_value = True

    mock_configure_remote_cache_dir.return_value = mock_remote_cache_dir_path

    dbt_ls_output = "sample dbt ls output"
    mock_project_config.dbt_vars = {"var1": "value1"}
    mock_project_config.env_vars = {"var1": "value1"}
    mock_project_config._calculate_dbt_ls_cache_current_version.return_value = "mock_version"
    dbt_graph = DbtGraph(project=mock_project_config)

    dbt_graph.save_dbt_ls_cache(dbt_ls_output)

    mock_remote_cache_key_path = mock_remote_cache_dir_path / dbt_graph.cache_key / "dbt_ls_cache.json"
    mock_remote_cache_key_path.open.assert_called_once_with("w")


@patch(object_storage_path)
@patch("cosmos.config.ProjectConfig")
@patch("cosmos.dbt.graph._configure_remote_cache_dir")
def test_save_yaml_selectors_remote_cache_dir(
    mock_configure_remote_cache_dir, mock_project_config, mock_object_storage_path
):
    mock_remote_cache_dir_path = mock_object_storage_path.return_value
    mock_remote_cache_dir_path.exists.return_value = True

    mock_configure_remote_cache_dir.return_value = mock_remote_cache_dir_path

    yaml_selectors = YamlSelectors(
        {"staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}},
        {"select": ["tag:tag_a"], "exclude": None},
    )
    mock_project_config.dbt_vars = {"var1": "value1"}
    mock_project_config.env_vars = {"var1": "value1"}
    mock_project_config._calculate_yaml_selectors_current_version.return_value = "mock_version"
    dbt_graph = DbtGraph(project=mock_project_config)

    dbt_graph.save_yaml_selectors_cache(yaml_selectors)

    mock_remote_cache_key_path = mock_remote_cache_dir_path / dbt_graph.cache_key / "yaml_selectors_cache.json"
    mock_remote_cache_key_path.open.assert_called_once_with("w")


@patch(object_storage_path)
@patch("cosmos.config.ProjectConfig")
@patch("cosmos.dbt.graph._configure_remote_cache_dir")
def test_get_dbt_ls_cache_remote_cache_dir(
    mock_configure_remote_cache_dir, mock_project_config, mock_object_storage_path
):
    mock_remote_cache_dir_path = mock_object_storage_path.return_value
    mock_remote_cache_dir_path.exists.return_value = True
    mock_configure_remote_cache_dir.return_value = mock_remote_cache_dir_path

    dbt_ls_output = "sample dbt ls output"
    compressed_data = zlib.compress(dbt_ls_output.encode("utf-8"))
    encoded_data = base64.b64encode(compressed_data).decode("utf-8")

    cache_dict = {
        "version": "cache-version",
        "dbt_ls_compressed": encoded_data,
        "last_modified": "2024-08-13T12:34:56Z",
    }

    mock_remote_cache_key_path = mock_remote_cache_dir_path / "some_cache_key" / "dbt_ls_cache.json"
    mock_remote_cache_key_path.exists.return_value = True
    mock_remote_cache_key_path.open.return_value.__enter__.return_value.read.return_value = json.dumps(cache_dict)

    dbt_graph = DbtGraph(project=mock_project_config)

    result = dbt_graph.get_dbt_ls_cache()

    expected_result = {
        "version": "cache-version",
        "dbt_ls": dbt_ls_output,
        "last_modified": "2024-08-13T12:34:56Z",
    }

    assert result == expected_result


@patch(object_storage_path)
@patch("cosmos.config.ProjectConfig")
@patch("cosmos.dbt.graph._configure_remote_cache_dir")
def test_get_yaml_selectors_remote_cache_dir(
    mock_configure_remote_cache_dir, mock_project_config, mock_object_storage_path
):
    mock_remote_cache_dir_path = mock_object_storage_path.return_value
    mock_remote_cache_dir_path.exists.return_value = True
    mock_configure_remote_cache_dir.return_value = mock_remote_cache_dir_path

    yaml_selectors = YamlSelectors(
        {"staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}},
        {"select": ["tag:tag_a"], "exclude": None},
    )

    raw_selectors_json = json.dumps(yaml_selectors.raw, sort_keys=True)
    compressed_raw = zlib.compress(raw_selectors_json.encode("utf-8"))
    encoded_raw = base64.b64encode(compressed_raw)
    raw_selectors_compressed = encoded_raw.decode("utf-8")

    parsed_selectors_json = json.dumps(yaml_selectors.parsed, sort_keys=True)
    compressed_parsed = zlib.compress(parsed_selectors_json.encode("utf-8"))
    encoded_parsed = base64.b64encode(compressed_parsed)
    parsed_selectors_compressed = encoded_parsed.decode("utf-8")

    cache_dict = {
        "version": "cache-version",
        "raw_selectors_compressed": raw_selectors_compressed,
        "parsed_selectors_compressed": parsed_selectors_compressed,
        "last_modified": "2024-08-13T12:34:56Z",
    }

    mock_remote_cache_key_path = mock_remote_cache_dir_path / "some_cache_key" / "yaml_selectors_cache.json"
    mock_remote_cache_key_path.exists.return_value = True
    mock_remote_cache_key_path.open.return_value.__enter__.return_value.read.return_value = json.dumps(cache_dict)

    dbt_graph = DbtGraph(project=mock_project_config)

    result = dbt_graph.get_yaml_selectors_cache()
    yaml_selectors_result = result.get("yaml_selectors")

    assert result["version"] == "cache-version"
    assert yaml_selectors_result.raw == yaml_selectors.raw
    assert yaml_selectors_result.parsed == yaml_selectors.parsed
    assert yaml_selectors_result.impl_version == yaml_selectors.impl_version
    assert result["last_modified"] == "2024-08-13T12:34:56Z"


@pytest.mark.parametrize(
    "enable_cache,enable_cache_yaml_selectors,cache_id,should_use",
    [
        (False, True, "id", False),
        (True, False, "id", False),
        (False, False, "id", False),
        (True, True, "", False),
        (True, True, "id", True),
    ],
)
def test_parse_yaml_selectors_saves_cache(enable_cache, enable_cache_yaml_selectors, cache_id, should_use):
    selector_definitions = {
        "staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}
    }

    with patch.dict(
        os.environ,
        {
            "AIRFLOW__COSMOS__ENABLE_CACHE": str(enable_cache),
            "AIRFLOW__COSMOS__ENABLE_CACHE_DBT_YAML_SELECTORS": str(enable_cache_yaml_selectors),
        },
    ):
        importlib.reload(settings)
        graph = DbtGraph(cache_identifier=cache_id, project=ProjectConfig(dbt_project_path="/tmp"))
        graph.save_yaml_selectors_cache = MagicMock()
        graph.should_use_yaml_selectors_cache.cache_clear()

        yaml_selectors = graph.parse_yaml_selectors(selector_definitions)

        if should_use:
            graph.save_yaml_selectors_cache.assert_called_once_with(yaml_selectors)
        else:
            graph.save_yaml_selectors_cache.assert_not_called()


def test_load_parsed_selectors_with_cache_miss_skipped(caplog):
    selector_definitions = {
        "staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}
    }

    yaml_selectors = YamlSelectors(
        selector_definitions,
        {"select": ["tag:tag_a"], "exclude": None},
    )

    graph = DbtGraph(project=ProjectConfig(dbt_project_path="/tmp"))
    graph.parse_yaml_selectors = MagicMock(return_value=yaml_selectors)
    graph.should_use_yaml_selectors_cache = MagicMock(return_value=False)

    result = graph.load_parsed_selectors(selector_definitions)

    graph.parse_yaml_selectors.assert_called_once()
    assert result == yaml_selectors
    assert "Cosmos performance: Cache miss" in caplog.text and " - skipped" in caplog.text


def test_load_parsed_selectors_with_cache_miss(caplog):
    selector_definitions = {
        "staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}
    }

    yaml_selectors = YamlSelectors(
        selector_definitions,
        {"select": ["tag:tag_a"], "exclude": None},
    )

    graph = DbtGraph(project=ProjectConfig(dbt_project_path="/tmp"))
    graph.parse_yaml_selectors = MagicMock(return_value=yaml_selectors)
    graph.should_use_yaml_selectors_cache = MagicMock(return_value=True)
    graph.get_yaml_selectors_cache = MagicMock(return_value=None)

    result = graph.load_parsed_selectors(selector_definitions)

    graph.parse_yaml_selectors.assert_called_once()
    assert result == yaml_selectors

    assert "Cosmos performance: Cache miss" in caplog.text and " - skipped" not in caplog.text


def test_load_parsed_selectors_with_cache_hit(caplog):
    selector_definitions = {
        "staging_orders": {"name": "staging_orders", "definition": {"method": "tag", "value": "tag_a"}}
    }
    yaml_selectors = YamlSelectors(
        selector_definitions,
        {"select": ["tag:tag_a"], "exclude": None},
    )

    graph = DbtGraph(project=ProjectConfig(dbt_project_path="/tmp"))
    graph.parse_yaml_selectors = MagicMock()
    graph.should_use_yaml_selectors_cache = MagicMock(return_value=True)
    graph.get_yaml_selectors_cache = MagicMock(
        return_value={"version": "dbt_project_hash_v1,yamlselectors_v1,impl_hash_v1", "yaml_selectors": yaml_selectors}
    )

    with patch(
        "cosmos.cache._calculate_yaml_selectors_cache_current_version",
        return_value="dbt_project_hash_v1,yamlselectors_v1,impl_hash_v1",
    ):
        result = graph.load_parsed_selectors(selector_definitions)

        graph.parse_yaml_selectors.assert_not_called()
        assert result == yaml_selectors
        assert "Cosmos performance: Cache hit" in caplog.text and "The cache size" in caplog.text


def test__normalize_path():
    """
    This normalizes the path (e.g. declared inside a manifest.json file) when it was created using MS Windows instead
    of GNU Linux.
    """
    original_value = "seeds\\seed_ifs_util_manual_event_id.csv"
    expected_value = "seeds/seed_ifs_util_manual_event_id.csv"
    assert _normalize_path(original_value) == expected_value


def test__relative_dirs_preserves_nested_subdirectories():
    """
    _relative_dirs should return each path's location relative to project_path, not just Path.stem -
    otherwise a nested dir like "custom/models" collapses to "models" and LegacyDbtProject crawls the
    wrong directory.
    """
    project_path = Path("/usr/local/airflow/dags/dbt/my_project")
    paths = [project_path / "custom" / "models", project_path / "models_v2"]

    assert _relative_dirs(paths, project_path) == ["custom/models", "models_v2"]


def test__relative_dirs_empty_and_no_project_path():
    """
    An explicitly empty paths list (project_path set) must stay [] rather than falling back to
    LegacyDbtProject's default - only an unset project_path itself should trigger that fallback (via
    None), since ProjectConfig always pairs a set project_path with a non-empty paths list otherwise.
    """
    assert _relative_dirs([], Path("/some/project")) == []
    assert _relative_dirs([Path("/some/project/custom/models")], None) is None


def test__relative_dirs_falls_back_when_path_outside_project():
    """
    A path outside project_path (e.g. an absolute models_relative_paths entry) should fall back to
    Path.stem instead of raising ValueError from Path.relative_to.
    """
    project_path = Path("/some/project")
    outside_path = Path("/some/other/models")

    assert _relative_dirs([outside_path], project_path) == ["models"]


@pytest.mark.parametrize(
    "pre_dbt_fusion_value,source_rendering_behaviour_value,expected_args_count",
    [
        (True, SourceRenderingBehavior.NONE, 4),
        (False, SourceRenderingBehavior.NONE, 14),
        (True, SourceRenderingBehavior.ALL, 14),
        (False, SourceRenderingBehavior.ALL, 14),
    ],
)
@patch("cosmos.dbt.graph.settings")
@patch("cosmos.dbt.graph.run_command")
def test_run_dbt_ls(
    mock_run_command, mock_settings, pre_dbt_fusion_value, source_rendering_behaviour_value, expected_args_count
):
    mock_settings.pre_dbt_fusion = pre_dbt_fusion_value
    graph = DbtGraph(
        project=ProjectConfig(dbt_project_path="/tmp"),
        render_config=RenderConfig(source_rendering_behavior=source_rendering_behaviour_value),
    )
    graph.local_flags = []
    graph.run_dbt_ls(dbt_cmd="dbt", project_path=Path("/tmp"), tmp_dir=Path("/tmp"), env_vars={})
    assert len(mock_run_command.call_args[0][0]) == expected_args_count


# ------------------------------------------------------------------------------
# Tests for handling `tags` field edge cases (null or missing) in manifest nodes
# ------------------------------------------------------------------------------


def _create_manifest_with_tags(tmp_path: Path, tags_value):
    """Helper to create a minimal manifest with configurable `tags` value."""
    manifest_content = {
        "nodes": {
            "model.test_project.my_model": {
                "unique_id": "model.test_project.my_model",
                "resource_type": "model",
                "package_name": "test_project",
                "depends_on": {"nodes": []},
                "original_file_path": "models/my_model.sql",
                # The key/value below is the part we vary across tests
                **({"tags": tags_value} if tags_value is not _MISSING_TAGS else {}),
                "config": {},
            }
        },
        "sources": {},
        "exposures": {},
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_content))
    return manifest_path


_MISSING_TAGS = object()


@pytest.mark.parametrize("tags_value", [None, _MISSING_TAGS])
def test_load_manifest_handles_null_or_missing_tags(tags_value, tmp_path):
    """Ensure that null or absent `tags` result in an empty list on the DbtNode object."""

    project_path = tmp_path / "project"
    (project_path / "models").mkdir(parents=True, exist_ok=True)

    manifest_path = _create_manifest_with_tags(tmp_path, tags_value)

    project_config = ProjectConfig(dbt_project_path=project_path, manifest_path=manifest_path)
    render_config = RenderConfig(source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    execution_config = ExecutionConfig(dbt_project_path=project_path)

    dbt_graph = DbtGraph(
        project=project_config,
        render_config=render_config,
        execution_config=execution_config,
    )

    dbt_graph.load_from_dbt_manifest()

    node = dbt_graph.nodes["model.test_project.my_model"]
    assert node.tags == []


def test_add_downstream_nodes():
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR)
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load()

    target_node = "model.jaffle_shop.stg_payments"
    downstream_nodes = ["model.jaffle_shop.customers", "model.jaffle_shop.orders"]
    assert dbt_graph.nodes.get(target_node).downstream == downstream_nodes


@pytest.mark.parametrize("copy_dbt_packages", [True, False])
def test_copy_or_create_symbolic_links_resolves_packages_path_with_env_vars(copy_dbt_packages, tmp_path, monkeypatch):
    """The packages folder named by ``ProjectConfig.env_vars`` must not be symlinked, or ``dbt deps`` cannot replace it."""
    monkeypatch.delenv("dbt_packages_suffix", raising=False)
    project_path = tmp_path / "project"
    (project_path / "dbt_packages_RB" / "some_package").mkdir(parents=True)
    (project_path / "models").mkdir()
    (project_path / "package-lock.yml").write_text("packages: []")
    (project_path / "dbt_project.yml").write_text(
        'packages-install-path: \'dbt_packages{{ "_" + env_var("dbt_packages_suffix","") '
        'if env_var("dbt_packages_suffix","")!="" }}\'\n'
    )
    dbt_graph = DbtGraph(
        project=ProjectConfig(
            dbt_project_path=project_path,
            env_vars={"dbt_packages_suffix": "RB"},
            copy_dbt_packages=copy_dbt_packages,
        ),
        render_config=RenderConfig(),
    )
    tmp_dir = tmp_path / "tmp"
    tmp_dir.mkdir()

    dbt_graph._copy_or_create_symbolic_links(project_path, tmp_dir)

    assert not (tmp_dir / "dbt_packages_RB").is_symlink()
    assert (tmp_dir / "dbt_packages_RB").is_dir() is copy_dbt_packages
    assert (tmp_dir / "models").is_symlink()


def _make_bridge_node(unique_id, resource_type, depends_on):
    return DbtNode(
        unique_id=unique_id,
        resource_type=resource_type,
        depends_on=depends_on,
        path_base=Path("/tmp"),
        original_file_path=Path(f"{unique_id.split('.')[-1]}.sql"),
    )


class TestBridgeFilteredDependencies:
    """Tests for DbtGraph.bridge_filtered_dependencies (issue #3151)."""

    def _graph(self, nodes, filtered_ids):
        graph = DbtGraph(project=ProjectConfig())
        graph.nodes = {node.unique_id: node for node in nodes}
        graph.filtered_nodes = {uid: graph.nodes[uid] for uid in filtered_ids}
        return graph

    def test_bridges_excluded_parent_to_nearest_selected_ancestor(self):
        raw = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
        stg = _make_bridge_node("model.proj.stg", DbtResourceType.MODEL, [raw.unique_id])
        orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, [stg.unique_id])
        graph = self._graph([raw, stg, orders], {raw.unique_id, orders.unique_id})

        graph.bridge_filtered_dependencies()

        assert orders.task_depends_on == [raw.unique_id]
        assert orders.depends_on == [stg.unique_id]

    def test_noop_when_selection_has_no_gaps(self):
        raw = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
        stg = _make_bridge_node("model.proj.stg", DbtResourceType.MODEL, [raw.unique_id])
        orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, [stg.unique_id])
        graph = self._graph([raw, stg, orders], {raw.unique_id, stg.unique_id, orders.unique_id})

        graph.bridge_filtered_dependencies()

        assert orders.task_depends_on == [stg.unique_id]
        assert stg.task_depends_on == [raw.unique_id]

    def test_multi_level_chain(self):
        seed = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
        mid1 = _make_bridge_node("model.proj.mid1", DbtResourceType.MODEL, [seed.unique_id])
        mid2 = _make_bridge_node("model.proj.mid2", DbtResourceType.MODEL, [mid1.unique_id])
        top = _make_bridge_node("model.proj.top", DbtResourceType.MODEL, [mid2.unique_id])
        graph = self._graph([seed, mid1, mid2, top], {seed.unique_id, top.unique_id})

        graph.bridge_filtered_dependencies()

        assert top.task_depends_on == [seed.unique_id]

    def test_diamond_exclusions_converge_to_shared_ancestor(self):
        root = _make_bridge_node("seed.proj.root", DbtResourceType.SEED, [])
        left = _make_bridge_node("model.proj.left", DbtResourceType.MODEL, [root.unique_id])
        right = _make_bridge_node("model.proj.right", DbtResourceType.MODEL, [root.unique_id])
        top = _make_bridge_node("model.proj.top", DbtResourceType.MODEL, [left.unique_id, right.unique_id])
        graph = self._graph([root, left, right, top], {root.unique_id, top.unique_id})

        graph.bridge_filtered_dependencies()

        assert top.task_depends_on == [root.unique_id]

    def test_keeps_parent_that_does_not_resolve_to_selected_ancestor(self):
        source = _make_bridge_node("source.proj.src", DbtResourceType.SOURCE, [])
        model = _make_bridge_node("model.proj.model", DbtResourceType.MODEL, [source.unique_id])
        graph = self._graph([source, model], {model.unique_id})

        graph.bridge_filtered_dependencies()

        assert model.task_depends_on == [source.unique_id]

    def test_tests_keep_their_depends_on(self):
        raw = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
        stg = _make_bridge_node("model.proj.stg", DbtResourceType.MODEL, [raw.unique_id])
        test = _make_bridge_node("test.proj.stg_test", DbtResourceType.TEST, [stg.unique_id])
        graph = self._graph([raw, stg, test], {raw.unique_id, test.unique_id})

        graph.bridge_filtered_dependencies()

        assert test.task_depends_on == [stg.unique_id]

    def test_unselected_test_is_a_dead_end(self):
        base = _make_bridge_node("model.proj.base", DbtResourceType.MODEL, [])
        test = _make_bridge_node("test.proj.test", DbtResourceType.TEST, [base.unique_id])
        model = _make_bridge_node("model.proj.model", DbtResourceType.MODEL, [test.unique_id])
        graph = self._graph([base, test, model], {base.unique_id, model.unique_id})

        graph.bridge_filtered_dependencies()

        assert model.task_depends_on == [test.unique_id]

    def test_dependency_cycle_does_not_hang(self):
        node_a = _make_bridge_node("model.proj.a", DbtResourceType.MODEL, ["model.proj.b"])
        node_b = _make_bridge_node("model.proj.b", DbtResourceType.MODEL, ["model.proj.a"])
        top = _make_bridge_node("model.proj.top", DbtResourceType.MODEL, [node_a.unique_id])
        graph = self._graph([node_a, node_b, top], {top.unique_id})

        graph.bridge_filtered_dependencies()

        assert top.task_depends_on == [node_a.unique_id]

    def test_uses_unfiltered_nodes_when_available(self):
        seed = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
        stg = _make_bridge_node("model.proj.stg", DbtResourceType.MODEL, [seed.unique_id])
        orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, [stg.unique_id])
        graph = DbtGraph(project=ProjectConfig())
        # LoadMode.DBT_LS: `nodes` only holds the selected nodes, the full graph comes
        # from the extra unfiltered `dbt ls`
        graph.nodes = {orders.unique_id: orders, seed.unique_id: seed}
        graph.filtered_nodes = graph.nodes
        graph.unfiltered_nodes = {n.unique_id: n for n in (seed, stg, orders)}

        graph.bridge_filtered_dependencies()

        assert orders.task_depends_on == [seed.unique_id]


class TestHasUnrenderedModelAncestors:
    def _graph(self, node, filtered_ids):
        graph = DbtGraph(project=ProjectConfig())
        graph.nodes = {node.unique_id: node}
        graph.filtered_nodes = {uid: graph.nodes[uid] for uid in filtered_ids}
        return graph

    def test_detects_model_gap(self):
        orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, ["model.proj.stg"])
        customers = _make_bridge_node("model.proj.customers", DbtResourceType.MODEL, [])
        graph = DbtGraph(project=ProjectConfig())
        graph.nodes = {orders.unique_id: orders, customers.unique_id: customers}
        graph.filtered_nodes = graph.nodes
        assert graph._has_unrendered_model_ancestors() is True

    def test_single_node_selection_never_has_a_bridgeable_gap(self):
        # A gap only matters when an unrendered parent could lead to another *rendered*
        # ancestor; with one rendered node there is no candidate, so no extra dbt ls.
        orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, ["model.proj.stg"])
        graph = self._graph(orders, {orders.unique_id})
        assert graph._has_unrendered_model_ancestors() is False

    def test_ignores_source_references(self):
        orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, ["source.proj.src"])
        customers = _make_bridge_node("model.proj.customers", DbtResourceType.MODEL, [])
        graph = DbtGraph(project=ProjectConfig())
        graph.nodes = {orders.unique_id: orders, customers.unique_id: customers}
        graph.filtered_nodes = graph.nodes
        assert graph._has_unrendered_model_ancestors() is False

    def test_ignores_test_nodes(self):
        test = _make_bridge_node("test.proj.test", DbtResourceType.TEST, ["model.proj.stg"])
        graph = self._graph(test, {test.unique_id})
        assert graph._has_unrendered_model_ancestors() is False

    def test_false_when_graph_is_complete(self):
        raw = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
        orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, [raw.unique_id])
        graph = DbtGraph(project=ProjectConfig())
        graph.nodes = {raw.unique_id: raw, orders.unique_id: orders}
        graph.filtered_nodes = graph.nodes
        assert graph._has_unrendered_model_ancestors() is False


def test_load_via_manifest_with_selection_gap_bridges_dependencies():
    """Regression test for #3151: excluding the stg_* models must not disconnect the seeds."""
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME, manifest_path=SAMPLE_MANIFEST
    )
    profile_config = ProfileConfig(
        profile_name="test",
        target_name="test",
        profiles_yml_filepath=DBT_PROJECTS_ROOT_DIR / DBT_PROJECT_NAME / "profiles.yml",
    )
    render_config = RenderConfig(
        select=["resource_type:seed", "tag:test_tag"], source_rendering_behavior=SOURCE_RENDERING_BEHAVIOR
    )
    execution_config = ExecutionConfig(dbt_project_path=project_config.dbt_project_path)
    dbt_graph = DbtGraph(
        project=project_config,
        execution_config=execution_config,
        profile_config=profile_config,
        render_config=render_config,
    )
    dbt_graph.load(method=LoadMode.DBT_MANIFEST)

    customers = dbt_graph.filtered_nodes["model.jaffle_shop.customers"]
    assert customers.task_depends_on == [
        "seed.jaffle_shop.raw_customers",
        "seed.jaffle_shop.raw_orders",
        "seed.jaffle_shop.raw_payments",
    ]
    orders = dbt_graph.filtered_nodes["model.jaffle_shop.orders"]
    assert orders.task_depends_on == ["seed.jaffle_shop.raw_orders", "seed.jaffle_shop.raw_payments"]
    test_node = dbt_graph.filtered_nodes["test.jaffle_shop.not_null_orders_amount.106140f9fd"]
    assert test_node.depends_on == ["model.jaffle_shop.orders"]
    assert orders.has_test
    assert orders.has_non_detached_test
    assert test_node.unique_id in dbt_graph.tests_per_model[orders.unique_id]

    for node in dbt_graph.nodes.values():
        expected_downstream = {
            child.unique_id
            for child in dbt_graph.nodes.values()
            if child.resource_type != DbtResourceType.TEST and node.unique_id in child.depends_on
        }
        assert set(node.downstream) == expected_downstream


def test_load_via_dbt_ls_with_selection_gap_keeps_dbt_lineage():
    graph = DbtGraph(project=ProjectConfig())
    raw = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
    orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, ["model.proj.stg"])

    def load_selected_nodes():
        graph.nodes = {node.unique_id: node for node in (raw, orders)}
        graph.filtered_nodes = graph.nodes
        graph.unfiltered_nodes = {
            node.unique_id: node
            for node in (
                _make_bridge_node(raw.unique_id, DbtResourceType.SEED, []),
                _make_bridge_node("model.proj.stg", DbtResourceType.MODEL, [raw.unique_id]),
                _make_bridge_node(orders.unique_id, DbtResourceType.MODEL, ["model.proj.stg"]),
            )
        }

    with patch.object(graph, "load_via_dbt_ls", side_effect=load_selected_nodes):
        graph.load(method=LoadMode.DBT_LS)

    assert orders.task_depends_on == [raw.unique_id]
    assert orders.depends_on == ["model.proj.stg"]
    assert raw.downstream == []
    assert orders.downstream == []


@patch.object(DbtGraph, "load_via_dbt_ls_without_cache")
@patch.object(DbtGraph, "load_via_dbt_ls_cache", return_value=True)
def test_load_via_dbt_ls_uses_cache_when_selection_has_no_gaps(mock_cache, mock_live):
    graph = DbtGraph(project=ProjectConfig())
    graph.load_via_dbt_ls()
    mock_live.assert_not_called()


@pytest.mark.parametrize("include_seed", [False, True], ids=["marts-only", "seed-and-mart"])
def test_load_via_dbt_ls_cache_hit_with_selection_gaps_fetches_only_lineage(tmp_path, include_seed):
    profiles_yml = tmp_path / "profiles.yml"
    profiles_yml.write_text("test: {}")
    graph = DbtGraph(
        project=ProjectConfig(dbt_project_path=tmp_path),
        profile_config=ProfileConfig(profile_name="test", target_name="test", profiles_yml_filepath=profiles_yml),
        render_config=RenderConfig(select=["tag:marts"], exclude=["tag:staging"], dbt_executable_path="dbt"),
    )
    raw = _make_bridge_node("seed.proj.raw", DbtResourceType.SEED, [])
    stg = _make_bridge_node("model.proj.stg", DbtResourceType.MODEL, [raw.unique_id])
    orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, [stg.unique_id])
    customers = _make_bridge_node("model.proj.customers", DbtResourceType.MODEL, [stg.unique_id])
    selected = {orders.unique_id: orders}
    selected.update({raw.unique_id: raw} if include_seed else {customers.unique_id: customers})
    full_graph = {node.unique_id: node for node in (raw, stg, orders, customers)}

    def load_cached_selection():
        graph.nodes = selected
        graph.filtered_nodes = selected
        graph.load_method = LoadMode.DBT_LS_CACHE
        return True

    with (
        patch.object(graph, "load_via_dbt_ls_cache", side_effect=load_cached_selection),
        patch.object(graph.render_config, "validate_dbt_command"),
        patch("cosmos.dbt.graph.run_command", return_value="full graph") as command,
        patch("cosmos.dbt.graph.parse_dbt_ls_output", return_value=full_graph) as parse,
        patch.object(graph, "save_dbt_ls_cache") as save,
    ):
        graph.load(method=LoadMode.DBT_LS)

    command.assert_called_once()
    argv = command.call_args.args[0]
    assert argv[:2] == ["dbt", "ls"]
    # The lineage fetch selects everything explicitly (overriding any default
    # selectors.yml entry) instead of applying the render-time selection
    assert argv[argv.index("--select") + 1] == "*"
    assert "tag:marts" not in argv
    assert "--exclude" not in argv
    assert "depends_on" in argv
    parse.assert_called_once_with(tmp_path, "full graph")
    save.assert_not_called()
    assert graph.load_method == LoadMode.DBT_LS_CACHE
    assert graph.nodes is selected
    assert graph.filtered_nodes is selected
    assert orders.depends_on == [stg.unique_id]
    assert orders.task_depends_on == [raw.unique_id if include_seed else stg.unique_id]
    if not include_seed:
        assert customers.task_depends_on == [stg.unique_id]


@patch("cosmos.dbt.graph.settings")
@patch("cosmos.dbt.graph.run_command", return_value="")
def test_run_dbt_ls_with_selection_keeps_selection_args_and_cache(mock_run_command, mock_settings):
    mock_settings.pre_dbt_fusion = False
    graph = DbtGraph(
        cache_identifier="something",
        project=ProjectConfig(dbt_project_path="/tmp"),
        render_config=RenderConfig(select=["tag:x"], exclude=["tag:y"]),
    )
    graph.local_flags = []
    with patch.object(DbtGraph, "save_dbt_ls_cache") as mock_save:
        graph.run_dbt_ls(dbt_cmd="dbt", project_path=Path("/tmp"), tmp_dir=Path("/tmp"), env_vars={})
    command = mock_run_command.call_args[0][0]
    assert "--select" in command
    assert "--exclude" in command
    mock_save.assert_called_once()


@patch("cosmos.dbt.graph.settings")
@patch("cosmos.dbt.graph.run_command", return_value="")
def test_run_dbt_ls_without_selection_omits_selection_args_and_cache(mock_run_command, mock_settings):
    mock_settings.pre_dbt_fusion = False
    graph = DbtGraph(
        cache_identifier="something",
        project=ProjectConfig(dbt_project_path="/tmp"),
        render_config=RenderConfig(select=["tag:x"], exclude=["tag:y"]),
    )
    graph.local_flags = []
    with (
        patch.object(DbtGraph, "save_dbt_ls_cache") as mock_save,
        patch.object(DbtGraph, "save_dbt_ls_unfiltered_cache") as mock_save_unfiltered,
    ):
        graph.run_dbt_ls(
            dbt_cmd="dbt", project_path=Path("/tmp"), tmp_dir=Path("/tmp"), env_vars={}, include_selection=False
        )
    command = mock_run_command.call_args[0][0]
    # The render-time selection is dropped, but an explicit all-nodes selection
    # overrides any `default: true` selectors.yml entry
    assert command[command.index("--select") + 1] == "*"
    assert "tag:x" not in command
    assert "--exclude" not in command
    assert "--output-keys" in command
    assert "depends_on" in command[command.index("--output-keys") + 1 :]
    mock_save.assert_not_called()
    mock_save_unfiltered.assert_called_once()


@patch.object(DbtGraph, "load_via_dbt_ls_without_cache")
@patch.object(DbtGraph, "load_via_dbt_ls_cache", return_value=True)
def test_load_via_dbt_ls_cache_hit_with_gaps_but_no_profile_keeps_cache(mock_cache, mock_live, caplog):
    graph = DbtGraph(project=ProjectConfig())
    orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, ["model.proj.stg"])
    customers = _make_bridge_node("model.proj.customers", DbtResourceType.MODEL, [])
    graph.filtered_nodes = {orders.unique_id: orders, customers.unique_id: customers}
    with caplog.at_level(logging.WARNING):
        graph.load_via_dbt_ls()
    mock_live.assert_not_called()
    assert "ordering cannot be restored from the dbt ls cache" in caplog.text


@patch("cosmos.dbt.graph.Variable.set")
@patch("cosmos.dbt.graph.Variable.get")
def test_save_dbt_ls_unfiltered_cache_merges_into_selection_cache(mock_variable_get, mock_variable_set, tmp_path):
    mock_variable_get.return_value = {"version": "v1", "dbt_ls_compressed": "selected"}
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_path))
    with patch.object(graph, "should_use_dbt_ls_cache", return_value=True):
        graph.save_dbt_ls_unfiltered_cache("full graph output")
    cache_dict = mock_variable_set.call_args[0][1]
    # The unfiltered output rides alongside the selection cache, keeping its version
    assert cache_dict["version"] == "v1"
    assert cache_dict["dbt_ls_compressed"] == "selected"
    decoded = zlib.decompress(base64.b64decode(cache_dict["dbt_ls_unfiltered_compressed"].encode())).decode()
    assert decoded == "full graph output"


@patch("cosmos.dbt.graph.Variable.set")
@patch("cosmos.dbt.graph.Variable.get", return_value={})
def test_save_dbt_ls_unfiltered_cache_skips_without_selection_cache(mock_variable_get, mock_variable_set, tmp_path):
    graph = DbtGraph(cache_identifier="something", project=ProjectConfig(dbt_project_path=tmp_path))
    with patch.object(graph, "should_use_dbt_ls_cache", return_value=True):
        graph.save_dbt_ls_unfiltered_cache("full graph output")
    mock_variable_set.assert_not_called()


@patch("cosmos.dbt.graph.Variable.get")
def test_get_dbt_ls_cache_returns_unfiltered_output_too(mock_variable_get):
    def compress(text):
        return base64.b64encode(zlib.compress(text.encode())).decode()

    mock_variable_get.return_value = {
        "dbt_ls_compressed": compress("selected"),
        "dbt_ls_unfiltered_compressed": compress("everything"),
    }
    graph = DbtGraph(project=ProjectConfig())
    cache_dict = graph.get_dbt_ls_cache()
    assert cache_dict["dbt_ls"] == "selected"
    assert cache_dict["dbt_ls_unfiltered"] == "everything"


@patch("cosmos.dbt.graph.parse_dbt_ls_output")
@patch("cosmos.dbt.graph.cache._calculate_dbt_ls_cache_current_version", return_value=1)
@patch(
    "cosmos.dbt.graph.DbtGraph.get_dbt_ls_cache",
    return_value={"version": 1, "dbt_ls": "selected", "dbt_ls_unfiltered": "everything"},
)
@patch("cosmos.dbt.graph.DbtGraph.should_use_dbt_ls_cache", return_value=True)
def test_load_via_dbt_ls_cache_hit_loads_cached_unfiltered_nodes(
    mock_should_use, mock_get_cache, mock_version, mock_parse
):
    mock_parse.side_effect = lambda project_path, ls_stdout: {ls_stdout: {}}
    graph = DbtGraph(project=ProjectConfig(dbt_project_path="/tmp"))
    assert graph.load_via_dbt_ls_cache()
    assert graph.nodes == {"selected": {}}
    assert graph.unfiltered_nodes == {"everything": {}}


def test_load_via_dbt_ls_cache_hit_with_cached_unfiltered_skips_live_run():
    # The cached full graph makes the per-parse `dbt deps` + `dbt ls` unnecessary:
    # bridging must work off the cache alone.
    graph = DbtGraph(project=ProjectConfig(), profile_config=MagicMock())
    customers = _make_bridge_node("model.proj.customers", DbtResourceType.MODEL, [])
    stg = _make_bridge_node("model.proj.stg", DbtResourceType.MODEL, [customers.unique_id])
    orders = _make_bridge_node("model.proj.orders", DbtResourceType.MODEL, [stg.unique_id])
    selected = {orders.unique_id: orders, customers.unique_id: customers}
    full = {node.unique_id: node for node in (orders, customers, stg)}

    def load_cached_selection_and_lineage():
        graph.nodes = selected
        graph.filtered_nodes = selected
        graph.unfiltered_nodes = full
        graph.load_method = LoadMode.DBT_LS_CACHE
        return True

    with (
        patch.object(graph, "load_via_dbt_ls_cache", side_effect=load_cached_selection_and_lineage),
        patch.object(graph, "_load_via_dbt_ls") as mock_live,
    ):
        graph.load(method=LoadMode.DBT_LS)

    mock_live.assert_not_called()
    assert orders.depends_on == [stg.unique_id]
    assert orders.task_depends_on == [customers.unique_id]
