from contextlib import nullcontext as does_not_raise
from pathlib import Path
from unittest.mock import Mock, PropertyMock, call, patch

import pytest
from packaging.version import Version

from cosmos.config import AIConfig, CosmosConfigException, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, InvocationMode, SeedRenderingBehavior, SourceRenderingBehavior, TestBehavior
from cosmos.exceptions import CosmosValueError
from cosmos.profiles.athena.access_key import AthenaAccessKeyProfileMapping
from cosmos.profiles.postgres.user_pass import PostgresUserPasswordProfileMapping

DBT_PROJECTS_ROOT_DIR = Path(__file__).parent / "sample/"
SAMPLE_PROFILE_YML = Path(__file__).parent / "sample/profiles.yml"
PIPELINE_FOLDER = "jaffle_shop"


def test_init_with_project_path_only():
    """
    Passing dbt_project_path on its own should create a valid ProjectConfig with relative paths defined
    It should also have a project_name based on the path
    """
    project_config = ProjectConfig(dbt_project_path="path/to/dbt/project")
    assert project_config.dbt_project_path == Path("path/to/dbt/project")
    assert project_config.models_paths == [Path("path/to/dbt/project/models")]
    assert project_config.seeds_paths == [Path("path/to/dbt/project/seeds")]
    assert project_config.snapshots_paths == [Path("path/to/dbt/project/snapshots")]
    assert project_config.project_name == "project"
    assert project_config.manifest_path is None
    assert project_config.install_dbt_deps is True


def test_init_with_project_path_and_list_relative_paths():
    """
    Passing a list of paths to models_relative_paths/seeds_relative_paths/snapshots_relative_paths should
    populate the corresponding *_paths list with one entry per item.
    """
    project_config = ProjectConfig(
        dbt_project_path="path/to/dbt/project",
        models_relative_paths=["models", "models_v2"],
        seeds_relative_paths=["seeds"],
        snapshots_relative_paths=["snapshots", "snapshots_v2"],
    )
    assert project_config.models_paths == [
        Path("path/to/dbt/project/models"),
        Path("path/to/dbt/project/models_v2"),
    ]
    assert project_config.seeds_paths == [Path("path/to/dbt/project/seeds")]
    assert project_config.snapshots_paths == [
        Path("path/to/dbt/project/snapshots"),
        Path("path/to/dbt/project/snapshots_v2"),
    ]


def test_relative_paths_kept_without_project_path():
    """
    The configured relative paths must survive even when ProjectConfig.dbt_project_path is not set,
    because the project root may instead come from RenderConfig/ExecutionConfig. Previously they were
    silently discarded and rendering fell back to the default `models`/`seeds`/`snapshots` folders.
    """
    project_config = ProjectConfig(
        manifest_path=DBT_PROJECTS_ROOT_DIR / "manifest.json",
        project_name="split_path_project",
        models_relative_paths=["custom/models"],
        seeds_relative_paths=["custom/seeds"],
        snapshots_relative_paths=["custom/snapshots"],
    )

    assert project_config.dbt_project_path is None
    assert project_config.models_paths == []
    assert project_config.models_relative_paths == [Path("custom/models")]
    assert project_config.seeds_relative_paths == [Path("custom/seeds")]
    assert project_config.snapshots_relative_paths == [Path("custom/snapshots")]


def test_relative_paths_default_when_not_configured():
    """An omitted relative path falls back to the dbt default, an explicitly empty list stays empty."""
    defaulted = ProjectConfig(manifest_path=DBT_PROJECTS_ROOT_DIR / "manifest.json", project_name="p")
    assert defaulted.models_relative_paths == [Path("models")]

    emptied = ProjectConfig(
        manifest_path=DBT_PROJECTS_ROOT_DIR / "manifest.json", project_name="p", models_relative_paths=[]
    )
    assert emptied.models_relative_paths == []


def test_models_paths_not_shared_across_instances():
    """
    models_paths/seeds_paths/snapshots_paths must not be a shared mutable default - mutating one
    ProjectConfig instance's list should not affect another's.
    """
    config_a = ProjectConfig(manifest_path="a/manifest.json", project_name="a")
    config_b = ProjectConfig(manifest_path="b/manifest.json", project_name="b")

    config_a.models_paths.append(Path("unexpected"))

    assert config_b.models_paths == []


@pytest.mark.parametrize(
    "deprecated_kwarg,plural_attr,expected",
    [
        ("models_relative_path", "models_paths", [Path("path/to/dbt/project/custom_models")]),
        ("seeds_relative_path", "seeds_paths", [Path("path/to/dbt/project/custom_seeds")]),
        ("snapshots_relative_path", "snapshots_paths", [Path("path/to/dbt/project/custom_snapshots")]),
    ],
)
def test_init_with_deprecated_singular_relative_path_still_works(deprecated_kwarg, plural_attr, expected):
    """
    The deprecated singular *_relative_path kwargs should still work, but should raise a DeprecationWarning
    and populate the plural *_paths attribute with a single-item list.
    """
    kwargs = {"dbt_project_path": "path/to/dbt/project", deprecated_kwarg: f"custom_{deprecated_kwarg.split('_')[0]}"}
    with pytest.deprecated_call():
        project_config = ProjectConfig(**kwargs)
    assert getattr(project_config, plural_attr) == expected


@pytest.mark.parametrize(
    "deprecated_attr,expected",
    [
        ("models_path", Path("path/to/dbt/project/models")),
        ("seeds_path", Path("path/to/dbt/project/seeds")),
        ("snapshots_path", Path("path/to/dbt/project/snapshots")),
    ],
)
def test_deprecated_singular_path_property_still_works(deprecated_attr, expected):
    """
    Accessing the deprecated singular *_path property should raise a DeprecationWarning and return the
    first entry of the corresponding plural *_paths list.
    """
    project_config = ProjectConfig(dbt_project_path="path/to/dbt/project")
    with pytest.deprecated_call():
        assert getattr(project_config, deprecated_attr) == expected


@pytest.mark.parametrize(
    "plural_kwarg,deprecated_kwarg",
    [
        ("models_relative_paths", "models_relative_path"),
        ("seeds_relative_paths", "seeds_relative_path"),
        ("snapshots_relative_paths", "snapshots_relative_path"),
    ],
)
def test_init_with_both_plural_and_deprecated_singular_relative_path_raises(plural_kwarg, deprecated_kwarg):
    """
    Passing both a plural *_relative_paths kwarg and its deprecated singular counterpart is ambiguous -
    it should raise instead of silently preferring the deprecated one and discarding the plural value.
    """
    kwargs = {
        "dbt_project_path": "path/to/dbt/project",
        plural_kwarg: ["custom"],
        deprecated_kwarg: "custom",
    }
    with pytest.raises(CosmosValueError, match=deprecated_kwarg):
        ProjectConfig(**kwargs)


@pytest.mark.parametrize(
    "deprecated_attr,plural_attr",
    [
        ("models_path", "models_paths"),
        ("seeds_path", "seeds_paths"),
        ("snapshots_path", "snapshots_paths"),
    ],
)
def test_deprecated_singular_path_property_setter_still_works(deprecated_attr, plural_attr):
    """
    Setting the deprecated singular *_path property - previously a plain writable attribute - should
    still work: it must raise a DeprecationWarning and replace the plural *_paths list with a
    single-item list, rather than raising AttributeError now that *_path is a property.
    """
    project_config = ProjectConfig(dbt_project_path="path/to/dbt/project")
    with pytest.deprecated_call():
        setattr(project_config, deprecated_attr, Path("elsewhere"))
    assert getattr(project_config, plural_attr) == [Path("elsewhere")]


def test_init_with_project_path_and_install_dbt_deps_succeeds():
    """
    Passing only dbt_project_path and install_dbt_deps should succeed and set install_dbt_deps to the value defined
    """
    project_config = ProjectConfig(dbt_project_path="path/to/dbt/project", install_dbt_deps=False)
    assert project_config.install_dbt_deps is False


def test_init_with_manifest_path_and_project_path_succeeds():
    """
    Passing a manifest path AND project path together should succeed
    project_name in this case should be based on dbt_project_path
    """
    project_config = ProjectConfig(dbt_project_path="/tmp/some-path", manifest_path="target/manifest.json")

    assert str(project_config.manifest_path).endswith("target/manifest.json")

    assert project_config.project_name == "some-path"


def test_init_with_no_params():
    """
    With the implementation of dbt_project_path in RenderConfig and ExecutionConfig
    dbt_project_path becomes optional here. The only requirement is that if one of
    manifest_path or project_name is defined, they should both be defined.
    We used to enforce dbt_project_path or manifest_path and project_name, but this is
    No longer the case
    """
    project_config = ProjectConfig()
    assert project_config


def test_init_with_manifest_path_and_not_project_path_and_not_project_name_fails():
    """
    Passing a manifest alone should fail since we also require a project_name
    """
    with pytest.raises(CosmosValueError) as err_info:
        ProjectConfig(manifest_path=DBT_PROJECTS_ROOT_DIR / "manifest.json")
    assert err_info.value.args[0] == (
        "If ProjectConfig.dbt_project_path is not defined, ProjectConfig.manifest_path and ProjectConfig.project_name must be defined together, or both left undefined."
    )


def test_validate_with_project_path_and_manifest_path_succeeds():
    """
    Supplying both project and manifest paths as previous should be permitted
    """
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR, manifest_path=DBT_PROJECTS_ROOT_DIR / "manifest.json"
    )
    assert project_config.validate_project() is None


def test_validate_with_project_path_and_not_manifest_path_succeeds():
    """
    Passing a project with no manifest should be permitted
    """
    project_config = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR)
    assert project_config.validate_project() is None


def test_validate_with_manifest_path_and_project_name_and_not_project_path_succeeds():
    """
    Passing a manifest and project name together should succeed.
    """
    project_config = ProjectConfig(manifest_path=DBT_PROJECTS_ROOT_DIR / "manifest.json", project_name="test-project")
    assert project_config.validate_project() is None


def test_validate_project_missing_fails():
    """
    Passing a project dir that does not exist where specified should fail
    """
    project_config = ProjectConfig(dbt_project_path=Path("/tmp"))
    with pytest.raises(CosmosValueError) as err_info:
        assert project_config.validate_project() is None
    # On Airflow 3 an absolute path also gets an appended DAG-bundle hint, so match only the prefix.
    assert err_info.value.args[0].startswith("Could not find dbt_project.yml at /tmp/dbt_project.yml")


def test_validate_project_missing_appends_bundle_hint_on_airflow3():
    """On Airflow 3, a missing absolute dbt_project_path error carries the DAG-bundle relocation hint."""
    project_config = ProjectConfig(dbt_project_path=Path("/tmp"))
    with patch("cosmos.dbt.project.AIRFLOW_VERSION", Version("3.0.0")), patch("cosmos.settings.in_astro", False):
        with pytest.raises(CosmosValueError) as err_info:
            project_config.validate_project()
    assert "Path(__file__).parent" in err_info.value.args[0]


def test_validate_project_missing_no_bundle_hint_on_airflow2():
    """On Airflow 2 the DAG-bundle hint is not appended -- bundles do not exist there."""
    project_config = ProjectConfig(dbt_project_path=Path("/tmp"))
    with patch("cosmos.dbt.project.AIRFLOW_VERSION", Version("2.11.0")):
        with pytest.raises(CosmosValueError) as err_info:
            project_config.validate_project()
    assert err_info.value.args[0] == "Could not find dbt_project.yml at /tmp/dbt_project.yml"


def test_validate_project_one_of_multiple_models_paths_missing_fails():
    """
    When multiple models_relative_paths are configured, validate_project should fail if any one of them
    does not exist, naming the specific missing directory.
    """
    project_config = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR,
        models_relative_paths=["models", "does_not_exist"],
    )
    with pytest.raises(CosmosValueError) as err_info:
        project_config.validate_project()
    assert "does_not_exist" in err_info.value.args[0]


def test_is_manifest_available_is_true():
    dbt_project = ProjectConfig(
        dbt_project_path=DBT_PROJECTS_ROOT_DIR, manifest_path=DBT_PROJECTS_ROOT_DIR / "manifest.json"
    )
    assert dbt_project.is_manifest_available()


def test_is_manifest_available_is_false():
    dbt_project = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR)
    assert not dbt_project.is_manifest_available()


def test_project_name():
    dbt_project = ProjectConfig(dbt_project_path=DBT_PROJECTS_ROOT_DIR)
    assert dbt_project.project_name == "sample"


def test_profile_config_validate_none():
    with pytest.raises(CosmosValueError) as err_info:
        ProfileConfig(profile_name="test", target_name="test")
    assert err_info.value.args[0] == "Either profiles_yml_filepath or profile_mapping must be set to render a profile"


def test_profile_config_validate_both():
    with pytest.raises(CosmosValueError) as err_info:
        ProfileConfig(
            profile_name="test",
            target_name="test",
            profiles_yml_filepath=SAMPLE_PROFILE_YML,
            profile_mapping=PostgresUserPasswordProfileMapping(conn_id="test", profile_args={}),
        )
    assert (
        err_info.value.args[0]
        == "Both profiles_yml_filepath and profile_mapping are defined and are mutually exclusive. Ensure only one of these is defined."
    )


def test_profile_config_validate_profiles_yml():
    profile_config = ProfileConfig(profile_name="test", target_name="test", profiles_yml_filepath="/tmp/no-exists")
    with pytest.raises(CosmosValueError) as err_info:
        profile_config.validate_profiles_yml()

    assert err_info.value.args[0] == "The file /tmp/no-exists does not exist."


@patch("cosmos.config.is_profile_cache_enabled", return_value=False)
@patch("cosmos.profiles.athena.access_key.AthenaAccessKeyProfileMapping.env_vars", new_callable=PropertyMock)
@patch(
    "cosmos.profiles.athena.access_key.AthenaAccessKeyProfileMapping.get_profile_file_contents", return_value="test: {}"
)
@patch("cosmos.config.Path")
def test_profile_config_ensure_profile_without_caching_calls_get_profile_file_content_before_env_vars(
    mock_path, mock_get_profile_file_contents, mock_env_vars, mock_cache
):
    """
    The `env_vars` should not be called if profile file is not populated.
    """
    profile_mapping = AthenaAccessKeyProfileMapping(conn_id="test", profile_args={})
    profile_config = ProfileConfig(profile_name="test", target_name="test", profile_mapping=profile_mapping)
    mock_manager = Mock()
    mock_manager.attach_mock(mock_get_profile_file_contents, "get_profile_file_contents")
    mock_manager.attach_mock(mock_env_vars, "env_vars")

    with profile_config.ensure_profile(desired_profile_path=mock_path):
        mock_get_profile_file_contents.assert_called_once()
        mock_env_vars.assert_called_once()
        expected_calls = [
            call.get_profile_file_contents(profile_name="test", target_name="test", use_mock_values=False),
            call.env_vars,
        ]
        mock_manager.assert_has_calls(expected_calls, any_order=False)


@patch("cosmos.config.create_cache_profile")
@patch("cosmos.profiles.athena.access_key.AthenaAccessKeyProfileMapping.version")
@patch("cosmos.config.get_cached_profile", return_value=None)
@patch("cosmos.config.is_profile_cache_enabled", return_value=True)
@patch("cosmos.profiles.athena.access_key.AthenaAccessKeyProfileMapping.env_vars", new_callable=PropertyMock)
@patch(
    "cosmos.profiles.athena.access_key.AthenaAccessKeyProfileMapping.get_profile_file_contents", return_value="test: {}"
)
@patch("cosmos.config.Path")
def test_profile_config_ensure_profile_with_caching_calls_get_profile_file_content_before_env_vars(
    mock_path,
    mock_get_profile_file_contents,
    mock_env_vars,
    mock_cache,
    mock_get_cached_profile,
    mock_version,
    mock_create_cache_profile,
):
    """
    The `env_vars` should not be called if profile file is not populated.
    """
    profile_mapping = AthenaAccessKeyProfileMapping(conn_id="test", profile_args={})
    profile_config = ProfileConfig(profile_name="test", target_name="test", profile_mapping=profile_mapping)
    mock_manager = Mock()
    mock_manager.attach_mock(mock_get_profile_file_contents, "get_profile_file_contents")
    mock_manager.attach_mock(mock_env_vars, "env_vars")

    with profile_config.ensure_profile(desired_profile_path=mock_path):
        mock_get_profile_file_contents.assert_called_once()
        mock_env_vars.assert_called_once()
        expected_calls = [
            call.get_profile_file_contents(profile_name="test", target_name="test", use_mock_values=False),
            call.env_vars,
        ]
        mock_manager.assert_has_calls(expected_calls, any_order=False)


@pytest.mark.parametrize(
    "secret_fields",
    [["password"], ["password", "phantom_token"]],
)
@patch("cosmos.config.create_cache_profile")
@patch("cosmos.config.get_cached_profile", return_value=None)
@patch("cosmos.config.is_profile_cache_enabled", return_value=True)
@patch("cosmos.config.logger")
def test_profile_config_logs_redacted_contents_on_cache_miss(
    mock_logger,
    mock_cache_enabled,
    mock_get_cached_profile,
    mock_create_cache_profile,
    secret_fields,
):
    """On a cache miss, _get_profile_path logs env_var references while masking literal secrets without adding phantom keys."""
    conn = Mock()
    conn.conn_type = "postgres"
    conn.host = "localhost"
    conn.login = "myuser"
    conn.password = "supersecret"
    conn.port = 5432
    conn.schema = "mydb"
    conn.extra_dejson = {}

    with patch("cosmos.profiles.base.BaseProfileMapping.conn", new_callable=PropertyMock, return_value=conn):
        profile_mapping = PostgresUserPasswordProfileMapping(
            conn_id="test",
            profile_args={"sslpassword": "SSLPW", "token": "TOK"},
        )
        profile_mapping.secret_fields = secret_fields
        profile_config = ProfileConfig(
            profile_name="test", target_name="cosmos_target", profile_mapping=profile_mapping
        )

        mock_create_cache_profile.return_value = Path("/tmp/cosmos/profile/abc/profiles.yml")

        profile_config._get_profile_path(use_mock_values=False)

    log_call_args = " ".join(str(a) for a in mock_logger.info.call_args_list)
    assert "Profile not found in cache" in log_call_args
    assert "env_var(" in log_call_args
    assert "***" in log_call_args
    assert "SSLPW" not in log_call_args
    assert "TOK" not in log_call_args
    assert "phantom_token" not in log_call_args


@pytest.mark.parametrize(
    ("raw_profile", "expected_snippet", "forbidden_snippet"),
    [
        (
            "test:\n  outputs:\n    cosmos_target:\n      password: supersecret\n      user: myuser\n",
            "***",
            "supersecret",
        ),
        (
            "password: [unclosed",
            "<profile contents not logged, could not be parsed for redaction>",
            "[unclosed",
        ),
    ],
)
@patch("cosmos.config.create_cache_profile")
@patch("cosmos.config.get_cached_profile", return_value=None)
@patch("cosmos.config.is_profile_cache_enabled", return_value=True)
@patch("cosmos.config.logger")
def test_profile_config_logs_redacted_or_placeholder_literal_contents_on_cache_miss(
    mock_logger,
    mock_cache_enabled,
    mock_get_cached_profile,
    mock_create_cache_profile,
    raw_profile,
    expected_snippet,
    forbidden_snippet,
):
    """On a cache miss, literal secrets are masked and unparsable YAML fails closed."""
    profile_mapping = PostgresUserPasswordProfileMapping(conn_id="test", profile_args={})
    profile_config = ProfileConfig(profile_name="test", target_name="cosmos_target", profile_mapping=profile_mapping)
    mock_create_cache_profile.return_value = Path("/tmp/cosmos/profile/abc/profiles.yml")

    with (
        patch.object(profile_mapping, "version", return_value="fake-version"),
        patch.object(profile_mapping, "get_profile_file_contents", return_value=raw_profile),
    ):
        profile_config._get_profile_path(use_mock_values=False)

    log_call_args = " ".join(str(a) for a in mock_logger.info.call_args_list)
    assert "Profile not found in cache" in log_call_args
    assert expected_snippet in log_call_args
    assert forbidden_snippet not in log_call_args


@pytest.mark.parametrize("use_desired_path", [True, False])
@patch("cosmos.config.is_profile_cache_enabled", return_value=False)
@patch("cosmos.config.logger")
def test_ensure_profile_without_caching_logs_redacted_contents(
    mock_logger,
    mock_cache_enabled,
    tmp_path,
    use_desired_path,
):
    """Non-cached ensure_profile paths redact literal secrets in INFO logs while writing rendered files intact."""
    conn = Mock()
    conn.conn_type = "postgres"
    conn.host = "localhost"
    conn.login = "myuser"
    conn.password = "supersecret"
    conn.port = 5432
    conn.schema = "mydb"
    conn.extra_dejson = {}

    with patch("cosmos.profiles.base.BaseProfileMapping.conn", new_callable=PropertyMock, return_value=conn):
        profile_mapping = PostgresUserPasswordProfileMapping(
            conn_id="test",
            profile_args={"sslpassword": "SSLPW"},
        )
        profile_config = ProfileConfig(
            profile_name="test", target_name="cosmos_target", profile_mapping=profile_mapping
        )
        desired_path = tmp_path / "profiles.yml" if use_desired_path else None

        with profile_config.ensure_profile(desired_profile_path=desired_path) as (profile_path, _env_vars):
            written_text = profile_path.read_text()
            assert "SSLPW" in written_text

    log_call_args = " ".join(str(a) for a in mock_logger.info.call_args_list)
    assert "***" in log_call_args
    assert "env_var(" in log_call_args
    assert "SSLPW" not in log_call_args


@patch("cosmos.config.shutil.which", return_value=None)
def test_render_config_without_dbt_cmd(mock_which):
    render_config = RenderConfig()
    with pytest.raises(CosmosConfigException) as err_info:
        render_config.validate_dbt_command("inexistent-dbt")

    error_msg = err_info.value.args[0]
    assert error_msg.startswith("Unable to find the dbt executable, attempted: <")
    assert error_msg.endswith("dbt> and <inexistent-dbt>.")


@patch("cosmos.config.shutil.which", return_value=None)
def test_render_config_with_invalid_dbt_commands(mock_which):
    render_config = RenderConfig(dbt_executable_path="invalid-dbt")
    with pytest.raises(CosmosConfigException) as err_info:
        render_config.validate_dbt_command()

    error_msg = err_info.value.args[0]
    assert error_msg == "Unable to find the dbt executable, attempted: <invalid-dbt>."


@patch("cosmos.config.shutil.which", side_effect=(None, "fallback-dbt-path"))
def test_render_config_uses_fallback_if_default_not_found(mock_which):
    render_config = RenderConfig()
    render_config.validate_dbt_command(Path("/tmp/fallback-dbt-path"))
    assert render_config.dbt_executable_path == "/tmp/fallback-dbt-path"


@patch("cosmos.config.shutil.which", side_effect=("user-dbt", "fallback-dbt-path"))
def test_render_config_uses_default_if_exists(mock_which):
    render_config = RenderConfig(dbt_executable_path="user-dbt")
    render_config.validate_dbt_command("fallback-dbt-path")
    assert render_config.dbt_executable_path == "user-dbt"


def test_is_dbt_ls_file_available_is_true():
    render_config = RenderConfig(dbt_ls_path=DBT_PROJECTS_ROOT_DIR / "sample_dbt_ls.txt")
    assert render_config.is_dbt_ls_file_available()


def test_is_dbt_ls_file_available_is_true_for_str_path():
    render_config = RenderConfig(dbt_ls_path=str(DBT_PROJECTS_ROOT_DIR / "sample_dbt_ls.txt"))
    assert render_config.is_dbt_ls_file_available()


def test_is_dbt_ls_file_available_is_false():
    render_config = RenderConfig(dbt_ls_path=None)
    assert not render_config.is_dbt_ls_file_available()


def test_render_config_env_vars_deprecated():
    """RenderConfig.env_vars is deprecated since Cosmos 1.3, should warn user."""
    with pytest.deprecated_call():
        RenderConfig(env_vars={"VAR": "value"})


def test_render_config_source_rendering_behavior_none_warns_and_normalizes():
    """Passing None for source_rendering_behavior should warn and default to SourceRenderingBehavior.NONE."""
    with pytest.warns(UserWarning, match="Passing None for source_rendering_behavior is not supported"):
        config = RenderConfig(source_rendering_behavior=None)
    assert config.source_rendering_behavior == SourceRenderingBehavior.NONE


def test_render_config_ephemeral_models_as_empty_operator_defaults_to_true():
    """Ephemeral models are rendered as EmptyOperator by default."""
    assert RenderConfig().ephemeral_models_as_empty_operator is True


@pytest.mark.parametrize(
    "execution_mode, invocation_mode, expectation",
    [
        (ExecutionMode.LOCAL, InvocationMode.DBT_RUNNER, does_not_raise()),
        (ExecutionMode.LOCAL, InvocationMode.SUBPROCESS, does_not_raise()),
        (ExecutionMode.LOCAL, None, does_not_raise()),
        (ExecutionMode.VIRTUALENV, InvocationMode.DBT_RUNNER, pytest.raises(CosmosValueError)),
        (ExecutionMode.VIRTUALENV, InvocationMode.SUBPROCESS, does_not_raise()),
        (ExecutionMode.VIRTUALENV, None, does_not_raise()),
        (ExecutionMode.KUBERNETES, InvocationMode.DBT_RUNNER, pytest.raises(CosmosValueError)),
        (ExecutionMode.DOCKER, InvocationMode.DBT_RUNNER, pytest.raises(CosmosValueError)),
        (ExecutionMode.AZURE_CONTAINER_INSTANCE, InvocationMode.DBT_RUNNER, pytest.raises(CosmosValueError)),
    ],
)
def test_execution_config_with_invocation_option(execution_mode, invocation_mode, expectation):
    with expectation:
        ExecutionConfig(execution_mode=execution_mode, invocation_mode=invocation_mode)


@pytest.mark.parametrize(
    "execution_mode, expected_invocation_mode",
    [
        (ExecutionMode.LOCAL, None),
        (ExecutionMode.VIRTUALENV, InvocationMode.SUBPROCESS),
        (ExecutionMode.KUBERNETES, None),
        (ExecutionMode.DOCKER, None),
        (ExecutionMode.AZURE_CONTAINER_INSTANCE, None),
    ],
)
def test_execution_config_default_config(execution_mode, expected_invocation_mode):
    execution_config = ExecutionConfig(execution_mode=execution_mode)
    assert execution_config.invocation_mode == expected_invocation_mode


@pytest.mark.parametrize(
    "manifest_path, given_manifest_conn_id, used_manifest_conn_id",
    [
        ("s3://cosmos-manifest-test/manifest.json", None, "aws_default"),
        ("s3://cosmos-manifest-test/manifest.json", "aws_s3_conn", "aws_s3_conn"),
        ("gs://cosmos-manifest-test/manifest.json", None, "google_cloud_default"),
        ("gs://cosmos-manifest-test/manifest.json", "gcp_gs_conn", "gcp_gs_conn"),
        ("abfs://cosmos-manifest-test/manifest.json", None, "wasb_default"),
        ("abfs://cosmos-manifest-test/manifest.json", "azure_abfs_conn", "azure_abfs_conn"),
    ],
)
def test_remote_manifest_path(manifest_path, given_manifest_conn_id, used_manifest_conn_id):
    from cosmos.config import ObjectStoragePath

    project_config = ProjectConfig(
        dbt_project_path="/tmp/some-path", manifest_path=manifest_path, manifest_conn_id=given_manifest_conn_id
    )
    assert project_config.manifest_path == ObjectStoragePath(manifest_path, conn_id=used_manifest_conn_id)


def test_render_config_seed_rendering_when_seed_changes_with_build_raises():
    """WHEN_SEED_CHANGES cannot be combined with TestBehavior.BUILD."""
    with pytest.raises(CosmosValueError, match="WHEN_SEED_CHANGES is incompatible with TestBehavior.BUILD"):
        RenderConfig(
            seed_rendering_behavior=SeedRenderingBehavior.WHEN_SEED_CHANGES,
            test_behavior=TestBehavior.BUILD,
        )


@pytest.mark.parametrize("test_behavior", [TestBehavior.AFTER_EACH, TestBehavior.AFTER_ALL, TestBehavior.NONE])
def test_render_config_seed_rendering_when_seed_changes_allowed_with_non_build(test_behavior):
    config = RenderConfig(seed_rendering_behavior=SeedRenderingBehavior.WHEN_SEED_CHANGES, test_behavior=test_behavior)
    assert config.seed_rendering_behavior == SeedRenderingBehavior.WHEN_SEED_CHANGES


def test_render_config_seed_rendering_behavior_defaults_to_always():
    assert RenderConfig().seed_rendering_behavior == SeedRenderingBehavior.ALWAYS


def test_ai_config_defaults():
    ai_config = AIConfig(llm_conn_id="my_llm_conn")
    assert ai_config.llm_conn_id == "my_llm_conn"
    assert ai_config.diagnose_on_failure is False
    assert ai_config.introspect_schema is False
    assert ai_config.timeout_seconds == 30.0
    assert (ai_config.max_requests, ai_config.max_failed_nodes) == (8, 5)
    assert (ai_config.max_message_chars, ai_config.max_sql_chars, ai_config.max_output_chars) == (4000, 8000, 8000)
    assert ai_config.max_artifact_mb == 50
    assert ai_config.diagnosis_output_type is None
    assert ai_config.diagnosis_instructions is None
    assert ai_config.redactor is None


def test_ai_config_custom_values():
    from pydantic import BaseModel

    class CustomDiagnosis(BaseModel):
        summary: str

    ai_config = AIConfig(
        llm_conn_id="my_llm_conn",
        diagnose_on_failure=True,
        introspect_schema=True,
        timeout_seconds=10.0,
        diagnosis_output_type=CustomDiagnosis,
        diagnosis_instructions="Be concise.",
        redactor=str.upper,
    )
    assert ai_config.diagnose_on_failure is True
    assert ai_config.introspect_schema is True
    assert ai_config.timeout_seconds == 10.0
    assert ai_config.diagnosis_output_type is CustomDiagnosis
    assert ai_config.diagnosis_instructions == "Be concise."
    assert ai_config.redactor is str.upper


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"llm_conn_id": ""}, "llm_conn_id must be a non-empty Airflow connection ID"),
        ({"llm_conn_id": None}, "llm_conn_id must be a non-empty Airflow connection ID"),
        ({"llm_conn_id": "c", "timeout_seconds": 0}, "timeout_seconds must be a finite number above 0"),
        ({"llm_conn_id": "c", "timeout_seconds": -5}, "timeout_seconds must be a finite number above 0"),
        ({"llm_conn_id": "c", "timeout_seconds": float("nan")}, "timeout_seconds must be a finite number above 0"),
        ({"llm_conn_id": "c", "timeout_seconds": float("inf")}, "timeout_seconds must be a finite number above 0"),
        ({"llm_conn_id": "c", "timeout_seconds": None}, "timeout_seconds must be a finite number above 0"),
        ({"llm_conn_id": "c", "timeout_seconds": "30"}, "timeout_seconds must be a finite number above 0"),
        ({"llm_conn_id": "c", "timeout_seconds": True}, "timeout_seconds must be a finite number above 0"),
        ({"llm_conn_id": "c", "diagnosis_output_type": str}, "must be a pydantic model class"),
        ({"llm_conn_id": "c", "diagnosis_output_type": "DbtFailureDiagnosis"}, "must be a pydantic model class"),
        ({"llm_conn_id": "c", "redactor": "not callable"}, "redactor must be callable"),
    ],
)
def test_ai_config_rejects_invalid_values(kwargs, message):
    with pytest.raises(CosmosValueError, match=message):
        AIConfig(**kwargs)


def test_cosmos_config_does_not_import_pydantic_at_module_level():
    """pydantic is not a dependency of Cosmos, nor of Airflow 2: ``import cosmos`` must not need it."""
    import ast

    import cosmos.config

    tree = ast.parse(Path(cosmos.config.__file__).read_text())
    imported = [
        node.module if isinstance(node, ast.ImportFrom) else alias.name
        for node in tree.body  # only the top level: imports under ``if TYPE_CHECKING`` or in functions are fine
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for alias in getattr(node, "names", [])
    ]

    assert not [name for name in imported if name and name.split(".")[0] == "pydantic"]


@pytest.mark.parametrize(
    "name",
    ["max_requests", "max_failed_nodes", "max_message_chars", "max_sql_chars", "max_output_chars", "max_artifact_mb"],
)
@pytest.mark.parametrize("value", [0, -1, 2.5, "10", None, True])
def test_ai_config_limits_must_be_whole_numbers_of_at_least_one(name, value):
    with pytest.raises(CosmosValueError, match=f"AIConfig.{name} must be a whole number of at least 1"):
        AIConfig(llm_conn_id="c", **{name: value})


def test_ai_config_accepts_the_limits_the_user_chooses():
    ai_config = AIConfig(
        llm_conn_id="c",
        max_requests=1,
        max_failed_nodes=20,
        max_message_chars=100_000,
        max_sql_chars=1,
        max_output_chars=2,
        max_artifact_mb=500,
    )

    assert (ai_config.max_requests, ai_config.max_failed_nodes, ai_config.max_artifact_mb) == (1, 20, 500)
    assert (ai_config.max_message_chars, ai_config.max_sql_chars, ai_config.max_output_chars) == (100_000, 1, 2)
