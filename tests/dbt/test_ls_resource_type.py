from cosmos.config import ProjectConfig, RenderConfig
from cosmos.dbt.graph import DbtGraph


def test_exclude_resource_type_in_select():
    """Test that exclude_resource_type in select converts to --exclude resource_type:X."""
    render_config = RenderConfig(select=["exclude_resource_type:unit_test"])
    graph = DbtGraph(project=ProjectConfig(), render_config=render_config)
    assert graph.dbt_ls_args == ["--exclude", "resource_type:unit_test"]


def test_exclude_resource_type_in_exclude():
    """Test that exclude_resource_type in exclude converts to --select resource_type:X."""
    render_config = RenderConfig(exclude=["exclude_resource_type:seed"])
    graph = DbtGraph(project=ProjectConfig(), render_config=render_config)
    assert graph.dbt_ls_args == ["--select", "resource_type:seed"]
