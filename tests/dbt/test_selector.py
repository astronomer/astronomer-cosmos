from pathlib import Path

import pytest

from cosmos.constants import DbtResourceType
from cosmos.dbt.graph import DbtNode
from cosmos.dbt.selector import NodeSelector, SelectorConfig, YamlSelectors, _node_fqn_str, select_nodes
from cosmos.exceptions import CosmosValueError

SAMPLE_PROJ_PATH = Path("/home/user/path/dbt-proj/")


@pytest.fixture
def selector_config():
    project_dir = Path("/path/to/project")
    statement = ""
    return SelectorConfig(project_dir, statement)


@pytest.mark.parametrize(
    "paths, tags, config, other, expected",
    [
        ([], [], {}, [], True),
        ([Path("path1")], [], {}, [], False),
        ([], ["tag:has_child"], {}, [], False),
        ([], [], {"config.tags:test"}, [], False),
        ([], [], {}, ["other"], False),
        ([Path("path1")], ["tag:has_child"], {"config.tags:test"}, ["other"], False),
    ],
)
def test_is_empty_config(selector_config, paths, tags, config, other, expected):
    selector_config.paths = paths
    selector_config.tags = tags
    selector_config.config = config
    selector_config.other = other

    assert selector_config.is_empty == expected


grandparent_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.grandparent",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/grandparent.sql"),
    tags=["has_child"],
    config={"materialized": "view", "tags": ["has_child"]},
)

another_grandparent_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.another_grandparent_node",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/another_grandparent_node.sql"),
    tags=[],
    config={"meta": {"frequency": "daily"}},
)

parent_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.parent",
    resource_type=DbtResourceType.MODEL,
    depends_on=[grandparent_node.unique_id, another_grandparent_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen2/models/parent.sql"),
    tags=["has_child", "is_child"],
    config={"materialized": "view", "tags": ["has_child", "is_child"]},
)


child_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.child",
    resource_type=DbtResourceType.MODEL,
    depends_on=[parent_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/child.sql"),
    tags=["nightly", "is_child"],
    config={"materialized": "table", "tags": ["nightly", "is_child"]},
)

sibling1_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.sibling1",
    resource_type=DbtResourceType.MODEL,
    depends_on=[parent_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/sibling1.sql"),
    tags=["nightly", "deprecated", "test"],
    config={"materialized": "table", "tags": ["nightly", "deprecated", "test"]},
)

sibling2_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.sibling2",
    resource_type=DbtResourceType.MODEL,
    depends_on=[parent_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/sibling2.sql"),
    tags=["nightly", "deprecated", "test2"],
    config={"materialized": "table", "tags": ["nightly", "deprecated", "test2"]},
)

sibling3_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.public.sibling3",
    resource_type=DbtResourceType.MODEL,
    depends_on=[parent_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/public.sibling3.sql"),
    tags=["nightly", "deprecated", "test3"],
    config={"materialized": "table", "tags": ["nightly", "deprecated", "test3"]},
)

orphaned_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.orphaned",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/orphaned.sql"),
    tags=[],
    config={},
)

sample_nodes = {
    grandparent_node.unique_id: grandparent_node,
    another_grandparent_node.unique_id: another_grandparent_node,
    parent_node.unique_id: parent_node,
    child_node.unique_id: child_node,
    sibling1_node.unique_id: sibling1_node,
    sibling2_node.unique_id: sibling2_node,
    sibling3_node.unique_id: sibling3_node,
    orphaned_node.unique_id: orphaned_node,
}


def test_select_nodes_by_select_tag():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["tag:has_child"])
    expected = {grandparent_node.unique_id: grandparent_node, parent_node.unique_id: parent_node}
    assert selected == expected


def test_select_nodes_by_select_config():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["config.materialized:table"])
    expected = {
        child_node.unique_id: child_node,
        sibling1_node.unique_id: sibling1_node,
        sibling2_node.unique_id: sibling2_node,
        sibling3_node.unique_id: sibling3_node,
    }
    assert selected == expected


def test_node_fqn_str_returns_none_when_missing():
    node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.no_fqn",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/no_fqn.sql"),
        tags=[],
        config={},
        fqn=None,
    )

    assert _node_fqn_str(node) is None


def test_select_nodes_with_fqn_selector():
    project_name = SAMPLE_PROJ_PATH.stem

    # Node that should match the selector
    node_matching = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{project_name}.my_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/my_model.sql"),
        tags=[],
        config={},
        fqn=[project_name, "models", "my_model"],
    )

    # Node that should not match
    node_not_matching = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{project_name}.other_model",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/other_model.sql"),
        tags=[],
        config={},
        fqn=[project_name, "models", "other_model"],
    )

    # Node without FQN, should be skipped
    node_without_fqn = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{project_name}.no_fqn",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/no_fqn.sql"),
        tags=[],
        config={},
        fqn=None,
    )

    nodes = {
        node_matching.unique_id: node_matching,
        node_not_matching.unique_id: node_not_matching,
        node_without_fqn.unique_id: node_without_fqn,
    }

    # Non-empty select ensures config.is_empty == False
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=nodes,
        select=[f"+fqn:{project_name}.models.my_model"],  # triggers FQN_SELECTOR
    )

    # Only the matching node should be returned
    assert list(selected.keys()) == [node_matching.unique_id]


def test_select_nodes_by_select_config_meta_nested_property():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["config.meta.frequency:daily"])
    expected = {another_grandparent_node.unique_id: another_grandparent_node}
    assert selected == expected


def test_select_nodes_by_select_config_meta_nested_property_with_children():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["config.meta.frequency:daily+"])
    expected = {
        another_grandparent_node.unique_id: another_grandparent_node,
        parent_node.unique_id: parent_node,
        child_node.unique_id: child_node,
        sibling1_node.unique_id: sibling1_node,
        sibling2_node.unique_id: sibling2_node,
        sibling3_node.unique_id: sibling3_node,
    }
    assert selected == expected


def test_select_nodes_by_select_config_meta_path_longer_than_the_meta_value():
    """A meta path that continues past a scalar value does not match it, as in dbt."""
    local_nodes = dict(sample_nodes)
    scalar_owner_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.scalar_owner",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen1/models/scalar_owner.sql"),
        tags=[],
        config={"meta": {"owner": "team_a"}},
    )
    nested_owner_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.nested_owner",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen1/models/nested_owner.sql"),
        tags=[],
        config={"meta": {"owner": {"team": "team_a"}}},
    )
    local_nodes[scalar_owner_node.unique_id] = scalar_owner_node
    local_nodes[nested_owner_node.unique_id] = nested_owner_node

    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=local_nodes, select=["config.meta.owner.team:team_a"])

    assert selected == {nested_owner_node.unique_id: nested_owner_node}


def test_select_nodes_by_select_config_meta_nested_property_two_meta_values():
    local_nodes = dict(sample_nodes)
    someone_else_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.someone_else",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen1/models/someone_else.sql"),
        tags=[],
        config={"meta": {"frequency": "daily", "dbt_environment": "dev"}},
    )
    local_nodes[someone_else_node.unique_id] = someone_else_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["config.meta.frequency:daily,config.meta.dbt_environment:dev"],
    )
    expected = {someone_else_node.unique_id: someone_else_node}
    assert selected == expected


def test_select_nodes_by_select_config_tag():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["config.tags:is_child"])
    expected = {
        parent_node.unique_id: parent_node,
        child_node.unique_id: child_node,
    }
    assert selected == expected


def test_select_nodes_by_select_union_config_tag():
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["config.tags:is_child", "config.materialized:view"]
    )
    expected = {
        grandparent_node.unique_id: grandparent_node,
        parent_node.unique_id: parent_node,
        child_node.unique_id: child_node,
    }
    assert selected == expected


def test_select_nodes_by_select_union_config_test_tags():
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=sample_nodes,
        select=["config.tags:test", "config.tags:test2", "config.materialized:view"],
    )
    expected = {
        grandparent_node.unique_id: grandparent_node,
        parent_node.unique_id: parent_node,
        sibling1_node.unique_id: sibling1_node,
        sibling2_node.unique_id: sibling2_node,
    }
    assert selected == expected


def test_select_nodes_by_invalid_config(caplog):
    select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=sample_nodes,
        select=["config.invalid_config:test+"],
    )
    assert "Unsupported config key selector: invalid_config" in caplog.messages


def test_select_nodes_by_select_intersection_tag():
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["tag:is_child,config.materialized:view"]
    )
    expected = {
        parent_node.unique_id: parent_node,
    }
    assert selected == expected


def test_select_nodes_by_select_intersection_config_tag():
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["config.tags:is_child,config.materialized:view"]
    )
    expected = {
        parent_node.unique_id: parent_node,
    }
    assert selected == expected


def test_select_nodes_by_select_intersection_config_graph_selector_includes_ancestors():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+child,+sibling1"])
    expected = {
        grandparent_node.unique_id: grandparent_node,
        another_grandparent_node.unique_id: another_grandparent_node,
        parent_node.unique_id: parent_node,
    }
    assert selected == expected


def test_select_nodes_by_select_intersection_config_graph_selector_none():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+child,+orphaned"])
    expected = {}
    assert selected == expected


def test_select_nodes_by_intersection_and_tag_ancestry():
    parent_sibling_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.parent_sibling",
        resource_type=DbtResourceType.MODEL,
        depends_on=[grandparent_node.unique_id, another_grandparent_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/parent_sibling.sql"),
        tags=["is_adopted"],
        config={"materialized": "view", "tags": ["is_adopted"]},
    )
    sample_nodes_with_parent_sibling = dict(sample_nodes)
    sample_nodes_with_parent_sibling[parent_sibling_node.unique_id] = parent_sibling_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes_with_parent_sibling, select=["+tag:is_child,+tag:is_adopted"]
    )
    expected = {
        grandparent_node.unique_id: grandparent_node,
        another_grandparent_node.unique_id: another_grandparent_node,
    }
    assert selected == expected


def test_select_nodes_by_tag_ancestry():
    parent_sibling_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.parent_sibling",
        resource_type=DbtResourceType.MODEL,
        depends_on=[grandparent_node.unique_id, another_grandparent_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("gen2/models/parent_sibling.sql"),
        tags=["is_adopted"],
        config={"materialized": "view", "tags": ["is_adopted"]},
    )
    sample_nodes_with_parent_sibling = dict(sample_nodes)
    sample_nodes_with_parent_sibling[parent_sibling_node.unique_id] = parent_sibling_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes_with_parent_sibling, select=["+tag:is_adopted"]
    )
    expected = {
        grandparent_node.unique_id: grandparent_node,
        another_grandparent_node.unique_id: another_grandparent_node,
        parent_sibling_node.unique_id: parent_sibling_node,
    }
    assert selected == expected


def test_select_nodes_with_test_by_intersection_and_tag_ancestry():
    parent_sibling_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.parent_sibling",
        resource_type=DbtResourceType.MODEL,
        depends_on=[grandparent_node.unique_id, another_grandparent_node.unique_id],
        path_base=Path("."),
        original_file_path=Path("."),
        tags=["is_adopted"],
        config={"materialized": "view", "tags": ["is_adopted"]},
    )
    test_node = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.test",
        resource_type=DbtResourceType.TEST,
        depends_on=[parent_node.unique_id, parent_sibling_node.unique_id],
        path_base=Path("."),
        original_file_path=Path("."),
        config={},
    )
    new_sample_nodes = dict(sample_nodes)
    new_sample_nodes[parent_sibling_node.unique_id] = parent_sibling_node
    new_sample_nodes[test_node.unique_id] = test_node
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=new_sample_nodes, select=["+tag:has_child"])
    # Expected must not include `parent_sibling_node` nor `test_node`
    expected = {
        parent_node.unique_id: parent_node,
        grandparent_node.unique_id: grandparent_node,
        another_grandparent_node.unique_id: another_grandparent_node,
    }
    assert selected == expected


def test_select_nodes_by_select_path():
    # Path without star or graph selector
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["path:gen2/models"])
    expected = {
        parent_node.unique_id: parent_node,
    }
    assert selected == expected

    # Path with star
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["path:gen2/models/*"])
    expected = {
        parent_node.unique_id: parent_node,
    }
    assert selected == expected

    # Path with star and graph selector that retrieves descendants
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["path:gen2/models/*+"])
    expected = {
        child_node.unique_id: child_node,
        parent_node.unique_id: parent_node,
        sibling1_node.unique_id: sibling1_node,
        sibling2_node.unique_id: sibling2_node,
        sibling3_node.unique_id: sibling3_node,
    }
    assert selected == expected


def test_select_nodes_with_slash_but_no_path_selector():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["gen2/models"])
    expected = {
        parent_node.unique_id: parent_node,
    }
    assert selected == expected


def test_select_nodes_by_select_union():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["tag:has_child", "tag:nightly"])
    expected = {
        grandparent_node.unique_id: grandparent_node,
        parent_node.unique_id: parent_node,
        child_node.unique_id: child_node,
        sibling1_node.unique_id: sibling1_node,
        sibling2_node.unique_id: sibling2_node,
        sibling3_node.unique_id: sibling3_node,
    }
    assert selected == expected


def test_select_nodes_by_select_intersection():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["tag:has_child,tag:nightly"])
    assert selected == {}


def test_select_nodes_by_exclude_tag():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["tag:has_child"])
    expected = {
        child_node.unique_id: child_node,
        sibling1_node.unique_id: sibling1_node,
        sibling2_node.unique_id: sibling2_node,
        sibling3_node.unique_id: sibling3_node,
        another_grandparent_node.unique_id: another_grandparent_node,
        orphaned_node.unique_id: orphaned_node,
    }
    assert selected == expected


def test_select_nodes_by_exclude_unsupported_selector():
    with pytest.raises(CosmosValueError) as err_info:
        assert select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["unsupported:filter"])
    assert err_info.value.args[0] == "Invalid exclude filter: unsupported:filter"


@pytest.mark.parametrize(
    "selector",
    ["@unsupported:filter", "@config.unsupported:filter", "@resource_type:model", "@exclude_resource_type:model"],
)
@pytest.mark.parametrize("filter_type", ["select", "exclude"])
def test_at_operator_with_unsupported_selector(filter_type, selector):
    with pytest.raises(CosmosValueError, match=f"^Invalid {filter_type} filter: {selector}$"):
        select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, **{filter_type: [selector]})


def test_select_nodes_by_select_union_exclude_tags():
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["config.materialized:view"], exclude=["tag:has_child"]
    )
    expected = {}
    assert selected == expected


def test_select_nodes_by_exclude_union_config_test_tags():
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["config.tags:test", "config.tags:test2"]
    )
    expected = {
        grandparent_node.unique_id: grandparent_node,
        another_grandparent_node.unique_id: another_grandparent_node,
        parent_node.unique_id: parent_node,
        child_node.unique_id: child_node,
        orphaned_node.unique_id: orphaned_node,
        sibling3_node.unique_id: sibling3_node,
    }
    assert selected == expected


def test_select_nodes_by_path_dir():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["path:gen3/models"])
    expected = {
        child_node.unique_id: child_node,
        sibling1_node.unique_id: sibling1_node,
        sibling2_node.unique_id: sibling2_node,
        sibling3_node.unique_id: sibling3_node,
        orphaned_node.unique_id: orphaned_node,
    }
    assert selected == expected


def test_select_nodes_by_path_file():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["path:gen2/models/parent.sql"])
    expected = [parent_node.unique_id]
    assert list(selected.keys()) == expected


def test_select_nodes_by_child_and_precursors():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+child"])
    expected = [
        another_grandparent_node.unique_id,
        child_node.unique_id,
        grandparent_node.unique_id,
        parent_node.unique_id,
    ]
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_child_and_precursors_exclude_tags():
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+child"], exclude=["tag:has_child"]
    )
    expected = [another_grandparent_node.unique_id, child_node.unique_id]
    assert sorted(selected.keys()) == expected


@pytest.mark.parametrize(
    "select,exclude,expected",
    [
        # `+tag:test` must drop sibling1 and its ancestors (shared with child) even though sibling1 is not in `+child`.
        (["+child"], ["+tag:test"], [child_node.unique_id]),
        # Descendant and `@` operators rooted outside the subset: grandparent is not in `tag:nightly`.
        (["tag:nightly", "+orphaned"], ["grandparent+"], [orphaned_node.unique_id]),
        (["tag:nightly", "+orphaned"], ["@grandparent"], [orphaned_node.unique_id]),
        # Non-graph excludes: a match outside the subset changes nothing, one inside is removed.
        (
            ["+child"],
            ["tag:test"],
            [
                another_grandparent_node.unique_id,
                child_node.unique_id,
                grandparent_node.unique_id,
                parent_node.unique_id,
            ],
        ),
        (
            ["+child"],
            ["path:gen3/models"],
            [another_grandparent_node.unique_id, grandparent_node.unique_id, parent_node.unique_id],
        ),
    ],
)
def test_select_nodes_exclude_graph_selector_resolves_against_full_graph(select, exclude, expected):
    """`exclude` graph operators resolve against the full graph, not the `select` subset."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=select, exclude=exclude)
    assert sorted(selected.keys()) == sorted(expected)


def _multi_parent_test_graph():
    base = Path("/tmp/proj")

    def node(name, resource_type, depends_on, tags):
        return DbtNode(
            unique_id=f"{resource_type.value}.p.{name}",
            resource_type=resource_type,
            depends_on=depends_on,
            path_base=base,
            original_file_path=Path(f"models/{name}.sql"),
            tags=tags,
            config={},
        )

    upstream = node("up", DbtResourceType.MODEL, [], [])
    tagged = node("m", DbtResourceType.MODEL, [upstream.unique_id], ["a"])
    other = node("other", DbtResourceType.MODEL, [upstream.unique_id], ["b"])
    shared_test = node("t", DbtResourceType.TEST, [tagged.unique_id, other.unique_id], [])
    return base, {n.unique_id: n for n in (upstream, tagged, other, shared_test)}


@pytest.mark.parametrize("exclude", [[], ["tag:zzz"], ["tag:b"]])
def test_select_nodes_exclude_does_not_change_what_select_sees(exclude):
    """`exclude` must not change which nodes `select` sees."""
    base, nodes = _multi_parent_test_graph()
    selected = select_nodes(project_dir=base, nodes=nodes, select=["+tag:a"], exclude=exclude)
    assert sorted(selected) == ["model.p.m", "model.p.up"]


def test_select_node_by_child_and_precursors_partial_tree():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+parent"])
    expected = [another_grandparent_node.unique_id, grandparent_node.unique_id, parent_node.unique_id]
    assert sorted(selected.keys()) == expected


def test_select_node_by_precursors_with_orphaned_node():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+orphaned"])
    expected = [orphaned_node.unique_id]
    assert list(selected.keys()) == expected


def test_select_nodes_by_child_and_first_degree_precursors():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["1+child"])
    expected = [
        child_node.unique_id,
        parent_node.unique_id,
    ]
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_child_and_second_degree_precursors():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["2+child"])
    expected = [
        another_grandparent_node.unique_id,
        child_node.unique_id,
        grandparent_node.unique_id,
        parent_node.unique_id,
    ]
    assert sorted(selected.keys()) == expected


def test_select_node_by_exact_node_name():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["child"])
    expected = [child_node.unique_id]
    assert list(selected.keys()) == expected


def test_select_node_by_child_and_precursors_no_node():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+modelDoesntExist"])
    expected = []
    assert list(selected.keys()) == expected


def test_select_nodes_by_precursors_with_external_dependency():
    """Test that the + selector handles depends_on references to nodes not in the nodes dict.

    When using dbt-loom for cross-project references, external nodes are filtered out during
    manifest loading (they have no file path). However, local nodes may still have depends_on
    entries pointing to these external nodes. The + selector should gracefully skip missing
    nodes instead of raising a KeyError.
    """
    external_upstream_id = "model.upstream_project.external_model"

    local_staging = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.local_staging",
        resource_type=DbtResourceType.MODEL,
        depends_on=[external_upstream_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/local_staging.sql"),
        tags=[],
        config={},
    )
    local_marts = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.local_marts",
        resource_type=DbtResourceType.MODEL,
        depends_on=[local_staging.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/local_marts.sql"),
        tags=[],
        config={},
    )

    nodes_with_external_dep = {
        local_staging.unique_id: local_staging,
        local_marts.unique_id: local_marts,
    }

    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes_with_external_dep, select=["+local_marts"])
    assert local_marts.unique_id in selected
    assert local_staging.unique_id in selected
    assert external_upstream_id not in selected


def test_select_node_by_descendants():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["grandparent+"])
    expected = [
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
        "model.dbt-proj.public.sibling3",
        "model.dbt-proj.sibling1",
        "model.dbt-proj.sibling2",
    ]
    assert sorted(selected.keys()) == expected


def test_select_node_by_descendants_depth_first_degree():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["grandparent+1"])
    expected = [
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
    ]
    assert sorted(selected.keys()) == expected


def test_select_node_by_descendants_union():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["grandparent+1", "parent+1"])
    expected = [
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
        "model.dbt-proj.public.sibling3",
        "model.dbt-proj.sibling1",
        "model.dbt-proj.sibling2",
    ]
    assert sorted(selected.keys()) == expected


def test_select_node_by_descendants_intersection():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["grandparent+1,parent+1"])
    expected = [
        "model.dbt-proj.parent",
    ]
    assert sorted(selected.keys()) == expected


def test_select_node_by_descendants_intersection_with_tag():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["parent+1,tag:has_child"])
    expected = [
        "model.dbt-proj.parent",
    ]
    assert sorted(selected.keys()) == expected


def test_select_node_by_descendants_and_tag_union():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["child", "tag:has_child"])
    expected = [
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
    ]
    assert sorted(selected.keys()) == expected


def test_exclude_by_graph_selector():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["+parent"])
    expected = [
        "model.dbt-proj.child",
        "model.dbt-proj.orphaned",
        "model.dbt-proj.public.sibling3",
        "model.dbt-proj.sibling1",
        "model.dbt-proj.sibling2",
    ]
    assert sorted(selected.keys()) == expected


def test_exclude_by_union_graph_selector_and_tag():
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["+parent", "tag:deprecated"])
    expected = [
        "model.dbt-proj.child",
        "model.dbt-proj.orphaned",
    ]
    assert sorted(selected.keys()) == expected


def test_node_without_depends_on_with_tag_selector_should_not_raise_exception():
    standalone_test_node = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.standalone",
        resource_type=DbtResourceType.TEST,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("tests/generic/builtin.sql"),
        tags=[],
        config={},
    )
    nodes = {standalone_test_node.unique_id: standalone_test_node}
    assert not select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["tag:some-tag"])


def test_should_include_node_without_depends_on(selector_config):
    node = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.standalone",
        resource_type=DbtResourceType.TEST,
        depends_on=None,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("tests/generic/builtin.sql"),
        tags=[],
        config={},
    )
    selector = NodeSelector({}, selector_config)
    selector._should_include_node(node.unique_id, node)


@pytest.mark.parametrize(
    "select_statement, expected",
    [
        (
            ["+path:gen2/models"],
            [
                "model.dbt-proj.another_grandparent_node",
                "model.dbt-proj.grandparent",
                "model.dbt-proj.parent",
            ],
        ),
        (
            ["path:gen2/models+"],
            [
                "model.dbt-proj.child",
                "model.dbt-proj.parent",
                "model.dbt-proj.public.sibling3",
                "model.dbt-proj.sibling1",
                "model.dbt-proj.sibling2",
            ],
        ),
        (
            ["gen2/models+"],
            [
                "model.dbt-proj.child",
                "model.dbt-proj.parent",
                "model.dbt-proj.public.sibling3",
                "model.dbt-proj.sibling1",
                "model.dbt-proj.sibling2",
            ],
        ),
        (
            ["+gen2/models"],
            [
                "model.dbt-proj.another_grandparent_node",
                "model.dbt-proj.grandparent",
                "model.dbt-proj.parent",
            ],
        ),
        (
            ["1+tag:deprecated"],
            [
                "model.dbt-proj.parent",
                "model.dbt-proj.public.sibling3",
                "model.dbt-proj.sibling1",
                "model.dbt-proj.sibling2",
            ],
        ),
        (
            ["1+config.tags:deprecated"],
            [
                "model.dbt-proj.parent",
                "model.dbt-proj.public.sibling3",
                "model.dbt-proj.sibling1",
                "model.dbt-proj.sibling2",
            ],
        ),
        (
            ["config.materialized:table+"],
            [
                "model.dbt-proj.child",
                "model.dbt-proj.public.sibling3",
                "model.dbt-proj.sibling1",
                "model.dbt-proj.sibling2",
            ],
        ),
    ],
)
def test_select_using_graph_operators(select_statement, expected):
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=select_statement)
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_at_operator():
    """Test basic @ operator selecting node, descendants and ancestors of all"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["@parent"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
        "model.dbt-proj.public.sibling3",
        "model.dbt-proj.sibling1",
        "model.dbt-proj.sibling2",
    ]
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_at_operator_leaf_node():
    """Test @ operator on a leaf node (no descendants)"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["@child"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
    ]
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_at_operator_root_node():
    """Test @ operator on a root node (no ancestors)"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["@grandparent"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
        "model.dbt-proj.public.sibling3",
        "model.dbt-proj.sibling1",
        "model.dbt-proj.sibling2",
    ]
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_at_operator_union():
    """Test @ operator union with another selector"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["@child", "tag:has_child"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
    ]
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_at_operator_with_path():
    """Test @ operator with a path"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["@gen2/models"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
        "model.dbt-proj.public.sibling3",
        "model.dbt-proj.sibling1",
        "model.dbt-proj.sibling2",
    ]
    assert sorted(selected.keys()) == expected


@pytest.mark.parametrize("selector", ["@tag:test", "@config.tags:test", "@path:gen3/models/sibling1.sql"])
def test_at_operator_with_method(selector):
    """Test @ operator before a method, as in a YAML selector with ``childrens_parents: true``"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=[selector])
    assert sorted(node.name for node in selected.values()) == [
        "another_grandparent_node",
        "grandparent",
        "parent",
        "sibling1",
    ]

    remaining = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=[selector])
    assert remaining == {id_: node for id_, node in sample_nodes.items() if id_ not in selected}


@pytest.mark.parametrize(
    "selector, expected",
    [
        ("@config.meta.owner:team/data", ["a", "b", "c"]),
        ("config.meta.owner:team/data+", ["b", "c"]),
        ("+config.meta.owner:team/data", ["a", "b"]),
    ],
)
def test_graph_operator_with_slash_in_method_value(selector, expected):
    """A ``/`` in the value of a method other than ``path`` does not turn the selector into a path"""
    nodes = {
        name: DbtNode(
            unique_id=name,
            resource_type=DbtResourceType.MODEL,
            depends_on=depends_on,
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path(f"models/{name}.sql"),
            config={"meta": meta},
        )
        for name, depends_on, meta in [("a", [], {}), ("b", ["a"], {"owner": "team/data"}), ("c", ["b"], {})]
    }
    assert sorted(select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=[selector])) == expected


def test_select_nodes_by_at_operator_nonexistent_node():
    """Test @ operator with a node that doesn't exist"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["@nonexistent"])
    expected = []
    assert sorted(selected.keys()) == expected


def test_exclude_with_at_operator():
    """Test excluding nodes selected by @ operator"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["@parent"])
    expected = ["model.dbt-proj.orphaned"]
    assert sorted(selected.keys()) == expected


def test_select_nodes_with_period():
    """Test @ operator with a node that doesn't exist"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["public.sibling3"])
    expected = ["model.dbt-proj.public.sibling3"]
    assert sorted(selected.keys()) == expected


def test_exclude_nodes_with_period():
    """Test @ operator with a node that doesn't exist"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["public.sibling3"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.child",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.orphaned",
        "model.dbt-proj.parent",
        "model.dbt-proj.sibling1",
        "model.dbt-proj.sibling2",
    ]
    assert sorted(selected.keys()) == expected


def test_select_nodes_with_period_by_graph():
    """Test @ operator with a node that doesn't exist"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["+public.sibling3"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
        "model.dbt-proj.public.sibling3",
    ]
    assert sorted(selected.keys()) == expected


def test_exclude_nodes_with_period_by_graph():
    """Test @ operator with a node that doesn't exist"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["+public.sibling3"])
    expected = ["model.dbt-proj.child", "model.dbt-proj.orphaned", "model.dbt-proj.sibling1", "model.dbt-proj.sibling2"]
    assert sorted(selected.keys()) == expected


def test_select_nodes_with_period_with_at_operator():
    """Test @ operator with a node that doesn't exist"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["@public.sibling3"])
    expected = [
        "model.dbt-proj.another_grandparent_node",
        "model.dbt-proj.grandparent",
        "model.dbt-proj.parent",
        "model.dbt-proj.public.sibling3",
    ]
    assert sorted(selected.keys()) == expected


def test_exclude_nodes_with_period_with_at_operator():
    """Test @ operator with a node that doesn't exist"""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["@public.sibling3"])
    expected = ["model.dbt-proj.child", "model.dbt-proj.orphaned", "model.dbt-proj.sibling1", "model.dbt-proj.sibling2"]
    assert sorted(selected.keys()) == expected


def test_select_nodes_by_resource_type_source():
    """
    Test that 'resource_type:source' picks up only nodes with resource_type == SOURCE,
    excluding any models or other resource types.
    """
    local_nodes = dict(sample_nodes)
    source_node = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.{SAMPLE_PROJ_PATH.stem}.my_source.my_table",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("sources/my_source.yml"),
        tags=[],
        config={},
    )

    local_nodes[source_node.unique_id] = source_node
    model_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.model_from_source",
        resource_type=DbtResourceType.MODEL,
        depends_on=[source_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/model_from_source.sql"),
        tags=["depends_on_source"],
        config={"materialized": "table", "tags": ["depends_on_source"]},
    )

    local_nodes[model_node.unique_id] = model_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["resource_type:source"],
    )
    expected = {
        source_node.unique_id: source_node,
    }
    assert selected == expected


def test_select_nodes_by_resource_type_semantic_metric_view():
    """
    Test that 'resource_type:semantic_metric_view' picks up only nodes with resource_type == SEMANTIC_METRIC_VIEW,
    and that 'resource_type:model' no longer matches them (they are reclassified out of MODEL upstream,
    in cosmos.dbt.graph._classify_resource_type).
    """
    local_nodes = dict(sample_nodes)
    semantic_metric_view_node = DbtNode(
        unique_id=f"{DbtResourceType.SEMANTIC_METRIC_VIEW.value}.{SAMPLE_PROJ_PATH.stem}.my_metric_view",
        resource_type=DbtResourceType.SEMANTIC_METRIC_VIEW,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/my_metric_view.sql"),
        tags=[],
        config={"materialized": "metric_view"},
    )

    local_nodes[semantic_metric_view_node.unique_id] = semantic_metric_view_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["resource_type:semantic_metric_view"],
    )
    assert selected == {semantic_metric_view_node.unique_id: semantic_metric_view_node}

    not_selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["resource_type:model"],
    )
    assert semantic_metric_view_node.unique_id not in not_selected


def test_select_nodes_by_exclude_resource_type_model():
    """
    Test that 'exclude_resource_type:model' picks up only nodes with resource_type != MODEL,
    including any resources except models.
    """
    local_nodes = dict(sample_nodes)
    source_node = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.{SAMPLE_PROJ_PATH.stem}.my_source.my_table",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("sources/my_source.yml"),
        tags=[],
        config={},
    )

    local_nodes[source_node.unique_id] = source_node
    model_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.model_from_source",
        resource_type=DbtResourceType.MODEL,
        depends_on=[source_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/model_from_source.sql"),
        tags=["depends_on_source"],
        config={"materialized": "table", "tags": ["depends_on_source"]},
    )

    local_nodes[model_node.unique_id] = model_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["exclude_resource_type:model"],
    )

    assert source_node.unique_id in selected
    assert model_node.unique_id not in selected
    for model_id in sample_nodes.keys():
        assert model_id not in selected


def test_select_nodes_by_source_name():
    """
    Test selecting a single source node by exact name 'source:my_source.my_table'.
    The code in _should_include_node requires node.resource_type == SOURCE
    AND node.name == "my_source.my_table".
    """
    local_nodes = dict(sample_nodes)
    source_node = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.{SAMPLE_PROJ_PATH.stem}.my_source.my_table",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("sources/my_source.yml"),
        tags=[],
        config={},
    )

    local_nodes[source_node.unique_id] = source_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["source:my_source.my_table"],
    )
    expected = {source_node.unique_id: source_node}
    assert selected == expected


_marts_customers = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.customers",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("models/marts/core/customers.sql"),
    tags=[],
    config={},
)
# Defined in models/marts/schema.yml, one folder above the model.
_marts_customers_tests = [
    DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.{name}_customers_id",
        resource_type=DbtResourceType.TEST,
        depends_on=[_marts_customers.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/marts/schema.yml"),
        tags=[],
        config={},
    )
    for name in ("not_null", "unique")
]


@pytest.mark.parametrize("model_first", [True, False], ids=["model_first", "tests_first"])
def test_select_nodes_by_path_keeps_schema_yml_tests_regardless_of_order(model_first):
    ordered = (
        [_marts_customers, *_marts_customers_tests] if model_first else [*_marts_customers_tests, _marts_customers]
    )
    nodes = {node.unique_id: node for node in ordered}

    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["path:models/marts/core"])

    assert set(selected) == set(nodes)


_staging_orders = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.stg_orders",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("models/staging/stg_orders.sql"),
    tags=[],
    config={},
)


@pytest.mark.parametrize(
    "depends_on, yaml_file",
    [
        ([_staging_orders.unique_id, _marts_customers.unique_id], "models/staging/schema.yml"),
        ([_marts_customers.unique_id], "models/marts/_marts__models.yml"),
        ([_marts_customers.unique_id], "models/marts/schema.yml"),
        (["model.other_project.not_loaded", _marts_customers.unique_id], "models/marts/schema.yml"),
    ],
    ids=["relationships_test", "file_not_named_schema_yml", "schema_yml", "parent_not_in_nodes"],
)
def test_select_nodes_by_path_selects_tests_through_any_parent(depends_on, yaml_file):
    test_node = DbtNode(
        unique_id=f"{DbtResourceType.TEST.value}.{SAMPLE_PROJ_PATH.stem}.some_test",
        resource_type=DbtResourceType.TEST,
        depends_on=depends_on,
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path(yaml_file),
        tags=[],
        config={},
    )
    nodes = {node.unique_id: node for node in [_marts_customers, _staging_orders, test_node]}

    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["path:models/marts/core,resource_type:test"]
    )

    assert set(selected) == {test_node.unique_id}


def test_select_nodes_exclude_path_and_resource_type_test_excludes_schema_yml_tests():
    nodes = {node.unique_id: node for node in [_marts_customers, *_marts_customers_tests, _staging_orders]}

    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=nodes, exclude=["path:models/marts/core,resource_type:test"]
    )

    assert set(selected) == {_marts_customers.unique_id, _staging_orders.unique_id}


def test_select_nodes_by_exposure_name():
    """
    Test selecting a single exposure node by exact name 'exposure:exposure_name'.
    The code in _should_include_node requires node.resource_type == EXPOSURE
    AND node.name == "exposure_name".
    """
    local_nodes = dict(sample_nodes)
    exposure_node = DbtNode(
        unique_id=f"{DbtResourceType.EXPOSURE.value}.{SAMPLE_PROJ_PATH.stem}.exposure_name",
        resource_type=DbtResourceType.EXPOSURE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("exposures/my_exposure.yml"),
        tags=[],
        config={},
    )

    local_nodes[exposure_node.unique_id] = exposure_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["exposure:exposure_name"],
    )
    expected = {exposure_node.unique_id: exposure_node}
    assert selected == expected


def test_select_nodes_by_select_package():
    """
    Test selecting nodes by package name using 'package:package_name'.
    Used when loading from manifest to include only nodes from a given package.
    """
    local_nodes = dict(sample_nodes)
    # Add nodes from dbt_artifacts package (package_name is set when loading from manifest)
    artifact_node_1 = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.dbt_artifacts.artifact_model_1",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("dbt_packages/dbt_artifacts/models/artifact_model_1.sql"),
        tags=[],
        config={},
        package_name="dbt_artifacts",
    )
    artifact_node_2 = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.dbt_artifacts.artifact_model_2",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("dbt_packages/dbt_artifacts/models/artifact_model_2.sql"),
        tags=[],
        config={},
        package_name="dbt_artifacts",
    )
    local_nodes[artifact_node_1.unique_id] = artifact_node_1
    local_nodes[artifact_node_2.unique_id] = artifact_node_2

    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["package:dbt_artifacts"],
    )
    expected = {artifact_node_1.unique_id: artifact_node_1, artifact_node_2.unique_id: artifact_node_2}
    assert selected == expected


def test_select_nodes_by_exclude_package():
    """
    Test excluding nodes by package name using 'package:package_name'.
    This fixes manifest load mode not respecting exclude for packages (e.g. dbt_artifacts).
    """
    local_nodes = dict(sample_nodes)
    # Add nodes from dbt_artifacts package
    artifact_node_1 = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.dbt_artifacts.artifact_model_1",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("dbt_packages/dbt_artifacts/models/artifact_model_1.sql"),
        tags=[],
        config={},
        package_name="dbt_artifacts",
    )
    local_nodes[artifact_node_1.unique_id] = artifact_node_1

    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        exclude=["package:dbt_artifacts"],
    )
    # All original sample_nodes remain; artifact nodes are excluded
    assert artifact_node_1.unique_id not in selected
    assert set(selected.keys()) == set(sample_nodes.keys())


def test_select_nodes_by_package_plus_descendants():
    """package:name+ selects all nodes in that package and their descendants (e.g. project models that use them)."""
    pkg_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.dbt_utils.uppercase",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("dbt_packages/dbt_utils/macros/uppercase.sql"),
        tags=[],
        config={},
        package_name="dbt_utils",
    )
    # Project model that depends on the package macro/model
    downstream = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.uses_utils",
        resource_type=DbtResourceType.MODEL,
        depends_on=[pkg_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/uses_utils.sql"),
        tags=[],
        config={},
    )
    local_nodes = {pkg_node.unique_id: pkg_node, downstream.unique_id: downstream}
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["package:dbt_utils+"],
    )
    assert selected.keys() == {pkg_node.unique_id, downstream.unique_id}


def test_select_nodes_raises_on_empty_package_selector():
    """Empty package: (e.g. select=['package:']) would match all nodes with package_name None; we raise instead."""
    with pytest.raises(CosmosValueError) as err_info:
        select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["package:"])
    assert "package: selector requires a non-empty package name" in err_info.value.args[0]

    with pytest.raises(CosmosValueError) as err_info:
        select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["package:"])
    assert "package: selector requires a non-empty package name" in err_info.value.args[0]


def test_select_nodes_by_exclude_bare_package_name():
    """
    Bare package name (no 'package:' prefix) is equivalent to 'package:name', matching dbt behavior.
    So exclude=['dbt_artifacts'] works the same as exclude=['package:dbt_artifacts'].
    """
    local_nodes = dict(sample_nodes)
    artifact_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.dbt_artifacts.artifact_model_1",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("dbt_packages/dbt_artifacts/models/artifact_model_1.sql"),
        tags=[],
        config={},
        package_name="dbt_artifacts",
    )
    local_nodes[artifact_node.unique_id] = artifact_node

    selected_bare = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        exclude=["dbt_artifacts"],
    )
    selected_explicit = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        exclude=["package:dbt_artifacts"],
    )
    assert artifact_node.unique_id not in selected_bare
    assert artifact_node.unique_id not in selected_explicit
    assert set(selected_bare.keys()) == set(selected_explicit.keys()) == set(sample_nodes.keys())


def test_select_nodes_by_bare_folder_name():
    """
    Bare identifier as folder name (path segment) matches nodes under that folder.
    Ensures select=['folder_a'] / exclude=['folder_a'] work with manifest load mode.
    """
    # gen1 contains grandparent, another_grandparent; gen3 contains child, sibling1, sibling2, sibling3, orphaned
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=sample_nodes,
        select=["gen1"],
    )
    assert set(selected.keys()) == {grandparent_node.unique_id, another_grandparent_node.unique_id}


def test_exclude_nodes_by_bare_folder_name():
    """Exclude by folder name (path segment) excludes all nodes under that folder."""
    excluded = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=sample_nodes,
        exclude=["gen3"],
    )
    gen3_ids = {
        child_node.unique_id,
        sibling1_node.unique_id,
        sibling2_node.unique_id,
        sibling3_node.unique_id,
        orphaned_node.unique_id,
    }
    assert gen3_ids.isdisjoint(excluded.keys())
    assert grandparent_node.unique_id in excluded
    assert parent_node.unique_id in excluded


def test_select_nodes_by_bare_folder_name_with_descendants():
    """Bare folder name + graph operator ('gen1+') resolves the folder's nodes and their descendants (BOSS-615)."""
    # gen1 roots (grandparent, another_grandparent) -> parent (gen2) -> child/sibling1/2/3 (gen3). orphaned is separate.
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["gen1+"])
    expected = {
        grandparent_node.unique_id,
        another_grandparent_node.unique_id,
        parent_node.unique_id,
        child_node.unique_id,
        sibling1_node.unique_id,
        sibling2_node.unique_id,
        sibling3_node.unique_id,
    }
    assert set(selected.keys()) == expected
    # The graph operator must expand beyond the bare folder match, which is only the two gen1 nodes.
    bare = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, select=["gen1"])
    assert set(bare.keys()) < set(selected.keys())


def test_exclude_nodes_by_bare_folder_name_with_descendants():
    """Exclude by bare folder + operator ('gen1+') removes the folder's nodes and descendants, leaving only orphaned."""
    remaining = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=sample_nodes, exclude=["gen1+"])
    assert set(remaining.keys()) == {orphaned_node.unique_id}


def test_select_nodes_by_bare_package_name_with_descendants():
    """Bare package name + operator ('dbt_utils+') resolves like 'package:dbt_utils+' (BOSS-615)."""
    pkg_node = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.dbt_utils.uppercase",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("dbt_packages/dbt_utils/macros/uppercase.sql"),
        tags=[],
        config={},
        package_name="dbt_utils",
    )
    downstream = DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.uses_utils",
        resource_type=DbtResourceType.MODEL,
        depends_on=[pkg_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/uses_utils.sql"),
        tags=[],
        config={},
    )
    local_nodes = {pkg_node.unique_id: pkg_node, downstream.unique_id: downstream}
    selected_bare = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=local_nodes, select=["dbt_utils+"])
    selected_explicit = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=local_nodes, select=["package:dbt_utils+"])
    assert selected_bare.keys() == selected_explicit.keys() == {pkg_node.unique_id, downstream.unique_id}


def _fqn_node(name, folder, deps=()):
    """A manifest-style model node carrying an fqn (package, folder segments, name), as dbt records it."""
    fqn = ["proj", folder, name] if folder else ["proj", name]
    return DbtNode(
        unique_id=f"{DbtResourceType.MODEL.value}.proj.{name}",
        resource_type=DbtResourceType.MODEL,
        depends_on=[f"{DbtResourceType.MODEL.value}.proj.{d}" for d in deps],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path(f"models/{folder}/{name}.sql" if folder else f"models/{name}.sql"),
        tags=[],
        config={},
        package_name="proj",
        fqn=fqn,
    )


def test_graph_operator_bare_root_unions_node_name_and_folder():
    """A bare root that is both a node name and a folder name resolves to both, plus descendants (BOSS-615).

    Mirrors dbt: model 'shared' (models/misc) and folder models/shared/ (alpha, beta) both match 'shared',
    so 'shared+' expands from every one of them.
    """
    # 'shared' is a model in models/misc. 'shared' is also a folder holding alpha and beta. 'down' uses the model.
    nodes = {
        n.unique_id: n
        for n in [
            _fqn_node("shared", "misc"),
            _fqn_node("alpha", "shared"),
            _fqn_node("beta", "shared", deps=["alpha"]),
            _fqn_node("down", "", deps=["shared"]),
        ]
    }
    without_operator = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["shared"])
    with_descendants = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["shared+"])
    resource_names = lambda selected: {uid.split(".")[-1] for uid in selected}
    assert resource_names(without_operator) == {"shared", "alpha", "beta"}
    assert resource_names(with_descendants) == {"shared", "alpha", "beta", "down"}


def test_bare_root_resolves_via_fqn_not_absolute_path():
    """Bare roots resolve against the node's fqn, so the model-paths root and filesystem ancestors do not match.

    dbt never selects on the 'models' directory or an absolute path segment. The package name (fqn root) does.
    """
    nodes = {n.unique_id: n for n in [_fqn_node("alpha", "staging"), _fqn_node("beta", "staging", deps=["alpha"])]}
    # 'models' is the model-paths root and is stripped from the fqn, so it matches nothing (matching dbt).
    assert select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["models+"]) == {}
    # The package name is the fqn root, so it matches every node.
    assert set(select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["proj"]).keys()) == set(nodes.keys())


def test_bare_root_uses_dbt_fqn_prefix_semantics():
    """Bare roots follow dbt's fqn selector: the leaf name or an ordered fqn prefix, not a middle folder.

    Verified against `dbt ls` for models/marts/core/dim_users.sql: `core` (a middle segment) selects
    nothing, while `marts`, `marts.core`, and `dim_users` all select the model.
    """
    dim_users = DbtNode(
        unique_id="model.proj.dim_users",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/marts/core/dim_users.sql"),
        tags=[],
        config={},
        package_name="proj",
        fqn=["proj", "marts", "core", "dim_users"],
    )
    nodes = {dim_users.unique_id: dim_users}
    selected = lambda token: set(select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=[token]).keys())
    assert selected("core") == set()  # middle folder segment is not an fqn prefix, so no match (like dbt)
    assert selected("marts") == {dim_users.unique_id}  # top folder is an fqn prefix
    assert selected("marts.core") == {dim_users.unique_id}  # dotted fqn prefix
    assert selected("dim_users") == {dim_users.unique_id}  # leaf model name at any depth


def test_bare_dotted_root_does_not_match_underscore_model_name():
    """A dotted selector is an fqn prefix, not the underscore task name.

    Verified against `dbt ls`: `marts.core` selects only the nested model, never a model literally
    named ``marts_core`` (fqn ["proj", "marts_core"]).
    """
    nested = DbtNode(
        unique_id="model.proj.dim_users",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/marts/core/dim_users.sql"),
        tags=[],
        config={},
        package_name="proj",
        fqn=["proj", "marts", "core", "dim_users"],
    )
    underscore_named = DbtNode(
        unique_id="model.proj.marts_core",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/marts_core.sql"),
        tags=[],
        config={},
        package_name="proj",
        fqn=["proj", "marts_core"],
    )
    nodes = {nested.unique_id: nested, underscore_named.unique_id: underscore_named}
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["marts.core"])
    assert set(selected.keys()) == {nested.unique_id}


def test_bare_identifier_matches_versioned_model_name():
    """Bare select/exclude must still match a versioned model by its patched task name (BOSS-615 regression).

    dbt keeps a versioned model's version as a separate trailing fqn element
    (e.g. ["proj", "customers", "v1"]), never joined into "customers_v1". A bare
    identifier lookup that only checks `identifier in node.fqn` therefore never
    matches the model's actual (dot-to-underscore patched) task name, silently
    breaking both `select=["customers_v1"]` and `exclude=["customers_v1"]`.
    """
    versioned = DbtNode(
        unique_id="model.proj.customers.v1",
        resource_type=DbtResourceType.MODEL,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/customers.sql"),
        tags=[],
        config={},
        package_name="proj",
        fqn=["proj", "customers", "v1"],
    )
    other = _fqn_node("orders", "")
    nodes = {n.unique_id: n for n in [versioned, other]}

    assert versioned.name == "customers_v1"  # sanity check on the patched task name

    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["customers_v1"])
    assert set(selected.keys()) == {versioned.unique_id}

    excluded = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, exclude=["customers_v1"])
    assert set(excluded.keys()) == {other.unique_id}


def _nodes_with_a_source_in_the_selected_folder():
    """
    A project like jaffle_shop: models/staging holds stg_orders and the YAML file of the ``raw`` source, so dbt records
    the source's fqn as proj.staging.raw.raw_orders. orders_from_source (models/extra) reads that source and a seed
    that has the same name as the source table.
    """

    def node(unique_id, resource_type, fqn, path, deps=()):
        return DbtNode(
            unique_id=unique_id,
            resource_type=resource_type,
            depends_on=list(deps),
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path(path),
            tags=[],
            config={},
            package_name="proj",
            fqn=fqn,
        )

    nodes = [
        node(
            "model.proj.stg_orders",
            DbtResourceType.MODEL,
            ["proj", "staging", "stg_orders"],
            "models/staging/stg_orders.sql",
        ),
        node(
            "source.proj.raw.raw_orders",
            DbtResourceType.SOURCE,
            ["proj", "staging", "raw", "raw_orders"],
            "models/staging/sources.yml",
        ),
        node("seed.proj.raw_orders", DbtResourceType.SEED, ["proj", "raw_orders"], "seeds/raw_orders.csv"),
        node(
            "model.proj.orders",
            DbtResourceType.MODEL,
            ["proj", "marts", "orders"],
            "models/marts/orders.sql",
            deps=["model.proj.stg_orders"],
        ),
        node(
            "model.proj.orders_from_source",
            DbtResourceType.MODEL,
            ["proj", "extra", "orders_from_source"],
            "models/extra/orders_from_source.sql",
            deps=["source.proj.raw.raw_orders", "seed.proj.raw_orders"],
        ),
        node(
            "exposure.proj.weekly_metrics",
            DbtResourceType.EXPOSURE,
            ["proj", "weekly_metrics"],
            "models/exposures.yml",
            deps=["model.proj.orders"],
        ),
    ]
    return {n.unique_id: n for n in nodes}


def test_bare_folder_name_does_not_select_sources_or_their_children():
    """Like dbt, ``staging`` selects the models in the folder, not the source whose YAML file is there (and so not the
    models that only read that source). Checked with `dbt ls` on dbt 1.10 and dbt-oss 2.0."""
    nodes = _nodes_with_a_source_in_the_selected_folder()
    select = lambda token: set(select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=[token]).keys())

    assert select("staging") == {"model.proj.stg_orders"}

    with_descendants = select("staging+")
    assert {"model.proj.stg_orders", "model.proj.orders"} <= with_descendants
    assert "source.proj.raw.raw_orders" not in with_descendants
    assert "model.proj.orders_from_source" not in with_descendants


def test_bare_name_shared_by_a_seed_and_a_source_table_selects_only_the_seed():
    nodes = _nodes_with_a_source_in_the_selected_folder()

    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=["raw_orders"])

    assert set(selected.keys()) == {"seed.proj.raw_orders"}


def test_fqn_selectors_do_not_select_sources():
    """The ``fqn:`` method skips sources, alone and inside an intersection with a bare folder or ``resource_type:source``."""
    nodes = _nodes_with_a_source_in_the_selected_folder()
    select = lambda token: select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=[token])

    assert select("fqn:proj.staging.raw.raw_orders") == {}
    assert select("fqn:proj.staging.raw.raw_orders+") == {}
    assert select("fqn:proj.staging.raw.raw_orders,resource_type:source") == {}
    assert select("resource_type:source,staging") == {}


def test_sources_and_exposures_are_still_selected_the_dbt_way():
    """Guards for the sources fix: ``source:`` and graph ancestry still reach a source, and a bare exposure name matches."""
    nodes = _nodes_with_a_source_in_the_selected_folder()
    select = lambda token: set(select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=nodes, select=[token]).keys())

    assert select("source:raw.raw_orders") == {"source.proj.raw.raw_orders"}
    assert {"source.proj.raw.raw_orders", "seed.proj.raw_orders", "model.proj.orders_from_source"} <= select(
        "+orders_from_source"
    )
    assert select("weekly_metrics") == {"exposure.proj.weekly_metrics"}


def _nodes_with_two_sources() -> dict[str, DbtNode]:
    def source(name: str, table: str) -> DbtNode:
        return DbtNode(
            unique_id=f"source.proj.{name}.{table}",
            resource_type=DbtResourceType.SOURCE,
            depends_on=[],
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path(f"models/{name}.yml"),
            package_name="proj",
        )

    def model(name: str, parent: str) -> DbtNode:
        return DbtNode(
            unique_id=f"model.proj.{name}",
            resource_type=DbtResourceType.MODEL,
            depends_on=[parent],
            path_base=SAMPLE_PROJ_PATH,
            original_file_path=Path(f"models/{name}.sql"),
            package_name="proj",
        )

    nodes = [
        source("raw", "orders"),
        source("raw", "customers"),
        source("events", "clicks"),
        model("stg_orders", "source.proj.raw.orders"),
        model("stg_clicks", "source.proj.events.clicks"),
    ]
    return {node.unique_id: node for node in nodes}


@pytest.mark.parametrize(
    "select,exclude,expected",
    [
        (["source:raw"], [], {"source.proj.raw.orders", "source.proj.raw.customers"}),
        (["source:raw+"], [], {"source.proj.raw.orders", "source.proj.raw.customers", "model.proj.stg_orders"}),
        (["source:raw.*"], [], {"source.proj.raw.orders", "source.proj.raw.customers"}),
        (["source:raw.ord*"], [], {"source.proj.raw.orders"}),
        (["source:*"], [], {"source.proj.raw.orders", "source.proj.raw.customers", "source.proj.events.clicks"}),
        (["source:proj.raw.orders"], [], {"source.proj.raw.orders"}),
        (["source:other_package.raw.orders"], [], set()),
        ([], ["source:raw+"], {"source.proj.events.clicks", "model.proj.stg_clicks"}),
        ([], ["source:raw"], {"source.proj.events.clicks", "model.proj.stg_orders", "model.proj.stg_clicks"}),
    ],
)
def test_source_selector_matches_dbt_source_method(select, exclude, expected):
    """``source:`` follows dbt: a bare source name selects all its tables, and package prefixes and ``*`` work."""
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=_nodes_with_two_sources(), select=select, exclude=exclude
    )

    assert set(selected) == expected


@pytest.mark.parametrize("selector", ["source:proj.raw.orders.extra", "source:proj.raw.orders.extra+"])
def test_source_selector_with_more_than_three_parts_selects_nothing_and_warns_once(selector, caplog):
    """dbt rejects a ``source:`` value with more than three parts. Cosmos selects nothing and says why, once."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=_nodes_with_two_sources(), select=[selector])

    assert selected == {}
    invalid = [message for message in caplog.messages if message.startswith("Invalid source selector value")]
    assert invalid == [
        "Invalid source selector value proj.raw.orders.extra selects nothing. Sources must be of the form "
        "<source_name>, <source_name>.<table_name> or <package_name>.<source_name>.<table_name>."
    ]


def test_select_exposure_nodes_by_graph_ancestry():
    """
    Test selecting an exposure node and its directs ancestors using the syntax '+exposure:exposure_name'.
    """

    local_nodes = dict(sample_nodes)
    exposure_node = DbtNode(
        unique_id=f"{DbtResourceType.EXPOSURE.value}.{SAMPLE_PROJ_PATH.stem}.exposure_name",
        resource_type=DbtResourceType.EXPOSURE,
        depends_on=[parent_node.unique_id],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("exposures/my_exposure.yml"),
        tags=[],
        config={},
    )

    local_nodes[exposure_node.unique_id] = exposure_node
    selected = select_nodes(
        project_dir=SAMPLE_PROJ_PATH,
        nodes=local_nodes,
        select=["+exposure:exposure_name"],
    )
    expected = {
        exposure_node.unique_id: exposure_node,
        parent_node.unique_id: parent_node,
        grandparent_node.unique_id: grandparent_node,
        another_grandparent_node.unique_id: another_grandparent_node,
    }
    assert selected == expected


def test_exclude_nodes_by_resource_type_seed():
    """
    Test excluding any seed node via 'resource_type:seed'.
    """
    local_nodes = dict(sample_nodes)
    seed_node = DbtNode(
        unique_id=f"{DbtResourceType.SEED.value}.{SAMPLE_PROJ_PATH.stem}.my_seed",
        resource_type=DbtResourceType.SEED,
        depends_on=[],
        tags=[],
        config={},
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("seeds/seed.yml"),
    )

    local_nodes[seed_node.unique_id] = seed_node
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=local_nodes, exclude=["resource_type:seed"])
    assert seed_node.unique_id not in selected
    for model_id in sample_nodes.keys():
        assert model_id in selected


def test_exclude_nodes_by_exclude_resource_type_seed():
    """
    Test keeping any seed node via 'exclude_resource_type:seed'.
    """
    local_nodes = dict(sample_nodes)
    seed_node = DbtNode(
        unique_id=f"{DbtResourceType.SEED.value}.{SAMPLE_PROJ_PATH.stem}.my_seed",
        resource_type=DbtResourceType.SEED,
        depends_on=[],
        tags=[],
        config={},
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("models/my_seed.yml"),
    )

    local_nodes[seed_node.unique_id] = seed_node
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=local_nodes, exclude=["exclude_resource_type:seed"])
    assert seed_node.unique_id in selected
    for model_id in sample_nodes.keys():
        assert model_id not in selected


def test_source_selector():
    """
    Covers:
    1) source_selection = self.node_name[len(SOURCE_SELECTOR):]
    2) root_nodes.update(...) in that source logic
    3) __repr__ for SelectorConfig
    4) the line 'if node.resource_name not in self.config.sources: return False'
    """
    local_nodes = dict(sample_nodes)

    source_node_match = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.{SAMPLE_PROJ_PATH.stem}.my_source",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("sources/my_source.yml"),
        tags=[],
        config={},
    )
    source_node_mismatch = DbtNode(
        unique_id=f"{DbtResourceType.SOURCE.value}.{SAMPLE_PROJ_PATH.stem}.another_source",
        resource_type=DbtResourceType.SOURCE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("sources/another_source.yml"),
        tags=[],
        config={},
    )
    local_nodes[source_node_match.unique_id] = source_node_match
    local_nodes[source_node_mismatch.unique_id] = source_node_mismatch

    select_statement = ["source:my_source"]

    config = SelectorConfig(SAMPLE_PROJ_PATH, select_statement[0])

    config_repr = repr(config)
    assert "my_source" in config_repr, "Expected 'my_source' to appear in the config repr"

    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=local_nodes, select=select_statement)

    expected = {
        source_node_match.unique_id: source_node_match,
    }
    assert selected == expected, f"Expected only {source_node_match.unique_id} to match"


def test_exposure_selector():
    """
    Covers:
    1) exposure_selection = self.node_name[len(EXPOSURE_SELECTOR):]
    2) root_nodes.update(...) in that exposure logic
    3) __repr__ for SelectorConfig
    4) the line 'if node.resource_name not in self.config.exposures: return False'
    """
    local_nodes = dict(sample_nodes)

    exposure_node_match = DbtNode(
        unique_id=f"{DbtResourceType.EXPOSURE.value}.{SAMPLE_PROJ_PATH.stem}.my_exposure",
        resource_type=DbtResourceType.EXPOSURE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("exposures/my_exposure.yml"),
        tags=[],
        config={},
    )
    exposure_node_mismatch = DbtNode(
        unique_id=f"{DbtResourceType.EXPOSURE.value}.{SAMPLE_PROJ_PATH.stem}.another_exposure",
        resource_type=DbtResourceType.EXPOSURE,
        depends_on=[],
        path_base=SAMPLE_PROJ_PATH,
        original_file_path=Path("exposures/another_exposure.yml"),
        tags=[],
        config={},
    )
    local_nodes[exposure_node_match.unique_id] = exposure_node_match
    local_nodes[exposure_node_mismatch.unique_id] = exposure_node_mismatch

    select_statement = ["exposure:my_exposure"]

    config = SelectorConfig(SAMPLE_PROJ_PATH, select_statement[0])

    config_repr = repr(config)
    assert "my_exposure" in config_repr, "Expected 'my_exposure' to appear in the config repr"

    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=local_nodes, select=select_statement)

    expected = {
        exposure_node_match.unique_id: exposure_node_match,
    }
    assert selected == expected, f"Expected only {exposure_node_match.unique_id} to match"


@pytest.mark.parametrize(
    "selector_name, selector_definition, parsed_selector",
    [
        (
            "path_method",
            {"name": "path_method", "definition": {"method": "path", "value": "models/staging"}},
            {"select": ["path:models/staging"], "exclude": None},
        ),
        (
            "tag_method",
            {"name": "tag_method", "definition": {"method": "tag", "value": "nightly"}},
            {"select": ["tag:nightly"], "exclude": None},
        ),
        (
            "fqn_method",
            {"name": "fqn_method", "definition": {"method": "fqn", "value": "customers"}},
            {"select": ["fqn:customers"], "exclude": None},
        ),
        (
            "fqn_star_method",
            {"name": "fqn_star_method", "definition": {"method": "fqn", "value": "*"}},
            {"select": None, "exclude": None},
        ),
        (
            "config_method_materialized",
            {
                "name": "config_method_materialized",
                "definition": {"method": "config.materialized", "value": "incremental"},
            },
            {"select": ["config.materialized:incremental"], "exclude": None},
        ),
        (
            "config_method_schema",
            {"name": "config_method_schema", "definition": {"method": "config.schema", "value": "audit"}},
            {"select": ["config.schema:audit"], "exclude": None},
        ),
        (
            "config_method_tags",
            {"name": "config_method_tags", "definition": {"method": "config.tags", "value": "nightly"}},
            {"select": ["config.tags:nightly"], "exclude": None},
        ),
        (
            "config_method_meta",
            {"name": "config_method_meta", "definition": {"method": "config.meta.allow_pii", "value": "true"}},
            {"select": ["config.meta.allow_pii:true"], "exclude": None},
        ),
        (
            "config_method_group",
            {"name": "config_method_group", "definition": {"method": "config.group", "value": "customer_mart"}},
            {"select": ["config.group:customer_mart"], "exclude": None},
        ),
        (
            "group_method",
            {"name": "group_method", "definition": {"method": "group", "value": "customer_mart"}},
            {"select": ["group:customer_mart"], "exclude": None},
        ),
        (
            "source_method",
            {"name": "source_method", "definition": {"method": "source", "value": "raw_*"}},
            {"select": ["source:raw_*"], "exclude": None},
        ),
        (
            "exposure_method",
            {"name": "exposure_method", "definition": {"method": "exposure", "value": "daily_report"}},
            {"select": ["exposure:daily_report"], "exclude": None},
        ),
        (
            "resource_type_selector_method",
            {"name": "resource_type_selector_method", "definition": {"method": "resource_type", "value": "source"}},
            {"select": ["resource_type:source"], "exclude": None},
        ),
        (
            "exclude_resource_type_selector_method",
            {
                "name": "exclude_resource_type_selector_method",
                "definition": {"method": "exclude_resource_type", "value": "model"},
            },
            {"select": ["exclude_resource_type:model"], "exclude": None},
        ),
        (
            "intersection_method",
            {
                "name": "intersection_method",
                "definition": {
                    "intersection": [
                        {"method": "tag", "value": "nightly"},
                        {"method": "config.materialized", "value": "table"},
                    ]
                },
            },
            {"select": ["tag:nightly,config.materialized:table"], "exclude": None},
        ),
        (
            "union_method",
            {
                "name": "union_method",
                "definition": {
                    "union": [{"method": "tag", "value": "nightly"}, {"method": "config.materialized", "value": "view"}]
                },
            },
            {"select": ["tag:nightly", "config.materialized:view"], "exclude": None},
        ),
        (
            "exclude_method",
            {
                "name": "exclude_method",
                "definition": {"method": "tag", "value": "", "exclude": [{"method": "tag", "value": "deprecated"}]},
            },
            {"select": ["tag:"], "exclude": ["tag:deprecated"]},
        ),
        (
            "complex_method",
            {
                "name": "complex_method",
                "definition": {
                    "union": [
                        {"method": "tag", "value": "nightly"},
                        {"method": "path", "value": "models/staging"},
                        {"exclude": [{"method": "config.materialized", "value": "ephemeral"}]},
                    ]
                },
            },
            {"select": ["tag:nightly", "path:models/staging"], "exclude": ["config.materialized:ephemeral"]},
        ),
    ],
)
def test_valid_method_yaml_selectors(selector_name, selector_definition, parsed_selector):
    selectors = {selector_name: selector_definition}
    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    result = yaml_selectors.get_parsed(selector_name)

    assert result == parsed_selector


@pytest.mark.parametrize(
    "selector_name, selector_definition, parsed_selector",
    [
        (
            "with_parents_no_children",
            {"name": "with_parents_no_children", "definition": {"method": "tag", "value": "nightly", "parents": True}},
            {"select": ["+tag:nightly"], "exclude": None},
        ),
        (
            "with_children_no_parents",
            {"name": "with_children_no_parents", "definition": {"method": "tag", "value": "nightly", "children": True}},
            {"select": ["tag:nightly+"], "exclude": None},
        ),
        (
            "with_parents_and_children",
            {
                "name": "with_parents_and_children",
                "definition": {"method": "tag", "value": "nightly", "parents": True, "children": True},
            },
            {"select": ["+tag:nightly+"], "exclude": None},
        ),
        (
            "with_parents_depth",
            {
                "name": "with_parents_depth",
                "definition": {"method": "tag", "value": "nightly", "parents": True, "parents_depth": 2},
            },
            {"select": ["2+tag:nightly"], "exclude": None},
        ),
        (
            "with_parents_depth_and_children",
            {
                "name": "with_parents_depth_and_children",
                "definition": {
                    "method": "tag",
                    "value": "nightly",
                    "parents": True,
                    "parents_depth": 2,
                    "children": True,
                },
            },
            {"select": ["2+tag:nightly+"], "exclude": None},
        ),
        (
            "with_children_depth",
            {
                "name": "with_children_depth",
                "definition": {"method": "tag", "value": "nightly", "children": True, "children_depth": 3},
            },
            {"select": ["tag:nightly+3"], "exclude": None},
        ),
        (
            "with_children_depth_and_parents",
            {
                "name": "with_children_depth_and_parents",
                "definition": {
                    "method": "tag",
                    "value": "nightly",
                    "parents": True,
                    "children": True,
                    "children_depth": 3,
                },
            },
            {"select": ["+tag:nightly+3"], "exclude": None},
        ),
        (
            "with_parents_depth_and_children_depth",
            {
                "name": "with_parents_depth_and_children_depth",
                "definition": {
                    "method": "tag",
                    "value": "nightly",
                    "parents": True,
                    "parents_depth": 2,
                    "children": True,
                    "children_depth": 3,
                },
            },
            {"select": ["2+tag:nightly+3"], "exclude": None},
        ),
        (
            "with_childrens_parents",
            {
                "name": "with_childrens_parents",
                "definition": {"method": "tag", "value": "nightly", "childrens_parents": True},
            },
            {"select": ["@tag:nightly"], "exclude": None},
        ),
    ],
)
def test_valid_graph_operator_yaml_selectors(selector_name, selector_definition, parsed_selector):
    selectors = {selector_name: selector_definition}
    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    result = yaml_selectors.get_parsed(selector_name)

    assert result == parsed_selector


@pytest.mark.parametrize(
    "selector_name, selector_definition, exception_msg",
    [
        # Node selector methods supported by dbt but not by Cosmos filter selection
        (
            "access_method",
            {"name": "access_method", "definition": {"method": "access", "value": "public"}},
            "Unsupported selector method: 'access'",
        ),
        (
            "file_method",
            {"name": "file_method", "definition": {"method": "file", "value": "my_model.sql"}},
            "Unsupported selector method: 'file'",
        ),
        (
            "metric_method",
            {"name": "metric_method", "definition": {"method": "metric", "value": "revenue"}},
            "Unsupported selector method: 'metric'",
        ),
        (
            "package_method",
            {"name": "package_method", "definition": {"method": "package", "value": "dbt_utils"}},
            "Unsupported selector method: 'package'",
        ),
        (
            "result_method",
            {"name": "result_method", "definition": {"method": "result", "value": "error"}},
            "Unsupported selector method: 'result'",
        ),
        (
            "saved_query_method",
            {"name": "saved_query_method", "definition": {"method": "saved_query", "value": "quarterly_report"}},
            "Unsupported selector method: 'saved_query'",
        ),
        (
            "semantic_model_method",
            {"name": "semantic_model_method", "definition": {"method": "semantic_model", "value": "customer_metrics"}},
            "Unsupported selector method: 'semantic_model'",
        ),
        (
            "source_status_method",
            {"name": "source_status_method", "definition": {"method": "source_status", "value": "fresher"}},
            "Unsupported selector method: 'source_status'",
        ),
        (
            "state_method",
            {"name": "state_method", "definition": {"method": "state", "value": "modified"}},
            "Unsupported selector method: 'state'",
        ),
        (
            "test_name_method",
            {"name": "test_name_method", "definition": {"method": "test_name", "value": "unique_id"}},
            "Unsupported selector method: 'test_name'",
        ),
        (
            "test_type_method",
            {"name": "test_type_method", "definition": {"method": "test_type", "value": "generic"}},
            "Unsupported selector method: 'test_type'",
        ),
        (
            "unit_test_method",
            {"name": "unit_test_method", "definition": {"method": "unit_test", "value": "test_my_model"}},
            "Unsupported selector method: 'unit_test'",
        ),
        (
            "version_method",
            {"name": "version_method", "definition": {"method": "version", "value": "latest"}},
            "Unsupported selector method: 'version'",
        ),
        (
            "config_grouping_method",
            {"name": "config_grouping_method", "definition": {"method": "config.grouping", "value": "finance"}},
            "Unsupported selector method: 'config.grouping'",
        ),
    ],
)
def test_invalid_cosmos_method_yaml_selectors(selector_name, selector_definition, exception_msg):
    selectors = {selector_name: selector_definition}
    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    with pytest.raises(CosmosValueError) as err_info:
        _ = yaml_selectors.get_parsed(selector_name)

    assert exception_msg in str(err_info.value)


@pytest.mark.parametrize(
    "selector_name, selector_definition, exception_msg",
    [
        (
            "multi_root_union",
            {
                "name": "multi_root_union",
                "definition": {
                    "union": [{"method": "tag", "value": "nightly"}],
                    "intersection": [{"method": "tag", "value": "daily"}],
                },
            },
            "Only a single 'union' or 'intersection' key is allowed in a root level selector definition; found union,intersection.",
        ),
        (
            "multi_root_intersection",
            {
                "name": "multi_root_intersection",
                "definition": {
                    "intersection": [{"method": "tag", "value": "nightly"}],
                    "union": [{"method": "tag", "value": "daily"}],
                },
            },
            "Only a single 'union' or 'intersection' key is allowed in a root level selector definition; found intersection,union.",
        ),
        (
            "cli_selector",
            {"name": "cli_selector", "definition": "tag:nightly"},
            "Expected to find union, intersection, or method definition, instead found <class 'str'>: tag:nightly",
        ),
        (
            "key_value_selector",
            {"name": "key_value_selector", "definition": {"tag": "nightly"}},
            "Expected to find union, intersection, or method definition, instead found <class 'dict'>: {'tag': 'nightly'}",
        ),
        (
            "circular_reference_selector",
            {
                "name": "circular_reference_selector",
                "definition": {"method": "selector", "value": "circular_reference_selector"},
            },
            "Existing selector definition for circular_reference_selector not found.",
        ),
        (
            "invalid_selector_keys",
            {"name": "invalid_selector_keys", "definition": {"invalid_key": "invalid_value"}},
            "Expected to find union, intersection, or method definition, instead found <class 'dict'>: {'invalid_key': 'invalid_value'}",
        ),
        (
            "missing_method_key",
            {"name": "missing_method_key", "definition": {"value": "nightly"}},
            "Expected to find union, intersection, or method definition, instead found <class 'dict'>: {'value': 'nightly'}",
        ),
        (
            "missing_value_key",
            {"name": "missing_value_key", "definition": {"method": "tag"}},
            "Expected 'method' and 'value' keys, but got ['method']",
        ),
        (
            "missing_union_key",
            {"name": "missing_union_key", "definition": {"union": {"method": "tag"}}},
            "Invalid value for key 'union'. Expected a list.",
        ),
        (
            "non_int_parents_depth",
            {
                "name": "non_int_parents_depth",
                "definition": {"method": "tag", "value": "nightly", "parents": True, "parents_depth": "two"},
            },
            "parents_depth must be an integer, got <class 'str'>: two",
        ),
        (
            "non_int_children_depth",
            {
                "name": "non_int_children_depth",
                "definition": {"method": "tag", "value": "nightly", "children": True, "children_depth": "three"},
            },
            "children_depth must be an integer, got <class 'str'>: three",
        ),
        (
            "childrens_parents_and_parents_depth",
            {
                "name": "childrens_parents_and_parents_depth",
                "definition": {"method": "tag", "value": "nightly", "childrens_parents": True, "parents_depth": 2},
            },
            "childrens_parents cannot be combined with parents_depth or children_depth.",
        ),
        (
            "childrens_parents_and_children_depth",
            {
                "name": "childrens_parents_and_children_depth",
                "definition": {"method": "tag", "value": "nightly", "childrens_parents": True, "children_depth": 2},
            },
            "childrens_parents cannot be combined with parents_depth or children_depth.",
        ),
        (
            "multiple_excludes_in_union",
            {
                "name": "multiple_excludes_in_union",
                "definition": {
                    "union": [
                        {"method": "tag", "value": "nightly", "exclude": [{"method": "tag", "value": "deprecated"}]},
                        {"method": "path", "value": "models/", "exclude": [{"method": "tag", "value": "archived"}]},
                    ]
                },
            },
            "You cannot provide multiple exclude arguments to the same selector set operator:\nexclude:\n- method: tag\n  value: archived\nmethod: path\nvalue: models/\n",
        ),
        (
            "unknown_random_method",
            {"name": "unknown_random_method", "definition": {"method": "unknown_random", "value": "test"}},
            "Unsupported selector method: 'unknown_random'",
        ),
        (
            "multiple_errors_non_int_depths",
            {
                "name": "multiple_errors_non_int_depths",
                "definition": {
                    "method": "tag",
                    "value": "nightly",
                    "parents": True,
                    "parents_depth": "invalid",
                    "children": True,
                    "children_depth": "also_invalid",
                },
            },
            ["parents_depth must be an integer", "children_depth must be an integer"],
        ),
        (
            "union_with_multiple_errors",
            {
                "name": "union_with_multiple_errors",
                "definition": {
                    "union": [
                        {"method": "unsupported_method1", "value": "test1"},
                        {"method": "unsupported_method2", "value": "test2"},
                        {"method": "tag", "value": "valid"},
                    ]
                },
            },
            [
                "Unsupported selector method: 'unsupported_method1'",
                "Unsupported selector method: 'unsupported_method2'",
            ],
        ),
        (
            "intersection_with_multiple_errors",
            {
                "name": "intersection_with_multiple_errors",
                "definition": {
                    "intersection": [
                        {"method": "tag", "value": "nightly", "parents": True, "parents_depth": "invalid1"},
                        {"method": "path", "value": "models/", "children": True, "children_depth": "invalid2"},
                    ]
                },
            },
            ["parents_depth must be an integer", "children_depth must be an integer"],
        ),
        (
            "nested_errors",
            {
                "name": "nested_errors",
                "definition": {
                    "union": [
                        {
                            "method": "tag",
                            "value": "nightly",
                            "parents": True,
                            "parents_depth": "not_an_int",
                            "childrens_parents": True,
                        },
                        {"method": "unknown_method", "value": "test"},
                    ]
                },
            },
            ["parents_depth must be an integer", "Unsupported selector method: 'unknown_method'"],
        ),
        (
            "errors_in_include_and_exclude",
            {
                "name": "errors_in_include_and_exclude",
                "definition": {
                    "method": "unknown_include_method",
                    "value": "test",
                    "exclude": [{"method": "unknown_exclude_method", "value": "test2"}],
                },
            },
            [
                "Unsupported selector method: 'unknown_include_method'",
                "Unsupported selector method: 'unknown_exclude_method'",
            ],
        ),
        (
            "multiple_errors_complex",
            {
                "name": "multiple_errors_complex",
                "definition": {
                    "union": [
                        {"method": "tag", "value": "nightly", "exclude": [{"method": "tag", "value": "deprecated"}]},
                        {"method": "path", "value": "models/", "exclude": [{"method": "tag", "value": "archived"}]},
                        {"method": "invalid_method", "value": "test"},
                    ]
                },
            },
            ["You cannot provide multiple exclude arguments", "Unsupported selector method: 'invalid_method'"],
        ),
        (
            "list_and_method_errors",
            {
                "name": "list_and_method_errors",
                "definition": {"union": [{"method": "unknown_method", "value": "test"}, "not_a_dict"]},
            },
            ["Unsupported selector method: 'unknown_method'", "Invalid value type", "not_a_dict"],
        ),
    ],
)
def test_invalid_dbt_method_yaml_selectors(selector_name, selector_definition, exception_msg):
    selectors = {selector_name: selector_definition}
    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    with pytest.raises(CosmosValueError) as err_info:
        _ = yaml_selectors.get_parsed(selector_name)

    error_message = str(err_info.value)
    expected_messages = exception_msg if isinstance(exception_msg, list) else [exception_msg]
    assert all(msg in error_message for msg in expected_messages)


@pytest.mark.parametrize(
    "selector_name, selector_definition, exception_msg",
    [
        (
            "non_dict_definition",
            "not_a_dict",
            "Invalid selector definition for 'non_dict_definition'. Expected a dict, got <class 'str'>: not_a_dict",
        ),
        (
            "missing_name_key",
            {"definition": {"method": "tag", "value": "nightly"}},
            "Selector definition for 'missing_name_key' must contain 'name' and 'definition' keys.",
        ),
        (
            "missing_definition_key",
            {"name": "missing_definition_key"},
            "Selector definition for 'missing_definition_key' must contain 'name' and 'definition' keys.",
        ),
    ],
)
@pytest.mark.parametrize("lax_parsing_enabled", [True, False])
def test_invalid_yaml_structures(selector_name, selector_definition, exception_msg, lax_parsing_enabled, caplog):
    selectors = {selector_name: selector_definition}

    if lax_parsing_enabled:
        yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=lax_parsing_enabled)
        result = yaml_selectors.get_parsed(selector_name)

        assert result is None
        assert exception_msg in caplog.text
    else:
        with pytest.raises(CosmosValueError) as err_info:
            _ = YamlSelectors.parse(selectors, lax_parsing_enabled=False)
            assert exception_msg in str(err_info.value)


@pytest.mark.parametrize(
    "selector_name, definition_key, invalid_value, expected_error_fragment",
    [
        ("union_not_a_list_string", "union", "not_a_list", "Invalid value for key 'union'. Expected a list."),
        ("intersection_not_a_list_int", "intersection", 42, "Invalid value for key 'intersection'. Expected a list."),
        ("union_not_a_list_dict", "union", {"nested": "dict"}, "Invalid value for key 'union'. Expected a list."),
    ],
)
def test_invalid_value_type_for_list_keys(selector_name, definition_key, invalid_value, expected_error_fragment):
    selectors = {selector_name: {"name": selector_name, "definition": {definition_key: invalid_value}}}
    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    with pytest.raises(CosmosValueError) as err_info:
        _ = yaml_selectors.get_parsed(selector_name)

    assert expected_error_fragment in str(err_info.value)


@pytest.mark.parametrize(
    "selector_name, definition_key, invalid_list_item, item_type_str",
    [
        ("string_in_union_list", "union", "tag:daily", "<class 'str'>"),
        ("integer_in_union_list", "union", 42, "<class 'int'>"),
        ("none_in_intersection_list", "intersection", None, "<class 'NoneType'>"),
        ("boolean_in_union_list", "union", True, "<class 'bool'>"),
        ("list_in_union_list", "union", ["nested", "list"], "<class 'list'>"),
        ("float_in_intersection_list", "intersection", 3.14, "<class 'float'>"),
    ],
)
def test_invalid_items_in_selector_lists(selector_name, definition_key, invalid_list_item, item_type_str):
    selectors = {
        selector_name: {
            "name": selector_name,
            "definition": {definition_key: [{"method": "tag", "value": "nightly"}, invalid_list_item]},
        }
    }

    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    with pytest.raises(CosmosValueError) as err_info:
        _ = yaml_selectors.get_parsed(selector_name)

    expected_error = (
        f'Invalid value type {item_type_str} in key "{definition_key}", expected dict (value: {invalid_list_item}).'
    )
    assert expected_error in str(err_info.value)


@pytest.mark.parametrize(
    "selector_name, definition_key, non_string_key, key_type_str",
    [
        ("int_key_in_union", "union", 123, "<class 'int'>"),
        ("float_key_in_intersection", "intersection", 3.14, "<class 'float'>"),
        ("tuple_key_in_union", "union", (1, 2), "<class 'tuple'>"),
        ("bool_key_in_intersection", "intersection", True, "<class 'bool'>"),
        ("none_key_in_union", "union", None, "<class 'NoneType'>"),
    ],
)
def test_non_string_keys_in_selector_dicts(selector_name, definition_key, non_string_key, key_type_str):
    selectors = {
        selector_name: {
            "name": selector_name,
            "definition": {definition_key: [{non_string_key: "value", "method": "tag", "value": "nightly"}]},
        }
    }

    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    with pytest.raises(CosmosValueError) as err_info:
        _ = yaml_selectors.get_parsed(selector_name)

    error_message = str(err_info.value)
    assert all(
        part in error_message
        for part in [
            f'Expected all keys to "{definition_key}" dict to be strings',
            f'but "{non_string_key}" is a "{key_type_str}"',
        ]
    )


def test_selector_reference_resolves_from_cache():
    selectors = {
        "base_selector": {"name": "base_selector", "definition": {"method": "tag", "value": "nightly"}},
        "reference_selector": {
            "name": "reference_selector",
            "definition": {"method": "selector", "value": "base_selector"},
        },
    }

    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    base_result = yaml_selectors.get_parsed("base_selector")
    reference_result = yaml_selectors.get_parsed("reference_selector")

    assert base_result == {"select": ["tag:nightly"], "exclude": None}
    assert reference_result == base_result


@pytest.mark.parametrize(
    "parts, parsed_selector",
    [
        (
            [
                {"union": [{"method": "tag", "value": "nightly"}, {"method": "tag", "value": "hourly"}]},
                {"method": "tag", "value": "finance"},
            ],
            {"select": ["tag:nightly,tag:finance", "tag:hourly,tag:finance"], "exclude": None},
        ),
        (
            [
                {"union": [{"method": "tag", "value": "a"}, {"method": "tag", "value": "b"}]},
                {"union": [{"method": "tag", "value": "c"}, {"method": "tag", "value": "d"}]},
            ],
            {"select": ["tag:a,tag:c", "tag:a,tag:d", "tag:b,tag:c", "tag:b,tag:d"], "exclude": None},
        ),
        (
            [{"method": "fqn", "value": "*"}, {"method": "tag", "value": "finance"}],
            {"select": ["tag:finance"], "exclude": None},
        ),
        (
            [{"method": "fqn", "value": "*"}, {"method": "fqn", "value": "*"}],
            {"select": None, "exclude": None},
        ),
        (
            [{"method": "selector", "value": "base"}, {"method": "tag", "value": "finance"}],
            {"select": ["tag:nightly,tag:finance"], "exclude": ["tag:pii"]},
        ),
        (
            [
                {"method": "selector", "value": "base"},
                {"method": "tag", "value": "finance"},
                {"exclude": [{"method": "tag", "value": "deprecated"}]},
            ],
            {"select": ["tag:nightly,tag:finance"], "exclude": ["tag:deprecated", "tag:pii"]},
        ),
        (
            [
                {"method": "selector", "value": "base"},
                {"union": [{"method": "tag", "value": "a"}, {"exclude": [{"method": "tag", "value": "b"}]}]},
            ],
            {"select": ["tag:nightly,tag:a"], "exclude": ["tag:pii", "tag:b"]},
        ),
    ],
    ids=[
        "nested_union",
        "two_unions",
        "all_nodes",
        "only_all_nodes",
        "selector_with_exclude",
        "selector_with_exclude_and_exclude",
        "two_parts_with_exclude",
    ],
)
def test_intersection_of_nested_yaml_definitions(parts, parsed_selector):
    selectors = {
        "base": {
            "name": "base",
            "definition": {
                "method": "tag",
                "value": "nightly",
                "exclude": [{"method": "tag", "value": "pii"}],
            },
        },
        "intersection": {"name": "intersection", "definition": {"intersection": parts}},
    }

    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    assert yaml_selectors.get_parsed("intersection") == parsed_selector


@pytest.mark.parametrize(
    "union_item",
    [
        {"method": "selector", "value": "base"},
        {"union": [{"method": "selector", "value": "base"}]},
        {"intersection": [{"method": "tag", "value": "nightly"}, {"exclude": [{"method": "tag", "value": "pii"}]}]},
    ],
    ids=["selector", "nested_union", "nested_intersection"],
)
def test_exclude_of_union_item_inside_intersection(union_item):
    """The parsed ``exclude`` applies to every node, so it can't hold the exclude of a single item of a union."""
    finance = {"method": "tag", "value": "finance"}
    union = {"union": [union_item, {"method": "tag", "value": "hourly"}]}
    definitions = {
        "base": {"method": "tag", "value": "nightly", "exclude": [{"method": "tag", "value": "pii"}]},
        "union": union,
        "inline": {"intersection": [union, finance]},
        "by_name": {"intersection": [{"method": "selector", "value": "union"}, finance]},
        "nested": {"intersection": [{"intersection": [union, finance]}, {"method": "tag", "value": "daily"}]},
        "refers_to_inline": {"method": "selector", "value": "inline"},
    }
    selectors = {name: {"name": name, "definition": definition} for name, definition in definitions.items()}

    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    for name in ("inline", "by_name", "nested"):
        with pytest.raises(CosmosValueError) as err_info:
            yaml_selectors.get_parsed(name)
        assert str(err_info.value).count("An 'exclude' on a single item of a 'union' is not supported") == 1

    # The union on its own still ignores the exclude, and referring to the invalid selector doesn't select more nodes.
    assert yaml_selectors.get_parsed("union") == {"select": ["tag:nightly", "tag:hourly"], "exclude": None}
    assert yaml_selectors.get_parsed("refers_to_inline") == {
        "select": ["tag:nightly,tag:hourly,tag:finance"],
        "exclude": None,
    }


def test_intersection_with_too_many_combinations():
    def union(name, size):
        return {"union": [{"method": "tag", "value": f"{name}{i}"} for i in range(size)]}

    selectors = {
        name: {"name": name, "definition": {"intersection": [union("a", 10), union("b", 10), union("c", size)]}}
        for name, size in {"limit": 10, "above_limit": 11}.items()
    }

    yaml_selectors = YamlSelectors.parse(selectors, lax_parsing_enabled=False)

    assert len(yaml_selectors.get_parsed("limit")["select"]) == 1000
    with pytest.raises(CosmosValueError, match="has 1100 combinations of their items, more than the maximum of 1000"):
        yaml_selectors.get_parsed("above_limit")


def test_yaml_intersection_with_nested_union_selects_the_nodes_of_each_alternative():
    """Check the selected nodes, which match ``dbt ls --selector`` for the same definition."""
    nodes = {
        node.unique_id: node
        for name, tags in {
            "nightly_finance": ["nightly", "finance"],
            "hourly_finance": ["hourly", "finance"],
            "weekly_finance": ["weekly", "finance"],
            "nightly_only": ["nightly"],
        }.items()
        for node in [
            DbtNode(
                unique_id=f"model.{SAMPLE_PROJ_PATH.stem}.{name}",
                resource_type=DbtResourceType.MODEL,
                depends_on=[],
                path_base=SAMPLE_PROJ_PATH,
                original_file_path=Path(f"models/{name}.sql"),
                tags=tags,
                config={},
            )
        ]
    }
    definition = {
        "intersection": [
            {"union": [{"method": "tag", "value": "nightly"}, {"method": "tag", "value": "hourly"}]},
            {"method": "tag", "value": "finance"},
        ]
    }
    selections = YamlSelectors.parse(
        {"finance": {"name": "finance", "definition": definition}}, lax_parsing_enabled=False
    ).get_parsed("finance")

    selected = select_nodes(SAMPLE_PROJ_PATH, nodes, select=selections["select"], exclude=selections["exclude"])

    assert sorted(node.name for node in selected.values()) == ["hourly_finance", "nightly_finance"]


# Nodes used by the ``config.group`` selector tests
# https://github.com/astronomer/astronomer-cosmos/issues/1784
finance_base_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.finance_base",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/finance_base.sql"),
    tags=[],
    config={"materialized": "view"},
)

finance_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.finance",
    resource_type=DbtResourceType.MODEL,
    depends_on=[finance_base_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen2/models/finance.sql"),
    tags=[],
    config={"materialized": "view", "group": "finance"},
)

finance_child_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.finance_child",
    resource_type=DbtResourceType.MODEL,
    depends_on=[finance_node.unique_id],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen3/models/finance_child.sql"),
    tags=[],
    config={"materialized": "table"},
)

customer_mart_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.customer_mart",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/customer_mart.sql"),
    tags=[],
    config={"materialized": "table", "group": "customer_mart"},
)

ungrouped_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.ungrouped",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/ungrouped.sql"),
    tags=[],
    config={"materialized": "view"},
)

grouped_sample_nodes = {
    node.unique_id: node
    for node in (finance_base_node, finance_node, finance_child_node, customer_mart_node, ungrouped_node)
}


@pytest.mark.parametrize(
    "statement,expected_nodes",
    [
        ("config.group:finance", [finance_node]),
        ("config.group:customer_mart", [customer_mart_node]),
        ("config.group:finance+", [finance_node, finance_child_node]),
        ("+config.group:finance", [finance_base_node, finance_node]),
        ("config.group:unknown_group", []),
    ],
)
def test_select_nodes_by_select_config_group(statement, expected_nodes):
    """``config.group:<name>`` selects the nodes whose dbt config declares that group, and supports graph operators."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, select=[statement])
    assert selected == {node.unique_id: node for node in expected_nodes}


def test_select_nodes_by_exclude_config_group():
    """``config.group:<name>`` removes the grouped nodes and leaves every other node untouched."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, exclude=["config.group:finance"])
    expected = {
        finance_base_node.unique_id: finance_base_node,
        finance_child_node.unique_id: finance_child_node,
        customer_mart_node.unique_id: customer_mart_node,
        ungrouped_node.unique_id: ungrouped_node,
    }
    assert selected == expected


@pytest.mark.parametrize(
    "statement,expected_nodes",
    [
        ("config.group:finance,config.materialized:view", [finance_node]),
        ("config.group:finance,config.materialized:table", []),
    ],
)
def test_select_nodes_by_config_group_intersection(statement, expected_nodes):
    """``config.group`` intersects with the other config selectors instead of overriding them."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, select=[statement])
    assert selected == {node.unique_id: node for node in expected_nodes}


@pytest.mark.parametrize(
    "statement,expected_nodes",
    [
        ("group:finance", [finance_node]),
        ("group:customer_mart", [customer_mart_node]),
        ("group:finance+", [finance_node, finance_child_node]),
        ("+group:finance", [finance_base_node, finance_node]),
        ("group:unknown_group", []),
    ],
)
def test_select_nodes_by_select_group(statement, expected_nodes):
    """``group:<name>`` is dbt's shorthand for ``config.group:<name>`` and supports the same graph operators."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, select=[statement])
    assert selected == {node.unique_id: node for node in expected_nodes}


def test_select_nodes_by_exclude_group():
    """``group:<name>`` removes the grouped nodes and leaves every other node untouched."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, exclude=["group:finance"])
    expected = {
        finance_base_node.unique_id: finance_base_node,
        finance_child_node.unique_id: finance_child_node,
        customer_mart_node.unique_id: customer_mart_node,
        ungrouped_node.unique_id: ungrouped_node,
    }
    assert selected == expected


def test_select_nodes_by_group_is_equivalent_to_config_group():
    """Both spellings read the same dbt config key, so they must select the same nodes."""
    by_group = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, select=["group:finance"])
    by_config_group = select_nodes(
        project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, select=["config.group:finance"]
    )
    assert by_group == by_config_group == {finance_node.unique_id: finance_node}


def test_select_nodes_raises_on_empty_group_selector():
    """An empty ``group:`` would silently match nothing; fail loudly instead, as ``package:`` does."""
    for filters in ({"select": ["group:"]}, {"exclude": ["group:"]}):
        with pytest.raises(CosmosValueError) as err_info:
            select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, **filters)
        assert "group: selector requires a non-empty group name" in err_info.value.args[0]


# A group with more than one member, used for the union/intersection group tests above.
finance_alpha_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.finance_alpha",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/finance_alpha.sql"),
    tags=["nightly"],
    config={"materialized": "view", "group": "finance", "tags": ["nightly"]},
)

finance_beta_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.finance_beta",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/finance_beta.sql"),
    tags=[],
    config={"materialized": "view", "group": "finance"},
)

marketing_node = DbtNode(
    unique_id=f"{DbtResourceType.MODEL.value}.{SAMPLE_PROJ_PATH.stem}.marketing",
    resource_type=DbtResourceType.MODEL,
    depends_on=[],
    path_base=SAMPLE_PROJ_PATH,
    original_file_path=Path("gen1/models/marketing.sql"),
    tags=["nightly"],
    config={"materialized": "view", "group": "marketing", "tags": ["nightly"]},
)

multi_member_group_nodes = {node.unique_id: node for node in (finance_alpha_node, finance_beta_node, marketing_node)}


@pytest.mark.parametrize(
    "select,expected_nodes",
    [
        # Every member of the group is selected, not just the first match.
        (["group:finance"], [finance_alpha_node, finance_beta_node]),
        # Separate list entries are a union.
        (["group:finance", "group:marketing"], [finance_alpha_node, finance_beta_node, marketing_node]),
        # A comma is an intersection, and it composes with non-config selectors.
        (["group:finance,tag:nightly"], [finance_alpha_node]),
        (["group:finance,tag:unknown_tag"], []),
    ],
)
def test_select_nodes_by_group_union_and_intersection(select, expected_nodes):
    """``group:`` unions across list entries and intersects within a comma-separated entry."""
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=multi_member_group_nodes, select=select)
    assert selected == {node.unique_id: node for node in expected_nodes}


@pytest.mark.parametrize("statement", ["group:+", "+group:", "config.group:+", "+config.group:"])
def test_select_nodes_by_empty_group_with_graph_operator(statement):
    """An empty group name combined with a graph operator matches nothing, not the ungrouped nodes.

    ``GraphSelector`` never validates its selector values, so this matches the existing behaviour of
    ``package:+``, ``tag:+`` and ``source:+`` rather than the ``CosmosValueError`` raised by a bare ``group:``.
    """
    selected = select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, select=[statement])
    assert selected == {}


@pytest.mark.parametrize("statement", ["config.grouping:finance", "config.group_typo:finance"])
def test_select_nodes_raises_on_config_key_that_only_prefixes_a_supported_key(statement):
    """``config.grouping`` is not ``config.group``: reject it instead of silently selecting every node."""
    with pytest.raises(CosmosValueError, match=f"Invalid select filter: {statement}"):
        select_nodes(project_dir=SAMPLE_PROJ_PATH, nodes=grouped_sample_nodes, select=[statement])


def test_is_empty_config_with_only_groups(selector_config):
    """``groups`` alone must keep a selector config from being treated as empty."""
    selector_config.groups = ["finance"]
    assert selector_config.is_empty is False


@pytest.mark.parametrize("depends_on", [["model.p.tagged", "model.p.plain"], ["model.p.plain", "model.p.tagged"]])
def test_tag_selector_matches_a_test_through_any_of_its_parents(depends_on):
    """Like dbt's eager indirect selection: a multi-parent test follows a tagged parent whatever its position."""
    base = Path("/tmp/proj")

    def node(name, resource_type, node_depends_on, tags):
        return DbtNode(
            unique_id=f"{resource_type.value}.p.{name}",
            resource_type=resource_type,
            depends_on=node_depends_on,
            path_base=base,
            original_file_path=Path(f"models/{name}.sql"),
            tags=tags,
            config={},
        )

    nodes = {
        n.unique_id: n
        for n in (
            node("tagged", DbtResourceType.MODEL, [], ["x"]),
            node("plain", DbtResourceType.MODEL, [], []),
            node("shared_test", DbtResourceType.TEST, depends_on, []),
        )
    }

    excluded = select_nodes(project_dir=base, nodes=nodes, exclude=["tag:x"])
    assert sorted(excluded) == ["model.p.plain"]

    selected = select_nodes(project_dir=base, nodes=nodes, select=["tag:x"])
    assert sorted(selected) == ["model.p.tagged", "test.p.shared_test"]


@pytest.mark.parametrize("depends_on", [["model.p.tagged", "model.p.plain"], ["model.p.plain", "model.p.tagged"]])
@pytest.mark.parametrize("exclude", [["+tag:x"], ["tag:x"], ["tagged"]])
@pytest.mark.parametrize("select", [[], ["path:models"]])
def test_exclude_drops_the_tests_of_an_excluded_parent_but_keeps_its_other_parents(select, exclude, depends_on):
    """Only nodes carrying a tag are graph roots, and a test goes with any excluded parent, as in dbt."""
    base = Path("/tmp/proj")

    def node(name, resource_type, node_depends_on, tags):
        return DbtNode(
            unique_id=f"{resource_type.value}.p.{name}",
            resource_type=resource_type,
            depends_on=node_depends_on,
            path_base=base,
            original_file_path=Path(f"models/{name}.sql"),
            tags=tags,
            config={},
        )

    nodes = {
        n.unique_id: n
        for n in (
            node("tagged", DbtResourceType.MODEL, [], ["x"]),
            node("plain", DbtResourceType.MODEL, [], []),
            node("shared_test", DbtResourceType.TEST, depends_on, []),
        )
    }

    selected = select_nodes(project_dir=base, nodes=nodes, select=select, exclude=exclude)

    assert sorted(selected) == ["model.p.plain"]
    assert nodes["test.p.shared_test"].tags == []
