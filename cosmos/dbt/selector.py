from __future__ import annotations

import copy
import hashlib
import inspect
import itertools
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from fnmatch import fnmatch
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from cosmos.constants import DbtResourceType
from cosmos.exceptions import CosmosValueError
from cosmos.log import get_logger

if TYPE_CHECKING:
    from cosmos.dbt.graph import DbtNode


CONFIG_META_PATH = "meta"
SUPPORTED_CONFIG = ["materialized", "schema", "tags", "group", CONFIG_META_PATH]
PATH_SELECTOR = "path:"
TAG_SELECTOR = "tag:"
FQN_SELECTOR = "fqn:"
CONFIG_SELECTOR = "config."
SOURCE_SELECTOR = "source:"
EXPOSURE_SELECTOR = "exposure:"
PACKAGE_SELECTOR = "package:"
GROUP_SELECTOR = "group:"
RESOURCE_TYPE_SELECTOR = "resource_type:"
EXCLUDE_RESOURCE_TYPE_SELECTOR = "exclude_resource_type:"
PLUS_SELECTOR = "+"
AT_SELECTOR = "@"
GRAPH_SELECTOR_REGEX = r"^(@|[0-9]*\+)?([^\+]+)(\+[0-9]*)?$|"

logger = get_logger(__name__)


def _is_supported_config_selector(selector: str) -> bool:
    """True if ``selector`` is ``config.<key>[:value]`` with an exact supported key or a ``meta.<path>`` key."""
    if not selector.startswith(CONFIG_SELECTOR):
        return False
    key = selector[len(CONFIG_SELECTOR) :].split(":")[0]
    return key in SUPPORTED_CONFIG or key.startswith(f"{CONFIG_META_PATH}.")


def _node_fqn_str(node: DbtNode) -> str | None:
    """
    Return the node's fully qualified name as a string (e.g. 'jaffle_shop.marts.customers').
    FQN is project name, path segments, and file name without extension, joined by periods.
    Returns None when node.fqn is not set.
    See https://docs.getdbt.com/reference/node-selection/methods#fqn
    """
    if node.fqn:
        return ".".join(node.fqn)
    return None


def _is_matched_by_fqn_method(node: DbtNode) -> bool:
    """
    dbt's fqn method (the ``fqn:`` selector and a bare token such as ``staging``) never matches sources, even though
    a source's fqn includes the folder of its YAML file. Sources are selected with ``source:``.
    """
    return node.resource_type != DbtResourceType.SOURCE


def _fqn_matches(node_fqn: str, fqn_selector_value: str) -> bool:
    """
    Return True if the node's fully qualified name exactly equals the selector value.
    FQN is a fully qualified name (e.g. project.folder.model_name); no wildcards or partial matching.
    """
    return node_fqn == fqn_selector_value


def _fqn_selector_matches(fqn: list[str], selector: str, is_versioned: bool) -> bool:
    """
    Port of dbt's ``is_selected_node`` (``dbt.graph.selector_methods``) without wildcard support:
    a bare selector matches the leaf (model name) or an ordered prefix of the fqn. A dotted selector
    (e.g. "marts.core") matches consecutive fqn segments from the start. Versioned models keep the
    version as a separate trailing fqn element, so the model name is fqn[-2] and "name_version" also
    matches (dbt joins the last two segments on "_").
    """
    selector_parts = selector.split(".")
    if is_versioned:
        if len(fqn) >= 2 and (fqn[-2] == selector or "_".join(fqn[-2:]) == "_".join(selector_parts[-2:])):
            return True
    elif fqn and fqn[-1] == selector:
        return True
    # Dots in a model name act as namespace separators, so flatten before the prefix comparison.
    flat_fqn = [segment for item in fqn for segment in item.split(".")]
    if len(flat_fqn) < len(selector_parts):
        return False
    return all(flat_fqn[index] == part for index, part in enumerate(selector_parts))


def _node_matches_bare_identifier(node: DbtNode, identifier: str) -> bool:
    """
    True if a bare token matches the node the dbt way. With an fqn (DBT_MANIFEST, DBT_LS), apply dbt's
    fqn selector against both the fqn and the package-less fqn (so package, an fqn-prefix folder, the
    model name, and versioned names all match, but a middle folder segment does not). Without an fqn
    (e.g. LoadMode.CUSTOM), match package name, the patched task name (a dotted token maps to the
    dot-to-underscore node name), or a project-relative folder segment (directories only, not the file name).
    """
    if not _is_matched_by_fqn_method(node):
        return False
    if node.fqn:
        is_versioned = node.resource_type == DbtResourceType.MODEL and "." in node.resource_name
        return _fqn_selector_matches(node.fqn, identifier, is_versioned) or _fqn_selector_matches(
            node.fqn[1:], identifier, is_versioned
        )
    return (
        (node.package_name or "") == identifier
        or node.name == identifier.replace(".", "_")
        or identifier in node.original_file_path.parent.parts
    )


def _source_selector_parts(selector: str) -> tuple[str, str, str] | None:
    """
    Split a ``source:`` value into ``(package, source, table)`` patterns as dbt's ``SourceSelectorMethod`` does, or
    return None for more than three parts, which dbt rejects as an invalid source selector.
    """
    parts = selector.split(".")
    if len(parts) == 1:
        return "*", parts[0], "*"
    if len(parts) == 2:
        return "*", parts[0], parts[1]
    if len(parts) == 3:
        return parts[0], parts[1], parts[2]
    return None


def _warn_if_invalid_source_selector(selector: str) -> None:
    """Log a warning for a ``source:`` value that dbt rejects, so a typo does not silently select nothing."""
    if _source_selector_parts(selector) is None:
        logger.warning(
            "Invalid source selector value %s selects nothing. Sources must be of the form <source_name>, "
            "<source_name>.<table_name> or <package_name>.<source_name>.<table_name>.",
            selector,
        )


def _source_selector_matches(node: DbtNode, selector: str) -> bool:
    """
    Port of dbt's ``SourceSelectorMethod``: ``source:<source>`` matches every table of the source,
    ``source:<source>.<table>`` one table and ``source:<package>.<source>.<table>`` also checks the
    package. Each part accepts ``*`` wildcards.
    """
    patterns = _source_selector_parts(selector)
    if node.resource_type != DbtResourceType.SOURCE or patterns is None:
        return False
    package, source, table = patterns
    source_name, _, table_name = node.resource_name.partition(".")
    return fnmatch(node.package_name or "", package) and fnmatch(source_name, source) and fnmatch(table_name, table)


def _check_nested_value_in_dict(dict_: dict[Any, Any], pattern: str) -> bool:
    """
    Given a dictionary dict_, identify if the pattern defined in pattern happens on the dictionary.

    :param dict_: a dictionary
    :param pattern: a string containing a dotted path that reference dictionary keys and a value (e.g.  "config.meta.frequency:daily")
    :return: True/False if the desired pattern happens or not in the dictionary


    Example:
        dict_ = {
            "config": {
                "meta": {
                    "frequency": "daily"
                }
            }
        pattern = "config.meta.frequency:daily"
        assert self._check_nested_value_in_dict(dict_, pattern)

    """
    keys, expected_value = pattern.split(":")
    keys_values = keys.split(".")

    current: dict[Any, Any] | str = dict_
    for key in keys_values:
        if not isinstance(current, dict) or key not in current:
            return False  # Key path doesn't exist
        current = current[key]

    return current == expected_value


@dataclass
class GraphSelector:
    """
    Implements dbt graph operator selectors:
        model_a
        +model_b
        model_c+
        +model_d+
        2+model_e
        model_f+3
        @model_g
        +/path/to/model_g+
        path:/path/to/model_h+
        fqn:project.folder.model_name
        +tag:nightly
        +config.materialized:view
        resource_type:resource_name
        source:source_name
        exclude_resource_type:resource_name
        exposure:exposure_name

    https://docs.getdbt.com/reference/node-selection/graph-operators
    """

    node_name: str
    precursors: str | None
    descendants: str | None
    at_operator: bool = False

    @property
    def precursors_depth(self) -> int:
        """
        Calculates the depth/degrees/generations of precursors (parents).
        Return:
            -1: if it should return all the generations of precursors
            0: if it shouldn't return any precursors
            >0: upperbound number of parent generations
        """
        if self.at_operator:
            return -1
        if not self.precursors:
            return 0
        if self.precursors == "+":
            return -1
        else:
            return int(self.precursors[:-1])

    @property
    def descendants_depth(self) -> int:
        """
        Calculates the depth/degrees/generations of descendants (children).
        Return:
            -1: if it should return all the generations of children
            0: if it shouldn't return any children
            >0: upperbound of children generations
        """
        if not self.descendants:
            return 0
        if self.descendants == "+":
            return -1
        else:
            return int(self.descendants[1:])

    @staticmethod
    def parse(text: str) -> GraphSelector | None:
        """
        Parse a string and identify if there are graph selectors, including the desired node name, descendants and
        precursors. Return a GraphSelector instance if the pattern matches.
        """
        regex_match = re.search(GRAPH_SELECTOR_REGEX, text)
        if regex_match:
            precursors, node_name, descendants = regex_match.groups()
            # The value of another method, such as ``config.meta.owner:team/data``, is not a path
            if "/" in node_name and ":" not in node_name:
                node_name = f"{PATH_SELECTOR}{node_name}"

            at_operator = precursors == AT_SELECTOR
            if at_operator:
                precursors = None
                descendants = "+"  # @ implies all descendants

            return GraphSelector(node_name, precursors, descendants, at_operator)
        return None

    def select_node_precursors(self, nodes: dict[str, DbtNode], root_id: str, selected_nodes: set[str]) -> None:
        """
        Parse original nodes and add the precursor nodes related to this config to the selected_nodes set.

        :param nodes: Original dbt nodes list
        :param root_id: Unique identifier of self.node_name
        :param selected_nodes: Set where precursor nodes will be added to.
        """
        if self.precursors or self.at_operator:
            depth = self.precursors_depth
            previous_generation = {root_id}
            processed_nodes = set()
            while depth and previous_generation:
                new_generation: set[str] = set()
                for node_id in previous_generation:
                    if node_id not in processed_nodes:
                        # When using dbt-loom for cross-project references, external nodes are filtered out
                        # during manifest loading but local nodes may still reference them in depends_on.
                        # Skip missing nodes to gracefully stop traversal at project boundaries.
                        if node_id in nodes:
                            new_generation.update(set(nodes[node_id].depends_on))
                        processed_nodes.add(node_id)
                selected_nodes.update(new_generation)
                previous_generation = new_generation
                depth -= 1

    def select_node_descendants(self, nodes: dict[str, DbtNode], root_id: str, selected_nodes: set[str]) -> None:
        """
        Parse original nodes and add the descendant nodes related to this config to the selected_nodes set.

        :param nodes: Original dbt nodes list
        :param root_id: Unique identifier of self.node_name
        :param selected_nodes: Set where descendant nodes will be added to.
        """
        if self.descendants:
            children_by_node = defaultdict(set)
            # Index nodes by parent id
            # We could optimize by doing this only once for the dbt project and giving it
            # as a parameter to the GraphSelector
            for node_id, node in nodes.items():
                for parent_id in node.depends_on:
                    children_by_node[parent_id].add(node_id)

            depth = self.descendants_depth
            previous_generation = {root_id}
            processed_nodes = set()
            while depth and previous_generation:
                new_generation: set[str] = set()
                for node_id in previous_generation:
                    if node_id not in processed_nodes:
                        new_generation.update(children_by_node[node_id])
                        processed_nodes.add(node_id)
                selected_nodes.update(new_generation)
                previous_generation = new_generation
                depth -= 1

    def filter_nodes(self, nodes: dict[str, DbtNode]) -> set[str]:  # noqa: C901
        """
        Given a dictionary with the original dbt project nodes, applies the current graph selector to
        identify the subset of nodes that matches the selection criteria.

        :param nodes: dbt project nodes
        :return: set of node ids that matches current graph selector
        """
        selected_nodes: set[str] = set()
        root_nodes: set[str] = set()
        # Index nodes by name, we can improve performance by doing this once
        # for multiple GraphSelectors
        if PATH_SELECTOR in self.node_name:
            path_selection = self.node_name[len(PATH_SELECTOR) :].rstrip("*")
            root_nodes.update({node_id for node_id, node in nodes.items() if path_selection in str(node.file_path)})

        elif TAG_SELECTOR in self.node_name:
            tag_selection = self.node_name[len(TAG_SELECTOR) :]
            root_nodes.update({node_id for node_id, node in nodes.items() if tag_selection in node.tags})

        elif FQN_SELECTOR in self.node_name:
            fqn_pattern = self.node_name[len(FQN_SELECTOR) :].strip()
            for node_id, node in nodes.items():
                node_fqn = _node_fqn_str(node)
                if node_fqn and _is_matched_by_fqn_method(node) and _fqn_matches(node_fqn, fqn_pattern):
                    root_nodes.add(node_id)

        elif SOURCE_SELECTOR in self.node_name:
            source_selection = self.node_name[len(SOURCE_SELECTOR) :]
            _warn_if_invalid_source_selector(source_selection)
            root_nodes.update(
                {node_id for node_id, node in nodes.items() if _source_selector_matches(node, source_selection)}
            )

        elif EXPOSURE_SELECTOR in self.node_name:
            exposure_selection = self.node_name[len(EXPOSURE_SELECTOR) :]

            # match node.resource_type == EXPOSURE, node.resource_name == exposure_selection
            root_nodes.update(
                {
                    node_id
                    for node_id, node in nodes.items()
                    if node.resource_type == DbtResourceType.EXPOSURE and node.resource_name == exposure_selection
                }
            )

        elif self.node_name.startswith(PACKAGE_SELECTOR):
            package_selection = self.node_name[len(PACKAGE_SELECTOR) :].strip()
            if package_selection:
                root_nodes.update(
                    {node_id for node_id, node in nodes.items() if node.package_name == package_selection}
                )

        elif self.node_name.startswith(GROUP_SELECTOR):
            group_selection = self.node_name[len(GROUP_SELECTOR) :].strip()
            if group_selection:
                root_nodes.update(
                    {node_id for node_id, node in nodes.items() if node.config.get("group") == group_selection}
                )

        elif CONFIG_SELECTOR in self.node_name:
            config_selection_key, config_selection_value = self.node_name[len(CONFIG_SELECTOR) :].split(":")
            # currently tags, materialized, schema, group and meta are the only supported config keys
            # logic is separated into two conditions because the config 'tags' contains a
            # list of tags, the configs 'materialized', 'schema' & 'group' contain strings and meta contains
            # dictionaries
            if config_selection_key == "tags":
                root_nodes.update(
                    {
                        node_id
                        for node_id, node in nodes.items()
                        if config_selection_value in node.config.get(config_selection_key, [])
                    }
                )
            elif config_selection_key in (
                "materialized",
                "schema",
                "group",
            ):
                root_nodes.update(
                    {
                        node_id
                        for node_id, node in nodes.items()
                        if config_selection_value == node.config.get(config_selection_key)
                    }
                )
            elif config_selection_key.startswith(CONFIG_META_PATH):
                root_nodes.update(
                    {
                        node_id
                        for node_id, node in nodes.items()
                        if _check_nested_value_in_dict(node.config, f"{config_selection_key}:{config_selection_value}")
                    }
                )
            else:
                logger.warning("Unsupported config key selector: %s", config_selection_key)
        else:
            # Resolve the bare token the dbt way (package, fqn-prefix folder, or model name). Scan
            # every node rather than a name-keyed dict so duplicate node names across packages all
            # contribute roots.
            root_nodes.update(
                node_id for node_id, node in nodes.items() if _node_matches_bare_identifier(node, self.node_name)
            )
            if not root_nodes:
                logger.warning("Selector %s not found.", self.node_name)
                return selected_nodes

        selected_nodes.update(root_nodes)

        self._select_nodes(nodes, root_nodes, selected_nodes)

        return selected_nodes

    def _select_nodes(self, nodes: dict[str, DbtNode], root_nodes: set[str], selected_nodes: set[str]) -> None:
        """
        Handle selection of nodes based on the graph selector configuration.

        :param nodes: dbt project nodes
        :param root_nodes: Set of root node ids
        :param selected_nodes: Set where selected nodes will be added to.
        """
        if self.at_operator:
            descendants: set[str] = set()
            # First get all descendants
            for root_id in root_nodes:
                self.select_node_descendants(nodes, root_id, descendants)
            selected_nodes.update(descendants)

            # Get ancestors for root nodes and all descendants
            for node_id in root_nodes | descendants:
                self.select_node_precursors(nodes, node_id, selected_nodes)
        else:
            # Normal selection
            for root_id in root_nodes:
                self.select_node_precursors(nodes, root_id, selected_nodes)
                self.select_node_descendants(nodes, root_id, selected_nodes)


class SelectorConfig:
    """
    Represents a select/exclude statement.
    Supports to load it from a string.
    """

    def __init__(self, project_dir: Path | None, statement: str):
        """
        Create a selector config file.

        :param project_dir: Directory to a dbt project
        :param statement: dbt statement as passed within select and exclude arguments

        References:
        https://docs.getdbt.com/reference/node-selection/syntax
        https://docs.getdbt.com/reference/node-selection/yaml-selectors
        """
        self.project_dir = project_dir
        self.paths: list[Path] = []
        self.tags: list[str] = []
        self.fqns: list[str] = []
        self.config: dict[str, str] = {}
        self.other: list[str] = []
        self.graph_selectors: list[GraphSelector] = []
        self.sources: list[str] = []
        self.exposures: list[str] = []
        self.packages: list[str] = []
        self.groups: list[str] = []
        self.bare_identifiers: list[str] = (
            []
        )  # bare strings: match by package_name, node name or folder name (dbt ls-like)
        self.resource_types: list[str] = []
        self.exclude_resource_types: list[str] = []
        self.load_from_statement(statement)

    @property
    def is_empty(self) -> bool:
        return not (
            self.paths
            or self.tags
            or self.fqns
            or self.config
            or self.graph_selectors
            or self.other
            or self.sources
            or self.exposures
            or self.packages
            or self.groups
            or self.bare_identifiers
            or self.resource_types
            or self.exclude_resource_types
        )

    def load_from_statement(self, statement: str) -> None:
        """
        Load in-place select parameters.
        Raises an exception if they are not yet implemented in Cosmos.

        :param statement: dbt statement as passed within select and exclude arguments

        References:
        https://docs.getdbt.com/reference/node-selection/syntax
        https://docs.getdbt.com/reference/node-selection/yaml-selectors
        """
        items = statement.split(",")

        for item in items:
            regex_match = re.search(GRAPH_SELECTOR_REGEX, item)
            if regex_match:
                precursors, node_name, descendants = regex_match.groups()
                if node_name is None:
                    ...
                elif precursors or descendants:
                    self._parse_unknown_selector(item)
                else:
                    self._handle_no_precursors_or_descendants(item, node_name)

    def _handle_no_precursors_or_descendants(self, item: str, node_name: str) -> None:
        prefix_handlers = {
            PATH_SELECTOR: self._parse_path_selector,
            TAG_SELECTOR: self._parse_tag_selector,
            CONFIG_SELECTOR: self._parse_config_selector,
            SOURCE_SELECTOR: self._parse_source_selector,
            EXPOSURE_SELECTOR: self._parse_exposure_selector,
            PACKAGE_SELECTOR: self._parse_package_selector,
            GROUP_SELECTOR: self._parse_group_selector,
            RESOURCE_TYPE_SELECTOR: self._parse_resource_type_selector,
            EXCLUDE_RESOURCE_TYPE_SELECTOR: self._parse_exclude_resource_type_selector,
            FQN_SELECTOR: self._parse_fqn_selector,
        }
        for prefix, handler in prefix_handlers.items():
            if node_name.startswith(prefix):
                handler(item)
                return
        if "/" in node_name:
            self._parse_path_selector(f"{PATH_SELECTOR}{node_name}")
        elif self._is_bare_identifier(node_name):
            self._parse_bare_identifier(node_name)
        else:
            self._parse_unknown_selector(item)

    def _is_bare_identifier(self, value: str) -> bool:
        """True if value is a bare selector: no : / + @ .
        Resolved at selection time as package name or node name"""
        return not any(c in value for c in ":/+@.")

    def _parse_bare_identifier(self, value: str) -> None:
        """Store bare identifier; at selection time match by node.package_name or node.name."""
        name = value.strip()
        if name:
            self.bare_identifiers.append(name)

    def _parse_unknown_selector(self, item: str) -> None:
        if item:
            graph_selector = GraphSelector.parse(item)
            if graph_selector is not None:
                self.graph_selectors.append(graph_selector)
            else:
                self.other.append(item)
                logger.warning("Unsupported select statement: %s", item)

    def _parse_config_selector(self, item: str) -> None:
        index = len(CONFIG_SELECTOR)
        key, value = item[index:].split(":")

        if key in SUPPORTED_CONFIG or key.startswith(CONFIG_META_PATH):
            self.config[key] = value

    def _parse_tag_selector(self, item: str) -> None:
        index = len(TAG_SELECTOR)
        self.tags.append(item[index:])

    def _parse_fqn_selector(self, item: str) -> None:
        """Parse fqn: selector; appends the fully qualified name (value after 'fqn:') to self.fqns."""
        index = len(FQN_SELECTOR)
        self.fqns.append(item[index:].strip())

    def _parse_path_selector(self, item: str) -> None:
        index = len(PATH_SELECTOR)
        if self.project_dir:
            self.paths.append(self.project_dir / Path(item[index:].rstrip("*")))
        else:
            self.paths.append(Path(item[index:]))

    def _parse_resource_type_selector(self, item: str) -> None:
        index = len(RESOURCE_TYPE_SELECTOR)
        resource_type_value = item[index:].strip()
        self.resource_types.append(resource_type_value)

    def _parse_exclude_resource_type_selector(self, item: str) -> None:
        index = len(EXCLUDE_RESOURCE_TYPE_SELECTOR)
        resource_type_value = item[index:].strip()
        self.exclude_resource_types.append(resource_type_value)

    def _parse_source_selector(self, item: str) -> None:
        index = len(SOURCE_SELECTOR)
        source_name = item[index:].strip()
        self.sources.append(source_name)

    def _parse_exposure_selector(self, item: str) -> None:
        index = len(EXPOSURE_SELECTOR)
        exposure_name = item[index:].strip()
        self.exposures.append(exposure_name)

    def _parse_package_selector(self, item: str) -> None:
        index = len(PACKAGE_SELECTOR)
        package_name = item[index:].strip()
        if not package_name:
            raise CosmosValueError(
                "package: selector requires a non-empty package name (e.g. select=['package:dbt_artifacts'])"
            )
        self.packages.append(package_name)

    def _parse_group_selector(self, item: str) -> None:
        index = len(GROUP_SELECTOR)
        group_name = item[index:].strip()
        if not group_name:
            raise CosmosValueError(
                "group: selector requires a non-empty group name (e.g. select=['group:customer_mart'])"
            )
        self.groups.append(group_name)

    def __repr__(self) -> str:
        return (
            "SelectorConfig("
            + f"paths={self.paths}, "
            + f"tags={self.tags}, "
            + f"fqns={self.fqns}, "
            + f"config={self.config}, "
            + f"sources={self.sources}, "
            + f"resource={self.resource_types}, "
            + f"exposures={self.exposures}, "
            + f"packages={self.packages}, "
            + f"groups={self.groups}, "
            + f"bare_identifiers={self.bare_identifiers}, "
            + f"exclude_resource={self.exclude_resource_types}, "
            + f"other={self.other}, "
            + f"graph_selectors={self.graph_selectors})"
        )


class NodeSelector:
    """
    Class to select nodes based on a selector config.

    :param nodes: Dictionary mapping dbt nodes (node.unique_id to node)
    :param config: User-defined select statements
    """

    def __init__(self, nodes: dict[str, DbtNode], config: SelectorConfig) -> None:
        self.nodes = nodes
        self.config = config
        self.selected_nodes: set[str] = set()

    @property
    def select_nodes_ids_by_intersection(self) -> set[str]:
        """
        Return a list of node ids which matches the configuration defined in config.

        References:
        https://docs.getdbt.com/reference/node-selection/syntax
        https://docs.getdbt.com/reference/node-selection/yaml-selectors
        """
        if self.config.is_empty:
            return set(self.nodes.keys())

        for source_selection in self.config.sources:
            _warn_if_invalid_source_selector(source_selection)

        selected_nodes: set[str] = set()
        self.visited_nodes: set[str] = set()

        if self.config.graph_selectors:
            graph_selected_nodes = self.select_by_graph_operator()
            for node_id in graph_selected_nodes:
                # When using dbt-loom for cross-project references, external nodes are filtered out
                # during manifest loading but may be collected during graph traversal via depends_on.
                # Skip these external node IDs that don't exist in the nodes dict.
                if node_id not in self.nodes:
                    continue
                node = self.nodes[node_id]
                if self._should_include_node(node_id, node):
                    selected_nodes.add(node_id)
        else:
            for node_id, node in self.nodes.items():
                if self._should_include_node(node_id, node):
                    selected_nodes.add(node_id)

        self.selected_nodes = selected_nodes
        return selected_nodes

    def _should_include_based_on_meta(self, node: DbtNode, config: dict[Any, Any]) -> bool:

        # Deal with meta properties
        selector_meta_patterns = {key: value for key, value in config.items() if key.startswith(CONFIG_META_PATH)}
        if selector_meta_patterns:
            for key, value in selector_meta_patterns.items():
                if not _check_nested_value_in_dict(node.config, f"{key}:{value}"):
                    return False
                config.pop(key)
        return True

    def _should_include_based_on_non_meta_and_non_tag_config(self, node: DbtNode, config: dict[Any, Any]) -> bool:
        node_non_meta_or_tag_config = {
            key: value
            for key, value in node.config.items()
            if key in SUPPORTED_CONFIG and key != "tag" and not key.startswith(CONFIG_META_PATH)
        }

        if not (config.items() <= node_non_meta_or_tag_config.items()):
            return False

        if not self._is_config_subset(node_non_meta_or_tag_config):
            return False
        return True

    def _should_include_node(self, node_id: str, node: DbtNode) -> bool:
        """
        Checks if a single node should be included. Only runs once per node with caching."""
        logger.debug("Inspecting if the node <%s> should be included.", node_id)
        if node_id in self.visited_nodes:
            return node_id in self.selected_nodes

        self.visited_nodes.add(node_id)

        if not self._is_tags_subset(node):
            logger.debug("Excluding node <%s>", node_id)
            return False

        # Remove 'tags' as they've already been filtered for
        config_copy = copy.deepcopy(self.config.config)
        config_copy.pop("tags", None)

        # Handle other config attributes, including meta and general config
        if not self._should_include_based_on_meta(
            node, config_copy
        ) or not self._should_include_based_on_non_meta_and_non_tag_config(node, config_copy):
            return False

        if not self._passes_selector_filters(node):
            return False

        return True

    def _passes_selector_filters(self, node: DbtNode) -> bool:
        """Return True if node matches all configured selector filters.

        Filters: path, fqn, resource_type, exclude_resource_type, source, exposure, package, group,
        bare identifier.
        """
        if self.config.paths and not self._is_path_matching(node):
            return False
        if self.config.fqns and not self._is_fqn_matching(node):
            return False
        if self.config.resource_types and not self._is_resource_type_matching(node):
            return False
        if self.config.exclude_resource_types and self._is_exclude_resource_type_matching(node):
            return False
        if self.config.sources and not self._is_source_matching(node):
            return False
        if self.config.exposures and not self._is_exposure_matching(node):
            return False

        if self.config.packages and not self._is_package_matching(node):
            return False

        if self.config.groups and not self._is_group_matching(node):
            return False

        if self.config.bare_identifiers and not self._is_bare_identifier_matching(node):
            return False

        return True

    def _is_fqn_matching(self, node: DbtNode) -> bool:
        """Checks if the node's fully qualified name exactly matches any of the config's fqn selector values."""
        node_fqn = _node_fqn_str(node)
        if node_fqn is None or not _is_matched_by_fqn_method(node):
            return False
        return any(_fqn_matches(node_fqn, fqn_value) for fqn_value in self.config.fqns)

    def _is_resource_type_matching(self, node: DbtNode) -> bool:
        """Checks if the node's resource type is a subset of the config's resource type."""
        if node.resource_type.value not in self.config.resource_types:
            return False
        return True

    def _is_exclude_resource_type_matching(self, node: DbtNode) -> bool:
        """Checks if the node's resource type is a subset of the config's exclude resource type."""
        return node.resource_type.value in self.config.exclude_resource_types

    def _is_source_matching(self, node: DbtNode) -> bool:
        """Checks if the node matches any of the config's ``source:`` selectors."""
        return any(_source_selector_matches(node, source) for source in self.config.sources)

    def _is_exposure_matching(self, node: DbtNode) -> bool:
        """Checks if the node's exposure is a subset of the config's exposure."""
        if node.resource_type != DbtResourceType.EXPOSURE:
            return False
        if node.resource_name not in self.config.exposures:
            return False
        return True

    def _is_package_matching(self, node: DbtNode) -> bool:
        """Checks if the node's package is in the config's package list."""
        return (node.package_name or "") in self.config.packages

    def _is_group_matching(self, node: DbtNode) -> bool:
        """Checks if the node's dbt group is in the config's group list. Ungrouped nodes never match."""
        return node.config.get("group") in self.config.groups

    def _is_bare_identifier_matching(self, node: DbtNode) -> bool:
        """Match bare identifiers via :func:`_node_matches_bare_identifier` (dbt fqn selector, with a
        package/name/folder fallback when the node has no fqn)."""
        return any(_node_matches_bare_identifier(node, bare) for bare in self.config.bare_identifiers)

    def _is_tags_subset(self, node: DbtNode) -> bool:
        """Checks if the config's tags are a subset of the node's effective tags."""
        return set(self.config.tags) <= self._effective_tags(node)

    def _effective_tags(self, node: DbtNode) -> set[str]:
        # A test also carries the tags of every parent, so ``tag:x`` follows a tagged model to its tests like dbt's
        # default indirect selection; ``node.tags`` itself is left untouched, so graph operators (``+tag:x``) start
        # only from nodes that carry the tag.
        tags = set(node.tags)
        if node.resource_type == DbtResourceType.TEST:
            for parent_id in node.depends_on or []:
                tags.update(getattr(self.nodes.get(parent_id), "tags", []))
        return tags

    def _is_config_subset(self, node_config: dict[str, Any]) -> bool:
        """Checks if the node's config is a subset of the config's config."""
        config_tags = self.config.config.get("tags")
        if config_tags and config_tags not in node_config.get("tags", []):
            return False
        return True

    def _is_path_matching(self, node: DbtNode) -> bool:
        """Checks if the node's path is a subset of the config's paths."""
        for filter_path in self.config.paths:
            if filter_path in node.file_path.parents or filter_path == node.file_path:
                return True

        # if it's a test coming from a schema.yml file, check the model's file_path
        if node.resource_type == DbtResourceType.TEST and node.file_path.name == "schema.yml":
            # try to get the corresponding model from node.depends_on
            if len(node.depends_on) == 1:
                model_node = self.nodes.get(node.depends_on[0])
                if model_node:
                    return self._should_include_node(node.depends_on[0], model_node)
        return False

    def select_by_graph_operator(self) -> set[str]:
        """
        Return a list of node ids which match the configuration defined in the config.

        Return all nodes that are parents (or parents from parents) of the root defined in the configuration.

        References:
        https://docs.getdbt.com/reference/node-selection/syntax
        https://docs.getdbt.com/reference/node-selection/yaml-selectors
        """
        selected_nodes_by_selector: list[set[str]] = []

        for graph_selector in self.config.graph_selectors:
            selected_nodes_by_selector.append(graph_selector.filter_nodes(self.nodes))
        return set.intersection(*selected_nodes_by_selector)


def retrieve_by_label(statement_list: list[str], label: str) -> set[str]:
    """
    Return a set of values associated with a label.

    Example:
        >>> values = retrieve_by_label(["path:/tmp,tag:a", "tag:b,path:/home"])
        >>> values
        {"a", "b"}
    """
    label_values: set[str] = set()
    for statement in statement_list:
        config = SelectorConfig(Path(), statement)
        item_values = getattr(config, label)
        label_values.update(item_values)

    return label_values


class YamlSelectors:
    """
    Parses and manages dbt YAML selector definitions from the manifest.

    This class handles the parsing of selector definitions that come from a dbt manifest file,
    converting them into syntax compatible with Cosmos node selection. The manifest provides
    selectors in a preprocessed format (dict keyed by selector name) rather than the original
    selectors.yml file format (list of selector objects).

    **Important**: This parser expects the manifest's preprocessed selector format and was NOT
    designed to support parsing selectors.yml files directly. Attempting to parse a selectors.yml
    file may result in errors.

    **Limitations**: This implementation does not support the `default` or `indirect_selection`
    properties from the dbt selector specification. It focuses on the core selection logic:
    union, intersection, and method-based selector definitions.

    Instances of this class should be created using the `parse` class method.

    :param raw_selectors: dict[str, dict[str, Any]] - The original, unparsed selector definitions from the manifest
    :param parsed_selectors: dict[str, dict[str, Any]] - The processed selector definitions converted to Cosmos format

    :property raw: dict[str, dict[str, Any]]
        The original unparsed selector definitions from the manifest.
    :property parsed: dict[str, dict[str, Any]]
        The parsed selector definitions in Cosmos format.
    :property impl_version: str
        The source code of the YamlSelectors implementation, used for change detection.

    References:
        https://docs.getdbt.com/reference/node-selection/yaml-selectors
    """

    # Each combination of the nested unions of an intersection is a statement to evaluate on all the nodes.
    MAX_INTERSECTION_COMBINATIONS = 1000

    # ``exclude`` applies to every selected node, so it cannot hold the exclude of a single item of a union. The union
    # adds this message to it instead, and an intersection that contains the union reports the message as an error.
    UNION_ITEM_EXCLUDE_ERROR = (
        "An 'exclude' on a single item of a 'union' is not supported inside an 'intersection'. "
        "Exclude from the whole 'union' or 'intersection' instead."
    )

    def __init__(self, raw_selectors: dict[str, dict[str, Any]], parsed_selectors: dict[str, dict[str, Any]]):
        self._raw = raw_selectors
        self._parsed = parsed_selectors

    @property
    def raw(self) -> dict[str, dict[str, Any]]:
        """
        Get the original unparsed selector definitions.

        :return: dict[str, dict[str, Any]] - Dictionary containing the raw YAML structure
        """
        return self._raw

    @property
    def parsed(self) -> dict[str, dict[str, Any]]:
        """
        Get the parsed selector definitions in Cosmos format.

        :return: dict[str, dict[str, Any]] - Dictionary mapping selector names to their parsed definitions with select/exclude lists
        """
        return self._parsed

    @cached_property
    def impl_version(self) -> str:
        """
        Get a hash of the YamlSelectors implementation for version detection.

        This property retrieves the source code of the YamlSelectors class and returns its MD5 hash,
        which can be used to detect changes in the selector parsing logic (e.g., for cache invalidation).
        The hash is computed once and cached for the lifetime of the instance.

        :return: str - MD5 hash (32 hex characters) of the YamlSelectors class source code
        """
        source_code = inspect.getsource(self.__class__)
        return hashlib.md5(source_code.encode()).hexdigest()

    def get_raw(self, selector_name: str, default: Any = None) -> dict[str, Any] | Any:
        """
        Retrieve a raw selector definition by name.

        :param selector_name: str - Name of the selector to retrieve
        :param default: Any - Default value to return if selector is not found
        :return: dict[str, Any] | Any - The raw selector definition or the default value
        """
        return self.raw.get(selector_name, default)

    def get_parsed(self, selector_name: str, default: Any = None) -> dict[str, Any] | Any:
        """
        Retrieve a parsed selector definition by name.

        :param selector_name: str - Name of the selector to retrieve
        :param default: Any - Default value to return if selector is not found
        :return: dict[str, Any] | Any - The parsed selector definition or the default value
        :raises CosmosValueError: If the selector has parsing errors
        """
        parsed_selector = self.parsed.get(selector_name, default)

        if parsed_selector and isinstance(parsed_selector, dict):
            errors = parsed_selector.get("errors", [])

            if errors:
                error_list = "\n  - ".join(errors)
                error_message = f"Error(s) parsing selector '{selector_name}':\n  - {error_list}"
                raise CosmosValueError(error_message)

        return parsed_selector

    @staticmethod
    def _get_list_dicts(dct: dict[str, Any], key: str) -> tuple[list[dict[str, Any]], list[str]]:
        """
        Extract and validate a list of dictionaries from a given key in a dictionary.

        This helper method retrieves a value from a dictionary and ensures it's a list containing
        only dictionaries with string keys.

        :param dct: dict[str, Any] - The dictionary to extract from
        :param key: str - The key to look up in the dictionary
        :return: tuple[list[dict[str, Any]], list[str]] - Tuple of (list of dictionaries, list of error messages)
        """
        values = dct[key]
        if not isinstance(values, list):
            return ([], [f"Invalid value for key '{key}'. Expected a list."])

        result: list[dict[str, Any]] = []
        errors: list[str] = []

        for value in values:
            if isinstance(value, dict):
                if all(isinstance(value_key, str) for value_key in value):
                    result.append(value)
                else:
                    for value_key in value:
                        if not isinstance(value_key, str):
                            errors.append(
                                f'Expected all keys to "{key}" dict to be strings, '
                                f'but "{value_key}" is a "{type(value_key)}"'
                            )
            else:
                errors.append(f'Invalid value type {type(value)} in key "{key}", expected dict (value: {value}).')

        return (result, errors)

    @staticmethod
    def _parse_selection_graph_operators(
        selector: str | None,
        parents: bool,
        children: bool,
        parents_depth: int,
        children_depth: int,
        childrens_parents: bool,
    ) -> tuple[str | None, str | None]:
        """
        Apply graph operator syntax to a selector string.

        Transforms a selector by adding graph operators (+, @) based on the specified parameters.
        These operators control traversal of the DAG to include parents, children, or both.

        :param selector: str | None - The base selector string to modify (None if there was a parse error)
        :param parents: bool - Whether to include parent nodes
        :param children: bool - Whether to include child nodes
        :param parents_depth: int - Number of parent generations to include (0 for all)
        :param children_depth: int - Number of child generations to include (0 for all)
        :param childrens_parents: bool - Whether to use the @ operator (all ancestors of children)
        :return: tuple[str | None, str | None] - Tuple of (selector string with graph operators or None, error message or None)

        Examples:
            - selector="my_model", parents=True, children=False -> ("+my_model", None)
            - selector="my_model", parents=True, children=True, parents_depth=2 -> ("2+my_model+", None)
            - selector="my_model", childrens_parents=True -> ("@my_model", None)
        """
        if not selector:
            return (selector, None)

        if childrens_parents and (parents_depth or children_depth):
            return (selector, "childrens_parents cannot be combined with parents_depth or children_depth.")

        if childrens_parents:
            return (f"{AT_SELECTOR}{selector}", None)

        if parents:
            prefix = f"{parents_depth}{PLUS_SELECTOR}" if parents_depth > 0 else PLUS_SELECTOR
            selector = f"{prefix}{selector}"

        if children:
            suffix = f"{PLUS_SELECTOR}{children_depth}" if children_depth > 0 else PLUS_SELECTOR
            selector = f"{selector}{suffix}"

        return (selector, None)

    @staticmethod
    def _parse_selection_from_cosmos_spec(method: str, value: str) -> tuple[str | None, str | None]:
        """
        Convert a dbt YAML selector method and value into Cosmos selector syntax.

        Maps dbt's method-based selector definitions to Cosmos's string-based selector format.
        For example, method="tag" and value="nightly" becomes "tag:nightly".

        :param method: str - The selector method (e.g., "tag", "path", "config.materialized")
        :param value: str - The value for the selector method
        :return: tuple[str | None, str | None] - Tuple of (selector string or None, error message or None)

        Examples:
            - method="tag", value="nightly" -> ("tag:nightly", None)
            - method="path", value="models/" -> ("path:models/", None)
            - method="fqn", value="*" -> ("", None)
            - method="fqn", value="jaffle_shop.customers" -> ("fqn:jaffle_shop.customers", None)
            - method="config.materialized", value="view" -> ("config.materialized:view", None)
        """
        if method == "fqn":
            return "" if value == "*" else f"{FQN_SELECTOR}{value}", None

        method_mappings = {
            TAG_SELECTOR[:-1]: TAG_SELECTOR,
            PATH_SELECTOR[:-1]: PATH_SELECTOR,
            SOURCE_SELECTOR[:-1]: SOURCE_SELECTOR,
            EXPOSURE_SELECTOR[:-1]: EXPOSURE_SELECTOR,
            GROUP_SELECTOR[:-1]: GROUP_SELECTOR,
            RESOURCE_TYPE_SELECTOR[:-1]: RESOURCE_TYPE_SELECTOR,
            EXCLUDE_RESOURCE_TYPE_SELECTOR[:-1]: EXCLUDE_RESOURCE_TYPE_SELECTOR,
        }

        for method_prefix, selector_prefix in method_mappings.items():
            if method == method_prefix:
                return (f"{selector_prefix}{value}", None)

        if _is_supported_config_selector(method):
            return (f"{method}:{value}", None)

        return (None, f"Unsupported selector method: '{method}'")

    @classmethod
    def _parse_selector(cls, dct: dict[str, Any]) -> tuple[str | None, list[str]]:
        """
        Parse a single selector definition dictionary into a Cosmos selector string.

        Processes a selector definition that includes method, value, and optional graph operators
        (parents, children, etc.) and converts it to Cosmos selector syntax.

        :param dct: dict[str, Any] - Dictionary containing selector definition with keys like 'method', 'value',
                   'parents', 'children', 'parents_depth', 'children_depth', 'childrens_parents'
        :return: tuple[str | None, list[str]] - Tuple of (selector string or None, list of error messages)

        Example Input:
            {
                "method": "tag",
                "value": "nightly",
                "children": True,
                "children_depth": 2
            }

        Example Output:
            ("tag:nightly+2", [])
        """
        method = dct["method"]
        value = dct["value"]
        parents = dct.get("parents", False)
        children = dct.get("children", False)
        parents_depth = dct.get("parents_depth", 0)
        children_depth = dct.get("children_depth", 0)
        childrens_parents = dct.get("childrens_parents", False)

        errors: list[str] = []

        if not isinstance(parents_depth, int):
            errors.append(f"parents_depth must be an integer, got {type(parents_depth)}: {parents_depth}")
        if not isinstance(children_depth, int):
            errors.append(f"children_depth must be an integer, got {type(children_depth)}: {children_depth}")

        if errors:
            return (None, errors)

        selector, error = cls._parse_selection_from_cosmos_spec(method, value)
        if error:
            errors.append(error)
            return (None, errors)

        selector, error = cls._parse_selection_graph_operators(
            selector, parents, children, parents_depth, children_depth, childrens_parents
        )
        if error:
            errors.append(error)

        return (selector, errors)

    @classmethod
    def _parse_exclusions(
        cls, definition: dict[str, Any], cache: dict[str, tuple[list[str], list[str]]] | None = None
    ) -> tuple[list[str], list[str]]:
        """
        Parse exclusion definitions from a selector definition.

        Extracts and processes 'exclude' clauses from a selector definition, recursively
        parsing any nested definitions.

        :param definition: dict[str, Any] - Dictionary containing the selector definition with an 'exclude' key
        :param cache: dict[str, tuple[list[str], list[str]]] - Cache of previously parsed selectors for reference resolution
        :return: tuple[list[str], list[str]] - Tuple of (exclusion selector strings, error messages)
        """
        cache = cache or {}
        exclude: list[str] = []
        errors: list[str] = []

        exclusions, definition_errors = cls._get_list_dicts(definition, "exclude")
        errors.extend(definition_errors)

        for exclusion in exclusions:
            excl, _, parse_errors = cls._parse_from_definition(exclusion, cache=cache)
            exclude.extend(excl)
            errors.extend(parse_errors)

        return (exclude, errors)

    @classmethod
    def _parse_include_exclude_subdefs(
        cls,
        definitions: list[dict[str, Any]],
        cache: dict[str, tuple[list[str], list[str]]],
    ) -> tuple[list[tuple[list[str], list[str]]], list[str], list[str]]:
        """
        Parse a list of selector subdefinitions into inclusions and an exclude list.

        Processes a list of selector definitions, separating them into inclusions and exclusions.
        Handles nested definitions and prevents multiple exclude clauses at the same level.

        :param definitions: list[dict[str, Any]] - List of selector definition dictionaries
        :param cache: dict[str, tuple[list[str], list[str]]] - Cache of previously parsed selectors for reference resolution
        :return: Tuple of (inclusions, exclude_list, error messages), with one (include_list, exclude_list) in
            inclusions for each subdefinition that is not an exclude clause
        """
        inclusions: list[tuple[list[str], list[str]]] = []
        exclude: list[str] = []
        errors: list[str] = []

        for definition in definitions:
            if isinstance(definition, dict) and "exclude" in definition:
                # Do not allow multiple exclude: defs at the same level
                if exclude:
                    yaml_sel_cfg = yaml.dump(definition)
                    errors.append(
                        f"You cannot provide multiple exclude arguments to the "
                        f"same selector set operator:\n{yaml_sel_cfg}"
                    )
                else:
                    definition_exclude, excl_errors = cls._parse_exclusions(definition, cache=cache)
                    exclude.extend(definition_exclude)
                    errors.extend(excl_errors)
            else:
                definition_include, nested_exclude, parse_errors = cls._parse_from_definition(definition, cache=cache)
                inclusions.append((definition_include, nested_exclude))
                errors.extend(parse_errors)

        return (inclusions, exclude, errors)

    @classmethod
    def _parse_union_definition(
        cls,
        definition: dict[str, Any],
        cache: dict[str, tuple[list[str], list[str]]] | None = None,
    ) -> tuple[list[str], list[str], list[str]]:
        """
        Parse a union selector definition.

        A union combines multiple selectors with OR logic - nodes matching any of the
        subdefinitions will be included.

        :param definition: dict[str, Any] - Dictionary containing a 'union' key with a list of selector definitions
        :param cache: dict[str, tuple[list[str], list[str]]] - Cache of previously parsed selectors for reference resolution
        :return: tuple[list[str], list[str], list[str]] - Tuple of (include_list, exclude_list, error messages)

        Example Input:
            {
                "union": [
                    {"method": "tag", "value": "nightly"},
                    {"method": "path", "value": "models/staging"}
                ]
            }

        Example Output:
            (["tag:nightly", "path:models/staging"], [], [])
        """
        cache = cache or {}
        errors: list[str] = []

        union_def_parts, definition_errors = cls._get_list_dicts(definition, "union")
        errors.extend(definition_errors)

        inclusions, exclude, parse_errors = cls._parse_include_exclude_subdefs(union_def_parts, cache=cache)
        include = [selector for part_include, _ in inclusions for selector in part_include]
        if any(part_exclude for _, part_exclude in inclusions):
            exclude.append(cls.UNION_ITEM_EXCLUDE_ERROR)
        errors.extend(parse_errors)

        return (include, exclude, errors)

    @classmethod
    def _parse_intersection_definition(
        cls,
        definition: dict[str, Any],
        cache: dict[str, tuple[list[str], list[str]]],
    ) -> tuple[list[str], list[str], list[str]]:
        """
        Parse an intersection selector definition.

        An intersection combines multiple selectors with AND logic - only nodes matching all
        subdefinitions will be included. In Cosmos syntax, this is represented by joining
        selectors with commas.

        :param definition: dict[str, Any] - Dictionary containing an 'intersection' key with a list of selector definitions
        :param cache: dict[str, tuple[list[str], list[str]]] - Cache of previously parsed selectors for reference resolution
        :return: tuple[list[str], list[str], list[str]] - Tuple of (include_list, exclude_list, error messages)

        Example Input:
            {
                "intersection": [
                    {"method": "tag", "value": "nightly"},
                    {"method": "config.materialized", "value": "view"}
                ]
            }

        Example Output:
            (["tag:nightly,config.materialized:view"], [], [])

        A nested union is distributed over the intersection, so ``(tag:nightly or tag:hourly) and tag:finance`` becomes
        ``["tag:nightly,tag:finance", "tag:hourly,tag:finance"]``.
        """
        errors: list[str] = []

        intersection_def_parts, definition_errors = cls._get_list_dicts(definition, "intersection")
        errors.extend(definition_errors)

        inclusions, exclude, parse_errors = cls._parse_include_exclude_subdefs(intersection_def_parts, cache=cache)
        errors.extend(parse_errors)

        # A part can hold alternatives, such as a nested union, so combine each alternative of a part with each one of
        # the others. A part that yields no selectors, such as a bare ``fqn:*``, is left out of the combinations.
        alternatives = [part_include for part_include, _ in inclusions if part_include]
        # What a part excludes is not in the intersection either.
        exclude = exclude + [selector for _, part_exclude in inclusions for selector in part_exclude]

        unsupported: list[str] = []
        if cls.UNION_ITEM_EXCLUDE_ERROR in exclude and cls.UNION_ITEM_EXCLUDE_ERROR not in errors:
            unsupported.append(cls.UNION_ITEM_EXCLUDE_ERROR)
        combinations = math.prod(len(part) for part in alternatives)
        if combinations > cls.MAX_INTERSECTION_COMBINATIONS:
            unsupported.append(
                f"An 'intersection' of 'union' definitions has {combinations} combinations of their items, more than "
                f"the maximum of {cls.MAX_INTERSECTION_COMBINATIONS}. Use fewer or smaller unions."
            )
        if unsupported:
            errors.extend(unsupported)
            # A selector that refers to this one does not raise these errors. Require all the alternatives at once, so a
            # reference that selects does not add nodes that should be excluded. A reference under ``exclude`` can still
            # exclude too few nodes.
            alternatives = [[selector] for part in alternatives for selector in part]

        intersection = (
            [",".join(combination) for combination in itertools.product(*alternatives)] if alternatives else []
        )

        return (intersection, exclude, errors)

    @classmethod
    def _parse_method_definition(
        cls,
        definition: dict[str, Any],
        cache: dict[str, tuple[list[str], list[str]]],
    ) -> tuple[list[str], list[str], list[str]]:
        """
        Parse a method-based selector definition.

        Handles selector definitions that use the 'method' and 'value' keys, including
        special handling for the 'selector' method which references other named selectors.

        :param definition: dict[str, Any] - Dictionary containing 'method' and 'value' keys, and optionally 'exclude'
        :param cache: dict[str, tuple[list[str], list[str]]] - Cache of previously parsed selectors for reference resolution
        :return: tuple[list[str], list[str], list[str]] - Tuple of (include_list, exclude_list, error messages)

        Example Input (method-based):
            {
                "method": "tag",
                "value": "nightly",
                "exclude": [{"method": "path", "value": "models/archived"}]
            }

        Example Output:
            (["tag:nightly"], ["path:models/archived"], [])

        Example Input (selector reference):
            {
                "method": "selector",
                "value": "my_existing_selector"
            }

        Example Output:
            Returns the cached tuple of (include_list, exclude_list, []) from the referenced selector
        """
        exclude: list[str] = []
        errors: list[str] = []

        if definition.get("method") == "selector":
            sel_def = definition.get("value")
            if sel_def not in cache:
                errors.append(f"Existing selector definition for {sel_def} not found.")
                return ([], [], errors)
            return (*cache[definition["value"]], [])
        elif "method" in definition and "value" in definition:
            dct = definition
            if "exclude" in definition:
                exclude, excl_errors = cls._parse_exclusions(definition, cache=cache)
                errors.extend(excl_errors)
                dct = {k: v for k, v in dct.items() if k != "exclude"}
        else:
            errors.append(f"Expected 'method' and 'value' keys, but got {list(definition)}")
            return ([], [], errors)

        selector, parse_errors = cls._parse_selector(dct)
        errors.extend(parse_errors)

        include = [selector] if selector else []

        return (include, exclude, errors)

    @classmethod
    def _parse_from_definition(
        cls,
        definition: dict[str, Any],
        cache: dict[str, tuple[list[str], list[str]]],
        rootlevel: bool = False,
    ) -> tuple[list[str], list[str], list[str]]:
        """
        Recursively parse a selector definition into include and exclude lists.

        This is the main entry point for parsing selector definitions. It handles union,
        intersection, and method-based definitions, delegating to the appropriate
        specialized parsing method.

        :param definition: dict[str, Any] - The selector definition dictionary to parse
        :param cache: dict[str, tuple[list[str], list[str]]] - Cache of previously parsed selectors for reference resolution
        :param rootlevel: bool - Whether this is a root-level selector (affects validation rules)
        :return: tuple[list[str], list[str], list[str]] - Tuple of (include_list, exclude_list, error messages)

        Note:
            Root-level selectors can only have a single 'union' or 'intersection' key.
            CLI-style string definitions and key-value pairs are not supported - use
            method-based definitions instead.
        """
        errors: list[str] = []

        if (
            isinstance(definition, dict)
            and ("union" in definition or "intersection" in definition)
            and rootlevel
            and len(definition) > 1
        ):
            keys = ",".join(definition.keys())
            errors.append(
                f"Only a single 'union' or 'intersection' key is allowed "
                f"in a root level selector definition; found {keys}."
            )
            return ([], [], errors)

        if "union" in definition:
            select, exclude, parse_errors = cls._parse_union_definition(definition, cache=cache)
            errors.extend(parse_errors)
        elif "intersection" in definition:
            select, exclude, parse_errors = cls._parse_intersection_definition(definition, cache=cache)
            errors.extend(parse_errors)
        elif "method" in definition:
            select, exclude, parse_errors = cls._parse_method_definition(definition, cache=cache)
            errors.extend(parse_errors)
        else:
            # Rejects CLI-style string definitions (e.g., definition: "tag:my_tag")
            # These should be structured as method-value definitions instead
            #
            # Rejects key-value definitions (e.g., tag: my_tag, path: models/, etc.)
            # These should be structured as method-value definitions instead
            errors.append(
                f"Expected to find union, intersection, or method definition, instead "
                f"found {type(definition)}: {definition}"
            )
            return ([], [], errors)

        return (select, exclude, errors)

    @classmethod
    def parse(cls, selectors: dict[str, dict[str, Any]], lax_parsing_enabled: bool) -> YamlSelectors:
        """
        Parse selector definitions from a dbt manifest into a YamlSelectors instance.

        This is the main entry point for parsing manifest selector definitions. It processes all
        selector definitions from the manifest and converts them to Cosmos format.

        :param selectors: dict[str, dict[str, Any]] - Dictionary of selector definitions from the manifest, keyed by selector name
        :param lax_parsing_enabled: bool - Flag to determine whether parser exceptions should be logged instead of raised
        :return: YamlSelectors - A YamlSelectors instance containing both raw and parsed selector definitions

        Example Input:
            {
                "nightly_models": {
                    "name": "nightly_models",
                    "definition": {
                        "method": "tag",
                        "value": "nightly"
                    }
                }
            }

        Example Output:
            YamlSelectors instance with parsed definitions:
            {
                "nightly_models": {
                    "select": ["tag:nightly"],
                    "exclude": None
                }
            }

            Note: An "errors" key will only be present if parsing errors occurred
        """
        result: dict[str, dict[str, Any]] = {}
        cache: dict[str, tuple[list[str], list[str]]] = {}

        for name, definition in selectors.items():
            if not isinstance(definition, dict):
                error_message = (
                    f"Invalid selector definition for '{name}'. Expected a dict, got {type(definition)}: {definition}"
                )
                if lax_parsing_enabled:
                    logger.warning(error_message)
                    continue
                else:
                    raise CosmosValueError(error_message)

            if not definition.get("name") or not definition.get("definition"):
                error_message = f"Selector definition for '{name}' must contain 'name' and 'definition' keys."
                if lax_parsing_enabled:
                    logger.warning(error_message)
                    continue
                else:
                    raise CosmosValueError(
                        f"Selector definition for '{name}' must contain 'name' and 'definition' keys."
                    )

            selector_name = definition["name"]
            selector_definition = definition["definition"]

            select, exclude, parse_errors = cls._parse_from_definition(selector_definition, cache=cache, rootlevel=True)
            cache[selector_name] = (select, exclude)

            # Outside an intersection, the exclude of a union item is ignored.
            exclude = [selector for selector in exclude if selector != cls.UNION_ITEM_EXCLUDE_ERROR]
            result[selector_name] = {
                "select": select if select else None,
                "exclude": exclude if exclude else None,
            }
            if parse_errors:
                result[selector_name]["errors"] = parse_errors

        return cls(selectors, result)


def select_nodes(
    project_dir: Path | None,
    nodes: dict[str, DbtNode],
    select: list[str] | None = None,
    exclude: list[str] | None = None,
) -> dict[str, DbtNode]:
    """
    Given a group of nodes within a project, apply select and exclude filters using
    dbt node selection.

    References:
    https://docs.getdbt.com/reference/node-selection/syntax
    https://docs.getdbt.com/reference/node-selection/yaml-selectors
    """
    select = select or []
    exclude = exclude or []
    if not select and not exclude:
        return nodes
    selected_ids, excluded_ids = select_node_ids(project_dir, nodes, select, exclude)
    return get_nodes_from_subset(nodes, selected_ids - excluded_ids)


def select_node_ids(
    project_dir: Path | None, nodes: dict[str, DbtNode], select: list[str], exclude: list[str]
) -> tuple[set[str], set[str]]:
    """Return the ids matched by ``select`` (all nodes when empty) and by ``exclude``, both against the full graph."""
    validate_filters(exclude, select)
    # `exclude` is resolved against the full graph, not the `select`-narrowed subset, so graph operators (`+tag:x`)
    # still find their root nodes. This matches dbt.
    selected_ids = apply_select_filter(nodes, project_dir, select) if select else set(nodes.keys())
    excluded_ids = apply_exclude_filter(nodes, project_dir, exclude) if exclude else set()
    return selected_ids, excluded_ids


def get_nodes_from_subset(nodes: dict[str, DbtNode], subset_ids: set[str]) -> dict[str, DbtNode]:
    nodes = {id_: nodes[id_] for id_ in subset_ids}
    return nodes


def apply_exclude_filter(nodes: dict[str, DbtNode], project_dir: Path | None, exclude: list[str]) -> set[str]:
    exclude_ids: set[str] = set()
    for statement in exclude:
        config = SelectorConfig(project_dir, statement)
        node_selector = NodeSelector(nodes, config)
        exclude_ids.update(node_selector.select_nodes_ids_by_intersection)
    # dbt's default (eager) indirect selection also excludes every test that depends on an excluded node.
    excluded_test_ids = {
        node_id
        for node_id, node in nodes.items()
        if node.resource_type == DbtResourceType.TEST and any(parent_id in exclude_ids for parent_id in node.depends_on)
    }
    return exclude_ids | excluded_test_ids


def apply_select_filter(nodes: dict[str, DbtNode], project_dir: Path | None, select: list[str]) -> set[str]:
    subset_ids: set[str] = set()
    for statement in select:
        config = SelectorConfig(project_dir, statement)
        node_selector = NodeSelector(nodes, config)
        select_ids = node_selector.select_nodes_ids_by_intersection
        subset_ids.update(select_ids)
    return subset_ids


def validate_filters(exclude: list[str], select: list[str]) -> None:
    """
    Validate select and exclude filters.
    """
    filters = [["select", select], ["exclude", exclude]]
    for filter_type, filter in filters:
        for statement in filter:
            # The ``@`` graph operator can come before any method, except for the resource type ones.
            filter_parameter = statement.removeprefix(AT_SELECTOR)
            if (
                filter_parameter.startswith(PATH_SELECTOR)
                or filter_parameter.startswith(TAG_SELECTOR)
                or filter_parameter.startswith(FQN_SELECTOR)
                or statement.startswith(RESOURCE_TYPE_SELECTOR)
                or statement.startswith(EXCLUDE_RESOURCE_TYPE_SELECTOR)
                or filter_parameter.startswith(SOURCE_SELECTOR)
                or filter_parameter.startswith(EXPOSURE_SELECTOR)
                or filter_parameter.startswith(PACKAGE_SELECTOR)
                or filter_parameter.startswith(GROUP_SELECTOR)
                or PLUS_SELECTOR in filter_parameter
                or _is_supported_config_selector(filter_parameter)
            ):
                continue
            elif ":" in filter_parameter:
                raise CosmosValueError(f"Invalid {filter_type} filter: {statement}")
