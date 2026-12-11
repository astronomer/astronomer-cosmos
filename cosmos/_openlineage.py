"""OpenLineage helpers shared by the Cosmos operators."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

import attrs


def merge_test_run_facets(test_run_facets: list[Any]) -> Any:
    """Merge several ``test`` run facets into one holding all their tests."""
    return attrs.evolve(test_run_facets[0], tests=[test for facet in test_run_facets for test in facet.tests])


def _merge_dataset_facets(facets: dict[str, Any] | None, other: dict[str, Any] | None) -> dict[str, Any]:
    """Add the facets only in ``other`` to ``facets``, and combine their ``dataQualityAssertions``."""
    merged = dict(facets or {})
    for key, facet in (other or {}).items():
        existing = merged.get(key)
        if existing is None:
            merged[key] = facet
        elif key == "dataQualityAssertions" and attrs.has(type(existing)) and hasattr(facet, "assertions"):
            assertions = list(existing.assertions)
            assertions.extend(assertion for assertion in facet.assertions if assertion not in assertions)
            merged[key] = attrs.evolve(existing, assertions=assertions)
    return merged


def _merge_dataset(dataset: Any, other: Any) -> Any:
    """Merge two occurrences of the same OpenLineage input or output dataset into one."""
    if dataset == other or not attrs.has(type(dataset)):
        return dataset
    # Keep the more specific type (e.g. an ``InputDataset`` over a plain ``Dataset``), so no facet field is dropped.
    base = other if issubclass(type(other), type(dataset)) else dataset
    facet_fields = ("facets", "inputFacets", "outputFacets")
    changes = {
        field: _merge_dataset_facets(getattr(dataset, field, None), getattr(other, field, None))
        for field in facet_fields
        if hasattr(base, field)
    }
    return attrs.evolve(base, **changes)


def merge_datasets(datasets: Iterable[Any]) -> list[Any]:
    """Deduplicate datasets by namespace and name, merging the facets of their occurrences."""
    result: list[Any] = []
    positions: dict[tuple[str, str], int] = {}
    for dataset in datasets:
        namespace, name = getattr(dataset, "namespace", None), getattr(dataset, "name", None)
        if isinstance(namespace, str) and isinstance(name, str):
            position = positions.get((namespace, name))
            if position is None:
                positions[(namespace, name)] = len(result)
                result.append(dataset)
            else:
                result[position] = _merge_dataset(result[position], dataset)
        elif dataset not in result:
            result.append(dataset)
    return result
