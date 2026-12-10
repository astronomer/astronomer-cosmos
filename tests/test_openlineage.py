from types import SimpleNamespace

import attrs
import pytest
from openlineage.client.event_v2 import Dataset, InputDataset, OutputDataset
from openlineage.client.facet_v2 import data_quality_assertions_dataset, documentation_dataset

from cosmos._openlineage import merge_datasets, merge_test_run_facets

NAMESPACE = "postgres://host:5432"


def _test_run_classes():
    """``TestRunFacet``/``TestExecution`` from openlineage-python >= 1.47.0, or attrs stand-ins on older versions."""
    try:
        from openlineage.client.facet_v2 import test_run

        return test_run.TestRunFacet, test_run.TestExecution
    except ImportError:

        @attrs.define
        class TestRunFacet:
            tests: list

        @attrs.define
        class TestExecution:
            name: str
            status: str

        return TestRunFacet, TestExecution


def _assertions(*results):
    """A ``dataQualityAssertions`` facet from ``(assertion, success)`` pairs."""
    return data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(
        assertions=[
            data_quality_assertions_dataset.Assertion(assertion=name, success=success) for name, success in results
        ]
    )


def test_merge_test_run_facets():
    """The tests are concatenated in order into a copy of the first facet; the given facets are left untouched."""
    TestRunFacet, TestExecution = _test_run_classes()
    first = TestRunFacet(tests=[TestExecution(name="a", status="pass"), TestExecution(name="b", status="fail")])
    second = TestRunFacet(tests=[TestExecution(name="c", status="skip")])

    merged = merge_test_run_facets([first, second])

    assert merged == attrs.evolve(first, tests=[*first.tests, *second.tests])  # same class, producer and schema URL
    assert [test.name for test in first.tests] == ["a", "b"]
    assert [test.name for test in second.tests] == ["c"]


_a = InputDataset(namespace=NAMESPACE, name="db.public.a")


@pytest.mark.parametrize(
    "datasets, expected",
    [
        pytest.param([], [], id="empty"),
        pytest.param(
            [
                _a,
                InputDataset(namespace=NAMESPACE, name="db.public.b"),
                InputDataset(namespace="snowflake://account", name="db.public.a"),
            ],
            [
                _a,
                InputDataset(namespace=NAMESPACE, name="db.public.b"),
                InputDataset(namespace="snowflake://account", name="db.public.a"),
            ],
            id="distinct_namespace_or_name",
        ),
        pytest.param(
            [
                _a,
                InputDataset(namespace=NAMESPACE, name="db.public.b"),
                InputDataset(namespace=NAMESPACE, name="db.public.a"),
            ],
            [_a, InputDataset(namespace=NAMESPACE, name="db.public.b")],
            id="duplicate_kept_at_first_position",
        ),
        pytest.param([1, 2, 1], [1, 2], id="other_objects_deduplicated_by_equality"),
        pytest.param([{"a": 1}, {"a": 1}, {"b": 2}], [{"a": 1}, {"b": 2}], id="unhashable_objects"),
        pytest.param(
            [SimpleNamespace(namespace=None, name="x"), SimpleNamespace(namespace=None, name="x")],
            [SimpleNamespace(namespace=None, name="x")],
            id="non_string_namespace",
        ),
        pytest.param([1, _a, 1, InputDataset(namespace=NAMESPACE, name="db.public.a"), 2], [1, _a, 2], id="mixed"),
    ],
)
def test_merge_datasets_deduplicates(datasets, expected):
    # The operator passes generators
    assert merge_datasets(dataset for dataset in datasets) == expected


@pytest.mark.parametrize(
    "first_class, dataset_class, own_facets_field",
    [
        pytest.param(InputDataset, InputDataset, "inputFacets", id="input"),
        pytest.param(OutputDataset, OutputDataset, "outputFacets", id="output"),
        # A model run event reads a plain ``Dataset``; a test event on it is an ``InputDataset`` with ``inputFacets``
        pytest.param(Dataset, InputDataset, "inputFacets", id="plain_dataset_first"),
    ],
)
def test_merge_datasets_merges_facets(first_class, dataset_class, own_facets_field):
    """Facets only in later occurrences are added; for a facet in several, the first occurrence wins."""
    first_docs = documentation_dataset.DocumentationDatasetFacet(description="first")
    other_docs = documentation_dataset.DocumentationDatasetFacet(description="other")
    datasets = [
        first_class(namespace=NAMESPACE, name="db.public.a", facets={"documentation": first_docs}),
        dataset_class(namespace=NAMESPACE, name="db.public.a", facets=None, **{own_facets_field: None}),
        dataset_class(
            namespace=NAMESPACE,
            name="db.public.a",
            facets={"documentation": other_docs, "custom": other_docs},
            **{own_facets_field: {"documentation": other_docs}},
        ),
    ]

    [merged] = merge_datasets(datasets)

    assert type(merged) is dataset_class
    assert merged.facets == {"documentation": first_docs, "custom": other_docs}
    assert getattr(merged, own_facets_field) == {"documentation": other_docs}
    assert datasets[0].facets == {"documentation": first_docs}  # the given datasets are left untouched


@pytest.mark.parametrize(
    "first, other, expected",
    [
        pytest.param(
            [("not_null", False), ("unique", False)],
            [("unique", False), ("accepted_values", False)],
            [("not_null", False), ("unique", False), ("accepted_values", False)],
            id="combined_without_duplicates",
        ),
        pytest.param(
            [("not_null", True)],
            [("not_null", False)],
            [("not_null", True), ("not_null", False)],
            id="same_test_with_another_result_kept",
        ),
    ],
)
def test_merge_datasets_combines_data_quality_assertions(first, other, expected):
    """Each dbt test event carries only its own assertions: all of them are kept, in both facet fields."""
    first_facet = _assertions(*first)
    datasets = [
        InputDataset(
            namespace=NAMESPACE,
            name="db.public.a",
            facets={"dataQualityAssertions": facet},
            inputFacets={"dataQualityAssertions": facet},
        )
        for facet in (first_facet, _assertions(*other))
    ]

    [merged] = merge_datasets(datasets)

    for facets in (merged.facets, merged.inputFacets):
        assert [(a.assertion, a.success) for a in facets["dataQualityAssertions"].assertions] == expected
    assert [(a.assertion, a.success) for a in first_facet.assertions] == first


def test_merge_datasets_keeps_the_first_of_non_attrs_datasets():
    """Datasets that aren't attrs instances can't be copied with merged facets: the first occurrence is kept."""
    first = SimpleNamespace(namespace=NAMESPACE, name="db.public.a", facets={"documentation": "first"})
    other = SimpleNamespace(namespace=NAMESPACE, name="db.public.a", facets={"schema": "other"})

    assert merge_datasets([first, other]) == [first]
