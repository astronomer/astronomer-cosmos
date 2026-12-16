from __future__ import annotations

import pytest
from packaging.version import Version


@pytest.fixture
def producer_xcoms_readable_while_awaiting_retry(monkeypatch):
    """Run as Airflow older than 3.4, where the XComs of a failed producer attempt stay readable until its retry."""
    monkeypatch.setattr("cosmos.operators._watcher.state.AIRFLOW_VERSION", Version("3.3.0"))
