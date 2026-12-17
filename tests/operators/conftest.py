from __future__ import annotations

import pytest
from packaging.version import Version


@pytest.fixture
def producer_xcoms_readable_while_awaiting_retry(monkeypatch):
    """Act as Airflow older than 3.4, which keeps a failed attempt's XComs readable."""
    monkeypatch.setattr("cosmos.operators._watcher.state.AIRFLOW_VERSION", Version("3.3.0"))
