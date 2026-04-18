"""
Local conftest for operator tests.

Overrides the session-scoped `spark` fixture from tests/conftest.py so the
autouse `clean_namespaces` fixture does not attempt to start a real Spark JVM.
Operator tests mock all Spark/Airflow dependencies explicitly.
"""

import pytest
from unittest.mock import MagicMock


@pytest.fixture(scope="session")
def spark():
    """No-op Spark fixture — operator tests don't need a real SparkSession."""
    return MagicMock()
