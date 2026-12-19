import json

import pytest

from freebie_etl.config import REPO_ROOT, Settings
from freebie_etl.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    """One SparkSession for the whole test run -- startup costs ~5s, so never per-test."""
    session = get_spark("freebie-tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def settings():
    return Settings.local()


@pytest.fixture(scope="session")
def expectations():
    """The answer key written by scripts/generate_seed_data.py."""
    return json.loads((REPO_ROOT / "data" / "expected" / "expectations.json").read_text())
