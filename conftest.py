"""Shared pytest fixtures (analysis and validation tests)."""

import pytest


@pytest.fixture(scope="session")
def spark():
    from analysis.jobs.spark import session

    s = session(shuffle_partitions=2, driver_memory="2g")
    yield s
    s.stop()
