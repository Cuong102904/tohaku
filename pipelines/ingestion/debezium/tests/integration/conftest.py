"""Shared fixtures for tests that need the handed-over TEST source and the running Connect."""

import os

import httpx
import pytest

from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.settings import assert_test_target, load_settings


def load_test_source_settings():
    needed = ("TOHAKU_SOURCE_HOST", "TOHAKU_ADMIN_USER", "TOHAKU_TEST_RUN_ID")
    if not all(os.environ.get(name) for name in needed):
        pytest.skip("BLOCKED: no test source handed over (needs TOHAKU_SOURCE_*, TOHAKU_ADMIN_*, TOHAKU_TEST_RUN_ID)")
    settings = load_settings(os.environ)
    assert_test_target(settings, os.environ["TOHAKU_TEST_RUN_ID"])
    return settings


@pytest.fixture
def source_settings():
    return load_test_source_settings()


@pytest.fixture
def api(source_settings):
    with httpx.Client() as http:
        yield ConnectClient(source_settings.connect_url, http)


@pytest.fixture
def make_env():
    """Factory for isolated CDC environments; each is torn down after the test."""
    from support import CdcEnv

    base = load_test_source_settings()
    created = []

    def factory():
        env = CdcEnv(base)
        created.append(env)
        return env

    yield factory
    for env in reversed(created):
        env.stop()


def pytest_configure(config):
    config.addinivalue_line("markers", "recovery: runs in phases (prepare, during, assert) driven by scripts/test-stack.sh")
