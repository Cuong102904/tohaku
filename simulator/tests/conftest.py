import pytest

from tohaku_sim.config import SimConfig, load_config

SEED = 42


@pytest.fixture(scope="session")
def cfg() -> SimConfig:
    return load_config()
