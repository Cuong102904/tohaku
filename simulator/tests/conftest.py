import pytest

from tohaku_sim.config import SimConfig, load_config
from tohaku_sim.world.merchants import Merchant, build_merchants

SEED = 42


@pytest.fixture(scope="session")
def cfg() -> SimConfig:
    return load_config()


@pytest.fixture(scope="session")
def merchants(cfg) -> list[Merchant]:
    return build_merchants(cfg, SEED)


from tohaku_sim.world.cards import CardWorld, build_card_world


@pytest.fixture(scope="session")
def card_world() -> CardWorld:
    return build_card_world(SEED)
