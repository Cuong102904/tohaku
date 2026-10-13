import re
from collections import Counter

import pytest

from tohaku_sim.world.decline_codes import CATALOG, codes_for

EXPECTED_COUNTS = {"customer_card": 4, "issuer": 3, "fraud_suspect": 1, "authentication": 2, "technical": 2, "unmapped": 2}


@pytest.mark.parametrize("connector", ["kestrel", "heron", "ibis"])
def test_catalog_shape(connector):
    counts = Counter(c.group for c in CATALOG if c.connector == connector)
    assert counts == EXPECTED_COUNTS
    assert sum(c.soft for c in codes_for(connector, "issuer")) == 2


def test_each_connector_has_its_own_code_style():
    for c in CATALOG:
        if c.connector == "kestrel":
            assert "/" not in c.code and not c.code.isdigit()
        elif c.connector == "heron":
            assert "/" in c.code
        else:
            assert re.fullmatch(r"\d{2}", c.code)


def test_codes_are_unique_per_connector():
    keys = [(c.connector, c.code) for c in CATALOG]
    assert len(keys) == len(set(keys))


def test_retryable_means_soft_issuer_or_technical():
    for c in CATALOG:
        assert c.retryable == (c.group == "technical" or (c.group == "issuer" and c.soft))
