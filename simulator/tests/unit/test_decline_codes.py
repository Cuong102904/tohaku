import re
from collections import Counter

import pytest

from tohaku_sim.world.decline_codes import CATALOG, UNIFIED, codes_for, error_columns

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


def test_every_code_has_a_unified_error():
    for c in CATALOG:
        assert c.reason in UNIFIED
        assert (c.reason == "unmapped") == (c.group == "unmapped")


def test_same_reason_gives_the_same_unified_code_on_every_connector():
    for reason in {c.reason for c in CATALOG}:
        assert len({error_columns(c, "Visa")["unified_code"] for c in CATALOG if c.reason == reason}) == 1


def test_error_columns_are_consistent_with_the_code():
    for c in CATALOG:
        cols = error_columns(c, "Mastercard")
        assert set(cols) == {"error_code", "error_message", "unified_code", "unified_message", "error_details"}
        assert (cols["error_code"], cols["error_message"]) == (c.code, c.message)
        details = cols["error_details"]
        assert details["connector_details"] == {"code": c.code, "message": c.message, "reason": None}
        unified = details["unified_details"]
        if c.group == "unmapped":
            assert cols["unified_code"] == "UE_9000"
            assert unified is None and details["issuer_details"] is None
        else:
            assert unified["message"] == cols["unified_message"]
            assert unified["recommended_action"] == (None if c.retryable else "do_not_retry")
        issuer = details["issuer_details"]
        if issuer is not None:
            assert issuer["network_details"]["name"] == "Mastercard"
            if c.connector == "ibis":
                assert issuer["code"] == c.code     # Ibis passes the ISO response code through
