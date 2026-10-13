import re

from tohaku_sim.rng import UPPER_ALNUM, Domain, hyperswitch_id, random_string, rng_for


def test_same_key_gives_same_stream():
    a = rng_for(42, Domain.ORDER, 10, 3).random(5)
    b = rng_for(42, Domain.ORDER, 10, 3).random(5)
    assert list(a) == list(b)


def test_different_keys_give_different_streams():
    base = list(rng_for(42, Domain.ORDER, 10, 3).random(3))
    assert base != list(rng_for(42, Domain.ORDER, 10, 4).random(3))
    assert base != list(rng_for(42, Domain.ARRIVALS, 10, 3).random(3))
    assert base != list(rng_for(43, Domain.ORDER, 10, 3).random(3))


def test_hyperswitch_id_format():
    rng = rng_for(42, Domain.WORLD, 0)
    assert re.fullmatch(r"pay_[0-9A-Za-z]{20}", hyperswitch_id(rng, "pay"))


def test_random_string_respects_alphabet():
    s = random_string(rng_for(1, Domain.WORLD, 0), 200, UPPER_ALNUM)
    assert len(s) == 200 and set(s) <= set(UPPER_ALNUM)


def test_index_length_changes_stream():
    # SeedSequence zero-pads short entropy, so without the index length in the key
    # (10,) and (10, 0) would seed the same stream.
    short = rng_for(42, Domain.ORDER, 10).random()
    padded = rng_for(42, Domain.ORDER, 10, 0).random()
    assert short != padded
