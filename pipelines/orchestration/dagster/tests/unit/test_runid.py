import re

import pytest
from support.runid import new_run_id, require_run_id


def test_new_run_id_matches_the_guard_pattern():
    for _ in range(50):
        assert re.fullmatch(r"[a-z0-9]{6,16}", new_run_id())


def test_new_run_ids_differ():
    assert len({new_run_id() for _ in range(20)}) == 20


def test_require_run_id_returns_a_valid_value():
    assert require_run_id("abc123") == "abc123"


@pytest.mark.parametrize(
    "bad", ["BAD id", "", "abc12", "a" * 17, "abc-123", "ABC123", None, 123456]
)
def test_require_run_id_rejects_everything_else(bad):
    with pytest.raises(ValueError):
        require_run_id(bad)
