import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from tohaku_sim.world.fx_rate import backfill_vcb_rates


def test_backfill_vcb_caches_per_day_and_carries_forward_on_missing_or_error(tmp_path: Path):
    calls: list[date] = []

    def fake_fetch(d: date) -> bytes:
        calls.append(d)
        if d == date(2025, 9, 21):
            return json.dumps({
                "Date": "2025-09-21T00:00:00",
                "Data": [{"currencyCode": "USD", "transfer": "26200.00"}],
            }).encode("utf-8")
        if d == date(2025, 9, 22):
            raise RuntimeError("transient network error")
        return json.dumps({
            "Date": "2025-09-23T00:00:00",
            "Data": [{"currencyCode": "USD", "transfer": "26250.00"}],
        }).encode("utf-8")

    rows = backfill_vcb_rates(
        date(2025, 9, 21),
        date(2025, 9, 24),
        tmp_path,
        fetch_fn=fake_fetch,
        sleep_fn=lambda _: None,
    )
    assert [r.rate for r in rows] == [Decimal("26200.0000"), Decimal("26200.0000"), Decimal("26250.0000")]
    assert [r.source for r in rows] == ["vcb_transfer", "carry_forward", "vcb_transfer"]
    assert [r.data_origin for r in rows] == ["real", "carried_forward", "real"]
    assert (tmp_path / "2025-09-21.json").is_file()
    assert not (tmp_path / "2025-09-22.json").exists()

    calls.clear()
    backfill_vcb_rates(
        date(2025, 9, 21),
        date(2025, 9, 24),
        tmp_path,
        fetch_fn=fake_fetch,
        sleep_fn=lambda _: None,
    )
    assert calls == [date(2025, 9, 22)] * 3
