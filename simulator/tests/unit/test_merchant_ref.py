from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from tohaku_sim.config import DEFAULT_CONFIG_PATH, load_config
from tohaku_sim.settle.heron import heron_due_date, onboarded_by_merchant
from tohaku_sim.settle.kestrel import plan_kestrel
from tohaku_sim.settle.plan import LedgerEvent
from tohaku_sim.settle.reserve import plan_reserves
from tohaku_sim.world.calendar import add_business_days
from tohaku_sim.world.merchant_ref import (
    build_merchant_pricing,
    build_merchant_profiles,
    validate_pricing_for_transactions,
)

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def test_merchant_profiles_cover_all_32_merchants_and_2026_06_01_upgrade():
    cfg = load_config(DEFAULT_CONFIG_PATH)
    rows = build_merchant_profiles(cfg)
    by_id: dict[str, list] = {}
    for r in rows:
        by_id.setdefault(r.merchant_id, []).append(r)

    assert len(by_id) == 32
    assert any(r.is_test for r in rows)
    init_vn_date = datetime(2025, 9, 30, 23, 59, 59, tzinfo=VN_TZ).date()
    for versions in by_id.values():
        versions.sort(key=lambda x: x.effective_from)
        assert versions[0].effective_from == date(2025, 9, 30)
        assert versions[0].effective_from <= cfg.window_start
        assert versions[0].effective_from <= init_vn_date
        assert versions[-1].effective_to is None
        for a, b in zip(versions, versions[1:], strict=False):
            assert a.effective_to == b.effective_from

    upgraded = sorted(by_id["merchant_1720000014"], key=lambda x: x.effective_from)
    assert [(v.segment, v.effective_from, v.effective_to) for v in upgraded] == [
        ("small", date(2025, 9, 30), date(2026, 6, 1)),
        ("medium", date(2026, 6, 1), None),
    ]


def test_merchant_pricing_matrix_events_and_napas_constraint():
    cfg = load_config(DEFAULT_CONFIG_PATH)
    profiles = build_merchant_profiles(cfg)
    rows = build_merchant_pricing(cfg)

    napas_rows = [r for r in rows if r.card_scheme == "Napas"]
    assert napas_rows
    assert all(r.region_type == "DOMESTIC" and r.currency in ("VND", "USD") for r in napas_rows)
    assert all(r.card_funding is None for r in rows)

    d5_visa_vnd_dom = sorted(
        [
            r
            for r in rows
            if r.merchant_id == "merchant_1720000002"
            and r.card_scheme == "Visa"
            and r.region_type == "DOMESTIC"
            and r.currency == "VND"
        ],
        key=lambda x: x.effective_from,
    )
    assert len(d5_visa_vnd_dom) == 2
    assert d5_visa_vnd_dom[1].effective_from == date(2026, 1, 1)
    assert d5_visa_vnd_dom[1].blended_pct == Decimal("2.0000")

    for mid in ("merchant_1720000004", "merchant_1720000005", "merchant_1720000006"):
        dom_v1 = [
            r
            for r in rows
            if r.merchant_id == mid
            and r.region_type == "DOMESTIC"
            and r.effective_from == date(2025, 9, 30)
        ]
        dom_v2 = [
            r
            for r in rows
            if r.merchant_id == mid
            and r.region_type == "DOMESTIC"
            and r.effective_from == date(2026, 4, 1)
        ]
        assert all(r.blended_pct >= Decimal("2.3500") for r in dom_v1)
        assert all(Decimal("2.2000") <= r.blended_pct <= Decimal("3.0000") for r in dom_v2)

    vnd_rows = [r for r in rows if r.currency == "VND"]
    assert all(250_000 <= r.chargeback_fee_minor <= 375_000 for r in vnd_rows)

    # Point-in-time validation including 20:00 UTC 2025-12-31 (= 03:00 VN 2026-01-01).
    validate_pricing_for_transactions(
        profiles,
        rows,
        [
            (
                "merchant_1720000002",
                "Visa",
                "DOMESTIC",
                "VND",
                datetime(2025, 12, 31, 20, 0, tzinfo=ZoneInfo("UTC")),
            ),
            (
                "merchant_test_000001",
                "Napas",
                "DOMESTIC",
                "VND",
                datetime(2025, 10, 1, 0, 0, tzinfo=VN_TZ),
            ),
        ],
    )


def test_pre_existing_merchants_onboarded_before_window_and_skip_new_merchant_penalties():
    cfg = load_config(DEFAULT_CONFIG_PATH)
    profiles = build_merchant_profiles(cfg)
    expected_pre = cfg.window_start - timedelta(days=365)
    configured_new = {
        m.merchant_id: m.onboarded_on for m in cfg.merchants if m.onboarded_on is not None
    }
    assert set(configured_new) == {f"merchant_17200000{i}" for i in range(21, 25)}

    by_id = {r.merchant_id: r for r in profiles}
    assert len(by_id) == 32
    for mid, row in by_id.items():
        if mid in configured_new:
            assert row.onboarded_on == configured_new[mid]
        else:
            assert row.onboarded_on == expected_pre
            assert row.onboarded_on < cfg.window_start - timedelta(days=180)

    onboarded = onboarded_by_merchant(cfg)
    for day in (date(2025, 10, 1), date(2026, 3, 29)):
        ev_at = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
        heron_ev = LedgerEvent(
            event_type="settled",
            connector="heron",
            external_ref=f"cap_h_{day}",
            parent_ref=f"ch_h_{day}",
            merchant_id="merchant_1720000001",
            card_network="Visa",
            amount_minor=100_000,
            currency="VND",
            event_at_utc=ev_at,
            card_funding="credit",
            issuer_country="VN",
        )
        assert heron_due_date(heron_ev, onboarded["merchant_1720000001"]) == add_business_days(
            day, 2
        )

        kestrel_ev = LedgerEvent(
            event_type="settled",
            connector="kestrel",
            external_ref=f"cap_k_{day}",
            parent_ref=f"ch_k_{day}",
            merchant_id="merchant_1720000001",
            card_network="Visa",
            amount_minor=100_000,
            currency="VND",
            event_at_utc=ev_at,
            card_funding="credit",
            issuer_country="VN",
        )
        kestrel_planned = plan_kestrel([kestrel_ev], {}, onboarded)
        assert kestrel_planned[0].due_date == add_business_days(kestrel_ev.event_date_vn, 1)

        reserves = plan_reserves(
            {
                ("merchant_1720000001", day): 1_000_000,
                ("merchant_1720000021", date(2025, 12, 1)): 1_000_000,
            },
            onboarded,
        )
        assert [r.merchant_id for r in reserves] == ["merchant_1720000021"]
