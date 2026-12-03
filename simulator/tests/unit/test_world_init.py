from datetime import timedelta

from tests.conftest import SEED
from tohaku_sim.clock import vn_datetime
from tohaku_sim.world.blocklist import build_initial_blocklist, initial_blocked_keys
from tohaku_sim.world.cards import build_card_world
from tohaku_sim.world.decline_codes import CATALOG
from tohaku_sim.world.init_events import build_init_events, init_timestamp
from tohaku_sim.world.merchants import build_merchants, build_sandbox_accounts, build_test_merchants


def test_build_init_events_counts_and_timestamp(cfg):
    merchants = build_merchants(cfg, SEED)
    test_merchants = build_test_merchants(cfg, SEED)
    sandbox_accounts = build_sandbox_accounts(cfg, merchants)
    card_world = build_card_world(SEED)
    initial_blocklist = build_initial_blocklist(cfg, SEED, merchants, card_world)

    events = build_init_events(cfg, merchants, test_merchants, sandbox_accounts, initial_blocklist)
    expected_ts = vn_datetime(cfg.window_start, 0) - timedelta(seconds=1)
    assert init_timestamp(cfg) == expected_ts
    assert all(e.at == expected_ts for e in events)

    by_table: dict[str, list] = {}
    for ev in events:
        by_table.setdefault(ev.table, []).append(ev)

    assert len(by_table["merchant_account"]) == 32
    assert len(by_table["business_profile"]) == 32
    expected_mcas = sum(len(m.connectors) for m in merchants + test_merchants) + len(sandbox_accounts)
    assert len(by_table["merchant_connector_account"]) == expected_mcas
    assert sum(1 for e in by_table["merchant_connector_account"] if e.values["test_mode"]) == 3
    expected_gsm = sum(1 for c in CATALOG if c.group != "unmapped")
    assert len(by_table["gateway_status_map"]) == expected_gsm
    assert len(by_table["blocklist"]) == cfg.initial_blocklist_count == 300
    assert len(initial_blocked_keys(initial_blocklist)) == 300
