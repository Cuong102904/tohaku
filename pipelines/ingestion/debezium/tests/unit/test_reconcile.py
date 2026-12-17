from datetime import datetime
from pathlib import Path

from tohaku_cdc.reconcile import (
    TopicState,
    compare,
    evaluate,
    included_columns,
    normalize_pg_value,
    row_digest,
)
from tohaku_cdc.settings import Event

TABLE = "public.payment_attempt"


def _after(policy, **overrides):
    row = {}
    for rule in policy.tables[TABLE]:
        if rule.include:
            row[rule.name] = 1792454400123456 if rule.pg_type == "TIMESTAMP" else None
    row.update(attempt_id="pay_1_1", merchant_id="m_01", status="started", amount=1000)
    row.update(overrides)
    return row


def ev(op, after, lsn, *, before=None, tombstone=False):
    key = {"attempt_id": "pay_1_1", "merchant_id": "m_01"}
    return Event(
        "tohaku.oltp." + TABLE,
        0,
        0,
        key,
        None if tombstone else op,
        before,
        None if tombstone else after,
        {} if tombstone else {"lsn": lsn},
        None,
        0,
        tombstone,
    )


def vals(policy, after):
    return [after[c] for c in included_columns(policy, TABLE)]


KEY = ("pay_1_1", "m_01")


def test_timestamp_normalized_to_micros():
    assert (
        normalize_pg_value("TIMESTAMP", datetime(2026, 10, 20, 0, 0, 0, 123456)) == 1792454400123456
    )
    assert normalize_pg_value("VARCHAR(64)", "x") == "x"
    assert normalize_pg_value("BIGINT", None) is None
    assert normalize_pg_value('"AttemptStatus"', "charged") == "charged"


def test_included_columns_follow_policy_order(policy):
    cols = included_columns(policy, TABLE)
    assert cols[:3] == ("payment_id", "merchant_id", "attempt_id")
    assert "payment_method_data" in cols  # only as the converter scalar


def test_same_row_same_digest_from_kafka_and_pg(policy):
    after = _after(policy)
    pg_row = {
        c: (datetime(2026, 10, 20, 0, 0, 0, 123456) if v == 1792454400123456 else v)
        for c, v in after.items()
    }
    types = {r.name: r.pg_type for r in policy.tables[TABLE]}
    pg_values = [normalize_pg_value(types[c], pg_row[c]) for c in included_columns(policy, TABLE)]
    s = TopicState(policy, TABLE)
    s.apply(ev("r", after, 10))
    assert s.rows[KEY] == row_digest(pg_values)


def test_update_replaces_and_delete_and_tombstone_remove_key(policy):
    s = TopicState(policy, TABLE)
    s.apply(ev("r", _after(policy), 10))
    s.apply(ev("u", _after(policy, status="charged"), 20))
    assert s.rows[KEY] == row_digest(vals(policy, _after(policy, status="charged")))
    s.apply(ev("d", None, 30, before=_after(policy, status="charged")))
    assert KEY not in s.rows
    s.apply(ev(None, None, None, tombstone=True))
    assert KEY not in s.rows
    assert s.ops == {"r": 1, "u": 1, "d": 1}


def test_duplicate_lsn_counted_not_applied_twice(policy):
    s = TopicState(policy, TABLE)
    after1, after2 = _after(policy, status="authorized"), _after(policy, status="charged")
    s.apply(ev("u", after1, 100))
    s.apply(ev("u", after2, 200))
    s.apply(ev("u", after1, 100))
    assert s.duplicates == 1
    assert s.order_violations == 0
    assert s.rows[KEY] == row_digest(vals(policy, after2))
    assert s.ops["u"] == 3


def test_lsn_regression_counted(policy):
    s = TopicState(policy, TABLE)
    s.apply(ev("u", _after(policy), 200))
    s.apply(ev("u", _after(policy, status="charged"), 150))
    assert s.order_violations == 1 and s.duplicates == 0


def test_snapshot_reads_are_not_order_checked(policy):
    s = TopicState(policy, TABLE)
    s.apply(ev("u", _after(policy), 200))
    s.apply(ev("r", _after(policy), 100))
    assert s.order_violations == 0 and s.duplicates == 0


def test_compare_counts_missing_extra_mismatched():
    kafka = {("a",): b"1", ("b",): b"2", ("x",): b"9"}
    pg = {("a",): b"1", ("b",): b"3", ("c",): b"4"}
    result = compare(kafka, pg)
    assert (result["missing"], result["extra"], result["mismatched"]) == (1, 1, 1)
    assert result["samples"] == {
        "missing": ["('c',)"],
        "extra": ["('x',)"],
        "mismatched": ["('b',)"],
    }


def test_evaluate_fails_on_content_and_counts_only():
    ok = {
        "tables": {
            TABLE: {
                "missing": 0,
                "extra": 0,
                "mismatched": 0,
                "ops": {"r": 5, "c": 2, "u": 3},
                "duplicates": 2,
            }
        }
    }
    assert evaluate(ok, {"reads": {TABLE: 5}, "changes": {TABLE: {"c": 2, "u": 3}}}) == []
    assert evaluate(ok, {"reads": {TABLE: 6}, "changes": None}) != []
    assert evaluate(ok, {"reads": None, "changes": {TABLE: {"c": 2, "u": 4}}}) != []
    bad = {"tables": {TABLE: {**ok["tables"][TABLE], "mismatched": 1}}}
    assert evaluate(bad, {"reads": None, "changes": None}) != []


def test_evaluate_subtracts_duplicates_from_change_counts():
    result = {
        "tables": {
            TABLE: {
                "missing": 0,
                "extra": 0,
                "mismatched": 0,
                "ops": {"c": 2, "u": 5},
                "duplicates": 2,
                "duplicate_ops": {"u": 2},
            }
        }
    }
    assert evaluate(result, {"reads": None, "changes": {TABLE: {"c": 2, "u": 3}}}) == []


def test_decimal_and_timestamp_digest_match():
    from decimal import Decimal

    # Avro hands back Decimal and ints; Postgres hands back Decimal and datetime.
    kafka = row_digest([Decimal("12.50"), 1792454400123456, '{"a": 1}'])
    pg = row_digest(
        [
            normalize_pg_value("NUMERIC(10,2)", Decimal("12.50")),
            normalize_pg_value("TIMESTAMP", datetime(2026, 10, 20, 0, 0, 0, 123456)),
            normalize_pg_value("JSONB", '{"a": 1}'),
        ]
    )
    assert kafka == pg


def test_read_topic_decodes_with_the_given_decoder(monkeypatch, policy):
    from types import SimpleNamespace

    from tohaku_cdc import reconcile
    from tohaku_cdc.settings import Settings

    class Message:
        def __init__(self, offset):
            self._o = offset

        def error(self):
            return None

        def topic(self):
            return "t"

        def partition(self):
            return 0

        def offset(self):
            return self._o

        def key(self):
            return b"k"

        def value(self):
            return b"v"

    class FakeConsumer:
        def __init__(self, *a, **k):
            self.pos = 0

        def list_topics(self, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(partitions={0: None})})

        def get_watermark_offsets(self, tp, timeout):
            return (0, 1)

        def assign(self, tps):
            self.tps = tps

        def position(self, tps):
            for tp in tps:
                tp.offset = self.pos
            return tps

        def consume(self, n, t):
            self.pos = 1
            return [Message(0)]

        def close(self):
            pass

    seen = []

    class Decoder:
        def decode(self, topic, data, *, is_key):
            seen.append(is_key)
            return (
                {"attempt_id": "a", "merchant_id": "m"}
                if is_key
                else {
                    "op": "c",
                    "before": None,
                    "after": _after(policy),
                    "source": {"lsn": 5},
                    "transaction": None,
                }
            )

    monkeypatch.setattr(reconcile, "Consumer", FakeConsumer)
    state = TopicState(policy, TABLE)
    reconcile._read_topic(Settings("s", 5432, "d_test", "u", Path("/x")), "t", state, 5, Decoder())
    assert seen == [True, False] and state.ops["c"] == 1


def test_blocklist_keyless_delete_and_mixed_none_compare(policy):
    table = "public.blocklist"
    state = TopicState(policy, table)

    def blk_after(profile_id):
        return {
            "merchant_id": "m_01",
            "fingerprint_id": "fp_01",
            "data_kind": "payment_method",
            "created_at": 1792454400000000,
            "processor_merchant_id": "m_01",
            "profile_id": profile_id,
        }

    def blk_ev(op, profile_id, lsn, *, after=None, before=None):
        return Event(
            "tohaku.oltp." + table,
            0,
            lsn,
            {"merchant_id": "m_01", "fingerprint_id": "fp_01", "profile_id": profile_id},
            op,
            before,
            after,
            {"lsn": lsn},
            None,
            0,
            False,
        )

    state.apply(blk_ev("r", "pro_1", 10, after=blk_after("pro_1")))
    state.apply(blk_ev("c", None, 20, after=blk_after(None)))
    assert ("m_01", "fp_01", "pro_1") in state.rows
    assert ("m_01", "fp_01", None) in state.rows
    state.apply(blk_ev("d", "pro_1", 30, before=blk_after("pro_1")))
    state.apply(blk_ev("d", None, 40, before=blk_after(None)))
    assert state.rows == {}

    # Mixed None and str in diff key tuples must not raise TypeError during sample sorting.
    res = compare({("m_01", "fp_01", None): b"1"}, {("m_01", "fp_01", "pro_1"): b"2"})
    assert (res["missing"], res["extra"]) == (1, 1)


def test_converter_column_is_extracted_by_sql_not_selected_raw():
    from tohaku_cdc.reconcile import _select_expr

    expr = _select_expr("payment_method_data", {"payment_method_data": "card_issuing_country"})
    assert "->'card'->>'card_issuing_country_code'" in expr
    assert expr.endswith('AS "payment_method_data"')
    assert _select_expr("status", {"payment_method_data": "card_issuing_country"}) == '"status"'


def test_converter_scalar_digest_matches_between_kafka_and_pg(policy):
    # Kafka carries the two-letter string; PostgreSQL's extraction yields the same string.
    after = _after(policy, payment_method_data="VN")
    s = TopicState(policy, TABLE)
    s.apply(ev("r", after, 10))
    assert s.rows[KEY] == row_digest(vals(policy, after))
    null_after = _after(policy, payment_method_data=None)
    s.apply(ev("u", null_after, 11, before=after))
    assert s.rows[KEY] == row_digest(vals(policy, null_after))
    assert s.rows[KEY] != row_digest(vals(policy, after))
