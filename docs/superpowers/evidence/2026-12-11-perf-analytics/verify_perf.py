"""Check the S10 performance marts of the demo world against the simulator's independent answers and
print the "Monday morning" report (S10 evidence). Run from pipelines/orchestration/dagster:
  uv run python <this file> <answers_dir> [prefix]      (prefix default: test_perfdemo01_)
Writes nothing; prints text. Exit code 1 when a group of the answer files differs from a mart."""

import csv
import hashlib
import sys
from collections import defaultdict
from pathlib import Path

from tohaku_lake import trino
from tohaku_lake.settings import Settings

URL = Settings.from_env().trino_url
answers = Path(sys.argv[1])
prefix = sys.argv[2] if len(sys.argv) > 2 else "test_perfdemo01_"
M = f"iceberg.{prefix}marts"
q = lambda sql: trino.query(sql, URL)  # noqa: E731
rd = lambda name: list(csv.DictReader(open(answers / name, newline="", encoding="utf-8")))  # noqa: E731
failures = 0


def section(title):
    print(f"\n== {title}")


def table(header, rows):
    print(" | ".join(header))
    for r in rows:
        print(" | ".join("" if x is None else (f"{x:.4f}" if isinstance(x, float) else str(x)) for x in r))


# -- 1. facts equal the answer files ---------------------------------------------------------------
section("fct_payment_attempt vs perf_attempt_expected.csv (attempt grain)")
exp = {tuple(r[c] for c in ("date_vn", "connector", "merchant_id", "currency", "card_network",
                            "status_class", "error_group", "error_hardness", "three_ds_outcome",
                            "retry_type")): (int(r["n_attempts"]), int(r["amount_minor"]))
       for r in rd("perf_attempt_expected.csv")}
act = {(str(d), c, m, cur, n, k, g, h, o, rt): (int(cnt), int(a)) for d, c, m, cur, n, k, g, h, o, rt, cnt, a in q(
    "SELECT CAST(date_vn AS varchar), connector, merchant_id, currency, COALESCE(card_network,''), status_class, "
    "COALESCE(error_group,''), COALESCE(error_hardness,''), three_ds_outcome, COALESCE(retry_type,''), count(*), "
    f"sum(amount_minor) FROM {M}.fct_payment_attempt GROUP BY 1,2,3,4,5,6,7,8,9,10")}
diff = [(k, exp.get(k), act.get(k)) for k in sorted(set(exp) | set(act)) if exp.get(k) != act.get(k)]
print(f"groups expected={len(exp)} actual={len(act)} differing={len(diff)}; attempts expected="
      f"{sum(v[0] for v in exp.values())} actual={sum(v[0] for v in act.values())}")
print("first differing groups:", diff[:5])
failures += bool(diff)

section("fct_payment_order vs perf_order_expected.csv (order grain)")
exp_o = {tuple(r[c] for c in ("date_vn", "merchant_id", "currency", "first_sent_connector", "first_sent_class",
                              "attempts_sent", "is_converted", "is_rescued", "rescue_kind")):
         (int(r["n_orders"]), int(r["amount_minor"])) for r in rd("perf_order_expected.csv")}
act_o = {(str(d), m, cur, c, f, str(s), str(cv).lower(), str(rs).lower(), k): (int(n), int(a))
         for d, m, cur, c, f, s, cv, rs, k, n, a in q(
    "SELECT CAST(date_vn AS varchar), merchant_id, currency, first_sent_connector, first_sent_status, attempts_sent, "
    "is_converted, is_rescued, COALESCE(rescue_kind,''), count(*), sum(amount_minor) "
    f"FROM {M}.fct_payment_order GROUP BY 1,2,3,4,5,6,7,8,9")}
diff_o = [(k, exp_o.get(k), act_o.get(k)) for k in sorted(set(exp_o) | set(act_o)) if exp_o.get(k) != act_o.get(k)]
print(f"groups expected={len(exp_o)} actual={len(act_o)} differing={len(diff_o)}; orders expected="
      f"{sum(v[0] for v in exp_o.values())} actual={sum(v[0] for v in act_o.values())}")
print("first differing groups:", diff_o[:5])
failures += bool(diff_o)

# -- 2. KPI views vs the formula recomputed from the answers ---------------------------------------
section("KPI views vs formulas recomputed from the answers (sum over the cuts, per day x connector x merchant)")
att, orders = rd("perf_attempt_expected.csv"), rd("perf_order_expected.csv")
n_, o_ = (lambda r: int(r["n_attempts"])), (lambda r: int(r["n_orders"]))  # noqa: E731
d3, d3o = ("date_vn", "connector", "merchant_id"), ("date_vn", "first_sent_connector", "merchant_id")


def by(rows, key, pick, keep=lambda r: True):
    out = defaultdict(int)
    for r in rows:
        if keep(r):
            out[tuple(r[k] for k in key)] += pick(r)
    return out


def view(name):
    return {(str(d), c, m): (int(nu), int(de)) for d, c, m, nu, de in q(
        f"SELECT CAST(date_vn AS varchar), connector, merchant_id, sum(numerator), sum(denominator) "
        f"FROM {M}.{name} GROUP BY 1,2,3")}


def expect(num, den):
    return {k: (num.get(k, 0), v) for k, v in den.items()}


checks = {
    "kpi_perf_01": expect(by(att, d3, n_, lambda r: r["status_class"] == "approved"),
                          by(att, d3, n_, lambda r: r["status_class"] in ("approved", "declined"))),
    "kpi_perf_02": expect(by(orders, d3o, o_, lambda r: r["is_converted"] == "true"), by(orders, d3o, o_)),
    "kpi_perf_03": expect(by(orders, d3o, o_, lambda r: r["first_sent_class"] == "declined" and r["is_rescued"] == "true"),
                          by(orders, d3o, o_, lambda r: r["first_sent_class"] == "declined")),
    "kpi_perf_05": expect(by(orders, d3o, lambda r: int(r["attempts_sent"]) * o_(r)), by(orders, d3o, o_)),
    "kpi_perf_06": expect(by(att, d3, n_, lambda r: r["three_ds_outcome"] in ("failed", "abandoned")),
                          by(att, d3, n_, lambda r: r["three_ds_outcome"] in ("passed", "failed", "abandoned"))),
}
for name, expected in checks.items():
    got = view(name)
    bad = [(k, expected.get(k), got.get(k)) for k in sorted(set(expected) | set(got)) if expected.get(k) != got.get(k)]
    print(f"{name}: rows expected={len(expected)} actual={len(got)} differing={len(bad)}")
    failures += bool(bad)

# -- 3. the Monday-morning report -----------------------------------------------------------------
last = q(f"SELECT max(date_vn) FROM {M}.fct_payment_attempt")[0][0]
section(f"Monday-morning report for {last}: PERF-01 auth rate and PERF-06 3DS drop per connector")
table(("connector", "sent", "approved", "auth_rate", "3ds_attempts", "3ds_failed", "3ds_abandoned", "3ds_drop"),
      q(f"""SELECT a.connector, a.sent, a.approved, a.rate, COALESCE(d.den, 0), COALESCE(d.failed, 0),
                   COALESCE(d.abandoned, 0), d.rate
            FROM (SELECT connector, sum(denominator) AS sent, sum(numerator) AS approved,
                         CAST(sum(numerator) AS double) / sum(denominator) AS rate
                  FROM {M}.kpi_perf_01 WHERE date_vn = DATE '{last}' GROUP BY 1) a
            LEFT JOIN (SELECT connector, sum(denominator) AS den, sum(failed_n) AS failed,
                              sum(abandoned_n) AS abandoned, CAST(sum(numerator) AS double) / sum(denominator) AS rate
                       FROM {M}.kpi_perf_06 WHERE date_vn = DATE '{last}' GROUP BY 1) d ON d.connector = a.connector
            ORDER BY 1"""))
section(f"PERF-04 why attempts failed on {last} (declined + blocked, all connectors)")
table(("error_group", "error_hardness", "attempts", "share"),
      q(f"""SELECT error_group, error_hardness, sum(numerator) AS n,
                   CAST(sum(numerator) AS double) / sum(sum(numerator)) OVER () AS share
            FROM {M}.kpi_perf_04 WHERE date_vn = DATE '{last}' GROUP BY 1, 2 ORDER BY n DESC"""))
section(f"PERF-02/03/05 on {last}: conversion, rescue by retry, attempts per order")
table(("orders", "converted", "conversion", "first_declined", "rescued", "rescue_rate", "attempts_per_order"),
      q(f"""SELECT o.den, o.num, CAST(o.num AS double) / o.den, r.den, r.num, CAST(r.num AS double) / r.den,
                   a.rate
            FROM (SELECT sum(denominator) den, sum(numerator) num FROM {M}.kpi_perf_02 WHERE date_vn = DATE '{last}') o,
                 (SELECT sum(denominator) den, sum(numerator) num FROM {M}.kpi_perf_03 WHERE date_vn = DATE '{last}') r,
                 (SELECT CAST(sum(numerator) AS double) / sum(denominator) AS rate FROM {M}.kpi_perf_05
                  WHERE date_vn = DATE '{last}') a"""))

section("whole window: the numbers to compare with the simulator configuration (config/default.yaml)")
table(("metric", "value"), [
    ("PERF-01 auth rate, all", q(f"SELECT CAST(sum(numerator) AS double) / sum(denominator) FROM {M}.kpi_perf_01")[0][0]),
    *[(f"PERF-01 auth rate, {c}", r) for c, r in q(
        f"SELECT connector, CAST(sum(numerator) AS double) / sum(denominator) FROM {M}.kpi_perf_01 GROUP BY 1 ORDER BY 1")],
    ("PERF-06 3DS drop (failed + abandoned)", q(f"SELECT CAST(sum(numerator) AS double) / sum(denominator) FROM {M}.kpi_perf_06")[0][0]),
    ("PERF-06 failed share of 3DS", q(f"SELECT CAST(sum(failed_n) AS double) / sum(denominator) FROM {M}.kpi_perf_06")[0][0]),
    ("PERF-06 abandoned share of 3DS", q(f"SELECT CAST(sum(abandoned_n) AS double) / sum(denominator) FROM {M}.kpi_perf_06")[0][0]),
    ("PERF-02 conversion", q(f"SELECT CAST(sum(numerator) AS double) / sum(denominator) FROM {M}.kpi_perf_02")[0][0]),
    ("PERF-03 rescue rate", q(f"SELECT CAST(sum(numerator) AS double) / sum(denominator) FROM {M}.kpi_perf_03")[0][0]),
    ("PERF-05 attempts per order", q(f"SELECT CAST(sum(numerator) AS double) / sum(denominator) FROM {M}.kpi_perf_05")[0][0]),
    ("unclassified share of declined non-auth attempts",
     q(f"SELECT CAST(sum(CASE WHEN error_group = 'unclassified' THEN numerator END) AS double) / "
       f"sum(CASE WHEN error_group NOT IN ('authentication', 'psp_blocked') THEN numerator END) FROM {M}.kpi_perf_04")[0][0]),
])
section("rescue by retry kind (PERF-03)")
table(("auto_retry", "manual_retry", "mixed"),
      q(f"SELECT sum(rescued_auto), sum(rescued_manual), sum(rescued_mixed) FROM {M}.kpi_perf_03"))
section("size")
table(("table", "rows"), [(t, q(f"SELECT count(*) FROM {M}.{t}")[0][0]) for t in ("fct_payment_attempt", "fct_payment_order")]
      + [("attempt_current", q(f"SELECT count(*) FROM iceberg.{prefix}core.attempt_current")[0][0]),
         ("intent_current", q(f"SELECT count(*) FROM iceberg.{prefix}core.intent_current")[0][0])])
digest = hashlib.sha256(repr(q(f"SELECT * FROM {M}.fct_payment_attempt ORDER BY attempt_id, merchant_id")).encode()).hexdigest()
digest_o = hashlib.sha256(repr(q(f"SELECT * FROM {M}.fct_payment_order ORDER BY payment_id, merchant_id")).encode()).hexdigest()
print(f"\nsha256 fct_payment_attempt={digest[:16]} fct_payment_order={digest_o[:16]}")
print("\nRESULT:", "FAIL" if failures else "PASS (0 differing groups, every KPI view equals its recomputed formula)")
sys.exit(1 if failures else 0)
