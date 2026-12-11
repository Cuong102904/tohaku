"""Query Trino for the S9a marts and compare fee_cost with the simulator's fee_expected.csv
and fee_variance with the planted gaps of recon_breaks.csv. Run from pipelines/orchestration/dagster:
uv run python <this file> <answers_dir> [snapshot.json]   (prints text; writes a snapshot if given)"""

import csv
import hashlib
import json
import sys
from pathlib import Path

from tohaku_lake import trino
from tohaku_lake.settings import Settings

URL = Settings.from_env().trino_url
answers = Path(sys.argv[1])
q = lambda sql: trino.query(sql, URL)  # noqa: E731


def table(title, header, rows):
    print(f"\n== {title}")
    print(" | ".join(header))
    for r in rows:
        print(" | ".join(str(x) for x in r))


table("fee_cost by cost_status", ("cost_status", "rows", "sum(cost_minor)"),
      q("SELECT cost_status, count(*), sum(cost_minor) FROM iceberg.marts.fee_cost GROUP BY 1 ORDER BY 1"))
cols = [c[0] for c in q("SHOW COLUMNS FROM iceberg.marts.fee_cost")]
print("\nfee_cost columns:", cols)
table("fee_cost sample (10 rows)", cols, q("SELECT * FROM iceberg.marts.fee_cost ORDER BY connector_transaction_id LIMIT 10"))
vcols = [c[0] for c in q("SHOW COLUMNS FROM iceberg.marts.fee_variance")]
table("fee_variance", vcols, q("SELECT * FROM iceberg.marts.fee_variance ORDER BY connector_transaction_id"))

rd = lambda p: list(csv.DictReader(open(p, newline="", encoding="utf-8")))  # noqa: E731
expected = {(r["date_vn"], r["merchant_id"], r["card_network"], r["currency"]):
            (int(r["gmv_minor"]), int(r["expected_cost_minor"]), int(r["file_cost_minor"]), int(r["file_attempts"]))
            for r in rd(answers / "fee_expected.csv")}
actual = {(str(d), m, n, c): (g, e, f, k) for d, m, n, c, g, e, f, k in q(
    "SELECT event_date_vn, merchant_id, card_network, currency, sum(gross_minor), sum(expected_cost_minor), "
    "coalesce(sum(file_cost_minor),0), count(file_cost_minor) FROM iceberg.marts.fee_cost "
    "WHERE connector = 'ibis' GROUP BY 1,2,3,4")}
diff = [(k, expected.get(k), actual.get(k)) for k in sorted(set(expected) | set(actual)) if expected.get(k) != actual.get(k)]
tot = lambda d, i: sum(v[i] for v in d.values())  # noqa: E731
print("\n== fee_cost vs fee_expected.csv (per day x merchant x network x currency)")
print(f"groups expected={len(expected)} actual={len(actual)} differing={len(diff)}")
for name, i in (("gmv_minor", 0), ("expected_cost_minor", 1), ("file_cost_minor", 2), ("file_attempts", 3)):
    print(f"sum {name}: expected={tot(expected, i)} actual={tot(actual, i)} match={tot(expected, i) == tot(actual, i)}")
print("differing groups (first 5):", diff[:5])

planted = {r["connector_transaction_id"]: int(r["file_fee_minor"]) - int(r["expected_fee_minor"])
           for r in rd(answers / "recon_breaks.csv")
           if r["file_fee_minor"] and r["expected_fee_minor"]
           and abs(int(r["file_fee_minor"]) - int(r["expected_fee_minor"])) > 1}
variance = dict(q("SELECT connector_transaction_id, variance_minor FROM iceberg.marts.fee_variance"))
print("\n== fee_variance vs planted gaps in recon_breaks.csv")
print(f"planted={len(planted)} fee_variance rows={len(variance)} identical={variance == planted}")

snap = {"fee_cost": hashlib.sha256(repr(q("SELECT * FROM iceberg.marts.fee_cost ORDER BY connector_transaction_id, 1")).encode()).hexdigest(),
        "fee_variance": hashlib.sha256(repr(q("SELECT * FROM iceberg.marts.fee_variance ORDER BY connector_transaction_id")).encode()).hexdigest(),
        "n_cost": q("SELECT count(*) FROM iceberg.marts.fee_cost")[0][0], "n_var": len(variance),
        "sum_cost": str(q("SELECT sum(cost_minor) FROM iceberg.marts.fee_cost")[0][0])}
print("\nsnapshot:", snap)
if len(sys.argv) > 2:
    Path(sys.argv[2]).write_text(json.dumps(snap))
