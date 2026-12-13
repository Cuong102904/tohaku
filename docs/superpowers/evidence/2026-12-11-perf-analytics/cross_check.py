import json
from tohaku_lake import trino
from tohaku_lake.settings import Settings
U = Settings.from_env().trino_url
M = "iceberg.test_perfdemo01_marts"
exp = json.load(open("../../../.data/perfdemo/answers/expected_stats.json"))
draws = exp["approve_draws"]
print("connector | sent | auth_failed(3DS) | authorization draws(sim) | draws(db: sent-3ds_failed) | approved | PERF-01 | approved/(sent-3dsfail) | simulator expected_approve_rate | diff_pts")
for c, sent, af, ok in trino.query(
    f"SELECT connector, count(*), count_if(three_ds_outcome = 'failed'), count_if(is_approved) "
    f"FROM {M}.fct_payment_attempt WHERE is_sent GROUP BY 1 ORDER BY 1", U):
    d = sent - af
    rate = ok / sent
    adj = ok / d
    e = exp["expected_approve_rate"][c]
    print(f"{c} | {sent} | {af} | {draws.get(c)} | {d} | {ok} | {rate:.4f} | {adj:.4f} | {e:.4f} | {100*(adj-e):+.2f}")
