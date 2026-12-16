"""Run the S12 evidence queries on Trino and write them as one HTML page (then shot with the S11 shoot.py).
usage: trino_html.py <schema_prefix> <out.html> <kpi|work>   (Trino at TOHAKU_TRINO_URL, default :18080)"""

import html
import sys

from tohaku_lake import trino
from tohaku_lake.settings import Settings

prefix, out, page = sys.argv[1], sys.argv[2], sys.argv[3]
m = f"iceberg.{prefix}marts"
QUERIES = {
    "kpi": [
        ("KPI-DISP-01 refund rate by VN day (VND)",
         f"SELECT refund_date_vn, sum(refund_count) refunds, sum(refund_amount_minor) refund_minor, sum(gmv_minor) gmv_minor, "
         f"round(CAST(sum(refund_amount_minor) AS double)/sum(gmv_minor),5) rate FROM {m}.kpi_disp_01 WHERE currency='VND' "
         "GROUP BY 1 ORDER BY 1"),
        ("KPI-DISP-02 chargeback rate by network (month)",
         f"SELECT chargeback_month_vn, card_network, sum(chargeback_count) cb, sum(capture_count) captures, "
         f"round(CAST(sum(chargeback_count) AS double)/sum(capture_count),5) rate, count_if(level='breach') merchants_breach, "
         f"count_if(level='warning') merchants_warning FROM {m}.kpi_disp_02 GROUP BY 1, 2 ORDER BY 1, 2"),
        ("KPI-DISP-03 win / accept rate by connector",
         f"SELECT connector, sum(won_count) won, sum(lost_count) lost, sum(accepted_count) accepted, sum(closed_count) closed, "
         f"round(CAST(sum(won_count) AS double)/nullif(sum(won_count)+sum(lost_count),0),4) win_rate FROM {m}.kpi_disp_03 GROUP BY 1 ORDER BY 1"),
        ("KPI-DISP-04 due within 3 days / expired this month", f"SELECT * FROM {m}.kpi_disp_04"),
        ("KPI-DISP-05 loss (VND) by reason category",
         f"SELECT closed_month_vn, reason_category, sum(dispute_count) disputes, sum(lost_amount_vnd) lost_vnd, "
         f"sum(chargeback_fee_vnd) fee_vnd, sum(fee_pending_count) fee_pending FROM {m}.kpi_disp_05 GROUP BY 1, 2 ORDER BY 1, 2"),
    ],
    "work": [
        ("fct_dispute by status and fee_status",
         f"SELECT connector, dispute_status, fee_status, count(*) n FROM {m}.fct_dispute GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"),
        ("dispute_work_list (disputes due within 3 days of as_of)",
         f"SELECT * FROM {m}.dispute_work_list ORDER BY days_left, dispute_id LIMIT 20"),
    ],
}[page]

conn = trino._connect(Settings.from_env().trino_url)
parts = ["<html><body style='font-family:monospace;font-size:14px;padding:16px;background:#fff'>",
         "<h2 style='font-family:sans-serif'>Trino &middot; Iceberg (Lakekeeper) &middot; tohaku-recon stack</h2>"]
for title, sql in QUERIES:
    cur = conn.cursor()
    cur.execute(sql)
    rows, cols = cur.fetchall(), [d[0] for d in cur.description]
    parts.append(f"<h3 style='font-family:sans-serif;margin-bottom:4px'>{html.escape(title)}</h3>")
    parts.append(f"<pre style='background:#f4f4f6;padding:8px;margin:0 0 6px;white-space:pre-wrap'>{html.escape(sql)}</pre>")
    parts.append("<table border=1 cellpadding=4 style='border-collapse:collapse'>")
    parts.append("<tr>" + "".join(f"<th style='background:#e8e8f0'>{html.escape(c)}</th>" for c in cols) + "</tr>")
    parts += ["<tr>" + "".join(f"<td>{html.escape(str(v))}</td>" for v in r) + "</tr>" for r in rows]
    parts.append(f"</table><div style='color:#666'>{len(rows)} rows</div>")
open(out, "w", encoding="utf-8").write("".join(parts) + "</body></html>")
