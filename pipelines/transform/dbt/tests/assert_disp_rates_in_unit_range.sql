-- Win and accept rates lie in [0, 1] (spec 2026-12-15-disp-analytics §6); NULL rates (zero
-- denominator) pass. Chargeback rate is only checked >= 0: chargebacks in a month come from earlier
-- captures, so a low-volume merchant can legitimately exceed 1. Refund rate is excluded on purpose.
SELECT 'kpi_disp_02' AS model, chargeback_rate AS rate FROM {{ ref('kpi_disp_02') }}
WHERE chargeback_rate < 0
UNION ALL
SELECT 'kpi_disp_03.win_rate', win_rate FROM {{ ref('kpi_disp_03') }}
WHERE win_rate < 0 OR win_rate > 1
UNION ALL
SELECT 'kpi_disp_03.accept_rate', accept_rate FROM {{ ref('kpi_disp_03') }}
WHERE accept_rate < 0 OR accept_rate > 1
