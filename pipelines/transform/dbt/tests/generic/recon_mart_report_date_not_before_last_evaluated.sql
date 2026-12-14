{#- A recon mart row whose report date is before core's last evaluation of the key means the mart
    ran with an as_of older than recon's (spec 2026-12-13-recon-analytics §5.0). -#}
{% test recon_mart_report_date_not_before_last_evaluated(model) %}
SELECT * FROM {{ model }} WHERE report_date < last_evaluated_on
{% endtest %}
