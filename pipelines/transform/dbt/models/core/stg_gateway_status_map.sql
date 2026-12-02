{{ cdc_dedup(ref('gateway_status_map'), cdc_primary_key('raw', 'gateway_status_map')) }}
