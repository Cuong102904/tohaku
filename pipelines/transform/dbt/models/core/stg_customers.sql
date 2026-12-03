{{ cdc_dedup(ref('customers'), cdc_primary_key('raw', 'customers')) }}
