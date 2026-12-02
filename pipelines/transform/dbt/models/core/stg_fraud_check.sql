{{ cdc_dedup(ref('fraud_check'), cdc_primary_key('raw', 'fraud_check')) }}
