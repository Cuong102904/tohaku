{{ cdc_dedup(ref('payment_attempt'), cdc_primary_key('raw', 'payment_attempt')) }}
