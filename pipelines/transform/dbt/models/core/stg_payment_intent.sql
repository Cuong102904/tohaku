{{ cdc_dedup(ref('payment_intent'), cdc_primary_key('raw', 'payment_intent')) }}
