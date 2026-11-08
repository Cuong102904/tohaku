{{ cdc_dedup(ref('payment_intent'), ['payment_id', 'merchant_id']) }}
