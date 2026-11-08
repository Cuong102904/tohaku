{{ cdc_dedup(ref('payment_attempt'), ['attempt_id', 'merchant_id']) }}
