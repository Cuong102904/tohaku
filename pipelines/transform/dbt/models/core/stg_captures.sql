{{ cdc_dedup(ref('captures'), cdc_primary_key('raw', 'captures')) }}
