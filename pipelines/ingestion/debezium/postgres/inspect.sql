-- Read-only source settings reference; full parameterized catalog checks are in source.py.
SELECT current_setting('server_version_num'), current_setting('wal_level'),
       current_setting('output_plugin_libraries', true),
       current_setting('max_slot_wal_keep_size'), pg_is_in_recovery();
