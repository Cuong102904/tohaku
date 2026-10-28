-- Read-only queries used by `tohaku-cdc preflight`. Each block starts with "-- name: <id>";
-- values are always bound (%s), never concatenated. Nothing here may write.

-- name: settings
SELECT name, setting, unit
FROM pg_settings
WHERE name IN ('server_version_num', 'server_encoding', 'wal_level', 'max_replication_slots',
               'max_wal_senders', 'max_slot_wal_keep_size', 'output_plugin_libraries');

-- name: state
SELECT pg_is_in_recovery(),
       CASE WHEN pg_is_in_recovery() THEN NULL ELSE pg_current_wal_lsn()::text END;

-- name: role
SELECT rolname, rolsuper, rolreplication, rolcanlogin
FROM pg_roles
WHERE rolname = current_user;

-- name: slots
SELECT slot_name, plugin, slot_type, database, active, wal_status, active_pid
FROM pg_replication_slots
ORDER BY slot_name;

-- name: publication_exists
SELECT 1 FROM pg_publication WHERE pubname = %s;

-- name: publication_tables
SELECT schemaname || '.' || tablename
FROM pg_publication_tables
WHERE pubname = %s
ORDER BY 1;

-- name: columns
SELECT n.nspname || '.' || c.relname,
       a.attname,
       CASE WHEN t.typtype = 'e' THEN 'enum:' || t.typname ELSE format_type(a.atttypid, a.atttypmod) END,
       NOT a.attnotnull
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_type t ON t.oid = a.atttypid
WHERE c.relkind IN ('r', 'p')
  AND a.attnum > 0
  AND NOT a.attisdropped
  AND n.nspname || '.' || c.relname = ANY(%s)
ORDER BY 1, a.attnum;

-- name: primary_keys
SELECT n.nspname || '.' || c.relname, array_agg(a.attname ORDER BY k.ord)
FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
WHERE i.indisprimary
  AND n.nspname || '.' || c.relname = ANY(%s)
GROUP BY 1;

-- name: replica_identity
SELECT n.nspname || '.' || c.relname, c.relreplident::text
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname || '.' || c.relname = ANY(%s);

-- name: schema_privileges
SELECT 'schema:' || s || ':USAGE',
       CASE WHEN EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = s)
            THEN has_schema_privilege(current_user, s, 'USAGE') END
FROM unnest(%s::text[]) AS s;

-- name: table_privileges
SELECT 'table:' || t || ':' || p,
       CASE WHEN to_regclass(t) IS NULL THEN NULL
            ELSE has_table_privilege(current_user, to_regclass(t), p) END
FROM unnest(%s::text[]) AS t
CROSS JOIN unnest(%s::text[]) AS p;
