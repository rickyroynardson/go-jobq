-- Full heap scans and manual maintenance belong outside the timed phases.
CREATE EXTENSION pgstattuple;
SELECT n_tup_ins, n_tup_upd, n_tup_hot_upd, n_dead_tup AS estimated_dead,
       autovacuum_count, autoanalyze_count
FROM pg_stat_user_tables WHERE relid = 'jobs'::regclass;

CREATE TEMP VIEW heap_stats AS
SELECT tuple_count AS live, dead_tuple_count AS dead, free_space,
       table_len AS heap_bytes, pg_indexes_size('jobs') AS index_bytes
FROM pgstattuple('jobs');

SELECT 'after drain' AS phase, * FROM heap_stats;
VACUUM (ANALYZE) jobs;
SELECT 'after vacuum' AS phase, * FROM heap_stats;
