-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for the hyperstripe table access method, which keeps compressed
-- segments in stripes of the chunk's own relation and non-compressed rows
-- in heap pages of the same relation.

\c :TEST_DBNAME :ROLE_SUPERUSER

SET timezone = 'UTC';

CREATE TABLE readings(time timestamptz NOT NULL, device int, temp float8, note text);
SELECT create_hypertable('readings', 'time', chunk_time_interval => interval '1 day');
ALTER TABLE readings SET (timescaledb.compress,
                          timescaledb.compress_segmentby = 'device',
                          timescaledb.compress_orderby = 'time');

INSERT INTO readings
SELECT t, d, d * 1.5 + extract(epoch from t)::int % 100, 'note ' || d
FROM generate_series('2024-01-01'::timestamptz, '2024-01-01 23:59:59', interval '10 seconds') t,
     generate_series(1, 5) d;

SELECT show_chunks('readings') AS chunk \gset

-- Totals before conversion, to compare with after
CREATE TABLE expected AS
SELECT device, count(*), sum(temp), min(time), max(time), string_agg(DISTINCT note, ',') AS notes
FROM readings GROUP BY device;

-- Conversion compresses the rows into stripes
ALTER TABLE :chunk SET ACCESS METHOD hyperstripe;

SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = :'chunk'::regclass;
SELECT relid::regclass, compress_relid, segmentby, orderby
FROM _timescaledb_catalog.compression_settings WHERE relid = :'chunk'::regclass;

-- The compressed relation is much smaller than the heap
SELECT pg_relation_size(:'chunk') < 200000 AS is_compressed;

CREATE VIEW actual AS
SELECT device, count(*), sum(temp), min(time), max(time), string_agg(DISTINCT note, ',') AS notes
FROM readings GROUP BY device;

-- All rows come back
(SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
(SELECT * FROM actual EXCEPT SELECT * FROM expected);

-- Scans with segmentby and orderby scankeys, and vectorized aggregation
EXPLAIN (costs off) SELECT count(*) FROM readings WHERE device = 3;
SELECT count(*) FROM readings WHERE device = 3;
SELECT count(*) FROM readings WHERE time < '2024-01-01 01:00';
SELECT count(*) FROM readings WHERE time = '2024-01-01 12:00';
SELECT count(*), sum(temp) FROM readings WHERE device IN (1, 2) AND temp > 50;

-- Compressed rows have virtual TIDs, above the physical block numbers
SELECT (ctid::text::point)[0] >= 2147483648 AS virtual, count(*)
FROM readings GROUP BY 1;

-- Inserts go to heap pages of the relation
INSERT INTO readings VALUES ('2024-01-01 12:00:05', 6, 1.0, 'new');
SELECT (ctid::text::point)[0] < 2147483648 AS physical, * FROM readings WHERE device = 6;
SELECT count(*) FROM readings;

-- Changes to compressed rows are refused, those of other rows work
\set ON_ERROR_STOP 0
DELETE FROM readings WHERE device = 1 AND time = '2024-01-01 00:00';
UPDATE readings SET temp = 0 WHERE device = 2;
\set ON_ERROR_STOP 1
UPDATE readings SET note = 'updated' WHERE device = 6;
SELECT device, note FROM readings WHERE device = 6;
DELETE FROM readings WHERE device = 6;
SELECT count(*) FROM readings;

-- Indexes cover both compressed and non-compressed rows
CREATE UNIQUE INDEX readings_device_time ON :chunk (device, time);
SET enable_seqscan = off;
SET timescaledb.debug_enable_columnarscan = off;
EXPLAIN (costs off) SELECT * FROM readings WHERE device = 2 AND time = '2024-01-01 05:00';
SELECT * FROM readings WHERE device = 2 AND time = '2024-01-01 05:00';
SELECT count(*) FROM readings
WHERE device = 4 AND time BETWEEN '2024-01-01 05:00' AND '2024-01-01 06:00';
RESET enable_seqscan;
RESET timescaledb.debug_enable_columnarscan;

-- Uniqueness covers compressed rows
INSERT INTO :chunk VALUES ('2024-01-01 05:00', 2, 0, 'dup') ON CONFLICT DO NOTHING;
\set ON_ERROR_STOP 0
INSERT INTO :chunk VALUES ('2024-01-01 05:00', 2, 0, 'dup');
\set ON_ERROR_STOP 1
INSERT INTO :chunk VALUES ('2024-01-01 12:00:05', 7, 1, 'a')
ON CONFLICT (device, time) DO UPDATE SET note = 'b';
INSERT INTO :chunk VALUES ('2024-01-01 12:00:05', 7, 1, 'a')
ON CONFLICT (device, time) DO UPDATE SET note = 'b';
SELECT device, note FROM readings WHERE device = 7;
DELETE FROM readings WHERE device = 7;

-- BRIN indexes, which address blocks, are refused
\set ON_ERROR_STOP 0
CREATE INDEX ON :chunk USING brin (time);
\set ON_ERROR_STOP 1

-- ANALYZE samples compressed rows
ANALYZE readings;
SELECT reltuples FROM pg_class WHERE oid = :'chunk'::regclass;
SELECT attname, n_distinct FROM pg_stats
WHERE tablename = (SELECT relname FROM pg_class WHERE oid = :'chunk'::regclass)
AND attname IN ('device', 'note') ORDER BY 1;

-- VACUUM must not truncate the stripe pages, which look empty to heapam
INSERT INTO readings SELECT '2024-01-01 13:00'::timestamptz + i * interval '1 ms', 50, i, 'x'
FROM generate_series(1, 1000) i;
DELETE FROM readings WHERE device = 50;
VACUUM readings;
(SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
(SELECT * FROM actual EXCEPT SELECT * FROM expected);

-- Parallel index build and parallel scans
INSERT INTO readings SELECT '2024-01-01 13:00'::timestamptz + i * interval '1 ms', 51, i, 'y'
FROM generate_series(1, 1000) i;
DROP INDEX _timescaledb_internal.readings_device_time;
ALTER TABLE :chunk SET (parallel_workers = 2);
SET max_parallel_maintenance_workers = 2;
CREATE UNIQUE INDEX readings_device_time ON :chunk (device, time);
RESET max_parallel_maintenance_workers;
ALTER TABLE :chunk RESET (parallel_workers);
SET enable_seqscan = off;
SET timescaledb.debug_enable_columnarscan = off;
SELECT count(*) FROM readings WHERE device > 0;
RESET enable_seqscan;
RESET timescaledb.debug_enable_columnarscan;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SET max_parallel_workers_per_gather = 2;
SELECT device, count(*), sum(temp) FROM readings GROUP BY device ORDER BY device;
SELECT count(*) FROM readings WHERE device = 51;
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_table_scan_size;
RESET max_parallel_workers_per_gather;
DELETE FROM readings WHERE device = 51;

-- Conversion back to heap and decompress_chunk/compress_chunk
ALTER TABLE :chunk SET ACCESS METHOD heap;
SELECT count(*) FROM _timescaledb_catalog.compression_settings WHERE relid = :'chunk'::regclass;
(SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
(SELECT * FROM actual EXCEPT SELECT * FROM expected);

SET timescaledb.compress_to_hyperstripe = on;
SELECT compress_chunk(:'chunk') IS NOT NULL;
SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = :'chunk'::regclass;
SELECT compress_chunk(:'chunk') IS NOT NULL;
(SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
(SELECT * FROM actual EXCEPT SELECT * FROM expected);
SELECT decompress_chunk(:'chunk') IS NOT NULL;
SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = :'chunk'::regclass;
RESET timescaledb.compress_to_hyperstripe;

-- TRUNCATE leaves an empty relation that takes inserts
ALTER TABLE :chunk SET ACCESS METHOD hyperstripe;
TRUNCATE readings;
INSERT INTO readings VALUES ('2024-01-01 12:00', 1, 1, 'a');
SELECT * FROM readings;

DROP VIEW actual;
DROP TABLE expected;
DROP TABLE readings;
