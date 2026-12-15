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
-- The settings are inferred and kept in the relation, not in the catalog
SELECT count(*) FROM _timescaledb_catalog.compression_settings WHERE relid = :'chunk'::regclass;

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
-- A key repeated in one statement is an error
\set ON_ERROR_STOP 0
INSERT INTO :chunk VALUES ('2024-01-01 12:00:05', 7, 1, 'c'),
       ('2024-01-01 12:00:05', 7, 1, 'd')
ON CONFLICT (device, time) DO UPDATE SET note = excluded.note;
\set ON_ERROR_STOP 1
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

-- Plain tables use the access method too, with inferred settings
CREATE TABLE plain(time timestamptz NOT NULL, device int, temp float8, note text);
INSERT INTO plain
SELECT t, d, d * 1.5, 'note ' || d
FROM generate_series('2024-01-01'::timestamptz, '2024-01-03', interval '10 seconds') t,
     generate_series(1, 8) d;
CREATE TABLE plain_expected AS
SELECT device, count(*), sum(temp), min(time), max(time) FROM plain GROUP BY device;
ALTER TABLE plain SET ACCESS METHOD hyperstripe;
CREATE VIEW plain_actual AS
SELECT device, count(*), sum(temp), min(time), max(time) FROM plain GROUP BY device;
(SELECT * FROM plain_expected EXCEPT SELECT * FROM plain_actual)
UNION ALL
(SELECT * FROM plain_actual EXCEPT SELECT * FROM plain_expected);
-- The device column is inferred as segmentby
EXPLAIN (costs off) SELECT count(*) FROM plain WHERE device = 3;
SELECT count(*) FROM plain WHERE device = 3;
SELECT count(*) FROM plain WHERE time > '2024-01-02 23:00';
INSERT INTO plain VALUES ('2024-01-04', 9, 1, 'new');
SELECT count(*) FROM plain;
ALTER TABLE plain SET ACCESS METHOD heap;
SELECT count(*) FROM plain;
-- Without indexes, the rewrite leaves the row count unknown but keeps the
-- column statistics. Converting again analyzes the table first, so device
-- is still the segmentby column: its scankey is exact and needs no filter
SELECT reltuples FROM pg_class WHERE oid = 'plain'::regclass;
ALTER TABLE plain SET ACCESS METHOD hyperstripe;
EXPLAIN (costs off) SELECT count(*) FROM plain WHERE device = 3;
DROP VIEW plain_actual;
DROP TABLE plain_expected;
DROP TABLE plain;

-- A table without a time column is ordered by a sequence-like column
CREATE TABLE items(id int, kind int, label text);
INSERT INTO items SELECT i, i % 3, 'label ' || i FROM generate_series(1, 30000) i;
ALTER TABLE items SET ACCESS METHOD hyperstripe;
EXPLAIN (costs off) SELECT count(*) FROM items WHERE kind = 1;
SELECT kind, count(*), min(id), max(id) FROM items GROUP BY kind ORDER BY kind;
DROP TABLE items;

-- Partitions use the access method, and new partitions take it from the
-- partitioned table
CREATE TABLE part(time timestamptz NOT NULL, sensor text, value float8) PARTITION BY RANGE (time);
CREATE TABLE part_1 PARTITION OF part FOR VALUES FROM ('2024-01-01') TO ('2024-01-02');
CREATE TABLE part_2 PARTITION OF part FOR VALUES FROM ('2024-01-02') TO ('2024-01-03');
INSERT INTO part
SELECT t, 'sensor ' || s, s
FROM generate_series('2024-01-01'::timestamptz, '2024-01-02 23:59:59', interval '5 seconds') t,
     generate_series(1, 4) s;
ALTER TABLE part SET ACCESS METHOD hyperstripe;
ALTER TABLE part_1 SET ACCESS METHOD hyperstripe;
CREATE TABLE part_3 PARTITION OF part FOR VALUES FROM ('2024-01-03') TO ('2024-01-04');
SELECT c.relname, a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam
WHERE c.relname LIKE 'part%' ORDER BY c.relname;
INSERT INTO part VALUES ('2024-01-03 01:00', 'sensor 1', 100);
SET max_parallel_workers_per_gather = 0;
EXPLAIN (costs off) SELECT sensor, count(*) FROM part GROUP BY sensor;
RESET max_parallel_workers_per_gather;
SELECT sensor, count(*), sum(value) FROM part GROUP BY sensor ORDER BY sensor;
SELECT count(*) FROM part WHERE sensor = 'sensor 2' AND time < '2024-01-01 12:00';
DROP TABLE part;

-- Large values are toasted in a heap relation when on row pages, and are
-- part of the column chunks when in stripes
CREATE TABLE notes(time timestamptz, device int, note text);
INSERT INTO notes
SELECT '2025-01-01'::timestamptz + i * interval '1 s', i % 4,
       CASE WHEN i % 1000 = 0 THEN repeat(md5(i::text), 2000) ELSE 'x' END
FROM generate_series(1, 20000) i;
ALTER TABLE notes SET ACCESS METHOD hyperstripe;
SELECT a.amname FROM pg_class c JOIN pg_class t ON t.oid = c.reltoastrelid
JOIN pg_am a ON a.oid = t.relam WHERE c.relname = 'notes';
INSERT INTO notes
SELECT '2026-01-01'::timestamptz + i * interval '1 s', 9, string_agg(md5(i::text || g::text), '')
FROM generate_series(1, 5) i, generate_series(1, 500) g GROUP BY i;
SELECT pg_relation_size(reltoastrelid) > 0 AS toasted FROM pg_class WHERE relname = 'notes';
UPDATE notes SET note = note || 'y' WHERE device = 9 AND time < '2026-01-01 00:00:03';
DELETE FROM notes WHERE device = 9 AND time > '2026-01-01 00:00:04';
VACUUM (FREEZE) notes;
SELECT device, count(*), sum(length(note)), count(DISTINCT md5(note))
FROM notes GROUP BY device ORDER BY device;
ALTER TABLE notes SET ACCESS METHOD heap;
SELECT device, count(*), sum(length(note)) FROM notes GROUP BY device ORDER BY device;
DROP TABLE notes;

-- A parallel scan claims ranges of row pages, and reads only those, and
-- segments of stripes in batches
CREATE TABLE prows(time timestamptz, device int, value float8);
INSERT INTO prows SELECT '2025-01-01'::timestamptz + i * interval '1 s', i % 10, i
FROM generate_series(1, 200000) i;
ALTER TABLE prows SET ACCESS METHOD hyperstripe;
INSERT INTO prows SELECT '2026-01-01'::timestamptz + i * interval '1 s', i % 10, -i
FROM generate_series(1, 60000) i;
CREATE TEMP TABLE prows_serial AS
SELECT device, count(*), sum(value) FROM prows GROUP BY device;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SET max_parallel_workers_per_gather = 4;
SELECT count(*) AS differences FROM (
  (SELECT device, count(*), sum(value) FROM prows GROUP BY device
   EXCEPT SELECT * FROM prows_serial)
  UNION ALL
  (SELECT * FROM prows_serial
   EXCEPT SELECT device, count(*), sum(value) FROM prows GROUP BY device)) d;
SELECT count(*), sum(value) FROM prows WHERE value < 0 OR time < '2025-01-02';
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_table_scan_size;
RESET max_parallel_workers_per_gather;
-- Without reading ahead
SET effective_io_concurrency = 0;
SELECT count(*), sum(value) FROM prows WHERE value < 0 OR time < '2025-01-02';
RESET effective_io_concurrency;
DROP TABLE prows;

-- MERGE with only INSERT actions on a hyperstripe chunk inserts into its
-- row pages
CREATE TABLE mt(time timestamptz NOT NULL, device int, value float8);
SELECT create_hypertable('mt', 'time', create_default_indexes => false);
INSERT INTO mt SELECT '2025-01-01'::timestamptz + i * interval '1 s', i % 4, i
FROM generate_series(1, 50000) i;
ALTER TABLE mt SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
SET timescaledb.compress_to_hyperstripe = on;
SELECT count(compress_chunk(c)) FROM show_chunks('mt') c;
RESET timescaledb.compress_to_hyperstripe;
MERGE INTO mt USING (SELECT '2025-01-01 00:00:05+00'::timestamptz t, 99 d) s
ON mt.time = s.t AND mt.device = s.d
WHEN NOT MATCHED THEN INSERT VALUES (s.t, s.d, -1);
\set ON_ERROR_STOP 0
MERGE INTO mt USING (SELECT '2025-01-01 00:00:05+00'::timestamptz t) s
ON mt.time = s.t WHEN MATCHED THEN UPDATE SET value = 0;
\set ON_ERROR_STOP 1
SELECT count(*), sum(value) FROM mt;
DROP TABLE mt;

-- Every segment has the min and max of each column that is neither
-- segmentby nor orderby, if its type is fixed-width and ordered, so that
-- filters on the column skip segments and min() and max() read only the
-- metadata
CREATE TABLE minmax(time timestamptz NOT NULL, device int, reading float8, label text);
INSERT INTO minmax
SELECT t, d, extract(epoch FROM t - '2024-01-01') / 10, 'label ' || d
FROM generate_series('2024-01-01'::timestamptz, '2024-01-02', interval '10 seconds') t,
     generate_series(1, 4) d;
ALTER TABLE minmax SET ACCESS METHOD hyperstripe;
SET max_parallel_workers_per_gather = 0;
-- Only segments with readings above 8000 are decompressed, so the filter
-- removes rows of the segments on the boundary only
EXPLAIN (analyze, costs off, timing off, summary off, buffers off)
SELECT count(*) FROM minmax WHERE reading > 8000;
SELECT count(*) FROM minmax WHERE reading > 8000;
EXPLAIN (costs off) SELECT min(reading), max(reading) FROM minmax;
SELECT min(reading), max(reading) FROM minmax;
-- Text columns have no min and max, so their aggregates read the values
EXPLAIN (costs off) SELECT max(label) FROM minmax;
SELECT max(label) FROM minmax;
RESET max_parallel_workers_per_gather;
DROP TABLE minmax;

-- Decoded footers are cached per backend and shared by scans
CREATE TABLE fcache(time timestamptz NOT NULL, device int, reading float8);
INSERT INTO fcache
SELECT t, d, extract(epoch FROM t - '2024-01-01') / 10
FROM generate_series('2024-01-01'::timestamptz, '2024-01-02', interval '10 seconds') t,
     generate_series(1, 4) d;
ALTER TABLE fcache SET ACCESS METHOD hyperstripe;
CREATE VIEW fcache_result AS
SELECT count(*), sum(reading), min(reading), max(reading),
       (SELECT count(*) FROM fcache WHERE device = 2) AS device2,
       (SELECT count(*) FROM fcache WHERE reading > 8000) AS high
FROM fcache;
CREATE TABLE fcache_expected AS SELECT * FROM fcache_result;
-- A second scan uses the cached footer
SELECT * FROM fcache_result EXCEPT SELECT * FROM fcache_expected;
SELECT * FROM fcache_result EXCEPT SELECT * FROM fcache_expected;
-- A new column changes the decoded footer, so the cached one is replaced
ALTER TABLE fcache ADD COLUMN extra int;
SELECT count(*), count(extra) FROM fcache WHERE reading > 8000;
SELECT * FROM fcache_result EXCEPT SELECT * FROM fcache_expected;
-- A cache too small for one footer evicts it while scans hold it
SET timescaledb.hyperstripe_footer_cache_size = '1kB';
SELECT * FROM fcache_result EXCEPT SELECT * FROM fcache_expected;
-- Without the cache, every scan decodes the footer
SET timescaledb.hyperstripe_footer_cache_size = 0;
SELECT * FROM fcache_result EXCEPT SELECT * FROM fcache_expected;
RESET timescaledb.hyperstripe_footer_cache_size;
-- An error during a scan releases the scan's footers
\set ON_ERROR_STOP 0
SELECT count(*) FROM fcache WHERE 1 / (reading - 8000)::int > 0;
\set ON_ERROR_STOP 1
SELECT * FROM fcache_result EXCEPT SELECT * FROM fcache_expected;
-- A rewrite gives the relation a new file, and new footers
ALTER TABLE fcache SET ACCESS METHOD heap;
ALTER TABLE fcache SET ACCESS METHOD hyperstripe;
SELECT * FROM fcache_result EXCEPT SELECT * FROM fcache_expected;
DROP VIEW fcache_result;
DROP TABLE fcache_expected;
DROP TABLE fcache;

-- Chunk indexes of hypertable btree indexes are sparse btree indexes on
-- hyperstripe, and btree indexes again on heap
CREATE TABLE swap(time timestamptz NOT NULL, device int, temp float, UNIQUE (device, time));
SELECT create_hypertable('swap', 'time') IS NOT NULL;
CREATE INDEX swap_temp ON swap(temp);
INSERT INTO swap
SELECT t, d, d FROM generate_series('2024-01-01'::timestamptz, '2024-01-01 23:59:59', interval '10 seconds') t,
     generate_series(1, 5) d;
SELECT show_chunks('swap') AS swap_chunk \gset
CREATE VIEW swap_indexes AS
SELECT c.relname, a.amname FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am a ON a.oid = c.relam
WHERE i.indrelid = (SELECT show_chunks('swap') LIMIT 1) ORDER BY 1;
SELECT * FROM swap_indexes;
ALTER TABLE :swap_chunk SET ACCESS METHOD hyperstripe;
SELECT * FROM swap_indexes;
SET enable_seqscan = off;
EXPLAIN (costs off) SELECT * FROM swap WHERE time = '2024-01-01 12:00';
SELECT count(*) FROM swap WHERE time = '2024-01-01 12:00';
\set ON_ERROR_STOP 0
INSERT INTO swap VALUES ('2024-01-01 12:00', 1, 0);
\set ON_ERROR_STOP 1
RESET enable_seqscan;
-- A new hypertable index gets a sparse btree on the chunk
CREATE INDEX swap_device_time ON swap(device, time);
SELECT * FROM swap_indexes;
ALTER TABLE :swap_chunk SET ACCESS METHOD heap;
SELECT * FROM swap_indexes;
SET timescaledb.compress_to_hyperstripe = on;
SELECT compress_chunk(:'swap_chunk') IS NOT NULL;
RESET timescaledb.compress_to_hyperstripe;
SELECT * FROM swap_indexes;
SELECT count(*) FROM swap;
DROP VIEW swap_indexes;
DROP TABLE swap;
