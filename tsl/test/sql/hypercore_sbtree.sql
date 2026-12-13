-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for the sparse btree index access method on Hypercore chunks.
-- The sparse btree stores one entry per compressed segment (key = the
-- segment's max value, include = its min value) plus one entry per
-- rowstore row, in a regular btree ordered by the key.

\c :TEST_DBNAME :ROLE_SUPERUSER

SET timescaledb.debug_enable_columnarscan = false;

CREATE TABLE readings(
       time timestamptz NOT NULL,
       device int,
       temp float
);

SELECT create_hypertable('readings', 'time', chunk_time_interval => interval '7 days');

INSERT INTO readings
SELECT '2022-01-01'::timestamptz + (i || ' minutes')::interval, i % 10, i
FROM generate_series(0, 4999) i;

ALTER TABLE readings SET (timescaledb.compress,
                          timescaledb.compress_segmentby = 'device');

SELECT count(compress_chunk(x)) FROM show_chunks('readings') x;

CREATE OR REPLACE FUNCTION convert_chunks_to_hypercore(regclass) RETURNS int AS $$
DECLARE
    chunk regclass;
    n int = 0;
BEGIN
    FOR chunk IN SELECT show_chunks($1)
    LOOP
        EXECUTE format('ALTER TABLE %s SET ACCESS METHOD hypercore', chunk);
        n := n + 1;
    END LOOP;
    RETURN n;
END;
$$ LANGUAGE plpgsql;

SELECT convert_chunks_to_hypercore('readings');

-- The sparse btree stores one entry per segment, not one per row
CREATE INDEX readings_time_sbtree ON readings USING sparse_btree (time);

-- The index is much smaller than the table (sparse: one entry per segment)
SELECT relpages, reltuples::bigint FROM pg_class WHERE relname LIKE '%readings_time_sbtree%';

-- Range queries: >= is an exact suffix scan on max
SET enable_seqscan = false;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM readings WHERE time >= '2022-01-03';
SELECT count(*) FROM readings WHERE time >= '2022-01-03';

-- Equality: forward scan on max >= c filtered by min <= c
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';

-- Range: between
SELECT count(*) FROM readings WHERE time BETWEEN '2022-01-03' AND '2022-01-04';

-- Below: backward scan on max <= c
SELECT count(*) FROM readings WHERE time < '2022-01-02';

RESET enable_seqscan;
SELECT count(*) FROM readings WHERE time >= '2022-01-03';
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';
SELECT count(*) FROM readings WHERE time BETWEEN '2022-01-03' AND '2022-01-04';
SELECT count(*) FROM readings WHERE time < '2022-01-02';

-- Full count
SET enable_seqscan = false;
SELECT count(*) FROM readings;
RESET enable_seqscan;

-- Insert a rowstore row: it should be indexed and findable
INSERT INTO readings VALUES ('2022-01-03 12:00', 1, 42);
SET enable_seqscan = false;
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';
RESET enable_seqscan;
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';

DROP TABLE readings CASCADE;

--
-- Ordered scans. The sparse btree merges the rows of overlapping
-- segments and rowstore rows, so a regular Index Scan returns rows in
-- index order and the planner needs no Sort.
--
CREATE TABLE ordered(time timestamptz NOT NULL, device int, temp float8);
SELECT create_hypertable('ordered', 'time',
       chunk_time_interval => interval '1 year',
       create_default_indexes => false);
INSERT INTO ordered
SELECT '2025-01-01'::timestamptz + (i || ' minutes')::interval, i % 10,
       CASE WHEN i % 97 = 0 THEN NULL ELSE (i * 7919) % 1000 END
FROM generate_series(0, 19999) i;
ALTER TABLE ordered SET (timescaledb.compress,
                         timescaledb.compress_segmentby = 'device',
                         timescaledb.compress_orderby = 'time');
SELECT count(compress_chunk(c)) FROM show_chunks('ordered') c;
SELECT convert_chunks_to_hypercore('ordered');
SELECT show_chunks('ordered') AS ord_chunk \gset

CREATE INDEX ordered_time_sbtree ON ordered USING sparse_btree (time);
CREATE INDEX ordered_temp_sbtree ON ordered USING sparse_btree (temp);
CREATE INDEX ordered_device_sbtree ON ordered USING sparse_btree (device);

-- Rowstore rows that overlap the time ranges of compressed segments,
-- plus updated and deleted compressed rows.
INSERT INTO ordered
SELECT '2025-01-05'::timestamptz + (i || ' minutes 30 seconds')::interval,
       100 + i % 3, CASE WHEN i % 10 = 0 THEN NULL ELSE -i END
FROM generate_series(0, 99) i;
UPDATE ordered SET temp = temp + 0.5
WHERE time BETWEEN '2025-01-03' AND '2025-01-03 01:00';
DELETE FROM ordered WHERE time BETWEEN '2025-01-04' AND '2025-01-04 00:30';
VACUUM ANALYZE ordered;

-- A heap table with the same rows computes the reference results
CREATE TABLE ordered_ref AS SELECT * FROM ordered;

-- Compare an index scan on the chunk, with sorting and sequential scans
-- disabled, with the sorted rows of the reference table. Reports 'ok'
-- when the index plan returns the same values in the same order and,
-- without a limit, the same rows.
CREATE FUNCTION ord_check(tbl text, col text, quals text, dir text,
                          lim int DEFAULT NULL, ref text DEFAULT 'ordered_ref')
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  q text := 'SELECT %I::text v, (r.*)::text row FROM %s r %s ORDER BY %I %s %s';
  agg text := 'SELECT array_agg(v ORDER BY n), array_agg(row ORDER BY row) '
              'FROM (SELECT v, row, row_number() OVER () n FROM (%s) s) t';
  ref_vals text[]; idx_vals text[]; ref_rows text[]; idx_rows text[];
  plan text := '';
  l text;
BEGIN
  EXECUTE format(agg, format(q, col, ref, coalesce('WHERE ' || quals, ''),
                             col, dir, coalesce('LIMIT ' || lim, '')))
    INTO ref_vals, ref_rows;
  q := format(q, col, tbl, coalesce('WHERE ' || quals, ''), col, dir,
              coalesce('LIMIT ' || lim, ''));
  PERFORM set_config('enable_sort', 'off', true);
  PERFORM set_config('enable_seqscan', 'off', true);
  PERFORM set_config('enable_bitmapscan', 'off', true);
  PERFORM set_config('timescaledb.enable_arrow_index_scan', 'off', true);
  FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP
    plan := plan || l || E'\n';
  END LOOP;
  EXECUTE format(agg, q) INTO idx_vals, idx_rows;
  PERFORM set_config('enable_sort', 'on', true);
  PERFORM set_config('enable_seqscan', 'on', true);
  PERFORM set_config('enable_bitmapscan', 'on', true);
  PERFORM set_config('timescaledb.enable_arrow_index_scan', 'on', true);
  RETURN CASE
    WHEN plan !~ 'Index Scan' OR plan ~ 'Sort' THEN 'no ordered index plan'
    WHEN idx_vals IS NOT DISTINCT FROM ref_vals
         AND (lim IS NOT NULL OR idx_rows IS NOT DISTINCT FROM ref_rows)
    THEN 'ok'
    ELSE 'mismatch' END
    || ' (' || coalesce(array_length(ref_vals, 1), 0) || ' rows)';
END $$;

SET enable_seqscan = false;
EXPLAIN (COSTS OFF)
SELECT * FROM :ord_chunk ORDER BY time LIMIT 5;
EXPLAIN (COSTS OFF)
SELECT * FROM :ord_chunk WHERE time > '2025-01-05' ORDER BY time DESC LIMIT 5;
RESET enable_seqscan;

SELECT q.col, q.quals, q.dir, q.lim,
       ord_check(:'ord_chunk', q.col, q.quals, q.dir, q.lim)
FROM (VALUES
  ('time', NULL, 'ASC', NULL),
  ('time', NULL, 'DESC', NULL),
  ('time', NULL, 'ASC', 10),
  ('time', NULL, 'DESC', 10),
  ('time', 'time >= ''2025-01-05''', 'ASC', 50),
  ('time', 'time < ''2025-01-05 02:00''', 'DESC', 50),
  ('time', 'time BETWEEN ''2025-01-04'' AND ''2025-01-06''', 'ASC', NULL),
  ('time', 'time BETWEEN ''2025-01-04'' AND ''2025-01-06''', 'DESC', NULL),
  ('time', 'time > ''2025-01-05''::date', 'ASC', 20),
  ('time', 'time > ''2025-01-05''::date AND time < ''2025-01-06''::date', 'DESC', NULL),
  ('time', 'time = ''2025-01-05 00:10''', 'ASC', NULL),
  ('time', 'time = ''2025-01-05 00:10:30''', 'DESC', NULL),
  ('time', 'time >= ''2025-01-05'' AND device = 3', 'ASC', NULL),
  ('time', 'time >= ''2025-01-05'' AND device IN (1, 101)', 'DESC', NULL),
  ('temp', NULL, 'ASC', NULL),
  ('temp', NULL, 'DESC', NULL),
  ('temp', 'temp > 990', 'ASC', NULL),
  ('temp', 'temp <= 3', 'DESC', NULL),
  ('temp', 'temp = 500', 'ASC', NULL),
  ('temp', NULL, 'DESC', 300),
  ('temp', 'temp IS NULL', 'ASC', NULL),
  ('temp', 'temp IS NOT NULL', 'DESC', 100),
  ('device', NULL, 'ASC', NULL),
  ('device', 'device >= 5', 'DESC', 100))
  AS q(col, quals, dir, lim);

-- An index in descending order
DROP INDEX ordered_time_sbtree;
CREATE INDEX ordered_time_desc_sbtree ON ordered
       USING sparse_btree (time DESC);
SET enable_seqscan = false;
EXPLAIN (COSTS OFF)
SELECT * FROM :ord_chunk ORDER BY time LIMIT 5;
RESET enable_seqscan;

SELECT q.col, q.quals, q.dir, q.lim,
       ord_check(:'ord_chunk', q.col, q.quals, q.dir, q.lim)
FROM (VALUES
  ('time', NULL, 'ASC', NULL),
  ('time', NULL, 'DESC', NULL),
  ('time', 'time >= ''2025-01-05''', 'ASC', 50),
  ('time', 'time < ''2025-01-05 02:00''', 'DESC', 50),
  ('time', 'time BETWEEN ''2025-01-04'' AND ''2025-01-06''', 'DESC', NULL))
  AS q(col, quals, dir, lim);

-- An index with NULLs first. Segments with both NULL and non-NULL values
-- have an extra entry for their NULL values.
DROP INDEX ordered_temp_sbtree;
CREATE INDEX ordered_temp_nf_sbtree ON ordered
       USING sparse_btree (temp NULLS FIRST);
SELECT q.col, q.quals, q.dir, q.lim,
       ord_check(:'ord_chunk', q.col, q.quals, q.dir, q.lim)
FROM (VALUES
  ('temp', NULL, 'ASC NULLS FIRST', NULL),
  ('temp', NULL, 'DESC NULLS LAST', NULL),
  ('temp', NULL, 'ASC NULLS FIRST', 300),
  ('temp', NULL, 'DESC NULLS LAST', 300),
  ('temp', 'temp IS NULL', 'ASC NULLS FIRST', NULL),
  ('temp', 'temp < 5', 'DESC NULLS LAST', NULL))
  AS q(col, quals, dir, lim);

-- Equality on the time column, alone and with a segmentby qual
SET enable_seqscan = false;
SELECT count(*) FROM :ord_chunk WHERE time = '2025-01-05 00:00:30';
SELECT count(*) FROM :ord_chunk
WHERE time = '2025-01-05 00:04:30' AND device = 101;
RESET enable_seqscan;
SELECT count(*) FROM ordered_ref WHERE time = '2025-01-05 00:00:30';
SELECT count(*) FROM ordered_ref
WHERE time = '2025-01-05 00:04:30' AND device = 101;

-- ArrowIndexScan returns each row once for "col <= c" when entries have
-- max = c: rowstore rows with temp = 3 are such entries.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM :ord_chunk WHERE temp <= 3;
SELECT count(*) FROM :ord_chunk WHERE temp <= 3;
SELECT count(*) FROM ordered_ref WHERE temp <= 3;

-- ArrowIndexScan can be disabled
SET timescaledb.enable_arrow_index_scan = false;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM :ord_chunk WHERE temp <= 3;
SELECT count(*) FROM :ord_chunk WHERE temp <= 3;
RESET timescaledb.enable_arrow_index_scan;

-- Composite keys: leading segmentby columns, then the value column. The
-- index orders rows by the segmentby values first, so ORDER BY time with
-- an equality on device can use it.
DROP INDEX ordered_temp_nf_sbtree;
DROP INDEX ordered_time_desc_sbtree;
DROP INDEX ordered_device_sbtree;
CREATE INDEX ordered_device_time_sbtree ON ordered
       USING sparse_btree (device, time);
CREATE INDEX ordered_device_temp_sbtree ON ordered
       USING sparse_btree (device DESC, temp);
SELECT indexrelid::regclass, pg_get_indexdef(indexrelid)
FROM pg_index WHERE indrelid = :'ord_chunk'::regclass ORDER BY 1;

-- The last two columns are already the same, as in a dump: not rewritten
CREATE INDEX ordered_dump_sbtree ON ordered
       USING sparse_btree (device, temp, temp);
SELECT pg_get_indexdef(indexrelid)
FROM pg_index WHERE indexrelid::regclass::text LIKE '%ordered_dump_sbtree';
DROP INDEX ordered_dump_sbtree;

-- Leading columns must be segmentby columns
\set ON_ERROR_STOP 0
CREATE INDEX ordered_bad_sbtree ON ordered USING sparse_btree (temp, time);
\set ON_ERROR_STOP 1

-- Rowstore rows with a NULL device
INSERT INTO ordered VALUES
  ('2025-01-05 00:10:15', NULL, 1.5),
  ('2025-01-02 00:00:15', NULL, NULL),
  ('2025-01-07 00:00:15', NULL, 7.5);
INSERT INTO ordered_ref VALUES
  ('2025-01-05 00:10:15', NULL, 1.5),
  ('2025-01-02 00:00:15', NULL, NULL),
  ('2025-01-07 00:00:15', NULL, 7.5);

-- Like ord_check, with an ORDER BY on several columns
CREATE FUNCTION ordk_check(tbl text, keys text, quals text, lim int DEFAULT NULL)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  cols text := regexp_replace(keys, '\s+(ASC|DESC|NULLS FIRST|NULLS LAST)', '', 'gi');
  q text;
  agg text := 'SELECT array_agg(v ORDER BY n), array_agg(row ORDER BY row) '
              'FROM (SELECT v, row, row_number() OVER () n FROM (%s) s) t';
  ref_vals text[]; idx_vals text[]; ref_rows text[]; idx_rows text[];
  plan text := '';
  l text;
BEGIN
  q := 'SELECT ROW(' || cols || ')::text v, (r.*)::text row FROM %s r %s ORDER BY '
       || keys || ' ' || coalesce('LIMIT ' || lim, '');
  EXECUTE format(agg, format(q, 'ordered_ref', coalesce('WHERE ' || quals, '')))
    INTO ref_vals, ref_rows;
  q := format(q, tbl, coalesce('WHERE ' || quals, ''));
  PERFORM set_config('enable_sort', 'off', true);
  PERFORM set_config('enable_seqscan', 'off', true);
  FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP
    plan := plan || l || E'\n';
  END LOOP;
  EXECUTE format(agg, q) INTO idx_vals, idx_rows;
  PERFORM set_config('enable_sort', 'on', true);
  PERFORM set_config('enable_seqscan', 'on', true);
  RETURN CASE
    WHEN plan !~ 'Index Scan|ArrowIndexScan' OR plan ~ 'Sort' THEN 'no ordered index plan'
    WHEN idx_vals IS NOT DISTINCT FROM ref_vals
         AND (lim IS NOT NULL OR idx_rows IS NOT DISTINCT FROM ref_rows)
    THEN 'ok'
    ELSE 'mismatch' END
    || ' (' || coalesce(array_length(ref_vals, 1), 0) || ' rows)';
END $$;

SET enable_seqscan = false;
EXPLAIN (COSTS OFF)
SELECT * FROM :ord_chunk WHERE device = 3 ORDER BY time DESC LIMIT 5;
EXPLAIN (COSTS OFF)
SELECT * FROM :ord_chunk WHERE device = 3 AND temp > 500 ORDER BY temp LIMIT 5;
RESET enable_seqscan;

SELECT q.keys, q.quals, q.lim,
       ordk_check(:'ord_chunk', q.keys, q.quals, q.lim)
FROM (VALUES
  ('device, time', NULL, NULL),
  ('device DESC, time DESC', NULL, NULL),
  ('device, time', NULL, 100),
  ('device DESC, time DESC', NULL, 100),
  ('time', 'device = 3', NULL),
  ('time DESC', 'device = 3', 10),
  ('time', 'device = 101 AND time >= ''2025-01-05 00:30''', NULL),
  ('time DESC', 'device = 3 AND time < ''2025-01-05''', 20),
  ('device, time', 'device IN (1, 101)', NULL),
  ('device DESC, time DESC', 'device >= 5 AND time >= ''2025-01-04''', 100),
  ('device, time', 'device IS NULL', NULL),
  ('device DESC, temp', NULL, NULL),
  ('device, temp DESC', NULL, NULL),
  ('device DESC, temp', NULL, 50),
  ('device, temp DESC', NULL, 50),
  ('temp', 'device = 2', NULL),
  ('temp DESC', 'device = 2', 30),
  ('temp', 'device = 2 AND temp > 500', NULL),
  ('temp DESC', 'device = 2 AND temp <= 100', NULL),
  ('temp', 'device = 2 AND temp IS NULL', NULL),
  ('temp DESC', 'device = 100 AND temp IS NOT NULL', NULL))
  AS q(keys, quals, lim);

-- The segmentby prefix in the order of the index and the value column in
-- the opposite order, which a regular index scan cannot give in either
-- direction: ArrowIndexScan reads the rows of each group from an ordered
-- scan of the index with the values reversed.
SET enable_seqscan = false;
EXPLAIN (COSTS OFF)
SELECT * FROM :ord_chunk ORDER BY device, time DESC LIMIT 5;
EXPLAIN (COSTS OFF)
SELECT * FROM :ord_chunk WHERE time > '2025-01-04' ORDER BY device DESC, time LIMIT 5;
RESET enable_seqscan;

SELECT q.keys, q.quals, q.lim,
       ordk_check(:'ord_chunk', q.keys, q.quals, q.lim)
FROM (VALUES
  ('device, time DESC', NULL, 1),
  ('device, time DESC', NULL, 3000),
  ('device DESC, time', NULL, 3000),
  ('device, time DESC', 'time >= ''2025-01-04''', 1500),
  ('device DESC, time', 'time < ''2025-01-05 01:00''', 1500),
  ('device DESC, time', 'device >= 3', 1000),
  ('device, time DESC', 'device < 3 AND time > ''2025-01-05''', 10),
  ('device, temp', NULL, 3000),
  ('device DESC, temp DESC', NULL, 3000),
  ('device, temp', 'temp > 500', 500),
  ('device DESC, temp DESC', 'temp <= 3 OR temp IS NULL', 500))
  AS q(keys, quals, lim);

-- The table fetch shares the arrow cache with the merge, so the fetch of
-- a row finds the indexed column of its segment decompressed: each
-- segment is a cache miss when the merge opens it and a hit when its rows
-- are fetched. Only other columns are decompressed again. Rows from
-- 2025-01-08 on are in compressed segments. Queries on only the indexed
-- columns are index-only scans, which take the values from the index
-- tuples and so have no cache hits.
CREATE FUNCTION cache_stats(q text)
RETURNS TABLE(hits int, misses int, decompressions int)
LANGUAGE plpgsql AS $$
DECLARE
  ln text;
BEGIN
  PERFORM set_config('enable_seqscan', 'off', true);
  FOR ln IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, '
                    'BUFFERS OFF, decompress_cache_stats) ' || q LOOP
    IF ln LIKE 'Array: %' THEN
      hits := coalesce((regexp_match(ln, 'hits=(\d+)'))[1]::int, 0);
      misses := coalesce((regexp_match(ln, 'misses=(\d+)'))[1]::int, 0);
      decompressions := coalesce((regexp_match(ln, 'decompress count=(\d+)'))[1]::int, 0);
    END IF;
  END LOOP;
  PERFORM set_config('enable_seqscan', 'on', true);
  RETURN NEXT;
END $$;

SELECT * FROM cache_stats(format(
  'SELECT time FROM %s WHERE device = 3 AND time >= ''2025-01-10'' '
  'ORDER BY time LIMIT 100', :'ord_chunk'));
SELECT * FROM cache_stats(format(
  'SELECT time, temp FROM %s WHERE device = 3 AND time >= ''2025-01-10'' '
  'ORDER BY time LIMIT 100', :'ord_chunk'));
SELECT * FROM cache_stats(format(
  'SELECT time FROM %s WHERE time >= ''2025-01-10'' '
  'ORDER BY device, time LIMIT 1500', :'ord_chunk'));
DROP FUNCTION cache_stats;

-- Open runs pin their cache entries, which are not evicted even when the
-- cache is smaller than the number of open runs.
SET timescaledb.hypercore_arrow_cache_max_entries = 1;
SELECT q.keys, q.quals, q.lim,
       ordk_check(:'ord_chunk', q.keys, q.quals, q.lim)
FROM (VALUES
  ('device, time', NULL, NULL),
  ('device, temp DESC', NULL, NULL),
  ('device DESC, temp', NULL, 50),
  ('temp DESC', 'device = 2', NULL))
  AS q(keys, quals, lim);
RESET timescaledb.hypercore_arrow_cache_max_entries;

-- A rescan releases the open runs of the previous scan
SET enable_seqscan = false;
SET enable_sort = false;
SELECT d, array_agg(s.time ORDER BY s.time) =
       (SELECT array_agg(r.time ORDER BY r.time)
        FROM (SELECT time FROM ordered_ref WHERE device = d
              ORDER BY time LIMIT 5) r) AS same
FROM (VALUES (1), (2), (3), (101)) v(d),
     LATERAL (SELECT time FROM :ord_chunk o WHERE o.device = v.d
              ORDER BY time LIMIT 5) s
GROUP BY d ORDER BY d;
RESET enable_sort;
RESET enable_seqscan;

-- A query that only needs the order of the segmentby prefix reads the
-- segments in the order of the index entries with ArrowIndexScan, without
-- decompressing the value column to order the rows of a segment.
CREATE FUNCTION decompressions(q text) RETURNS int LANGUAGE plpgsql AS $$
DECLARE
  ln text;
  n int := 0;
BEGIN
  FOR ln IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, '
                    'BUFFERS OFF, decompress_cache_stats) ' || q LOOP
    IF ln LIKE 'Array: %' THEN
      n := coalesce((regexp_match(ln, 'decompress count=(\d+)'))[1]::int, 0);
    END IF;
  END LOOP;
  RETURN n;
END $$;

EXPLAIN (COSTS OFF)
SELECT device FROM :ord_chunk WHERE device IS NOT NULL ORDER BY device DESC LIMIT 1;
SELECT decompressions(format('SELECT max(device) FROM %s', :'ord_chunk'));
EXPLAIN (COSTS OFF)
SELECT device, time FROM :ord_chunk ORDER BY device LIMIT 5;
EXPLAIN (COSTS OFF)
SELECT device, time FROM :ord_chunk WHERE device < 100 ORDER BY device DESC LIMIT 5;
-- Without a limit, a scan of the table is as good
EXPLAIN (COSTS OFF)
SELECT device, count(*) FROM :ord_chunk WHERE device < 100 GROUP BY device ORDER BY device;
-- The order of the value column is still the ordered scan's
EXPLAIN (COSTS OFF)
SELECT device, time FROM :ord_chunk ORDER BY device, time LIMIT 5;
DROP FUNCTION decompressions;

SELECT min(device), max(device) FROM :ord_chunk;
SELECT min(device), max(device) FROM ordered_ref;
SELECT (SELECT array_agg(device) FROM (SELECT device FROM :ord_chunk
                                       ORDER BY device DESC LIMIT 2500) s) =
       (SELECT array_agg(device) FROM (SELECT device FROM ordered_ref
                                       ORDER BY device DESC LIMIT 2500) r)
       AS same_desc,
       (SELECT array_agg(device) FROM (SELECT device FROM :ord_chunk
                                       ORDER BY device) s) =
       (SELECT array_agg(device) FROM (SELECT device FROM ordered_ref
                                       ORDER BY device) r)
       AS same_asc;
(SELECT device, count(*), sum(temp) FROM :ord_chunk
 WHERE device < 100 GROUP BY device ORDER BY device)
EXCEPT ALL
(SELECT device, count(*), sum(temp) FROM ordered_ref
 WHERE device < 100 GROUP BY device ORDER BY device);

DROP FUNCTION ordk_check;

-- Segments ordered by time in descending order, with integer, date and
-- float columns that follow the order of time. The merge reverses the
-- values of a segment and finds the rows that pass the scan keys by binary
-- search, except for equality on a float, which is evaluated on each row.
CREATE TABLE desc_ord(time timestamptz NOT NULL, device int, n int4, d date,
                      f float8);
SELECT create_hypertable('desc_ord', 'time',
       chunk_time_interval => interval '1 year',
       create_default_indexes => false);
INSERT INTO desc_ord
SELECT '2025-01-01'::timestamptz + (i || ' minutes')::interval, i % 5,
       CASE WHEN i % 101 = 0 THEN NULL ELSE i END,
       '2025-01-01'::date + i / 500, i / 2
FROM generate_series(0, 9999) i;
ALTER TABLE desc_ord SET (timescaledb.compress,
                          timescaledb.compress_segmentby = 'device',
                          timescaledb.compress_orderby = 'time DESC');
SELECT count(compress_chunk(c)) FROM show_chunks('desc_ord') c;
SELECT convert_chunks_to_hypercore('desc_ord');
SELECT show_chunks('desc_ord') AS desc_chunk \gset
CREATE INDEX desc_ord_time_sbtree ON desc_ord USING sparse_btree (time);
CREATE INDEX desc_ord_n_sbtree ON desc_ord USING sparse_btree (n);
CREATE INDEX desc_ord_d_sbtree ON desc_ord USING sparse_btree (d);
CREATE INDEX desc_ord_f_sbtree ON desc_ord USING sparse_btree (f);
CREATE TABLE desc_ord_ref AS SELECT * FROM desc_ord;
VACUUM ANALYZE desc_ord;

SELECT q.col, q.quals, q.dir, q.lim,
       ord_check(:'desc_chunk', q.col, q.quals, q.dir, q.lim, 'desc_ord_ref')
FROM (VALUES
  ('time', 'time >= ''2025-01-03 10:00''', 'ASC', 50),
  ('time', 'time < ''2025-01-03 10:00''', 'DESC', 50),
  ('n', NULL, 'ASC', NULL),
  ('n', 'n >= 4321', 'ASC', 100),
  ('n', 'n BETWEEN 1000 AND 1999', 'DESC', NULL),
  ('n', 'n = 4321', 'ASC', NULL),
  ('n', 'n > 5000 AND n <= 6000', 'ASC', NULL),
  ('n', 'n IS NULL', 'ASC', NULL),
  ('d', 'd = ''2025-01-05''', 'ASC', NULL),
  ('d', 'd > ''2025-01-05'' AND d < ''2025-01-08''', 'DESC', NULL),
  ('f', 'f >= 2500', 'ASC', 100),
  ('f', 'f > 1000 AND f < 1100', 'DESC', NULL),
  ('f', 'f = 2500', 'ASC', NULL))
  AS q(col, quals, dir, lim);

DROP TABLE desc_ord;
DROP TABLE desc_ord_ref;
DROP FUNCTION ord_check;
DROP TABLE ordered_ref;
DROP TABLE ordered CASCADE;
DROP FUNCTION convert_chunks_to_hypercore;
