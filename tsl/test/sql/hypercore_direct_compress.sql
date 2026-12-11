-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for direct compression in Hypercore: batches of rows that COPY
-- inserts go straight to the columnstore, and the indexes get the rows by
-- their compressed TIDs.

\c :TEST_DBNAME :ROLE_SUPERUSER

SELECT format('%s/results/hypercore_direct_compress.csv', :'TEST_OUTPUT_DIR') AS datafile \gset

-- How many rows of a relation are compressed
CREATE FUNCTION storage(rel regclass)
RETURNS TABLE(total bigint, compressed bigint) LANGUAGE plpgsql AS $$
BEGIN
    RETURN QUERY EXECUTE format('SELECT count(*), count(*) FILTER '
                                '(WHERE _timescaledb_debug.is_compressed_tid(ctid)) FROM %s', rel);
END
$$;

-- The segments of a chunk
CREATE FUNCTION segments(chunk regclass)
RETURNS TABLE(segments bigint, rows bigint) LANGUAGE plpgsql AS $$
DECLARE
    crel regclass;
BEGIN
    SELECT compress_relid INTO crel FROM _timescaledb_catalog.compression_settings
    WHERE relid = chunk;
    RETURN QUERY EXECUTE format('SELECT count(*), sum(_ts_meta_count)::bigint FROM %s', crel);
END
$$;

-- Indexes of a chunk, with their access methods and columns
CREATE FUNCTION chunk_indexes(chunk regclass)
RETURNS TABLE(index text, am name, columns text) LANGUAGE sql AS $$
    SELECT regexp_replace(c.relname, '^_hyper_[0-9]+_[0-9]+_chunk_', ''), a.amname,
           regexp_replace(pg_get_indexdef(i.indexrelid), '.* USING [a-z_]+ ', '')
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indexrelid
    JOIN pg_am a ON a.oid = c.relam
    WHERE i.indrelid = chunk
    ORDER BY 1
$$;

CREATE TABLE readings(time timestamptz NOT NULL, device int NOT NULL, temp float8, hum float8);
SELECT create_hypertable('readings', 'time', chunk_time_interval => interval '30 days');
CREATE INDEX readings_device_time_idx ON readings(device, time);
CREATE INDEX readings_temp_idx ON readings(temp);
CREATE INDEX readings_hum_device_idx ON readings(hum, device);
ALTER TABLE readings SET (timescaledb.compress,
      timescaledb.compress_segmentby = 'device',
      timescaledb.compress_orderby = 'time');
ALTER TABLE readings SET ACCESS METHOD hypercore;

COPY (SELECT '2024-01-01'::timestamptz + i * interval '1 minute', i % 4 + 1,
             CASE WHEN i % 50 = 0 THEN NULL ELSE (i % 97)::float8 END, i::float8
      FROM generate_series(0, 1999) i) TO :'datafile';
COPY readings FROM :'datafile';

SELECT ch AS chunk FROM show_chunks('readings') ch \gset
SELECT * FROM storage('readings');
SELECT * FROM segments(:'chunk');
SELECT * FROM chunk_indexes(:'chunk');

-- The same queries with a sequence scan and through the indexes give the
-- same rows
CREATE TABLE queries(q text);
INSERT INTO queries VALUES
       ($$SELECT * FROM readings WHERE device = 2 AND time = '2024-01-01 10:01'$$),
       ($$SELECT * FROM readings WHERE time = '2024-01-01 20:00'$$),
       ($$SELECT * FROM readings WHERE time BETWEEN '2024-01-01 10:00' AND '2024-01-01 11:00'$$),
       ($$SELECT * FROM readings WHERE temp = 13$$),
       ($$SELECT * FROM readings WHERE temp IS NULL$$),
       ($$SELECT * FROM readings WHERE hum = 777$$),
       ($$SELECT * FROM readings WHERE device = 3 ORDER BY time DESC LIMIT 5$$);

CREATE FUNCTION compare_scans(query text)
RETURNS TABLE(rows bigint, differences bigint) LANGUAGE plpgsql AS $$
BEGIN
    SET LOCAL enable_indexscan = off;
    SET LOCAL enable_bitmapscan = off;
    EXECUTE format('CREATE TEMP TABLE seq_rows AS %s', query);
    SET LOCAL enable_indexscan = on;
    SET LOCAL enable_bitmapscan = on;
    SET LOCAL enable_seqscan = off;
    EXECUTE format('CREATE TEMP TABLE index_rows AS %s', query);
    RETURN QUERY SELECT (SELECT count(*) FROM seq_rows),
        (SELECT count(*) FROM ((TABLE seq_rows EXCEPT ALL TABLE index_rows)
                               UNION ALL (TABLE index_rows EXCEPT ALL TABLE seq_rows)) d);
    DROP TABLE seq_rows, index_rows;
END
$$;

SELECT q, s.* FROM queries, LATERAL compare_scans(q) s;

-- The plans use the indexes
SET enable_seqscan = off;
EXPLAIN (costs off) SELECT * FROM readings WHERE temp = 13;
EXPLAIN (costs off) SELECT * FROM readings WHERE hum = 777;
RESET enable_seqscan;

-- A segment that spans more than the segments before it raises the span
-- bound of a sparse btree, so an equality scan still finds its rows.
CREATE TABLE spans(time timestamptz NOT NULL, device int NOT NULL, value int);
SELECT create_hypertable('spans', 'time', chunk_time_interval => interval '30 days');
ALTER TABLE spans SET (timescaledb.compress,
      timescaledb.compress_segmentby = 'device',
      timescaledb.compress_orderby = 'time');
ALTER TABLE spans SET ACCESS METHOD hypercore;

COPY (SELECT '2024-01-01'::timestamptz + i * interval '1 second', 1, i
      FROM generate_series(0, 99) i) TO :'datafile';
COPY spans FROM :'datafile';
SET enable_seqscan = off;
EXPLAIN (costs off) SELECT * FROM spans WHERE time = '2024-01-01 00:00:50';
SELECT * FROM spans WHERE time = '2024-01-01 00:00:50';

COPY (SELECT '2024-01-02'::timestamptz + i * interval '1 hour', 2, i
      FROM generate_series(0, 99) i) TO :'datafile';
COPY spans FROM :'datafile';
SELECT * FROM storage('spans');
SELECT * FROM spans WHERE time = '2024-01-04 02:00';
SELECT * FROM spans WHERE time = '2024-01-05 03:00';
RESET enable_seqscan;

-- An UPDATE decompresses the segments it touches into the rowstore. The
-- decompressed rows reach the access method as one batch, which must not
-- compress them again under the scan of the UPDATE.
SET enable_seqscan = off;
UPDATE readings SET temp = temp + 1000
WHERE device = 2 AND time BETWEEN '2024-01-01 10:00' AND '2024-01-01 11:00';
RESET enable_seqscan;
SELECT * FROM storage('readings');
SELECT * FROM segments(:'chunk');
SELECT count(*) FROM readings WHERE temp > 1000;
SELECT q, c.* FROM queries, compare_scans(q) c;

-- Rows go to the rowstore when the table has a unique index, when the
-- batch is too small, or when direct compression is off.
CREATE TABLE uniq(time timestamptz NOT NULL, device int NOT NULL, value int,
                  PRIMARY KEY (time, device));
SELECT create_hypertable('uniq', 'time', chunk_time_interval => interval '30 days');
ALTER TABLE uniq SET (timescaledb.compress,
      timescaledb.compress_segmentby = 'device',
      timescaledb.compress_orderby = 'time');
ALTER TABLE uniq SET ACCESS METHOD hypercore;
COPY uniq FROM :'datafile';
SELECT * FROM storage('uniq');

TRUNCATE spans;
COPY (SELECT '2024-01-02'::timestamptz + i * interval '1 hour', 2, i
      FROM generate_series(0, 4) i) TO :'datafile';
COPY spans FROM :'datafile';
SELECT * FROM storage('spans');

SET timescaledb.hypercore_direct_compress_min_rows = 0;
COPY (SELECT '2024-01-02'::timestamptz + i * interval '1 hour', 2, i
      FROM generate_series(10, 99) i) TO :'datafile';
COPY spans FROM :'datafile';
SELECT * FROM storage('spans');
RESET timescaledb.hypercore_direct_compress_min_rows;

-- AFTER ROW triggers see the rows, which they fetch by their compressed
-- TIDs
CREATE TABLE trigger_log(time timestamptz, device int, value int);
CREATE FUNCTION log_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO trigger_log VALUES (NEW.time, NEW.device, NEW.value);
    RETURN NULL;
END
$$;
CREATE TRIGGER log_row AFTER INSERT ON spans FOR EACH ROW EXECUTE FUNCTION log_row();
TRUNCATE spans;
COPY spans FROM :'datafile';
SELECT * FROM storage('spans');
SELECT count(*), min(value), max(value) FROM trigger_log;
DROP TRIGGER log_row ON spans;

-- A rolled back subtransaction takes its compressed rows with it
TRUNCATE spans;
BEGIN;
SAVEPOINT sp;
COPY spans FROM :'datafile';
ROLLBACK TO SAVEPOINT sp;
COPY (SELECT '2024-01-10'::timestamptz + i * interval '1 hour', 3, i
      FROM generate_series(0, 19) i) TO :'datafile';
COPY spans FROM :'datafile';
COMMIT;
SELECT * FROM storage('spans');
SELECT device, count(*) FROM spans GROUP BY device;

-- A chunk without the dropped columns of the hypertable
CREATE TABLE dropped(time timestamptz NOT NULL, junk int, device int NOT NULL, value int);
SELECT create_hypertable('dropped', 'time', chunk_time_interval => interval '30 days');
ALTER TABLE dropped SET (timescaledb.compress,
      timescaledb.compress_segmentby = 'device',
      timescaledb.compress_orderby = 'time');
ALTER TABLE dropped SET ACCESS METHOD hypercore;
ALTER TABLE dropped DROP COLUMN junk;
COPY (SELECT '2024-01-10'::timestamptz + i * interval '1 hour', i % 2, i
      FROM generate_series(0, 19) i) TO :'datafile';
COPY dropped FROM :'datafile';
SELECT * FROM storage('dropped');
SELECT device, count(*), sum(value) FROM dropped GROUP BY device ORDER BY device;


-- INSERT also inserts rows in batches into chunks with an access method, so
-- Hypercore compresses them like those of COPY. The rows go through the
-- same index, trigger and constraint handling as single inserted rows.
CREATE TABLE ins(time timestamptz NOT NULL, device int NOT NULL, value float8,
                 id serial, CHECK (value >= 0));
SELECT create_hypertable('ins', 'time', chunk_time_interval => interval '1 day');
CREATE INDEX ins_device_time_idx ON ins(device, time);
CREATE INDEX ins_value_idx ON ins USING btree (value, device);
ALTER TABLE ins SET (timescaledb.compress,
      timescaledb.compress_segmentby = 'device',
      timescaledb.compress_orderby = 'time');
ALTER TABLE ins SET ACCESS METHOD hypercore;

-- Built-in volatile functions like random() and nextval() do not stop
-- batching
INSERT INTO ins(time, device, value)
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', i % 3,
       CASE WHEN random() >= 0 THEN i % 100 END
FROM generate_series(0, 2879) i;
SELECT * FROM storage('ins');
SELECT ch AS ins_chunk FROM show_chunks('ins') ch ORDER BY ch LIMIT 1 \gset
SELECT * FROM segments(:'ins_chunk');
SELECT * FROM chunk_indexes(:'ins_chunk');
SELECT count(DISTINCT id), min(id), max(id) FROM ins;

TRUNCATE queries;
INSERT INTO queries VALUES
       ($$SELECT time, device, value FROM ins WHERE device = 1 AND time = '2024-01-01 10:01'$$),
       ($$SELECT time, device, value FROM ins WHERE time BETWEEN '2024-01-02 10:00' AND '2024-01-02 11:00'$$),
       ($$SELECT time, device, value FROM ins WHERE value = 42$$),
       ($$SELECT time, device, value FROM ins WHERE value = 42 AND device = 0$$);
SELECT q, c.* FROM queries, compare_scans(q) c;

-- Rows that alternate between chunks, with only one chunk open at a time.
-- Each row ends a batch of one, too small to compress.
SET timescaledb.max_open_chunks_per_insert = 1;
INSERT INTO ins(time, device, value)
SELECT '2024-01-03'::timestamptz + (i % 2) * interval '1 day' + i * interval '1 second', 5, i
FROM generate_series(0, 99) i;
RESET timescaledb.max_open_chunks_per_insert;
SELECT count(*), count(*) FILTER (WHERE _timescaledb_debug.is_compressed_tid(ctid))
FROM ins WHERE device = 5;

-- RETURNING is computed as rows are buffered; a data-modifying CTE gets all
-- of them
WITH r AS (
    INSERT INTO ins(time, device, value)
    SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 6, i
    FROM generate_series(0, 49) i
    RETURNING device, value, tableoid::regclass AS chunk
)
SELECT device, count(*), sum(value), count(DISTINCT chunk) FROM r GROUP BY device;
SELECT count(*), count(*) FILTER (WHERE _timescaledb_debug.is_compressed_tid(ctid))
FROM ins WHERE device = 6;

-- An INSERT that reads the table sees only the rows from before it
INSERT INTO ins(time, device, value)
SELECT time + interval '30 seconds', 7, value FROM ins WHERE device = 6;
SELECT count(*), count(*) FILTER (WHERE _timescaledb_debug.is_compressed_tid(ctid))
FROM ins WHERE device = 7;

-- Constraints are checked as rows are buffered
\set ON_ERROR_STOP 0
INSERT INTO ins(time, device, value)
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 8, 50 - i
FROM generate_series(0, 99) i;
\set ON_ERROR_STOP 1
SELECT count(*) FROM ins WHERE device = 8;

-- Rows are inserted one at a time, into the rowstore, when RETURNING needs
-- system columns, for ON CONFLICT, with BEFORE ROW triggers, and with
-- volatile functions that could read the table
WITH r AS (
    INSERT INTO ins(time, device, value)
    SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 10, i
    FROM generate_series(0, 19) i
    RETURNING _timescaledb_debug.is_compressed_tid(ctid) AS compressed
)
SELECT compressed, count(*) FROM r GROUP BY compressed;
INSERT INTO ins(time, device, value)
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 11, i
FROM generate_series(0, 19) i
ON CONFLICT DO NOTHING;

CREATE FUNCTION ins_count() RETURNS bigint LANGUAGE sql VOLATILE AS
$$ SELECT count(*) FROM ins $$;
INSERT INTO ins(time, device, value)
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 12, ins_count() - ins_count()
FROM generate_series(0, 19) i;

CREATE FUNCTION ins_before() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.value := NEW.value + 1000;
    RETURN NEW;
END
$$;
CREATE TRIGGER ins_before BEFORE INSERT ON ins FOR EACH ROW EXECUTE FUNCTION ins_before();
INSERT INTO ins(time, device, value)
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 13, i
FROM generate_series(0, 19) i;
DROP TRIGGER ins_before ON ins;

SELECT device, count(*), count(*) FILTER (WHERE _timescaledb_debug.is_compressed_tid(ctid)) AS compressed,
       min(value), max(value)
FROM ins WHERE device >= 10 GROUP BY device ORDER BY device;

-- AFTER ROW triggers see each batched row, by its compressed TID
TRUNCATE trigger_log;
CREATE FUNCTION ins_log() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO trigger_log VALUES (NEW.time, NEW.device, NEW.value);
    RETURN NULL;
END
$$;
CREATE TRIGGER ins_log AFTER INSERT ON ins FOR EACH ROW EXECUTE FUNCTION ins_log();
INSERT INTO ins(time, device, value)
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 14, i
FROM generate_series(0, 39) i;
DROP TRIGGER ins_log ON ins;
SELECT count(*), sum(value) FROM trigger_log;
SELECT count(*), count(*) FILTER (WHERE _timescaledb_debug.is_compressed_tid(ctid)) AS compressed
FROM ins WHERE device = 14;

-- Batched rows invalidate continuous aggregates
CREATE MATERIALIZED VIEW ins_daily WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time) AS day, device, count(*), sum(value)
FROM ins GROUP BY 1, 2 WITH NO DATA;
CALL refresh_continuous_aggregate('ins_daily', NULL, NULL);
INSERT INTO ins(time, device, value)
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', 15, i
FROM generate_series(0, 99) i;
CALL refresh_continuous_aggregate('ins_daily', NULL, NULL);
SELECT * FROM ins_daily WHERE device = 15;
DROP MATERIALIZED VIEW ins_daily;

DROP TABLE ins;
DROP FUNCTION ins_count(), ins_before(), ins_log();

-- A table without indexes and segmentby columns, whose new chunks get their
-- compressed relation from the first batch
CREATE TABLE noidx(time timestamptz NOT NULL, value int);
SELECT create_hypertable('noidx', 'time', chunk_time_interval => interval '1 day',
       create_default_indexes => false);
ALTER TABLE noidx SET ACCESS METHOD hypercore, SET (timescaledb.compress_orderby = 'time');
INSERT INTO noidx SELECT '2024-01-01'::timestamptz + i * interval '1 minute', i
FROM generate_series(0, 99) i;
COPY (SELECT '2024-01-05'::timestamptz + i * interval '1 minute', i
      FROM generate_series(0, 99) i) TO :'datafile';
COPY noidx FROM :'datafile';
SELECT * FROM storage('noidx');
SELECT count(*), sum(value) FROM noidx;
DROP TABLE noidx;

-- A btree index on segmentby columns only has one entry per segment, like a
-- sparse index, so the rows after the first of a segment get no entries
SET timescaledb.enable_hypercore_sparse_btree = false;
CREATE TABLE segidx(time timestamptz NOT NULL, device int, value int);
SELECT create_hypertable('segidx', 'time', chunk_time_interval => interval '1 day',
       create_default_indexes => false);
CREATE INDEX segidx_device_idx ON segidx(device);
CREATE INDEX segidx_value_idx ON segidx(value);
ALTER TABLE segidx SET ACCESS METHOD hypercore,
      SET (timescaledb.compress_segmentby = 'device', timescaledb.compress_orderby = 'time');
INSERT INTO segidx SELECT '2024-01-01'::timestamptz + i * interval '1 minute', i % 4, i
FROM generate_series(0, 399) i;
COPY (SELECT '2024-01-01 12:00'::timestamptz + i * interval '1 minute', i % 4, i
      FROM generate_series(0, 399) i) TO :'datafile';
COPY segidx FROM :'datafile';
SELECT * FROM storage('segidx');
SELECT ch AS segidx_chunk FROM show_chunks('segidx') ch ORDER BY ch LIMIT 1 \gset
SELECT * FROM chunk_indexes(:'segidx_chunk');
TRUNCATE queries;
INSERT INTO queries VALUES
       ($$SELECT * FROM segidx WHERE device = 2$$),
       ($$SELECT * FROM segidx WHERE device > 1$$),
       ($$SELECT * FROM segidx WHERE value = 42$$);
SELECT q, c.* FROM queries, compare_scans(q) c;
RESET timescaledb.enable_hypercore_sparse_btree;
DROP TABLE segidx;
DROP TABLE readings, spans, uniq, trigger_log, dropped, queries;
