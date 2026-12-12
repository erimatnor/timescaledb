-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for the format of the compressed relation of Hypercore chunks.
--
-- Converting a chunk to Hypercore creates the same compressed relation as
-- regular compression: segmentby columns, min/max and first/last metadata
-- columns for the orderby columns, and an index on the segmentby and
-- metadata columns. Converting a chunk that is already compressed keeps its
-- compressed relation.

\c :TEST_DBNAME :ROLE_SUPERUSER

-- Columns of the compressed relation of a chunk, in order
CREATE FUNCTION compressed_columns(chunk regclass)
RETURNS TABLE(attname name, atttype regtype) LANGUAGE sql AS $$
    SELECT a.attname, a.atttypid::regtype
    FROM _timescaledb_catalog.compression_settings s
    JOIN pg_attribute a ON a.attrelid = s.compress_relid
    WHERE s.relid = chunk AND a.attnum > 0 AND NOT a.attisdropped
    ORDER BY a.attnum
$$;

-- Indexes of the compressed relation of a chunk, without the proxy index
CREATE FUNCTION compressed_indexes(chunk regclass)
RETURNS TABLE(indexdef text) LANGUAGE sql AS $$
    SELECT regexp_replace(pg_get_indexdef(i.indexrelid), '.* USING ', 'USING ')
    FROM _timescaledb_catalog.compression_settings s
    JOIN pg_index i ON i.indrelid = s.compress_relid
    WHERE s.relid = chunk
      AND pg_get_indexdef(i.indexrelid) NOT LIKE '%hypercore_proxy%'
    ORDER BY 1
$$;

CREATE TABLE readings(
       time timestamptz NOT NULL,
       device int,
       location text,
       temp float,
       humidity float
);
SELECT create_hypertable('readings', 'time', chunk_time_interval => interval '1 day',
       create_default_indexes => false);
ALTER TABLE readings SET (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device');

INSERT INTO readings
SELECT t, i % 3 + 1, 'loc' || (i % 2 + 1), (i * 7) % 400 / 10.0, i % 100
FROM generate_series('2024-01-01'::timestamptz, '2024-01-02 23:59'::timestamptz,
                     '5 minutes') WITH ORDINALITY AS g(t, i);
ALTER TABLE readings DROP COLUMN humidity;

SELECT ch AS hyper_chunk FROM show_chunks('readings') ch ORDER BY ch LIMIT 1 \gset
SELECT ch AS plain_chunk FROM show_chunks('readings') ch ORDER BY ch LIMIT 1 OFFSET 1 \gset

CREATE TABLE readings_orig AS SELECT * FROM readings;

-- Convert a heap chunk to Hypercore: metadata columns and an index on the
-- compressed relation, as with regular compression (without the dropped
-- column).
SELECT compress_chunk(:'hyper_chunk', hypercore_use_access_method => true);
SELECT * FROM compressed_columns(:'hyper_chunk');
SELECT * FROM compressed_indexes(:'hyper_chunk');

-- The chunk gets the same sparse index settings as with regular compression
SELECT index FROM _timescaledb_catalog.compression_settings
WHERE relid = :'hyper_chunk'::regclass;

-- Plain compression gives the same columns and index
SELECT compress_chunk(:'plain_chunk');
SELECT * FROM compressed_columns(:'plain_chunk');
SELECT * FROM compressed_indexes(:'plain_chunk');

-- Queries return the same data
SELECT count(*), sum(temp), min(time), max(time) FROM readings;
(SELECT * FROM readings EXCEPT SELECT * FROM readings_orig)
UNION ALL
(SELECT * FROM readings_orig EXCEPT SELECT * FROM readings);

SELECT count(*), sum(temp) FROM readings
WHERE time BETWEEN '2024-01-01 06:00' AND '2024-01-01 12:00' AND device = 2;
SELECT count(*), sum(temp) FROM readings_orig
WHERE time BETWEEN '2024-01-01 06:00' AND '2024-01-01 12:00' AND device = 2;

-- Recompression with new rows recompresses the segments of the new rows,
-- found with the index of the compressed relation. The batches of other
-- segments stay as they are.
SELECT compress_relid AS hyper_cchunk FROM _timescaledb_catalog.compression_settings
WHERE relid = :'hyper_chunk'::regclass \gset
CREATE TABLE batches_before AS SELECT ctid AS batch, device FROM :hyper_cchunk;
INSERT INTO readings VALUES ('2024-01-01 06:01', 2, 'loc1', 1.0),
                            ('2024-01-01 06:02', 9, 'loc1', 2.0);
INSERT INTO readings_orig VALUES ('2024-01-01 06:01', 2, 'loc1', 1.0),
                                 ('2024-01-01 06:02', 9, 'loc1', 2.0);
SELECT compress_chunk(:'hyper_chunk');
SELECT _timescaledb_debug.is_compressed_tid(ctid), count(*)
FROM :hyper_chunk GROUP BY 1 ORDER BY 1;
SELECT * FROM compressed_indexes(:'hyper_chunk');
-- Batches of devices 1 and 3 are unchanged, those of device 2 rewritten,
-- and device 9 is a new segment
SELECT device, count(*) AS batches,
       count(*) FILTER (WHERE ctid IN (SELECT batch FROM batches_before)) AS unchanged
FROM :hyper_cchunk GROUP BY device ORDER BY device;
(SELECT * FROM readings EXCEPT SELECT * FROM readings_orig)
UNION ALL
(SELECT * FROM readings_orig EXCEPT SELECT * FROM readings);

-- A partial index with a predicate on a column that is not indexed
CREATE INDEX readings_partial_idx ON readings (time) WHERE device = 2 AND temp < 20;
SET enable_seqscan = false;
SET enable_bitmapscan = false;
SELECT count(*) FROM readings
WHERE time < '2024-01-01 12:00' AND device = 2 AND temp < 20;
RESET enable_seqscan;
RESET enable_bitmapscan;
SELECT count(*) FROM readings_orig
WHERE time < '2024-01-01 12:00' AND device = 2 AND temp < 20;
DROP INDEX readings_partial_idx;

-- Converting a compressed chunk keeps its compressed relation
SELECT compressed_relid AS plain_compressed_relid
FROM (SELECT compress_relid AS compressed_relid
      FROM _timescaledb_catalog.compression_settings
      WHERE relid = :'plain_chunk'::regclass) s \gset
ALTER TABLE :plain_chunk SET ACCESS METHOD hypercore;
SELECT compress_relid = :'plain_compressed_relid'::regclass AS same_compressed_relation
FROM _timescaledb_catalog.compression_settings WHERE relid = :'plain_chunk'::regclass;
SELECT count(*) FROM compressed_columns(:'plain_chunk') WHERE attname LIKE '\_ts\_meta\_%';
-- It keeps its index too, which its recompression uses
SELECT * FROM compressed_indexes(:'plain_chunk');

INSERT INTO readings VALUES ('2024-01-02 06:01', 1, 'loc2', 3.0);
INSERT INTO readings_orig VALUES ('2024-01-02 06:01', 1, 'loc2', 3.0);
SELECT compress_chunk(:'plain_chunk');
(SELECT * FROM readings EXCEPT SELECT * FROM readings_orig)
UNION ALL
(SELECT * FROM readings_orig EXCEPT SELECT * FROM readings);

-- Without segmentby columns, recompression reads all batches
CREATE TABLE nosegment(time timestamptz NOT NULL, value float);
SELECT create_hypertable('nosegment', 'time', create_default_indexes => false);
ALTER TABLE nosegment SET (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = '');
INSERT INTO nosegment
SELECT t, extract(epoch FROM t) FROM generate_series('2024-01-01'::timestamptz,
       '2024-01-01 12:00'::timestamptz, '1 minute') t;
SELECT ch AS nosegment_chunk FROM show_chunks('nosegment') ch LIMIT 1 \gset
SELECT compress_chunk(:'nosegment_chunk', hypercore_use_access_method => true);
SELECT * FROM compressed_columns(:'nosegment_chunk');
SELECT count(*) FROM compressed_indexes(:'nosegment_chunk');
INSERT INTO nosegment VALUES ('2024-01-01 06:00:30', 1), ('2024-01-01 13:00', 2);
SELECT compress_chunk(:'nosegment_chunk');
SELECT _timescaledb_debug.is_compressed_tid(ctid), count(*)
FROM :nosegment_chunk GROUP BY 1 ORDER BY 1;
SELECT count(*), sum(value) FROM nosegment;

-- Converting back to heap decompresses the data
ALTER TABLE :nosegment_chunk SET ACCESS METHOD heap;
SELECT count(*), sum(value) FROM nosegment;

DROP TABLE readings, readings_orig, nosegment, batches_before;
