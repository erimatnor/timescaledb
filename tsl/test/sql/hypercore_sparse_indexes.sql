-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for the sparse btree chunk indexes of Hypercore chunks.
--
-- On Hypercore chunks, the chunk index of a hypertable btree index is a
-- sparse btree index when the sparse btree supports the index definition:
-- the leading key columns are segmentby columns and the last one is not.

\c :TEST_DBNAME :ROLE_SUPERUSER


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

CREATE TABLE readings(
       time timestamptz NOT NULL,
       device int,
       location text,
       temp float
);
SELECT create_hypertable('readings', 'time', chunk_time_interval => interval '1 day');
ALTER TABLE readings SET (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device');

-- Sparse btree: the default time index and an index with a segmentby prefix
CREATE INDEX readings_device_time_idx ON readings (device, time);
-- Regular btree: only segmentby columns
CREATE INDEX readings_device_idx ON readings (device);
-- Regular btree: no sparse btree operator class for text
CREATE INDEX readings_location_idx ON readings (location);
-- Regular btree: more than one column that is not segmentby
CREATE INDEX readings_temp_time_idx ON readings (temp, time);
-- Regular btree: partial index (Hypercore does not support expression indexes)
CREATE INDEX readings_partial_idx ON readings (time) WHERE temp > 20;

INSERT INTO readings
SELECT t, i % 3 + 1, 'loc' || (i % 2 + 1), (i * 7) % 400 / 10.0
FROM generate_series('2024-01-01 00:00'::timestamptz, '2024-01-03 23:55'::timestamptz,
                     '5 minutes') WITH ORDINALITY AS g(t, i);

CREATE TABLE readings_orig AS SELECT * FROM readings;

SELECT ch AS chunk1 FROM show_chunks('readings') ch ORDER BY ch LIMIT 1 \gset
SELECT ch AS chunk2 FROM show_chunks('readings') ch ORDER BY ch LIMIT 1 OFFSET 1 \gset
SELECT ch AS chunk3 FROM show_chunks('readings') ch ORDER BY ch LIMIT 1 OFFSET 2 \gset

SELECT * FROM chunk_indexes(:'chunk1');

-- Converting a heap chunk to Hypercore replaces the supported indexes
SELECT compress_chunk(:'chunk1', hypercore_use_access_method => true);
ANALYZE readings;
SELECT * FROM chunk_indexes(:'chunk1');

-- Queries use the sparse btree indexes and return the same data
SET enable_seqscan = false;
SET enable_bitmapscan = false;

EXPLAIN (costs off)
SELECT * FROM :chunk1 WHERE time < '2024-01-01 02:00' ORDER BY time DESC;
SELECT count(*), min(time), max(time), sum(temp) FROM :chunk1 WHERE time < '2024-01-01 02:00';
SELECT count(*), min(time), max(time), sum(temp) FROM readings_orig
WHERE time >= '2023-12-31 16:00' AND time < '2024-01-01 02:00';

EXPLAIN (costs off)
SELECT * FROM :chunk1 WHERE device = 2 AND time < '2024-01-01 02:00';
SELECT count(*), sum(temp) FROM :chunk1 WHERE device = 2 AND time < '2024-01-01 02:00';
SELECT count(*), sum(temp) FROM readings_orig
WHERE device = 2 AND time >= '2023-12-31 16:00' AND time < '2024-01-01 02:00';

SELECT time, device, temp FROM :chunk1 ORDER BY time DESC LIMIT 3;

RESET enable_seqscan;
RESET enable_bitmapscan;

-- Unique indexes become unique sparse btree indexes, with the
-- segmentby column first
CREATE UNIQUE INDEX readings_unique_idx ON readings (time, device);
SELECT * FROM chunk_indexes(:'chunk1') WHERE index LIKE '%unique%';
\set ON_ERROR_STOP 0
INSERT INTO readings VALUES ('2024-01-01 01:00', 2, 'loc1', 1.0);
\set ON_ERROR_STOP 1

-- Indexes created on the hypertable are sparse on Hypercore chunks and
-- regular on heap chunks
CREATE INDEX readings_device_time_desc_idx ON readings (device, time DESC);
SELECT * FROM chunk_indexes(:'chunk1') WHERE index LIKE '%time_desc%';
SELECT * FROM chunk_indexes(:'chunk2') WHERE index LIKE '%time_desc%';

-- Renaming and dropping the hypertable index applies to the sparse index
ALTER INDEX readings_device_time_desc_idx RENAME TO readings_dtd_idx;
SELECT * FROM chunk_indexes(:'chunk1') WHERE index LIKE '%dtd%';
DROP INDEX readings_dtd_idx;
SELECT count(*) FROM chunk_indexes(:'chunk1') WHERE index LIKE '%dtd%';

-- Converting a compressed chunk to Hypercore keeps the compressed relation
-- but replaces the indexes
SELECT compress_chunk(:'chunk2');
ALTER TABLE :chunk2 SET ACCESS METHOD hypercore;
SELECT * FROM chunk_indexes(:'chunk2');
SELECT count(*), sum(temp) FROM :chunk2;

-- Converting back to heap restores the regular indexes. The chunk is
-- compressed again, since regular compression needs metadata columns.
ALTER TABLE :chunk1 SET ACCESS METHOD heap;
SELECT * FROM chunk_indexes(:'chunk1');
SELECT count(*) FROM _timescaledb_catalog.compression_settings s
JOIN pg_attribute a ON a.attrelid = s.compress_relid
WHERE s.relid = :'chunk1'::regclass AND a.attname LIKE '\_ts\_meta\_min%';
SELECT is_compressed FROM timescaledb_information.chunks
WHERE format('%I.%I', chunk_schema, chunk_name)::regclass = :'chunk1'::regclass;

(SELECT * FROM readings EXCEPT SELECT * FROM readings_orig)
UNION ALL
(SELECT * FROM readings_orig EXCEPT SELECT * FROM readings);

-- With the setting off, Hypercore chunks keep regular btree indexes
SET timescaledb.enable_hypercore_sparse_btree = false;
SELECT compress_chunk(:'chunk3', hypercore_use_access_method => true);
SELECT * FROM chunk_indexes(:'chunk3') WHERE index LIKE '%time%';
RESET timescaledb.enable_hypercore_sparse_btree;

-- New chunks of a hypertable using Hypercore get sparse indexes
ALTER TABLE readings SET ACCESS METHOD hypercore;
INSERT INTO readings VALUES ('2024-01-05 01:00', 1, 'loc1', 1.0);
SELECT ch AS chunk4 FROM show_chunks('readings') ch ORDER BY ch DESC LIMIT 1 \gset
SELECT * FROM chunk_indexes(:'chunk4') WHERE index LIKE '%time%';
SELECT * FROM readings WHERE time > '2024-01-04';

DROP TABLE readings, readings_orig;
