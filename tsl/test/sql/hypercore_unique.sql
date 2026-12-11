-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for unique sparse btree indexes on Hypercore chunks.
--
-- A unique or primary key index of a hypertable is a unique sparse btree
-- index on Hypercore chunks when one of its columns is not a segmentby
-- column and the others are. The index enforces uniqueness for both
-- compressed and non-compressed rows.

\c :TEST_DBNAME :ROLE_SUPERUSER

-- Show the keys of unique violations
\set VERBOSITY default

-- Indexes of a chunk, with their access methods and columns
CREATE FUNCTION chunk_indexes(chunk regclass)
RETURNS TABLE(index text, am name, uniq bool, prim bool, columns text) LANGUAGE sql AS $$
    SELECT regexp_replace(c.relname, '^_hyper_[0-9]+_[0-9]+_chunk_', ''), a.amname,
           i.indisunique, i.indisprimary,
           regexp_replace(pg_get_indexdef(i.indexrelid), '.* USING [a-z_]+ ', '')
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indexrelid
    JOIN pg_am a ON a.oid = c.relam
    WHERE i.indrelid = chunk
    ORDER BY 1
$$;

-- Unique and primary key constraints of a chunk, with the access methods
-- of their indexes
CREATE FUNCTION chunk_constraints(chunk regclass)
RETURNS TABLE(con text, def text, am name) LANGUAGE sql AS $$
    SELECT regexp_replace(con.conname, '^[0-9]+_', ''), pg_get_constraintdef(con.oid), a.amname
    FROM pg_constraint con
    JOIN pg_class c ON c.oid = con.conindid
    JOIN pg_am a ON a.oid = c.relam
    WHERE con.conrelid = chunk AND con.contype IN ('p', 'u')
    ORDER BY 1
$$;

CREATE TABLE readings(
       time timestamptz NOT NULL,
       device int NOT NULL,
       location int,
       temp float,
       PRIMARY KEY (time, device)
);

SELECT create_hypertable('readings', 'time', chunk_time_interval => interval '1 day');

ALTER TABLE readings SET (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device, location');

-- A unique index with a nullable segmentby column
CREATE UNIQUE INDEX readings_location_time_idx ON readings (location, time);

-- Two segments per device: rows every 30 seconds, with a gap at 06:00.
-- Device 3 has no location.
INSERT INTO readings (time, device, location, temp)
SELECT t, d, nullif(d, 3), d * 10
FROM generate_series('2024-01-02 00:00'::timestamptz, '2024-01-02 11:59:30', '30 seconds') t,
     generate_series(1, 3) d
WHERE t <> '2024-01-02 06:00';

SELECT ch AS chunk FROM show_chunks('readings') ch \gset
SELECT count(*) FROM :chunk;

SELECT compress_chunk(:'chunk', hypercore_use_access_method => true);

SELECT * FROM chunk_indexes(:'chunk');
SELECT * FROM chunk_constraints(:'chunk');

-- All rows are compressed, in two segments per device
SELECT compress_relid AS cchunk FROM _timescaledb_catalog.compression_settings
WHERE relid = :'chunk'::regclass \gset
SELECT device, location, _ts_meta_count FROM :cchunk ORDER BY 1, 3;

CREATE TABLE readings_orig AS SELECT * FROM readings;

\set ON_ERROR_STOP 0

-- Conflicts with compressed rows: inside a segment, at the first and last
-- rows of the segments, and in the other segment
INSERT INTO readings VALUES ('2024-01-02 03:00', 2, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 00:00', 1, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 11:59:30', 3, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 08:19:30', 3, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 08:20', 3, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 10:00', 3, NULL, 0);

-- Conflict on the other unique index
INSERT INTO readings VALUES ('2024-01-02 03:00', 5, 1, 0);

-- Conflicts in a multi-row insert and in COPY
INSERT INTO readings VALUES ('2024-01-02 05:00:10', 1, NULL, 0),
                            ('2024-01-02 05:00:00', 1, NULL, 0);

COPY readings FROM stdin;
2024-01-02 05:00:20	1	\N	0
2024-01-02 05:00:30	1	\N	0
\.
\set ON_ERROR_STOP 1

-- Nothing was inserted
SELECT count(*) FROM readings;

-- No conflicts: between the rows of a segment, in the gap of all devices,
-- outside the segments, for a new device, and with NULL locations
INSERT INTO readings VALUES ('2024-01-02 03:00:15', 2, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 06:00', 1, NULL, 0),
                            ('2024-01-02 06:00', 2, NULL, 0),
                            ('2024-01-02 06:00', 3, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 12:30', 1, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 03:00', 4, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 03:00', 5, 5, 0);

COPY readings FROM stdin;
2024-01-02 05:00:20	1	\N	0
2024-01-02 13:00:00	3	\N	0
\.

SELECT count(*) FROM readings;

\set ON_ERROR_STOP 0
-- Conflicts with the new non-compressed rows
INSERT INTO readings VALUES ('2024-01-02 03:00:15', 2, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 06:00', 3, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 03:00', 6, 5, 0);
COPY readings FROM stdin;
2024-01-02 13:00:00	3	\N	0
\.
\set ON_ERROR_STOP 1

-- ON CONFLICT DO NOTHING with compressed, non-compressed and new rows
INSERT INTO readings VALUES ('2024-01-02 01:00', 1, NULL, -1),
                            ('2024-01-02 06:00', 2, NULL, -1),
                            ('2024-01-02 14:00', 2, NULL, -1),
                            ('2024-01-02 14:00', 2, NULL, -1)
ON CONFLICT DO NOTHING;

INSERT INTO readings VALUES ('2024-01-02 01:00', 2, NULL, -1)
ON CONFLICT (time, device) DO NOTHING;

INSERT INTO readings VALUES ('2024-01-02 01:00', 7, 1, -1)
ON CONFLICT (location, time) DO NOTHING;

SELECT * FROM readings WHERE temp = -1 ORDER BY time, device;

-- ON CONFLICT DO UPDATE of compressed, non-compressed and new rows
INSERT INTO readings VALUES ('2024-01-02 01:00', 1, NULL, -2),
                            ('2024-01-02 06:00', 2, NULL, -2),
                            ('2024-01-02 15:00', 2, NULL, -2)
ON CONFLICT (time, device) DO UPDATE SET temp = excluded.temp;

SELECT * FROM readings WHERE temp = -2 ORDER BY time, device;

-- ON CONFLICT on an insert into the chunk itself
SELECT ch AS onconflict_chunk FROM show_chunks('readings') ch LIMIT 1 \gset
INSERT INTO :onconflict_chunk VALUES ('2024-01-02 01:00', 1, NULL, -14),
                                     ('2024-01-02 15:45', 2, NULL, -14)
ON CONFLICT (time, device) DO UPDATE SET temp = excluded.temp;
INSERT INTO :onconflict_chunk VALUES ('2024-01-02 06:00', 2, NULL, -15)
ON CONFLICT DO NOTHING;
SELECT * FROM readings WHERE temp IN (-14, -15) ORDER BY time, device;

-- ON CONFLICT DO UPDATE that changes the key of a compressed row
INSERT INTO readings VALUES ('2024-01-02 02:00', 3, NULL, -3)
ON CONFLICT (time, device) DO UPDATE SET time = '2024-01-02 15:30', temp = excluded.temp;

SELECT * FROM readings WHERE temp = -3 ORDER BY time, device;
SELECT count(*) FROM readings WHERE time = '2024-01-02 02:00' AND device = 3;

\set ON_ERROR_STOP 0
-- ON CONFLICT DO UPDATE that changes the key to an existing key
INSERT INTO readings VALUES ('2024-01-02 02:00', 2, NULL, -4)
ON CONFLICT (time, device) DO UPDATE SET time = '2024-01-02 02:00:30';

-- UPDATE and MERGE that create duplicates of compressed rows
UPDATE readings SET time = '2024-01-02 04:00' WHERE time = '2024-01-02 04:00:30' AND device = 1;

MERGE INTO readings r
USING (VALUES ('2024-01-02 07:00'::timestamptz, 2)) v(time, device)
ON r.time = v.time AND r.device = v.device AND r.temp < 0
WHEN NOT MATCHED THEN INSERT VALUES (v.time, v.device, NULL, -5);
\set ON_ERROR_STOP 1

-- MERGE that inserts a new row
MERGE INTO readings r
USING (VALUES ('2024-01-02 07:00:15'::timestamptz, 2)) v(time, device)
ON r.time = v.time AND r.device = v.device
WHEN NOT MATCHED THEN INSERT VALUES (v.time, v.device, NULL, -5);

SELECT * FROM readings WHERE temp = -5 ORDER BY time, device;

-- Only the rows changed above are missing from the original rows
SELECT o.* FROM readings_orig o
WHERE NOT EXISTS (SELECT FROM readings r
                  WHERE r.time = o.time AND r.device = o.device AND r.temp = o.temp)
ORDER BY time, device;

-- Deleting a compressed row makes its key free again
DELETE FROM readings WHERE time = '2024-01-02 08:00' AND device = 1;
INSERT INTO readings VALUES ('2024-01-02 08:00', 1, NULL, -6);

-- Recompression keeps the indexes unique
SELECT compress_chunk(:'chunk');
SELECT * FROM chunk_indexes(:'chunk') WHERE uniq;

\set ON_ERROR_STOP 0
INSERT INTO readings VALUES ('2024-01-02 08:00', 1, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 06:00', 2, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 09:00', 1, NULL, 0);
INSERT INTO readings VALUES ('2024-01-02 09:00', 8, 2, 0);
\set ON_ERROR_STOP 1

-- Equality lookups through the unique index
SET enable_seqscan = false;
SET enable_bitmapscan = false;
SET timescaledb.enable_arrow_index_scan = false;
EXPLAIN (costs off)
SELECT * FROM :chunk WHERE time = '2024-01-02 09:00' AND device = 1;
SELECT * FROM :chunk WHERE time = '2024-01-02 09:00' AND device = 1;
SELECT * FROM :chunk WHERE time = '2024-01-02 08:00' AND device = 1;
SELECT * FROM :chunk WHERE time = '2024-01-02 06:00' AND device = 2;
SELECT * FROM :chunk WHERE time = '2024-01-02 06:00:15' AND device = 2;
RESET enable_seqscan;
RESET enable_bitmapscan;
RESET timescaledb.enable_arrow_index_scan;

-- Foreign keys can reference a hypertable with unique sparse indexes
CREATE TABLE refs(time timestamptz, device int,
                  FOREIGN KEY (time, device) REFERENCES readings (time, device));
INSERT INTO refs VALUES ('2024-01-02 01:30', 2), ('2024-01-02 06:00', 2);
\set ON_ERROR_STOP 0
INSERT INTO refs VALUES ('2024-01-02 01:30:15', 2);
DELETE FROM readings WHERE time = '2024-01-02 01:30' AND device = 2;
\set ON_ERROR_STOP 1

-- The definition that pg_dump shows for a constraint with a unique sparse
-- index, which repeats the value column, creates a unique sparse index
ALTER TABLE :chunk ADD CONSTRAINT extra_key UNIQUE (device, time, time);
SELECT * FROM chunk_constraints(:'chunk');
SELECT * FROM chunk_indexes(:'chunk') WHERE index = 'extra_key';
ALTER TABLE :chunk DROP CONSTRAINT extra_key;

-- Converting back to heap restores the btree constraint indexes, also of
-- referenced constraints
ALTER TABLE :chunk SET ACCESS METHOD heap;
SELECT * FROM chunk_indexes(:'chunk') WHERE uniq;
SELECT * FROM chunk_constraints(:'chunk');
\set ON_ERROR_STOP 0
INSERT INTO readings VALUES ('2024-01-02 08:00', 1, NULL, 0);
INSERT INTO refs VALUES ('2024-01-02 01:30:15', 2);
\set ON_ERROR_STOP 1

-- And converting to Hypercore again replaces them
ALTER TABLE :chunk SET ACCESS METHOD hypercore;
SELECT * FROM chunk_indexes(:'chunk') WHERE uniq;
SELECT * FROM chunk_constraints(:'chunk');
\set ON_ERROR_STOP 0
INSERT INTO readings VALUES ('2024-01-02 08:00', 1, NULL, 0);
INSERT INTO refs VALUES ('2024-01-02 01:30:15', 2);
\set ON_ERROR_STOP 1
INSERT INTO refs VALUES ('2024-01-02 06:00', 1);

DROP TABLE refs;
DROP TABLE readings, readings_orig;

-- Building a unique index checks all rows, compressed or not
CREATE TABLE dups(time timestamptz NOT NULL, device int, value int);
SELECT create_hypertable('dups', 'time', chunk_time_interval => interval '1 day');
ALTER TABLE dups SET (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device');
INSERT INTO dups
SELECT t, d, d
FROM generate_series('2024-01-02 00:00'::timestamptz, '2024-01-02 01:00', '1 minute') t,
     generate_series(1, 2) d;
SELECT compress_chunk(ch, hypercore_use_access_method => true) FROM show_chunks('dups') ch;
SELECT ch AS dups_chunk FROM show_chunks('dups') ch \gset

\set ON_ERROR_STOP 0
-- Duplicates among compressed rows
CREATE UNIQUE INDEX dups_time_key ON dups (time);
\set ON_ERROR_STOP 1

-- Duplicates of a non-compressed and a compressed row
DELETE FROM dups WHERE device = 2;
INSERT INTO dups VALUES ('2024-01-02 00:30', 3, 3);
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dups_time_key ON dups (time);
\set ON_ERROR_STOP 1

-- Duplicates among non-compressed rows
DELETE FROM dups WHERE device = 3;
INSERT INTO dups VALUES ('2024-01-02 02:00', 3, 3), ('2024-01-02 02:00', 4, 4);
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dups_time_key ON dups (time);
\set ON_ERROR_STOP 1

DELETE FROM dups WHERE device = 4;
CREATE UNIQUE INDEX dups_time_key ON dups (time);

-- A unique index with two columns that are not segmentby stays btree
CREATE UNIQUE INDEX dups_time_value_idx ON dups (time, value);
SELECT * FROM chunk_indexes(:'dups_chunk') WHERE uniq;

\set ON_ERROR_STOP 0
INSERT INTO dups VALUES ('2024-01-02 00:30', 5, 5);
INSERT INTO dups VALUES ('2024-01-02 02:00', 5, 5);
\set ON_ERROR_STOP 1
INSERT INTO dups VALUES ('2024-01-02 02:01', 5, 5);
SELECT count(*) FROM dups;

DROP TABLE dups;

-- An UPDATE that changes the key must still find conflicts among the
-- compressed rows, also when a BEFORE UPDATE trigger changes it. Device 1
-- has two compressed segments, so moving the first segment to the
-- rowstore leaves the second compressed.
CREATE TABLE upd(time timestamptz NOT NULL, device int, value int,
                 PRIMARY KEY (time, device));
SELECT create_hypertable('upd', 'time', chunk_time_interval => interval '7 days');
ALTER TABLE upd SET (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device');
INSERT INTO upd
SELECT '2024-01-02 00:00'::timestamptz + i * interval '1 minute', 1, i
FROM generate_series(0, 1499) i;
SELECT compress_chunk(ch, hypercore_use_access_method => true) FROM show_chunks('upd') ch;
SELECT ch AS upd_chunk FROM show_chunks('upd') ch \gset
SELECT count(*) FILTER (WHERE _timescaledb_debug.is_compressed_tid(ctid)) AS compressed
FROM upd;

\set ON_ERROR_STOP 0
-- The key changes to that of a row in the other segment
UPDATE upd SET time = '2024-01-03 00:00' WHERE time = '2024-01-02 00:10';
INSERT INTO upd VALUES ('2024-01-02 00:10', 1, 0)
ON CONFLICT (time, device) DO UPDATE SET time = '2024-01-03 00:00';
\set ON_ERROR_STOP 1

-- The key does not change
INSERT INTO upd VALUES ('2024-01-02 00:10', 1, -1)
ON CONFLICT (time, device) DO UPDATE SET value = excluded.value;
SELECT * FROM upd WHERE time = '2024-01-02 00:10';

CREATE FUNCTION upd_shift_time() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.time := '2024-01-03 00:00';
    RETURN NEW;
END
$$;
CREATE TRIGGER upd_shift_time BEFORE UPDATE ON upd
FOR EACH ROW EXECUTE FUNCTION upd_shift_time();

\set ON_ERROR_STOP 0
UPDATE upd SET value = 1 WHERE time = '2024-01-02 00:20';
INSERT INTO upd VALUES ('2024-01-02 00:20', 1, 0)
ON CONFLICT (time, device) DO UPDATE SET value = excluded.value;
\set ON_ERROR_STOP 1

SELECT count(*), count(DISTINCT time) FROM upd;
SELECT * FROM upd WHERE time = '2024-01-03 00:00';
DROP TABLE upd;
DROP FUNCTION upd_shift_time();
