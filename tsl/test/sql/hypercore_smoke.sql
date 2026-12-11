-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Basic smoke test for the Hypercore TAM (Table Access Method)

\c :TEST_DBNAME :ROLE_SUPERUSER
SET client_min_messages = WARNING;

-- Verify the hypercore access method exists
SELECT amname, amtype FROM pg_am WHERE amname = 'hypercore';
SELECT amname, amtype FROM pg_am WHERE amname = 'hypercore_proxy';

-- Create a test hypertable
CREATE TABLE readings(
    time timestamptz NOT NULL,
    device_id int NOT NULL,
    temp float,
    humidity float
);

SELECT table_name FROM create_hypertable('readings', 'time');

-- Enable compression (required before using hypercore AM)
ALTER TABLE readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'device_id',
    timescaledb.compress_orderby = 'time DESC'
);

-- Insert test data across multiple chunks (deterministic values)
INSERT INTO readings
SELECT t, d, 20.0 + (extract(epoch from t)::int % 10), 40.0 + d
FROM generate_series('2024-01-01'::timestamptz, '2024-01-05'::timestamptz, '1 minute'::interval) t,
     generate_series(1, 3) d;

-- Save original row count
SELECT count(*) AS original_count FROM readings;

-- Compress all chunks
SELECT compress_chunk(c) FROM show_chunks('readings') c;

-- Verify compression worked
SELECT count(*) FROM readings;

-- Convert to hypercore AM
ALTER TABLE readings SET ACCESS METHOD hypercore;

-- Verify the access method changed
SELECT c.relname, a.amname
FROM pg_class c
JOIN pg_am a ON c.relam = a.oid
WHERE c.relname = 'readings';

-- Verify data is still accessible
SELECT count(*) FROM readings;

-- Test basic queries
SELECT device_id, count(*)
FROM readings
WHERE time >= '2024-01-02' AND time < '2024-01-03'
GROUP BY device_id
ORDER BY device_id;

-- Test INSERT into hypercore (should work for non-compressed data)
INSERT INTO readings VALUES ('2024-01-06', 1, 25.0, 50.0);
SELECT count(*) FROM readings WHERE time = '2024-01-06';

-- Clean up
DROP TABLE readings;
