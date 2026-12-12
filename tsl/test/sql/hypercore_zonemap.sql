-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for the zonemap sparse index access method on Hypercore chunks.

\c :TEST_DBNAME :ROLE_SUPERUSER

SET timescaledb.debug_enable_columnarscan = false;

CREATE TABLE readings(
       time timestamptz NOT NULL,
       device int,
       temp float
);

-- No default index on time, so that the zonemap index on time is used
SELECT create_hypertable('readings', 'time', chunk_time_interval => interval '7 days',
                         create_default_indexes => false);

-- Insert ordered data so each compressed segment covers a narrow time range
INSERT INTO readings
SELECT '2022-01-01'::timestamptz + (i || ' minutes')::interval, i % 10, i
FROM generate_series(0, 4999) i;

ALTER TABLE readings SET (timescaledb.compress,
                          timescaledb.compress_segmentby = 'device');

SELECT count(compress_chunk(x)) FROM show_chunks('readings') x;

-- Convert chunks to hypercore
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

-- Create a zonemap index on the (orderby) time column
CREATE INDEX readings_time_zonemap ON readings USING zonemap (time);

-- Zonemap should be used for a selective qual and return correct results
SET enable_seqscan = false;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';

EXPLAIN (COSTS OFF)
SELECT count(*) FROM readings WHERE time BETWEEN '2022-01-03' AND '2022-01-04';
SELECT count(*) FROM readings WHERE time BETWEEN '2022-01-03' AND '2022-01-04';

RESET enable_seqscan;
SELECT count(*) FROM readings WHERE time BETWEEN '2022-01-03' AND '2022-01-04';

-- Out-of-range qual should return no rows
SET enable_seqscan = false;
SELECT count(*) FROM readings WHERE time BETWEEN '2023-01-03' AND '2023-01-04';

-- Full count via the zonemap (index-only scans are converted to index scans)
SELECT count(*) FROM readings;

-- count(*) with qual (no columns referenced: exercises attribute capture)
SELECT count(*) FROM readings WHERE time >= '2022-01-03';

RESET enable_seqscan;

-- Insert new rows into the rowstore: they should be added to the zonemap by
-- aminsert and be findable
INSERT INTO readings VALUES ('2022-01-03 12:00', 1, 42);

SET enable_seqscan = false;
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';
RESET enable_seqscan;
SELECT count(*) FROM readings WHERE time = '2022-01-03 12:00';

-- Zonemap on a segmentby column
CREATE INDEX readings_device_zonemap ON readings USING zonemap (device);

SET enable_seqscan = false;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM readings WHERE device = 3;
SELECT count(*) FROM readings WHERE device = 3;
RESET enable_seqscan;
SELECT count(*) FROM readings WHERE device = 3;

-- Zonemap on a column with no segment metadata (neither segmentby nor
-- orderby): min/max is computed by decompressing the batch values
CREATE INDEX readings_temp_zonemap ON readings USING zonemap (temp);

SET enable_seqscan = false;
EXPLAIN (COSTS OFF)
SELECT count(*) FROM readings WHERE temp BETWEEN 3500 AND 3600;
SELECT count(*) FROM readings WHERE temp BETWEEN 3500 AND 3600;
RESET enable_seqscan;
SELECT count(*) FROM readings WHERE temp BETWEEN 3500 AND 3600;

-- Multi-column zonemap
CREATE INDEX readings_device_time_zonemap ON readings USING zonemap (device, time);

SET enable_seqscan = false;
SELECT count(*) FROM readings WHERE device = 3 AND time BETWEEN '2022-01-03' AND '2022-01-04';
RESET enable_seqscan;
SELECT count(*) FROM readings WHERE device = 3 AND time BETWEEN '2022-01-03' AND '2022-01-04';

-- REINDEX rebuilds the zonemap from current data
REINDEX TABLE readings;

SET enable_seqscan = false;
SELECT count(*) FROM readings WHERE time BETWEEN '2022-01-03' AND '2022-01-04';
SELECT count(*) FROM readings;
RESET enable_seqscan;

-- Variable-length types are not supported
CREATE TABLE unsupported_types(t timestamptz, name text);
\set ON_ERROR_STOP 0
CREATE INDEX ON unsupported_types USING zonemap (name);
\set ON_ERROR_STOP 1
DROP TABLE unsupported_types;

DROP TABLE readings CASCADE;

-- Zonemap on non-hypercore table should fail gracefully (no segment metadata)
CREATE TABLE plain(t timestamptz, v int);
INSERT INTO plain SELECT '2022-01-01'::timestamptz + (i || ' minutes')::interval, i
FROM generate_series(0, 99) i;
CREATE INDEX plain_zonemap ON plain USING zonemap (t);

SET enable_seqscan = false;
SELECT count(*) FROM plain WHERE t = '2022-01-01 00:05';
RESET enable_seqscan;

DROP TABLE plain CASCADE;

-- A chunk with a single segment produces a batch payload small enough
-- to be stored with a short varlena header
CREATE TABLE single_segment(time timestamptz NOT NULL, device int, value float);
SELECT create_hypertable('single_segment', 'time', create_default_indexes => false);
ALTER TABLE single_segment SET (timescaledb.compress,
                                timescaledb.compress_segmentby = 'device');
INSERT INTO single_segment
SELECT t, 1, 1.0 FROM generate_series('2022-01-01'::timestamptz, '2022-01-02', '1h') t;
SELECT convert_chunks_to_hypercore('single_segment');
CREATE INDEX ON single_segment USING zonemap (value);

SET enable_seqscan = false;
SELECT count(*) FROM single_segment WHERE value > 0.5;
SELECT count(*) FROM single_segment WHERE value = 1.0;
SELECT count(*) FROM single_segment WHERE value < 0.5;
RESET enable_seqscan;

DROP TABLE single_segment;

DROP FUNCTION convert_chunks_to_hypercore;
