-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for sparse btree indexes on text columns of Hypercore chunks.

\c :TEST_DBNAME :ROLE_SUPERUSER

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

-- The access methods of the indexes of the first chunk of a hypertable
CREATE VIEW chunk_indexes AS
SELECT h.hypertable_name,
       regexp_replace(c.relname, '^_hyper_[0-9]+_[0-9]+_chunk_', '') AS index,
       am.amname, i.indisunique
FROM timescaledb_information.hypertables h
CROSS JOIN LATERAL (SELECT ch FROM show_chunks(format('%I', h.hypertable_name)) ch
                    ORDER BY ch LIMIT 1) ch
JOIN pg_index i ON i.indrelid = ch.ch
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_am am ON am.oid = c.relam;

-- Daily weather observations, with one row per station, day and element
CREATE TABLE weather(
    day date NOT NULL,
    element text NOT NULL,
    station text NOT NULL,
    value int,
    note text
);

SELECT create_hypertable('weather', by_range('day', interval '10 days'));

ALTER TABLE weather SET (timescaledb.compress,
                         timescaledb.compress_segmentby = 'day, element',
                         timescaledb.compress_orderby = 'station');
ALTER TABLE weather SET ACCESS METHOD hypercore;

-- A unique index with one text column that is not a segmentby column is a
-- unique sparse btree, as is a regular index with the segmentby columns
-- first. The orderby column has min/max metadata, the note column not.
CREATE UNIQUE INDEX weather_key ON weather (station, day, element);
CREATE INDEX weather_element_note ON weather (element, note);

-- With text_pattern_ops, which orders values differently, the index is a
-- btree
CREATE INDEX weather_station_pattern ON weather (element, station text_pattern_ops);

INSERT INTO weather
SELECT '2024-01-01'::date + d, e, format('ST%s', lpad(s::text, 5, '0')), d * 100 + s,
       CASE WHEN s % 7 = 0 THEN NULL ELSE format('note %s', (s * 37) % 101) END
FROM generate_series(0, 19) d,
     unnest(array['PRCP', 'SNOW', 'TMAX', 'TMIN']) e,
     generate_series(1, 300) s;

SELECT count(compress_chunk(c)) FROM show_chunks('weather') c;

SELECT * FROM chunk_indexes WHERE hypertable_name = 'weather' ORDER BY index;
DROP INDEX weather_station_pattern;

CREATE TABLE queries(q text);
INSERT INTO queries VALUES
       ($$SELECT * FROM weather WHERE station = 'ST00042'$$),
       ($$SELECT * FROM weather WHERE station = 'ST00042' AND day = '2024-01-05' AND element = 'TMAX'$$),
       ($$SELECT * FROM weather WHERE station = 'nothing'$$),
       ($$SELECT * FROM weather WHERE station < 'ST00010'$$),
       ($$SELECT * FROM weather WHERE station <= 'ST00010'$$),
       ($$SELECT * FROM weather WHERE station > 'ST00290'$$),
       ($$SELECT * FROM weather WHERE station BETWEEN 'ST00100' AND 'ST00105'$$),
       ($$SELECT * FROM weather WHERE station LIKE 'ST0001%'$$),
       ($$SELECT * FROM weather WHERE element = 'SNOW' AND note = 'note 37'$$),
       ($$SELECT * FROM weather WHERE element = 'SNOW' AND note > 'note 98'$$),
       ($$SELECT * FROM weather WHERE element = 'SNOW' AND note IS NULL$$),
       ($$SELECT * FROM weather WHERE element = 'TMIN' ORDER BY note, station, day LIMIT 10$$),
       ($$SELECT * FROM weather WHERE element = 'TMIN' ORDER BY note DESC NULLS LAST, station, day LIMIT 10$$),
       ($$SELECT * FROM weather WHERE day = '2024-01-03' AND element = 'PRCP' ORDER BY station LIMIT 10$$);

SELECT q, s.* FROM queries, LATERAL compare_scans(q) s;

-- The plans use the sparse btrees
SET enable_seqscan = off;
EXPLAIN (costs off)
SELECT * FROM weather WHERE station = 'ST00042' AND day = '2024-01-05' AND element = 'TMAX';
EXPLAIN (costs off)
SELECT * FROM weather WHERE element = 'SNOW' AND note = 'note 37';
EXPLAIN (costs off)
SELECT * FROM weather WHERE day = '2024-01-03' AND element = 'PRCP' ORDER BY station LIMIT 10;
RESET enable_seqscan;

SELECT * FROM weather WHERE station = 'ST00042' AND day = '2024-01-05' AND element = 'TMAX';
SELECT station, note FROM weather
WHERE element = 'TMIN' AND day = '2024-01-02' ORDER BY note, station LIMIT 5;

-- Uniqueness against compressed rows and rowstore rows
\set ON_ERROR_STOP 0
INSERT INTO weather VALUES ('2024-01-05', 'TMAX', 'ST00042', 0);
\set ON_ERROR_STOP 1
INSERT INTO weather VALUES ('2024-01-05', 'TMAX', 'ST99999', 0);
\set ON_ERROR_STOP 0
INSERT INTO weather VALUES ('2024-01-05', 'TMAX', 'ST99999', 1);
\set ON_ERROR_STOP 1
INSERT INTO weather VALUES ('2024-01-05', 'TMAX', 'ST00042', 0), ('2024-01-05', 'TMAX', 'ST00043', 0)
ON CONFLICT DO NOTHING;
INSERT INTO weather VALUES ('2024-01-05', 'TMAX', 'ST00042', 0), ('2024-01-05', 'TMAX', 'ST99998', 0)
ON CONFLICT (station, day, element) DO UPDATE SET value = -1;
SELECT * FROM weather
WHERE day = '2024-01-05' AND element = 'TMAX' AND station IN ('ST00042', 'ST99998', 'ST99999')
ORDER BY station;

-- Building a unique index finds duplicates among compressed rows
SELECT count(compress_chunk(c, recompress => true)) FROM show_chunks('weather') c;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX weather_element_station ON weather (day, element, note);
\set ON_ERROR_STOP 1

SELECT q, s.* FROM queries, LATERAL compare_scans(q) s;

-- An index with another collation than the column computes the segments'
-- min and max with its collation instead of using the metadata
CREATE INDEX weather_station_c ON weather (day, element, station COLLATE "C");
SELECT * FROM chunk_indexes WHERE index LIKE '%weather_station_c' ORDER BY index;
SET enable_seqscan = off;
SELECT count(*) FROM weather WHERE day = '2024-01-03' AND element = 'SNOW'
                               AND station COLLATE "C" > 'ST00290';
RESET enable_seqscan;
SELECT count(*) FROM weather WHERE day = '2024-01-03' AND element = 'SNOW'
                               AND station COLLATE "C" > 'ST00290';
DROP INDEX weather_station_c;

-- Direct compression of INSERT batches adds the segment entries. The small
-- COPY goes to the rowstore.
CREATE TABLE notes(
    time timestamptz NOT NULL,
    device text NOT NULL,
    label text
);

SELECT create_hypertable('notes', by_range('time', interval '1 day'));
ALTER TABLE notes SET (timescaledb.compress,
                       timescaledb.compress_segmentby = 'device',
                       timescaledb.compress_orderby = 'time');
ALTER TABLE notes SET ACCESS METHOD hypercore;
CREATE INDEX notes_device_label ON notes (device, label);

INSERT INTO notes
SELECT '2024-01-01'::timestamptz + i * interval '1 minute', format('dev%s', i % 3),
       CASE WHEN i % 11 = 0 THEN NULL ELSE md5(i::text) END
FROM generate_series(0, 999) i;

COPY notes FROM STDIN;
2024-01-01 20:00:00+00	dev1	zzz
2024-01-01 20:01:00+00	dev1	aaa
2024-01-01 20:02:00+00	dev2	\N
\.

SELECT * FROM chunk_indexes WHERE hypertable_name = 'notes' ORDER BY index;

-- All rows are in compressed segments
SELECT count(*) FILTER (WHERE _timescaledb_debug.is_compressed_tid(ctid)) AS compressed,
       count(*)
FROM notes;

DELETE FROM queries;
INSERT INTO queries VALUES
       ($$SELECT * FROM notes WHERE device = 'dev1' AND label = 'zzz'$$),
       ($$SELECT * FROM notes WHERE device = 'dev1' AND label = 'aaa'$$),
       ($$SELECT * FROM notes WHERE device = 'dev2' AND label > 'f'$$),
       ($$SELECT * FROM notes WHERE device = 'dev0' AND label < '1'$$),
       ($$SELECT * FROM notes WHERE device = 'dev2' AND label IS NULL$$),
       ($$SELECT * FROM notes WHERE device = 'dev0' ORDER BY label LIMIT 20$$);

SELECT q, s.* FROM queries, LATERAL compare_scans(q) s;

-- A sparse btree on only a text column, which ArrowIndexScan scans for
-- the segments with values in the range
CREATE INDEX notes_label ON notes USING sparse_btree (label);
SET enable_seqscan = off;
EXPLAIN (costs off) SELECT count(*) FROM notes WHERE label = 'zzz';
SELECT count(*) FROM notes WHERE label = 'zzz';
SELECT count(*) FROM notes WHERE label > 'f';
SELECT count(*) FROM notes WHERE label <= '1';
SELECT count(*) FROM notes WHERE label < '1';
SELECT count(*) FROM notes WHERE label BETWEEN 'a' AND 'b';
RESET enable_seqscan;
SELECT count(*) FROM notes WHERE label = 'zzz';
SELECT count(*) FROM notes WHERE label > 'f';
SELECT count(*) FROM notes WHERE label <= '1';
SELECT count(*) FROM notes WHERE label < '1';
SELECT count(*) FROM notes WHERE label BETWEEN 'a' AND 'b';
