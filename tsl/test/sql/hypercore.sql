-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\c :TEST_DBNAME :ROLE_SUPERUSER
show timescaledb.hypercore_indexam_whitelist;
-- We need this to be able to create an index for a chunk as a default
-- user.
grant all on schema _timescaledb_internal to :ROLE_DEFAULT_PERM_USER;

set role :ROLE_DEFAULT_PERM_USER;

SET timescaledb.hypercore_arrow_cache_max_entries = 4;

CREATE TABLE readings(
       time timestamptz UNIQUE,
       location int,
       device int,
       temp numeric(4,1),
       humidity float,
       jdata jsonb,
       temp_far float8 generated always as (9 * temp / 5 + 32) stored
);

SELECT create_hypertable('readings', by_range('time', '1d'::interval));
-- Disable incremental sort to make tests stable
SET enable_incremental_sort = false;
SELECT setseed(1);

INSERT INTO readings (time, location, device, temp, humidity, jdata)
SELECT t, ceil(random()*10), ceil(random()*30), random()*40, random()*100, '{"a":1,"b":2}'::jsonb
FROM generate_series('2022-06-01'::timestamptz, '2022-07-01'::timestamptz, '5m') t;

ALTER TABLE readings SET (
      timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device'
);

-- Set some test chunks as global variables
SELECT format('%I.%I', chunk_schema, chunk_name)::regclass AS chunk
  FROM timescaledb_information.chunks
 WHERE format('%I.%I', hypertable_schema, hypertable_name)::regclass = 'readings'::regclass
 LIMIT 1 \gset

SELECT format('%I.%I', chunk_schema, chunk_name)::regclass AS chunk2
  FROM timescaledb_information.chunks
 WHERE format('%I.%I', hypertable_schema, hypertable_name)::regclass = 'readings'::regclass
 ORDER BY chunk2 DESC
 LIMIT 1 \gset

-- We do some basic checks that the compressed data is the same as the
-- uncompressed. In this case, we just count the rows for each device.
SELECT device, count(*) INTO orig FROM readings GROUP BY device;

-- Initially an index on time
SELECT * FROM test.show_indexes(:'chunk');

EXPLAIN (verbose, costs off)
SELECT count(*) FROM :chunk
WHERE time = '2022-06-01'::timestamptz;

SELECT count(*) FROM :chunk
WHERE time = '2022-06-01'::timestamptz;

SELECT count(*) FROM :chunk
WHERE location = 1;

-- We should be able to set the table access method for a chunk, which
-- will automatically compress the chunk.
ALTER TABLE :chunk SET ACCESS METHOD hypercore;
SET timescaledb.enable_transparent_decompression TO false;

vacuum analyze readings;

-- Show access method used on chunk
SELECT c.relname, a.amname FROM pg_class c
INNER JOIN pg_am a ON (c.relam = a.oid)
WHERE c.oid = :'chunk'::regclass;

-- This should show the chunk as compressed
SELECT chunk_name FROM chunk_compression_stats('readings') WHERE compression_status='Compressed';

-- Should give the same result as above
SELECT device, count(*) INTO comp FROM readings GROUP BY device;

-- Row counts for each device should match, so this should be empty.
SELECT device FROM orig JOIN comp USING (device) WHERE orig.count != comp.count;

EXPLAIN (verbose, costs off)
SELECT count(*) FROM :chunk
WHERE time = '2022-06-01'::timestamptz;

SELECT count(*) FROM :chunk
WHERE time = '2022-06-01'::timestamptz;

-- Create a new index on a compressed column
CREATE INDEX ON readings (location);

\set ON_ERROR_STOP 0
-- Check that we error out on unsupported index types
create index on readings using brin (device);
create index on readings using gin (jdata);
create index on readings using magicam (device);

-- Check that we error out when trying to build index concurrently.
create index concurrently on readings (device);
create index concurrently invalid_index on :chunk (device);
-- This will also create the index on the chunk (this is how it works,
-- see validate_index() in index.c for more information), but that
-- index is not valid, so we just drop it explicitly here to keep the
-- rest of the test clean.
drop index _timescaledb_internal.invalid_index;
\set ON_ERROR_STOP 1

-- Index added on location
SELECT * FROM test.show_indexes(:'chunk') ORDER BY "Index"::text;

-- Query by location should be an index scan
EXPLAIN (verbose, costs off)
SELECT count(*) FROM :chunk
WHERE location = 1;

-- Count by location should be the same as non-index scan before
-- compression above
SELECT count(*) FROM :chunk
WHERE location = 1;

SET enable_indexscan = false;

-- Columnar scan with qual on segmentby where filtering should be
-- turned into scankeys
EXPLAIN (costs off, timing off, summary off)
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE device < 4 ORDER BY time, device LIMIT 5;
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE device < 4 ORDER BY time, device LIMIT 5;

-- Show with indexscan
SET enable_indexscan = true;
SET enable_seqscan = false;
SET timescaledb.debug_enable_columnarscan = false;
EXPLAIN (costs off, timing off, summary off)
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE device < 4 ORDER BY time, device LIMIT 5;
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE device < 4 ORDER BY time, device LIMIT 5;
SET enable_indexscan = false;

-- Compare the output to transparent decompression. Heap output is
-- shown further down.
SET timescaledb.enable_transparent_decompression TO 'hypercore';
EXPLAIN (costs off, timing off, summary off)
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE device < 4 ORDER BY time, device LIMIT 5;
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE device < 4 ORDER BY time, device LIMIT 5;
SET timescaledb.enable_transparent_decompression TO false;

-- Qual on compressed column with index
SET timescaledb.debug_enable_columnarscan = true;
EXPLAIN (costs off, timing off, summary off)
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE location < 4 ORDER BY time, device LIMIT 5;
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE location < 4 ORDER BY time, device LIMIT 5;

-- With index scan
SET enable_indexscan = true;
SET timescaledb.debug_enable_columnarscan = false;
EXPLAIN (costs off, timing off, summary off)
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE location < 4 ORDER BY time, device LIMIT 5;
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE location < 4 ORDER BY time, device LIMIT 5;
SET enable_indexscan = false;
SET enable_seqscan = true;
SET timescaledb.debug_enable_columnarscan = true;

-- With transparent decompression
SET timescaledb.enable_transparent_decompression TO 'hypercore';
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE location < 4 ORDER BY time, device LIMIT 5;
SET timescaledb.enable_transparent_decompression TO false;

-- Ordering on compressed column that has index
SET enable_indexscan = true;
EXPLAIN (costs off, timing off, summary off)
SELECT time, location, device, temp, humidity, jdata FROM :chunk ORDER BY location ASC LIMIT 5;
SELECT time, location, device, temp, humidity, jdata FROM :chunk ORDER BY location ASC LIMIT 5;

-- Show with transparent decompression
SET timescaledb.enable_transparent_decompression TO 'hypercore';
SELECT time, location, device, temp, humidity, jdata FROM :chunk ORDER BY location ASC LIMIT 5;
SET timescaledb.enable_transparent_decompression TO false;

-- We should be able to change it back to heap.
-- Compression metadata should be cleaned up
SELECT count(*) FROM _timescaledb_catalog.compression_chunk_size ccs
INNER JOIN _timescaledb_catalog.chunk c ON (c.id = ccs.chunk_id)
WHERE c.relid = :'chunk'::regclass;

SELECT device, count(*) INTO num_rows_before FROM :chunk GROUP BY device;

SELECT compress_relid AS cchunk
FROM _timescaledb_catalog.compression_settings cs
WHERE cs.relid = :'chunk'::regclass;
ALTER TABLE :chunk SET ACCESS METHOD heap;
SET timescaledb.enable_transparent_decompression TO 'hypercore';

-- The compressed chunk should still exist because we migrated back to
-- heap without decompressing
SELECT compress_relid AS cchunk
FROM _timescaledb_catalog.compression_settings cs
WHERE cs.relid = :'chunk'::regclass;

-- TAM should now be heap
SELECT amname FROM
pg_am am JOIN pg_class cl ON (am.oid = cl.relam)
WHERE cl.oid = :'chunk'::regclass;

SELECT decompress_chunk(:'chunk');

SELECT device, count(*) INTO num_rows_after FROM :chunk GROUP BY device;
SELECT device, num_rows_after.count AS after,
       num_rows_before.count AS before,
       (num_rows_after.count - num_rows_before.count) AS diff
FROM num_rows_after JOIN num_rows_before USING (device)
WHERE num_rows_after.count != num_rows_before.count;

SELECT count(*) FROM _timescaledb_catalog.compression_chunk_size ccs
INNER JOIN _timescaledb_catalog.chunk c ON (c.id = ccs.chunk_id)
WHERE c.relid = :'chunk'::regclass;

-- Check that the generated columns contain the correct data before
-- compression.
select temp, temp_far from :chunk where temp_far != 9 * temp / 5 + 32;

SELECT compress_chunk(:'chunk');

-- A new compressed chunk should be created
SELECT compress_relid AS cchunk
FROM _timescaledb_catalog.compression_settings cs
WHERE cs.relid = :'chunk'::regclass;

-- Check that the generated columns contain the correct data after
-- compression.
select temp, temp_far from :chunk where temp_far != 9 * temp / 5 + 32;

-- Show same output as first query above but for heap
SELECT time, location, device, temp, humidity, jdata FROM :chunk WHERE device < 4 ORDER BY time, device LIMIT 5;

-- Show access method used on chunk
SELECT c.relname, a.amname FROM pg_class c
INNER JOIN pg_am a ON (c.relam = a.oid)
WHERE c.oid = :'chunk'::regclass;

-- Should give the same result as above
SELECT device, count(*) INTO decomp FROM readings GROUP BY device;

-- Row counts for each device should match, except for the chunk we did inserts on.
SELECT device, orig.count AS orig_count, decomp.count AS decomp_count, (decomp.count - orig.count) AS diff
FROM orig JOIN decomp USING (device) WHERE orig.count != decomp.count;

-- Convert back to hypercore to check that metadata was cleaned up
-- from last time this table used hypercore
ALTER TABLE :chunk SET ACCESS METHOD hypercore;
SET timescaledb.enable_transparent_decompression TO false;

-- Get the chunk's corresponding compressed chunk
SELECT compress_relid AS cchunk
FROM _timescaledb_catalog.compression_settings cs
WHERE cs.relid = :'chunk'::regclass \gset

SELECT range_start, range_end
FROM timescaledb_information.chunks
WHERE format('%I.%I', chunk_schema, chunk_name)::regclass = :'chunk'::regclass;

-- Drop the generated column to make tests below easier.
alter table readings drop column temp_far;

--
-- ADD COLUMN
--
-- Check that adding a column works across recompression.  First save
-- some sample data from the table that will be used as a comparison
-- to ensure adding a column doesn't mess up the data or column
-- mapping.
CREATE TEMP TABLE sample_readings AS
SELECT * FROM readings
WHERE time BETWEEN '2022-06-01 00:00:00' AND '2022-06-01 00:10:00'::timestamptz;

SELECT count(*) FROM sample_readings;

-- Now add the column
ALTER TABLE readings ADD COLUMN pressure float;

-- Check that the sample data remains the same in the modified
-- table. Should return the same count as above if everything is the
-- same.
SELECT count(*) FROM readings r
JOIN sample_readings s USING (time, location, device, temp, humidity);

-- insert some new (non-compressed) data into the chunk in order to
-- test recompression
INSERT INTO :chunk (time, location, device, temp, humidity, pressure)
SELECT t, ceil(random()*10), ceil(random()*30), random()*40, random()*100, random() * 30
FROM generate_series('2022-06-01 00:06:15'::timestamptz, '2022-06-01 17:00', '5m') t;

-- Check that new data is returned
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;

-- Want to check that index scans work after recompression, so the
-- query should be an index scan.
EXPLAIN (verbose, costs off)
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;

-- Show counts in compressed chunk prior to recompression
SELECT sum(_ts_meta_count) FROM :cchunk;
CALL recompress_chunk(:'chunk');

-- Data should be returned even after recompress, but now from the
-- compressed relation. Still using index scan.
EXPLAIN (verbose, costs off)
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;

-- Drop column and add again, with a default this time
ALTER TABLE readings DROP COLUMN pressure;

EXPLAIN (verbose, costs off)
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;

ALTER TABLE readings ADD COLUMN pressure float default 1.0;

EXPLAIN (verbose, costs off)
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;
SELECT * FROM :chunk WHERE time = '2022-06-01 00:06:15'::timestamptz;

\set ON_ERROR_STOP 0
-- Can't recompress twice without new non-compressed rows
CALL recompress_chunk(:'chunk');
\set ON_ERROR_STOP 1

-- Compressed count after recompression
SELECT sum(_ts_meta_count) FROM :cchunk;

-- A count on the chunk should return the same count
SELECT count(*) FROM :chunk;

drop table readings;

---------------------------------------------
-- Test recompression via compress_chunk() --
---------------------------------------------
show timescaledb.enable_transparent_decompression;

create table recompress (time timestamptz, value int);
select create_hypertable('recompress', 'time', create_default_indexes => false);
insert into recompress values ('2024-01-01 01:00', 1), ('2024-01-01 02:00', 2);

select format('%I.%I', chunk_schema, chunk_name)::regclass as unique_chunk
  from timescaledb_information.chunks
 where format('%I.%I', hypertable_schema, hypertable_name)::regclass = 'recompress'::regclass
 order by unique_chunk asc
 limit 1 \gset

alter table recompress set (timescaledb.compress_orderby='time');
alter table :unique_chunk set access method hypercore;

-- Should already be compressed
select compress_chunk(:'unique_chunk');

-- Insert something to compress
insert into recompress values ('2024-01-01 03:00', 3);

select compress_chunk(:'unique_chunk');

-- Make sure we see the data after recompression and everything is
-- compressed
select _timescaledb_debug.is_compressed_tid(ctid), * from recompress order by time;

-- Add a time index to test recompression with index scan. Index scans
-- during compression is actually disabled for Hypercore TAM since the
-- index covers also compressed data, so this is only a check that the
-- GUC can be set without negative consequences.
create index on recompress (time);
set timescaledb.enable_compression_indexscan=true;

-- Insert another value to compress
insert into recompress values ('2024-01-02 04:00', 4);
select compress_chunk(:'unique_chunk');
select _timescaledb_debug.is_compressed_tid(ctid), * from recompress order by time;

-- Test using delete instead of truncate when compressing
set timescaledb.enable_delete_after_compression=true;

-- Insert another value to compress
insert into recompress values ('2024-01-02 05:00', 5);

select compress_chunk(:'unique_chunk');
select _timescaledb_debug.is_compressed_tid(ctid), * from recompress order by time;

-- Add a segmentby key to test segmentwise recompression
-- Insert another value to compress that goes into same segment
alter table :unique_chunk set access method heap;
alter table recompress set (timescaledb.compress_orderby='time', timescaledb.compress_segmentby='value');
alter table :unique_chunk set access method hypercore;
insert into recompress values ('2024-01-02 06:00', 5);

select compress_chunk(:'unique_chunk');
select _timescaledb_debug.is_compressed_tid(ctid), * from recompress order by time;

--------------------------------------
-- C-native tests for hypercore TAM --
--------------------------------------

-- Test rescan functionality and ability to return only non-compressed data
create table rescan (time timestamptz, device int, temp float);
select create_hypertable('rescan', 'time');
alter table rescan set (timescaledb.compress_orderby='time', timescaledb.compress_segmentby='device');
insert into rescan values ('2024-11-01 01:00', 1, 1.0), ('2024-11-01 02:00', 1, 2.0), ('2024-11-01 03:00', 1, 3.0), ('2024-11-01 06:00', 1, 4.0), ('2024-11-01 05:00', 1, 5.0);

select format('%I.%I', chunk_schema, chunk_name)::regclass as rescan_chunk
  from timescaledb_information.chunks
 where format('%I.%I', hypertable_schema, hypertable_name)::regclass = 'rescan'::regclass
 order by rescan_chunk asc
 limit 1 \gset

select compress_chunk(:'rescan_chunk', hypercore_use_access_method => true);

select relname, amname
  from show_chunks('rescan') as chunk
  join pg_class on (pg_class.oid = chunk)
  join pg_am on (relam = pg_am.oid);

insert into rescan values ('2024-11-02 01:00', 2, 1.0), ('2024-11-02 02:00', 2, 2.0), ('2024-11-02 03:00', 1, 3.0), ('2024-11-02 05:00', 2, 4.0);

reset role;
create function test_hypercore(relid regclass)
returns void as :TSL_MODULE_PATHNAME, 'ts_test_hypercore' language c;
set role :ROLE_DEFAULT_PERM_USER;

select test_hypercore(:'rescan_chunk');

-- Simple test that loading the hypercore handler works on a fresh
-- backend.
--
-- Since TSL library is loaded late (after a query has been executed),
-- this can generate a license error if an attempt is made to use a
-- crossmodule function inside a query, and the hypertable handler is
-- used through GetTableAmRoutine().
--
-- To test this, we create a hypercore table, start a fresh
-- connection, and run a query on it.
\c :TEST_DBNAME :ROLE_SUPERUSER
create table crossmodule_test(
       time timestamptz unique,
       location int
);

select hypertable_id
  from create_hypertable('crossmodule_test', by_range('time', '1d'::interval)) \gset

select setseed(1);

insert into crossmodule_test select t, ceil(random()*10)
from generate_series('2022-06-01'::timestamptz, '2022-06-10'::timestamptz, '1h') t;

alter table crossmodule_test
      set access method hypercore,
      set (timescaledb.compress_orderby = 'time');

\c :TEST_DBNAME :ROLE_SUPERUSER
select count(*) from crossmodule_test;

-- Verify that vacuum with fail without the correct license.
alter system set timescaledb.license to 'apache';
select pg_reload_conf();
\c :TEST_DBNAME :ROLE_SUPERUSER
\set ON_ERROR_STOP 0
vacuum crossmodule_test;
\set ON_ERROR_STOP 1
alter system reset timescaledb.license;
select pg_reload_conf();


-- Test conversion from different access method to heap. Don't want
-- hypercore TAM stuff to interfere.
CREATE ACCESS METHOD heap2 TYPE TABLE HANDLER heap_tableam_handler;
set role :ROLE_DEFAULT_PERM_USER;

create table customam (time timestamptz, temp float);
select create_hypertable('customam', 'time');
insert into customam values ('2024-11-02 01:00', 1.0), ('2024-11-02 02:00', 2.0), ('2024-11-02 03:00', 3.0), ('2024-11-02 05:00', 4.0);

select ch as chunk from show_chunks('customam') ch \gset
alter table :chunk set access method heap2;

select relname, amname
from pg_class cl join pg_am am on (am.oid = cl.relam)
where cl.oid = :'chunk'::regclass;

select * from customam order by time;

alter table :chunk set access method heap;

select relname, amname
from pg_class cl join pg_am am on (am.oid = cl.relam)
where cl.oid = :'chunk'::regclass;

select * from customam order by time;

-- A BRIN index created before the chunk is converted to the Hypercore TAM
-- is kept, but it only covers the non-compressed rows, since the TAM has no
-- bitmap scans to use it. Covering the compressed rows would make it huge,
-- since their TIDs have the highest bit of the block number set.
create table brin_readings(time timestamptz not null, device int, temp float);
select create_hypertable('brin_readings', 'time', create_default_indexes => false);
alter table brin_readings set (timescaledb.compress, timescaledb.compress_segmentby = 'device');
insert into brin_readings
select t, d, d * 0.5 from generate_series('2022-06-01'::timestamptz, '2022-06-01 12:00', '1 min') t,
       generate_series(1, 4) d;
create index brin_readings_temp_idx on brin_readings using brin (temp);
select count(compress_chunk(ch, hypercore_use_access_method => true))
from show_chunks('brin_readings') ch;
select indexrelid::regclass as brin_index, pg_relation_size(indexrelid) < 100000 as is_small
from pg_index i join show_chunks('brin_readings') ch on i.indrelid = ch;
select count(*) from brin_readings where temp = 1.5;
drop table brin_readings;

-- Rows that come in order of the segmentby and orderby columns are
-- compressed as they come when a chunk is converted to the Hypercore TAM.
-- When a row comes out of order, the rows compressed so far are sorted with
-- the rest, so the batches are the same as when sorting all rows. If the
-- compressed rows do not fit in maintenance_work_mem, they are written, and
-- the sorted rows go in new batches. Check both cases with an ordered prefix
-- followed by unordered rows, including NULL keys.
create table conv_order(time timestamptz not null, device text, note text);
select create_hypertable('conv_order', 'time', create_default_indexes => false,
       chunk_time_interval => interval '1 month');
alter table conv_order set (timescaledb.compress,
      timescaledb.compress_segmentby = 'device', timescaledb.compress_orderby = 'time');
create table conv_order_copy(time timestamptz not null, device text, note text);
truncate conv_order, conv_order_copy;
insert into conv_order
select t, 'dev' || d, md5(t::text) from generate_series(1, 2) d,
       generate_series('2022-06-01'::timestamptz, '2022-06-04 23:00', '1 min') t
order by d, t;
insert into conv_order
select t, d, md5(t::text) from unnest(array['dev1', 'dev0', null, 'dev3']) d,
       generate_series('2022-06-04 23:59'::timestamptz, '2022-06-04 23:01', '-1 min') t;
insert into conv_order_copy select * from conv_order;
select compress_chunk(ch, hypercore_use_access_method => true) as chunk
from show_chunks('conv_order') ch \gset
select compress_relid as cchunk from _timescaledb_catalog.compression_settings
where relid = :'chunk'::regclass \gset
select device, count(*) as batches, sum(_ts_meta_count) as rows
from :cchunk group by device order by device;
select count(*) from
  ((select * from conv_order except all select * from conv_order_copy)
   union all
   (select * from conv_order_copy except all select * from conv_order)) diff;
drop table conv_order;
create table conv_order(time timestamptz not null, device text, note text);
select create_hypertable('conv_order', 'time', create_default_indexes => false,
       chunk_time_interval => interval '1 month');
alter table conv_order set (timescaledb.compress,
      timescaledb.compress_segmentby = 'device', timescaledb.compress_orderby = 'time');
truncate conv_order, conv_order_copy;
insert into conv_order
select t, 'dev' || d, md5(t::text) from generate_series(1, 2) d,
       generate_series('2022-06-01'::timestamptz, '2022-06-04 23:00', '1 min') t
order by d, t;
insert into conv_order
select t, d, md5(t::text) from unnest(array['dev1', 'dev0', null, 'dev3']) d,
       generate_series('2022-06-04 23:59'::timestamptz, '2022-06-04 23:01', '-1 min') t;
insert into conv_order_copy select * from conv_order;
set maintenance_work_mem = '64kB';
select compress_chunk(ch, hypercore_use_access_method => true) as chunk
from show_chunks('conv_order') ch \gset
select compress_relid as cchunk from _timescaledb_catalog.compression_settings
where relid = :'chunk'::regclass \gset
select device, count(*) as batches, sum(_ts_meta_count) as rows
from :cchunk group by device order by device;
select count(*) from
  ((select * from conv_order except all select * from conv_order_copy)
   union all
   (select * from conv_order_copy except all select * from conv_order)) diff;
reset maintenance_work_mem;
drop table conv_order, conv_order_copy;

-- Recompress and convert a compressed heap chunk with compress_chunk(). The
-- chunk btree indexes become sparse btree indexes and the data is
-- recompressed in order.
create table quick_conv(time timestamptz not null, device int, value float);
select create_hypertable('quick_conv', 'time', create_default_indexes => false,
       chunk_time_interval => interval '1 month');
alter table quick_conv set (timescaledb.compress,
      timescaledb.compress_segmentby = 'device', timescaledb.compress_orderby = 'time');
create index on quick_conv(time);
create index on quick_conv(device, time);
insert into quick_conv
select t, d, d from generate_series(1, 2) d,
       generate_series('2022-06-01'::timestamptz, '2022-06-02', '1 min') t;
select compress_chunk(ch, hypercore_use_access_method => false) as chunk
from show_chunks('quick_conv') ch \gset
-- Out-of-order rows in the same segments
insert into quick_conv
select t, d, -d from generate_series(1, 2) d,
       generate_series('2022-06-01 00:00:30'::timestamptz, '2022-06-01 01:00', '1 min') t;
select compress_chunk(:'chunk', hypercore_use_access_method => false) \gset
create table quick_conv_copy as select * from quick_conv;
select compress_chunk(:'chunk', recompress => true, hypercore_use_access_method => true);
select amname from pg_class c join pg_am a on a.oid = c.relam
where c.oid = :'chunk'::regclass;
select indexrelid::regclass as index, amname
from pg_index i join pg_class c on c.oid = i.indexrelid join pg_am a on a.oid = c.relam
where indrelid = :'chunk'::regclass order by 1;
select compress_relid as cchunk from _timescaledb_catalog.compression_settings
where relid = :'chunk'::regclass \gset
-- Overlapping batches are merged
select device, count(*) as batches, sum(_ts_meta_count) as rows
from :cchunk group by device order by device;
select count(*) from
  ((select * from quick_conv except all select * from quick_conv_copy)
   union all
   (select * from quick_conv_copy except all select * from quick_conv)) diff;
select * from quick_conv where device = 2 and time > '2022-06-01 23:58' order by time;
drop table quick_conv, quick_conv_copy;

-- A Hypercore TAM chunk with compressed and rowstore rows
create table initplan_brin(time timestamptz not null, device int, temp float8);
select create_hypertable('initplan_brin', by_range('time', interval '1 year'));
alter table initplan_brin set (timescaledb.compress,
      timescaledb.compress_segmentby = 'device');
insert into initplan_brin
select t, d, d * 1.5
from generate_series('2025-01-01'::timestamptz, '2025-01-02', '1 hour') t,
     generate_series(1, 3) d;
select show_chunks('initplan_brin') as chunk \gset
alter table :chunk set access method hypercore;
insert into initplan_brin
select t, 4, 6.0 from generate_series('2025-01-01'::timestamptz, '2025-01-02', '1 hour') t;

-- The scan's target list references an InitPlan's result
set enable_seqscan = off;
select time, device from initplan_brin
order by abs(temp - (select 2.0)), time limit 3;
reset enable_seqscan;

-- An index can be built from a block range. The blocks of the chunk are
-- those with its non-compressed rows followed by those with its compressed
-- rows, as for ANALYZE.
reset role;
create function index_build_range_scan(
       index regclass, start_blockno bigint, numblocks bigint,
       out rows bigint, out compressed_rows bigint)
as :TSL_MODULE_PATHNAME, 'ts_test_hypercore_index_build_range_scan' language c;
set role :ROLE_DEFAULT_PERM_USER;

create index initplan_brin_temp on initplan_brin using hash (temp);
select i.indexrelid::regclass as hash_index
from pg_index i join pg_class c on c.oid = i.indexrelid join pg_am a on a.oid = c.relam
where i.indrelid = :'chunk'::regclass and a.amname = 'hash' \gset
-- Enough non-compressed rows to fill several blocks
insert into initplan_brin
select t, 5, 7.5 from generate_series('2025-01-03'::timestamptz, '2025-01-04', '1 minute') t;

select count(*) from initplan_brin;
select * from index_build_range_scan(:'hash_index', 0, null);

-- Every row is scanned once when scanning block by block, and the
-- compressed rows come after the non-compressed ones
select sum(rows) as rows, sum(compressed_rows) as compressed_rows,
       count(*) filter (where compressed_rows = 0) > 1 as many_noncompressed_blocks,
       count(*) filter (where compressed_rows > 0) as compressed_blocks,
       min(blockno) filter (where compressed_rows > 0) as first_compressed,
       max(blockno) as last_block
from generate_series(0, 99) blockno, index_build_range_scan(:'hash_index', blockno, 1)
where rows > 0 \gset
select :rows as rows, :compressed_rows as compressed_rows, :'many_noncompressed_blocks' as many_noncompressed_blocks,
       :compressed_blocks as compressed_blocks, :first_compressed = :last_block as compressed_last;

-- Ranges of only non-compressed blocks, only compressed blocks, and both
select * from index_build_range_scan(:'hash_index', 0, :first_compressed);
select * from index_build_range_scan(:'hash_index', :first_compressed, 1);
select * from index_build_range_scan(:'hash_index', :first_compressed, null);
select r.rows < :rows as some_rows, r.compressed_rows
from index_build_range_scan(:'hash_index', :first_compressed - 1, 2) r;
-- A range can end or start after the last block
select * from index_build_range_scan(:'hash_index', 0, 1000);
select * from index_build_range_scan(:'hash_index', :last_block + 1, 1);
select * from index_build_range_scan(:'hash_index', 1000, null);
reset role;
drop function index_build_range_scan;
set role :ROLE_DEFAULT_PERM_USER;

-- BRIN summarizes block ranges of the non-compressed rows. It does not
-- index compressed rows, since their TIDs do not have the block numbers
-- that they are scanned under.
set timescaledb.hypercore_indexam_whitelist = 'btree, hash, zonemap, sparse_btree, brin';
create index initplan_brin_time on initplan_brin using brin (time) with (pages_per_range = 1);
select i.indexrelid::regclass as brin_index
from pg_index i join pg_class c on c.oid = i.indexrelid join pg_am a on a.oid = c.relam
where i.indrelid = :'chunk'::regclass and a.amname = 'brin' \gset
select brin_desummarize_range(:'brin_index', 0);
select brin_summarize_range(:'brin_index', 0);
select brin_summarize_new_values(:'brin_index');
reset timescaledb.hypercore_indexam_whitelist;
drop table initplan_brin;
