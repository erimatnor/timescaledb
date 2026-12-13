-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\ir include/hypercore_helpers.sql

create table readings(
       metric_id serial,
       time timestamptz unique,
       location int,
       device int,
       temp numeric(4,1),
       humidity float
);

select create_hypertable('readings', 'time');
-- Disable incremental sort to make tests stable
set enable_incremental_sort = false;
select setseed(1);

insert into readings (time, location, device, temp, humidity)
select t, ceil(random()*10), ceil(random()*30), random()*40, random()*100
from generate_series('2022-06-01'::timestamptz, '2022-07-01', '5m') t;

alter table readings SET (
	  timescaledb.compress,
	  timescaledb.compress_orderby = 'time',
	  timescaledb.compress_segmentby = 'device'
);

-- Set some test chunks as global variables
select format('%I.%I', chunk_schema, chunk_name)::regclass as chunk
  from timescaledb_information.chunks
 where format('%I.%I', hypertable_schema, hypertable_name)::regclass = 'readings'::regclass
 limit 1 \gset

alter table :chunk set access method hypercore;

-- Test that filtering is not removed on ColumnarScan when it includes
-- columns that cannot be scankeys.
select explain_analyze_anonymize(format($$
       select * from %s where device < 4 and location = 2 limit 5
$$, :'chunk'));

-- A qual on a segmentby column that does not become a scan key, such as
-- one on an expression of the column, is a segment filter. The scan must
-- not change the plan, so that the cached plan can run again.
set plan_cache_mode = force_generic_plan;
prepare segment_filter(int) as
  select location, temp from :chunk where abs(device) = $1 order by time limit 3;
explain (costs off) execute segment_filter(3);
execute segment_filter(3);
execute segment_filter(4);
explain (costs off) execute segment_filter(3);
deallocate segment_filter;
reset plan_cache_mode;

-- Save away all data from the chunk so that we can compare.
create table saved as select * from :chunk;

--
-- Scan keys with values that the executor evaluates: parameters, stable
-- expressions and the values of an outer query. The plan holds the
-- expressions, so a cached plan gets new values in each execution, and a
-- NULL value matches no rows.
--
set plan_cache_mode = force_generic_plan;
set max_parallel_workers_per_gather = 0;
prepare since(timestamptz, int) as
  select count(*), min(time) from :chunk where time > $1 and device = $2;
prepare stable_since as
  select count(*), min(time) from :chunk
  where time > current_setting('hypercore_test.since')::timestamptz;
prepare lateral_since(timestamptz) as
  select v.device, s.* from (values (3), (4), (null)) v(device)
  cross join lateral (
    select count(*), min(time) from :chunk c where c.device = v.device and c.time > $1
  ) s order by 1;

explain (costs off) execute since('2022-06-01 08:00', 3);
execute since('2022-06-01 08:00', 3);
execute since('2022-06-01 12:00', 4);
execute since(null, 4);
execute since('2022-06-01 08:00', null);
select count(*), min(time) from saved where time > '2022-06-01 08:00' and device = 3;
select count(*), min(time) from saved where time > '2022-06-01 12:00' and device = 4;

set hypercore_test.since = '2022-06-01 08:00';
explain (costs off) execute stable_since;
execute stable_since;
set hypercore_test.since = '2022-06-01 12:00';
execute stable_since;
select count(*), min(time) from saved where time > '2022-06-01 08:00';
select count(*), min(time) from saved where time > '2022-06-01 12:00';

explain (costs off) execute lateral_since('2022-06-01 08:00');
execute lateral_since('2022-06-01 08:00');
select v.device, s.* from (values (3), (4), (null)) v(device)
cross join lateral (
  select count(*), min(time) from saved c where c.device = v.device and c.time > '2022-06-01 08:00'
) s order by 1;

-- The same with ArrowIndexScan on a sparse btree on (device, time), which
-- applies the qual on device exactly
create index readings_device_time_keys_idx on readings (device, time);
set enable_seqscan = false;
set enable_indexscan = false;
explain (costs off) execute since('2022-06-01 08:00', 3);
execute since('2022-06-01 08:00', 3);
execute since('2022-06-01 12:00', 4);
execute since(null, 4);
execute since('2022-06-01 08:00', null);
explain (costs off) execute lateral_since('2022-06-01 08:00');
execute lateral_since('2022-06-01 08:00');
reset enable_seqscan;
reset enable_indexscan;
drop index readings_device_time_keys_idx;

deallocate since;
deallocate stable_since;
deallocate lateral_since;
reset max_parallel_workers_per_gather;
reset plan_cache_mode;

-- Check that we have matching rows in both.
with
  lhs as (select * from :chunk),
  rhs as (select * from saved)
select lhs.*, rhs.*
from lhs full join rhs using (metric_id)
where lhs.metric_id is null or rhs.metric_id is null;

--
-- Test vectorized filters on compressed column.
--

-- Use a filter that filters all rows in order to test that the scan
-- does not decompress more than necessary to filter data. The
-- decompress count should be equal to the number cache hits (i.e., we
-- only decompress one column per segment).
select explain_analyze_anonymize(format($$
       select count(*) from %s where humidity > 110
$$, :'chunk'));
select count(*) from :chunk where humidity > 110;

-- Test with a query that should generate some rows. Make sure it
-- matches the result of a normal table.
select explain_analyze_anonymize(format($$
       select count(*) from %s where humidity > 50
$$, :'chunk'));

select lhs.count, rhs.count
from (select count(*) from :chunk where humidity > 50) lhs,
     (select count(*) from saved where humidity > 50) rhs;

with
  lhs as (select * from :chunk where humidity > 50),
  rhs as (select * from saved where humidity > 50)
select lhs.*, rhs.*
from lhs full join rhs using (metric_id)
where lhs.metric_id is null or rhs.metric_id is null;

-- Test that a type that a type that does not support batch
-- decompression (numeric in this case) behaves as expected.
select explain_analyze_anonymize(format($$
       select count(*) from %s where temp > 50
$$, :'chunk'));
select count(*) from :chunk where temp > 50;

-- test same thing with a query that should generate some rows.
select explain_analyze_anonymize(format($$
       select count(*) from %s where temp > 20
$$, :'chunk'));

select lhs.count, rhs.count
from (select count(*) from :chunk where temp > 20) lhs,
     (select count(*) from saved where temp > 20) rhs;

with
  lhs as (select * from :chunk where temp > 20),
  rhs as (select * from saved where temp > 20)
select lhs.*, rhs.*
from lhs full join rhs using (metric_id)
where lhs.metric_id is null or rhs.metric_id is null;

-- test with clauses that use both vectorizable and non-vectorizable
-- types together.
explain (analyze, buffers off, costs off, timing off, summary off, decompress_cache_stats)
select count(*) from :chunk where humidity > 40 and temp > 20;
select count(*) from :chunk where humidity > 40 and temp > 20;

select lhs.count, rhs.count
from (select count(*) from :chunk where humidity > 40 and temp > 20) lhs,
     (select count(*) from saved where humidity > 40 and temp > 20) rhs;

-- test scans with clasues that are vectorizable, non-vectorizable,
-- and used as scan key.
select explain_analyze_anonymize(format($$
       select count(*) from %s where humidity > 40 and temp > 20 and device = 3
$$, :'chunk'));
select count(*) from :chunk where humidity > 40 and temp > 20 and device = 3;

select lhs.count, rhs.count from
  (select count(*) from :chunk where humidity > 40 and temp > 20 and device = 3) as lhs,
  (select count(*) from saved where humidity > 40 and temp > 20 and device = 3) as rhs;

-- Test that an ORDER BY with a LIMIT over several Hypercore TAM chunks
-- sorts each chunk under a MergeAppend, and that a query without a LIMIT
-- sorts the Append.
create table readings_copy as select * from readings;
select count(*) from (
       select compress_chunk(show_chunks('readings'), hypercore_use_access_method => true)
) c;

select explain_anonymize(format($$
       select humidity from %s order by humidity desc limit 5
$$, 'readings'));

select explain_anonymize(format($$
       select humidity from %s where device < 10 order by humidity desc limit 5
$$, 'readings'));

select explain_anonymize(format($$
       select humidity from %s where device < 10 order by humidity desc
$$, 'readings'));

-- With a sparse btree on (device, time), a qual on device reads only the
-- segments of the device, and each chunk sorts them.
create index readings_device_time_idx on readings (device, time);
select explain_anonymize(format($$
       select humidity from %s where device = 3 order by humidity desc limit 5
$$, 'readings'));

select lhs.humidity, rhs.humidity from
  (select row_number() over () as n, humidity from
    (select humidity from readings where device = 3 order by humidity desc limit 5) l) lhs
  join
  (select row_number() over () as n, humidity from
    (select humidity from readings_copy where device = 3 order by humidity desc limit 5) r) rhs
  using (n);

-- The index applies the qual on its segmentby prefix exactly, so the scan
-- does not filter the rows on it. Check the rows also with rows in the
-- rowstore, for the device and others. The rows are not inserted into the
-- first chunk, which is used by later tests.
insert into readings (time, location, device, temp, humidity)
select t, 1, 1 + extract(hour from t)::int % 5, 20, 99.5
from generate_series('2022-06-10 00:01'::timestamptz, '2022-06-30', '1h') t;
insert into readings_copy (time, location, device, temp, humidity)
select t, 1, 1 + extract(hour from t)::int % 5, 20, 99.5
from generate_series('2022-06-10 00:01'::timestamptz, '2022-06-30', '1h') t;

select explain_anonymize(format($$
       select * from %s where device = 3 order by humidity desc limit 5
$$, 'readings'));

select
  (select count(*) from readings where device = 3) as count,
  (select count(*) from (
     select time, location, device, temp, humidity from readings where device = 3
     except all
     select time, location, device, temp, humidity from readings_copy where device = 3
   ) d) as missing_in_copy,
  (select count(*) from (
     select time, location, device, temp, humidity from readings_copy where device = 3
     except all
     select time, location, device, temp, humidity from readings where device = 3
   ) d) as missing_in_readings;

-- A parameter in a generic plan becomes an index scan key too, so the scan
-- does not filter the rows on it either.
set plan_cache_mode = force_generic_plan;
prepare device_humidity(int) as
  select humidity from readings where device = $1 order by humidity desc limit 5;
explain (costs off) execute device_humidity(3);
execute device_humidity(3);
deallocate device_humidity;
reset plan_cache_mode;

drop index readings_device_time_idx;

select lhs.humidity, rhs.humidity from
  (select row_number() over () as n, humidity from
    (select humidity from readings where device < 10 order by humidity desc limit 5) l) lhs
  join
  (select row_number() over () as n, humidity from
    (select humidity from readings_copy where device < 10 order by humidity desc limit 5) r) rhs
  using (n);

drop table readings_copy;

-- test that columnar scan can be turned off
set timescaledb.debug_enable_columnarscan = false;
select explain_analyze_anonymize(format($$
       select * from %s where device < 4 order by device asc limit 5
$$, :'chunk'));

drop table readings;
drop table saved;


reset timescaledb.debug_enable_columnarscan;

-- The min/max of an orderby column leaves out NULL values, so a qual that
-- all non-NULL values of a segment pass must still filter out its NULL rows
create table nullable_orderby(ts timestamptz not null, v timestamptz, device int);
select create_hypertable('nullable_orderby', 'ts', create_default_indexes => false);
alter table nullable_orderby set (
	  timescaledb.compress,
	  timescaledb.compress_orderby = 'v',
	  timescaledb.compress_segmentby = 'device'
);
insert into nullable_orderby
select '2022-06-01', case when i % 10 = 0 then null else '2022-01-01'::timestamptz + i * interval '1s' end, 1
from generate_series(1, 100) i;
select format('%I.%I', chunk_schema, chunk_name)::regclass as chunk
  from timescaledb_information.chunks
 where format('%I.%I', hypertable_schema, hypertable_name)::regclass = 'nullable_orderby'::regclass
 limit 1 \gset
alter table :chunk set access method hypercore;
explain (costs off)
select * from nullable_orderby where v > '2021-01-01';
select count(*), count(v) from nullable_orderby where v > '2021-01-01';
select count(*), count(v) from (select * from nullable_orderby where v > '2021-01-01' offset 0) s;
drop table nullable_orderby;
