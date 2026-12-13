-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for scans of Hypercore TAM chunks that output the min and max rows
-- of each segment, made from its metadata, instead of its rows. Queries that
-- only need the min and max of columns, like min() and max() aggregates and
-- ORDER BY ... LIMIT 1, then do not decode the segments.

\c :TEST_DBNAME :ROLE_SUPERUSER

set max_parallel_workers_per_gather to 0;

create table readings(
       time timestamptz not null,
       device int,
       label text,
       temp float,
       extra int
);

select create_hypertable('readings', 'time', chunk_time_interval => interval '1 day',
       create_default_indexes => false);

alter table readings set (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device',
      timescaledb.compress_index = 'minmax(label), minmax(temp)');

-- Device 3 has only NULL labels and temperatures, and the others have some
-- NULL temperatures
insert into readings
select '2022-06-01'::timestamptz + i * interval '1 minute', i % 4,
       case when i % 4 <> 3 then 'l' || (i % 97) end,
       case when i % 4 <> 3 and i % 10 <> 0 then (i % 1000) - 500 end,
       i
from generate_series(0, 4319) i;

-- The same rows in a heap table, to check the results
create table readings_heap as select * from readings;

select count(compress_chunk(ch, hypercore_use_access_method => true))
from show_chunks('readings') ch;

-- Rowstore rows with the smallest and largest values
insert into readings values
       ('2022-05-31 23:00', 1, 'a', -1000, 0),
       ('2022-06-04 00:00', 2, 'zz', 1000, 0),
       ('2022-06-02 00:30', 5, null, null, 0);
insert into readings_heap values
       ('2022-05-31 23:00', 1, 'a', -1000, 0),
       ('2022-06-04 00:00', 2, 'zz', 1000, 0),
       ('2022-06-02 00:30', 5, null, null, 0);

vacuum analyze readings;

\set ON_ERROR_STOP 1

-- Run a query on the Hypercore TAM table and the heap table, and check that
-- the results are the same
create function check_same(query text) returns text language plpgsql as $$
declare
    tam_result text;
    heap_result text;
begin
    execute format('select array_agg(t order by t)::text from (%s) t', query) into tam_result;
    execute format('select array_agg(t order by t)::text from (%s) t',
                   replace(query, 'readings', 'readings_heap')) into heap_result;
    return case when tam_result is not distinct from heap_result then 'same'
                else format('different: %s vs %s', tam_result, heap_result) end;
end;
$$;

-- Aggregates that only need the min and max rows of the segments
explain (costs off)
select device, min(label), max(label), min(temp), max(temp), max(time)
from readings group by device;

explain (costs off)
select device, max(temp) from readings
where device in (1, 2) group by device having min(temp) < 0;

-- Only min() needs only the min rows
explain (costs off)
select min(label), min(temp) from readings;

-- first() and last() ordered by a column with min/max metadata, of the same
-- column or a segmentby column, also only need the summary rows
explain (costs off)
select device, first(time, time), last(device, time), last(temp, temp)
from readings group by device;

explain (costs off)
select first(time, time) from readings;

-- The planner can also compute min() and max() as the first row of an ORDER
-- BY ... LIMIT 1, which only needs the min (or max) rows of the segments. The
-- plans below are of such queries, since the plans of min() and max() show
-- them differently in different PostgreSQL versions.
explain (costs off)
select device from readings where device is not null order by device desc limit 1;

explain (costs off)
select time, device from readings order by time limit 1;

-- DeferredChunkAppend plans the query of each chunk when it runs it
explain (analyze, costs off, timing off, summary off, buffers off)
select time, device from readings order by time desc limit 1;

explain (costs off)
select temp from readings where temp is not null order by temp desc limit 1;

-- The same over an Append of the chunks
set timescaledb.enable_deferred_chunk_append to off;

explain (costs off)
select time from readings order by time desc limit 1;

reset timescaledb.enable_deferred_chunk_append;

-- The scan outputs the summary rows and the rowstore rows
explain (analyze, costs off, timing off, summary off, buffers off)
select temp from readings where temp is not null and time < '2022-06-02'
order by temp desc limit 1;

-- Queries that need the rows
explain (costs off)
select min(time), count(*) from readings;

explain (costs off)
select min(extra) from readings;

explain (costs off)
select first(temp, time) from readings;

explain (costs off)
select last(extra, extra) from readings;

explain (costs off)
select time from readings where temp > 0 order by time limit 1;

explain (costs off)
select label from readings where label is not null order by label collate "C" limit 1;

explain (costs off)
select time, label from readings order by time limit 1;

explain (costs off)
select temp from readings order by temp nulls first limit 1;

explain (costs off)
select time from readings order by time limit 2;

-- The results are those of the heap table
select check_same($$select device, min(label), max(label), min(temp), max(temp),
       min(time), max(time) from readings group by device$$);
select check_same($$select device, max(temp) from readings
       where device in (1, 2) group by device having min(temp) < 0$$);
select check_same($$select min(label), min(temp) from readings$$);
select check_same($$select max(device), min(device) from readings$$);
select check_same($$select min(time), max(time) from readings$$);
select check_same($$select min(time), max(time) from readings where device = 3$$);
select check_same($$select min(temp), max(label) from readings where device = 3$$);
select check_same($$select min(temp) from readings where device = 5$$);
select check_same($$select max(temp) from readings where time < '2022-06-02'$$);
select check_same($$select time, device from readings order by time limit 1$$);
select check_same($$select time, device from readings order by time desc limit 1$$);
select check_same($$select temp from readings where temp is not null
       order by temp desc limit 1$$);
select check_same($$select label from readings where label is not null and device = 0
       order by label limit 1$$);
select check_same($$select min(time), count(*) from readings$$);
select check_same($$select min(label collate "C") from readings$$);
select check_same($$select device, first(time, time), last(time, time), first(device, time),
       last(device, time), first(temp, temp), last(temp, temp), last(label, label)
       from readings group by device$$);
select check_same($$select first(time, time), last(device, time), last(temp, temp)
       from readings$$);
select check_same($$select first(temp, temp) from readings where device = 3$$);

set timescaledb.enable_deferred_chunk_append to off;
select check_same($$select min(time), max(time) from readings$$);
select check_same($$select time, device from readings order by time limit 1$$);
reset timescaledb.enable_deferred_chunk_append;

-- A generic plan checks the parameter of the quals on each summary row
set plan_cache_mode to force_generic_plan;
prepare device_range(int) as
select min(temp), max(temp), max(time) from readings where device = $1;
explain (costs off) execute device_range(1);
execute device_range(1);
execute device_range(3);
execute device_range(7);
select min(temp), max(temp), max(time) from readings_heap where device = 1;
deallocate device_range;
reset plan_cache_mode;

set timescaledb.enable_arrow_scan_segment_summary to off;
explain (costs off)
select device, min(temp), max(temp) from readings group by device;
select check_same($$select device, min(temp), max(temp) from readings group by device$$);

-- Segments without values of a column give NULL to the vectorized
-- aggregation
select check_same($$select device, min(temp), max(label), count(temp), count(*)
       from readings group by device$$);
reset timescaledb.enable_arrow_scan_segment_summary;

drop table readings, readings_heap;
drop function check_same(text);
reset max_parallel_workers_per_gather;
