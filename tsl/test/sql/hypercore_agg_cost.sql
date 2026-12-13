-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for the costs of aggregations that VectorAgg does on Hypercore TAM
-- chunks. VectorAgg aggregates whole segments, so the planner should not
-- choose a parallel plan for an aggregation that is cheap with VectorAgg
-- but looks expensive with the costs of a regular Agg.

\c :TEST_DBNAME :ROLE_SUPERUSER

create table metrics(
       time timestamptz not null,
       device int,
       value float,
       other int
);

select create_hypertable('metrics', 'time', chunk_time_interval => interval '1 year',
       create_default_indexes => false);

alter table metrics set (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device');

insert into metrics
select t, i % 10, i * 0.5, i % 7
from generate_series(1, 200000) i,
     lateral (select '2024-01-01'::timestamptz + i * interval '1 second' as t) ts;

select count(*) from show_chunks('metrics');
select count(compress_chunk(ch, hypercore_use_access_method => true))
from show_chunks('metrics') ch;
vacuum analyze metrics;

-- Allow parallel plans, with the default costs of starting the workers
set max_parallel_workers_per_gather to 2;
set min_parallel_table_scan_size to 0;

-- VectorAgg aggregates these segment by segment, which is cheaper than
-- starting the workers
explain (costs off) select count(*) from metrics;
explain (costs off) select sum(value), avg(other) from metrics;
explain (costs off) select device, count(*), max(value) from metrics group by device;
explain (costs off) select count(*) from metrics where value > 1000;

-- Hashed grouping looks up the group of each row, as in a regular Agg, so
-- it can still be parallel
explain (costs off) select other, count(*) from metrics group by other;

-- Without VectorAgg, the regular Agg costs make the plans parallel
set timescaledb.enable_vectorized_aggregation to off;
explain (costs off) select count(*) from metrics;
explain (costs off) select sum(value), avg(other) from metrics;
reset timescaledb.enable_vectorized_aggregation;

-- Same with several chunks, where the chunkwise aggregation does the
-- partial aggregations per chunk
select count(decompress_chunk(ch)) from show_chunks('metrics') ch;
select set_chunk_time_interval('metrics', interval '1 day');
insert into metrics
select time + interval '1 year', device, value, other from metrics;
select count(compress_chunk(ch, hypercore_use_access_method => true))
from show_chunks('metrics') ch;
vacuum analyze metrics;

explain (costs off) select count(*) from metrics;
explain (costs off) select sum(value), avg(other) from metrics;

set timescaledb.enable_vectorized_aggregation to off;
explain (costs off) select count(*) from metrics;
reset timescaledb.enable_vectorized_aggregation;

-- The results are the same as without VectorAgg
select count(*), sum(value), avg(other) from metrics;
select device, count(*), max(value) from metrics group by device order by device;
set timescaledb.enable_vectorized_aggregation to off;
select count(*), sum(value), avg(other) from metrics;
select device, count(*), max(value) from metrics group by device order by device;
reset timescaledb.enable_vectorized_aggregation;
