-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for checking quals against the bloom filter metadata of the
-- segments of Hypercore TAM chunks. A segment whose bloom filter cannot
-- contain the value of an equality qual is skipped before any of its
-- columns is decoded.

\c :TEST_DBNAME :ROLE_SUPERUSER

set timescaledb.enable_chunkwise_aggregation to off;
set max_parallel_workers_per_gather to 0;

create table readings(
       time timestamptz not null,
       device int,
       url text,
       hash bigint,
       temp float
);
select create_hypertable('readings', 'time', chunk_time_interval => interval '1 day',
       create_default_indexes => false);
alter table readings set (timescaledb.compress,
      timescaledb.compress_orderby = 'time',
      timescaledb.compress_segmentby = 'device',
      timescaledb.compress_index = 'bloom(url), bloom(hash)');

-- Each url and hash value is in a few segments only
insert into readings
select '2022-06-01'::timestamptz + i * interval '1 second', i % 4,
       'u' || (i / 100), (i / 100) * 7919, i
from generate_series(0, 39999) i;

-- The last day has only NULL urls, so its segments have no url bloom filter
insert into readings
select '2022-06-02'::timestamptz + i * interval '1 second', i % 4, null, null, i
from generate_series(0, 3999) i;

-- The same rows in a heap table, to check the results
create table readings_heap as select * from readings;

select count(compress_chunk(ch, hypercore_use_access_method => true))
from show_chunks('readings') ch;

-- Rowstore rows, one of which matches below
insert into readings values
       ('2022-06-01 01:00', 1, 'u42', 42 * 7919, -1),
       ('2022-06-01 01:00', 1, 'rowstore', 1, -2);
insert into readings_heap values
       ('2022-06-01 01:00', 1, 'u42', 42 * 7919, -1),
       ('2022-06-01 01:00', 1, 'rowstore', 1, -2);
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

-- Quals that the bloom filters check
explain (costs off) select * from readings where url = 'u42';
explain (costs off) select * from readings where 'u42' = url;
explain (costs off) select * from readings where url = any(array['u42', 'u77']);
explain (costs off) select * from readings where hash = 42 * 7919;
-- An int4 value hashes like the int8 column
explain (costs off) select * from readings where hash = (42 * 7919)::int;
explain (costs off) select * from readings where url = 'u42' and hash = 42 * 7919;
-- Stable values are hashed when the scan starts
explain (costs off) select * from readings where url = 'u' || to_char(now(), '"4"2');

-- Quals that the bloom filters cannot check
explain (costs off) select * from readings where url like 'u42%';
explain (costs off) select * from readings where url <> 'u42';
explain (costs off) select * from readings where url = 'u' || (random() * 0)::int::text;
explain (costs off) select * from readings where url = device::text;
explain (costs off) select * from readings where url = all(array['u42']);
-- A collation other than the one of the column
explain (costs off) select * from readings where url = 'u42' collate "C";

-- The bloom filters skip most segments
explain (analyze, costs off, timing off, summary off, buffers off, verbose)
select * from readings where url = 'u42';

-- The results are those of the heap table, with and without bloom filters
select check_same($$select * from readings where url = 'u42'$$);
select check_same($$select * from readings where url = 'u399'$$);
select check_same($$select * from readings where url = 'rowstore'$$);
select check_same($$select * from readings where url = 'none'$$);
select check_same($$select * from readings where url = any(array['u1', 'u200', 'none'])$$);
select check_same($$select * from readings where url = any(array[null, 'u3'])$$);
select check_same($$select * from readings where url = any(array[]::text[])$$);
select check_same($$select * from readings where url = null$$);
select check_same($$select * from readings where url is null$$);
select check_same($$select * from readings where hash = 42 * 7919$$);
select check_same($$select * from readings where hash = (42 * 7919)::int$$);
select check_same($$select * from readings where hash = 42 * 7919 and url = 'u42'$$);
select check_same($$select * from readings where hash = 42 * 7919 and url = 'u43'$$);
select check_same($$select count(*), sum(temp) from readings where url = 'u42'$$);
select check_same($$select device, count(*) from readings where hash = any(array[7919, 15838]::bigint[]) group by device$$);

set timescaledb.enable_sparse_index_bloom to off;
explain (costs off) select * from readings where url = 'u42';
select check_same($$select * from readings where url = 'u42'$$);
reset timescaledb.enable_sparse_index_bloom;

-- Generic plans hash the parameter values in each execution
set plan_cache_mode to force_generic_plan;
prepare urls(text) as select count(*), sum(temp) from readings where url = $1;
explain (costs off) execute urls('u42');
execute urls('u42');
execute urls('u399');
execute urls('rowstore');
execute urls('none');
execute urls(null);
select count(*), sum(temp) from readings_heap where url in ('u42', 'u399', 'rowstore');
deallocate urls;
reset plan_cache_mode;

-- A rescan hashes the new values
create table urls(url text);
insert into urls values ('u42'), ('u399'), ('rowstore'), ('none'), (null);
set enable_hashjoin to off;
set enable_mergejoin to off;
set enable_material to off;
explain (costs off)
select u.url, r.cnt from urls u,
       lateral (select count(*) as cnt from readings where url = u.url) r;
select check_same($$select u.url, r.cnt from urls u,
       lateral (select count(*) as cnt from readings where url = u.url) r$$);
reset enable_hashjoin;
reset enable_mergejoin;
reset enable_material;

-- The bloom filters also skip the segments that an index scan fetches
create index readings_device_time_idx on readings(device, time);
vacuum analyze readings;
set enable_seqscan to off;
explain (costs off)
select * from readings where device = 1 and url = 'u42' order by time;
explain (analyze, costs off, timing off, summary off, buffers off)
select * from readings where device = 1 and url = 'u42' order by time;
select check_same($$select * from readings where device = 1 and url = 'u42'$$);
select check_same($$select * from readings where device = 2 and hash = 42 * 7919$$);
reset enable_seqscan;

drop table readings, readings_heap, urls;
drop function check_same(text);
reset timescaledb.enable_chunkwise_aggregation;
reset max_parallel_workers_per_gather;
