-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\ir include/hypercore_helpers.sql

select setseed(1);

-- Test that decompressing and scannning floats work. These are batch
-- decompressable and can be vectorized.
\set the_table test_float
\set the_type float
\set the_generator ceil(random()*10)
\set the_aggregate sum(value)
\set the_clause value > 0.5
\ir include/hypercore_type_table.sql

-- Test that decompressing and scanning numerics works. These are not
-- batch decompressable.
\set the_table test_numeric
\set the_type numeric(5,2)
\set the_generator ceil(random()*10)
\set the_aggregate sum(value)
\set the_clause value > 0.5
\ir include/hypercore_type_table.sql

-- Test that decompressing and scanning boolean columns works.
set timescaledb.enable_bool_compression=false;
\set the_table test_bool_compression_disabled
\set the_type boolean
\set the_generator (random() > 0.5)
\set the_aggregate count(value)
\set the_clause value = true
\ir include/hypercore_type_table.sql

set timescaledb.enable_bool_compression=true;
\set the_table test_bool
\set the_type boolean
\set the_generator (random() > 0.5)
\set the_aggregate count(value)
\set the_clause value = true
\ir include/hypercore_type_table.sql

\set my_uuid e0317dfc-77cd-46da-a4e9-8626ce49ccad

-- Test that text works with a simple comparison with a constant
-- value.
\set the_table test_text
\set the_type text
\set the_generator gen_random_uuid()::text
\set the_aggregate count(*)
\set the_clause value = :'my_uuid'
\ir include/hypercore_type_table.sql

-- Test that we can decompress and scan JSON fields without
-- filters. This just tests that decompression works.
\set a_name temp
\set the_table test_jsonb
\set the_type jsonb
\set the_generator jsonb_build_object(:'a_name',round(random()*100))
\set the_aggregate sum((value->:'a_name')::int)
\set the_clause true
\ir include/hypercore_type_table.sql

-- Test that we can decompress and scan JSON fields with a filter
-- using JSON operators (these are function calls, so they do not have
-- simple scan keys).
\set a_name temp
\set the_table test_jsonb
\set the_type jsonb
\set the_generator jsonb_build_object(:'a_name',round(random()*100))
\set the_aggregate sum((value->:'a_name')::int)
\set the_clause ((value->:'a_name')::numeric >= 0.5) and ((value->:'a_name')::numeric <= 0.6)
\ir include/hypercore_type_table.sql

-- Test that we can use NAME type for a field and compare with a
-- constant value. This is a fixed-size type with a size > 8 and we
-- will try to use a scan key for this.
\set a_name temp
\set the_table test_name
\set the_type name
\set the_generator gen_random_uuid()::name
\set the_aggregate count(*)
\set the_clause value = :'my_uuid'
\ir include/hypercore_type_table.sql

-- Test that reading individual rows decodes columns correctly when
-- the rows are read out of order, so that a column is decoded in
-- steps, jumps back to rows already decoded, and reads NULLs. Run
-- with and without AIC so that both integer encodings are used.
create table test_chunked(
       created_at timestamptz not null unique,
       f4 float4, f8 float8, i2 int2, i4 int4, i8 int8, d date,
       ts timestamp);
select create_hypertable('test_chunked', by_range('created_at'));
alter table test_chunked set (
      timescaledb.compress,
      timescaledb.compress_segmentby = '',
      timescaledb.compress_orderby = 'created_at'
);

select setseed(1);
insert into test_chunked
select t,
       case when random() < 0.3 then null else random()*100 end,
       case when random() < 0.3 then null else random()*100 end,
       case when random() < 0.3 then null else (random()*100)::int2 end,
       case when random() < 0.3 then null else (random()*1e6)::int4 end,
       case when random() < 0.3 then null else (random()*1e12)::int8 end,
       case when random() < 0.3 then null
            else '2022-01-01'::date + (random()*1000)::int end,
       case when random() < 0.3 then null else t::timestamp end
from generate_series('2022-06-01'::timestamptz, '2022-06-03', '1 minute') t;

-- Rows to look up, in random order and with repeats.
create table test_chunked_probes as
select n, created_at
from (select row_number() over () as n, created_at
      from (select created_at from test_chunked
            order by random() limit 2000) r) p;
insert into test_chunked_probes
select n + 2000, created_at from test_chunked_probes where n % 3 = 0;

create table test_chunked_heap as select * from test_chunked;

set enable_seqscan = false;
set enable_bitmapscan = false;
set enable_hashjoin = false;
set enable_mergejoin = false;

set timescaledb.enable_aic_compression = true;
select count(*) from
  (select compress_chunk(show_chunks('test_chunked'),
                         hypercore_use_access_method => true)) c;

-- Check that the lookups use the index on the hypercore table and
-- read the rows in probe order.
explain (costs off)
select t.* from test_chunked_probes p
cross join lateral (select * from test_chunked t
                    where t.created_at = p.created_at) t
order by p.n;

select count(*) as mismatches
from (select p.n, t.* from test_chunked_probes p
      cross join lateral (select * from test_chunked t
                          where t.created_at = p.created_at) t
      except
      select p.n, h.* from test_chunked_probes p
      join test_chunked_heap h using (created_at)) d;

-- Same with integer columns compressed without AIC.
select count(*) from
  (select decompress_chunk(show_chunks('test_chunked'))) c;
set timescaledb.enable_aic_compression = false;
select count(*) from
  (select compress_chunk(show_chunks('test_chunked'),
                         hypercore_use_access_method => true)) c;

select count(*) as mismatches
from (select p.n, t.* from test_chunked_probes p
      cross join lateral (select * from test_chunked t
                          where t.created_at = p.created_at) t
      except
      select p.n, h.* from test_chunked_probes p
      join test_chunked_heap h using (created_at)) d;

reset timescaledb.enable_aic_compression;
reset enable_seqscan;
reset enable_bitmapscan;
reset enable_hashjoin;
reset enable_mergejoin;

-- A sequential scan of the hypercore table returns the same rows. The
-- HashSetOp copies the scanned tuples with extra space for its own data
-- on PG18, which the arrow slot must allocate.
select count(*) as mismatches
from (select * from test_chunked except select * from test_chunked_heap) d;

drop table test_chunked;
drop table test_chunked_probes;
drop table test_chunked_heap;
