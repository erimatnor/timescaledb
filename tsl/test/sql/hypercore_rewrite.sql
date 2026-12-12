-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Tests for compressing Hypercore chunks by rewriting them
-- (compress_hypercore_chunk, VACUUM FULL, and merge_chunks).

\ir include/setup_hypercore.sql

-- Show where the rows of a chunk are: in the rowstore or in compressed
-- batches. Also show the number of batches and the chunk status.
create function chunk_layout(chunk regclass)
returns table (rowstore_rows bigint, compressed_rows bigint, batches bigint, status text)
language plpgsql as $$
declare
    crel regclass;
begin
    select compress_relid into crel
      from _timescaledb_catalog.compression_settings where relid = chunk;
    return query execute format(
       $q$
       select count(*) filter (where not _timescaledb_debug.is_compressed_tid(ctid)),
              count(*) filter (where _timescaledb_debug.is_compressed_tid(ctid)),
              (select count(*) from %s),
              (select array_to_string(_timescaledb_functions.chunk_status_text(ch.status), ',')
                 from _timescaledb_catalog.chunk ch where ch.relid = %L::regclass)
         from %s
       $q$, crel, chunk, chunk);
end;
$$;

create view summary as
select location_id, count(*), sum(temp)::numeric(20,4) as temp, sum(humidity)::numeric(20,4) as humidity
from :hypertable group by location_id order by location_id;

alter table :chunk1 set access method hypercore;
alter table :chunk2 set access method hypercore;

select * into orig from summary;

-- All rows are compressed after conversion
select * from chunk_layout(:'chunk1');

-- Insert into, update and delete from the chunk. This adds rows to the
-- rowstore and decompresses some segments.
insert into :hypertable (created_at, location_id, device_id, owner_id, temp, humidity)
select t, 11, 1, 1, 1.0, 1.0
from generate_series('2022-06-01 00:00:01'::timestamptz, '2022-06-01 12:00', '10m') t;
update :hypertable set temp = temp + 1 where location_id = 1 and created_at < '2022-06-02';
delete from :hypertable where location_id = 2 and created_at < '2022-06-02';

select * into before from summary;
select * from chunk_layout(:'chunk1');

-- Compression must be run outside a transaction block
\set ON_ERROR_STOP 0
begin;
call compress_hypercore_chunk(:'chunk1');
rollback;
-- Concurrent mode is not supported yet
call compress_hypercore_chunk(:'chunk1', concurrently => true);
-- Not a Hypercore chunk
create table plain(time timestamptz not null, value int);
select create_hypertable('plain', 'time');
insert into plain values ('2022-06-01', 1);
select ch as plain_chunk from show_chunks('plain') ch \gset
call compress_hypercore_chunk(:'plain_chunk');
-- Not a chunk
call compress_hypercore_chunk('plain');
call compress_hypercore_chunk(NULL);
\set ON_ERROR_STOP 1

call compress_hypercore_chunk(:'chunk1');

-- Everything is compressed again, and the chunk is no longer partial
select * from chunk_layout(:'chunk1');

-- The data is unchanged
select * from before b full join summary s using (location_id)
where b is distinct from s;

-- Indexes are rebuilt and usable
set enable_seqscan = false;
explain (costs off)
select count(*) from :chunk1 where location_id = 11;
select count(*) from :chunk1 where location_id = 11;
select count(*) from :chunk1 where created_at = '2022-06-01 00:00:01';
reset enable_seqscan;

-- Unique constraint still works
\set ON_ERROR_STOP 0
insert into :hypertable (created_at, location_id, device_id, owner_id, temp, humidity)
values ('2022-06-01 00:00:01', 1, 1, 1, 1.0, 1.0);
\set ON_ERROR_STOP 1

-- Running it again copies all batches unchanged, since no segment has
-- rows to compress. To tell copied batches from recompressed ones, limit
-- new batches to one row: recompressed batches are split.
set timescaledb.compression_batch_size_limit = 1;
call compress_hypercore_chunk(:'chunk1');
select * from chunk_layout(:'chunk1');
select * from before b full join summary s using (location_id)
where b is distinct from s;

-- New rows in one segment recompress only that segment. The segment has
-- two segmentby columns, and only the batches matching both values are
-- recompressed.
select compress_relid as cchunk1 from _timescaledb_catalog.compression_settings
where relid = :'chunk1'::regclass \gset
select count(*) as segment_rows from :chunk1 where location_id = 1 and owner_id = 1;
insert into :hypertable (created_at, location_id, device_id, owner_id, temp, humidity)
values ('2022-06-01 00:00:02', 1, 1, 1, 2.0, 2.0);
select * into before1b from summary;
call compress_hypercore_chunk(:'chunk1');
select * from chunk_layout(:'chunk1');
select * from before1b b full join summary s using (location_id)
where b is distinct from s;
select location_id = 1 and owner_id = 1 as new_rows, count(*) as batches,
       sum(_ts_meta_count) as rows
from :cchunk1 group by 1 order by 1;

-- All batches of an unordered chunk are recompressed, so the chunk is
-- ordered afterwards
\c :TEST_DBNAME :ROLE_SUPERUSER
update _timescaledb_catalog.chunk set status = status | 2
where relid = :'chunk1'::regclass;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
select * from chunk_layout(:'chunk1');
set timescaledb.compression_batch_size_limit = 1;
call compress_hypercore_chunk(:'chunk1');
select * from chunk_layout(:'chunk1');
select * from before1b b full join summary s using (location_id)
where b is distinct from s;

-- Recompress everything again with normal batch sizes
\c :TEST_DBNAME :ROLE_SUPERUSER
update _timescaledb_catalog.chunk set status = status | 2
where relid = :'chunk1'::regclass;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
call compress_hypercore_chunk(:'chunk1');
select * from chunk_layout(:'chunk1');

-- Rows that are not yet visible to every snapshot stay in the
-- rowstore. This is tested in the hypercore_rewrite isolation test.
select * into before2 from summary;

-- VACUUM FULL uses the same rewrite
update :hypertable set temp = temp + 1 where location_id = 4 and created_at < '2022-06-02';
select * into before3 from summary;
select * from chunk_layout(:'chunk1');
vacuum full :chunk1;
select * from chunk_layout(:'chunk1');
select * from before3 b full join summary s using (location_id)
where b is distinct from s;

-- Merging two Hypercore chunks compresses the merged chunk
insert into :hypertable (created_at, location_id, device_id, owner_id, temp, humidity)
select t, 13, 1, 1, 3.0, 3.0
from generate_series('2022-06-08 00:00:03'::timestamptz, '2022-06-08 12:00', '10m') t;
select * into before4 from summary;
select * from chunk_layout(:'chunk2');
call merge_chunks(:'chunk1', :'chunk2');
select count(*) from show_chunks(:'hypertable');
select * from chunk_layout(:'chunk1');
select * from before4 b full join summary s using (location_id)
where b is distinct from s;

-- Compression settings with a column that is not in the rowstore
-- layout of an older chunk (dropped column)
drop view summary;
alter table :hypertable drop column humidity;
create view summary as
select location_id, count(*), sum(temp)::numeric(20,4) as temp
from :hypertable group by location_id order by location_id;
select * into before5 from summary;
insert into :hypertable (created_at, location_id, device_id, owner_id, temp)
values ('2022-06-01 00:00:04', 14, 1, 1, 4.0);
call compress_hypercore_chunk(:'chunk1');
select * from chunk_layout(:'chunk1');
select * from summary where location_id = 14;
select * from before5 b full join summary s using (location_id)
where b is distinct from s and location_id <> 14;
