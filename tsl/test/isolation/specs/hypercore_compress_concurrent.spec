# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

#
# Test concurrent compression of Hypercore chunks
# (compress_hypercore_chunk with concurrently => true).
#
# The rewrite only blocks other rewrites, vacuum, and DDL. Inserts
# that happen during the rewrite are decoded from the WAL and applied
# to the new relations, so they are not blocked except during the
# final swap. Updates and deletes cannot be applied and make the
# compression fail, but they are not blocked either.
#
# Every snapshot must see the same rows before and after compression,
# also a snapshot that was taken before the compression but did not
# touch the chunk until after it.
#
setup
{
    create table readings (time timestamptz not null, device int, value float);
    select create_hypertable('readings', 'time', chunk_time_interval => interval '1 day');
    alter table readings set (timescaledb.compress,
                              timescaledb.compress_orderby = 'time',
                              timescaledb.compress_segmentby = 'device');
    create index on readings (device, time);
    insert into readings
    select t, d, d * 100 + extract(minute from t)
      from generate_series('2024-01-01 00:00'::timestamptz, '2024-01-01 23:59', '1 minute') t,
           generate_series(1, 4) d;

    create function getchunk() returns regclass language sql as $$
        select ch from show_chunks('readings') ch limit 1
    $$;

    do $$ begin
        execute format('alter table %s set access method hypercore', getchunk());
    end $$;

    create function chunk_layout()
    returns table (rowstore_rows bigint, compressed_rows bigint, status text)
    language plpgsql as $$
    begin
        return query execute format(
           $q$
           select count(*) filter (where not _timescaledb_debug.is_compressed_tid(ctid)),
                  count(*) filter (where _timescaledb_debug.is_compressed_tid(ctid)),
                  (select array_to_string(_timescaledb_functions.chunk_status_text(ch.status), ',')
                     from _timescaledb_catalog.chunk ch where ch.relid = %L::regclass)
             from %s
           $q$, getchunk(), getchunk());
    end;
    $$;
}

teardown {
    drop table readings;
    drop function chunk_layout();
    drop function getchunk();
}

session "wp"
step "wp_rewrite_on" { select debug_waitpoint_enable('merge_chunks_before_rewrite'); }
step "wp_rewrite_off" { select debug_waitpoint_release('merge_chunks_before_rewrite'); }
step "wp_commit_on" { select debug_waitpoint_enable('merge_chunks_after_first_commit'); }
step "wp_commit_off" { select debug_waitpoint_release('merge_chunks_after_first_commit'); }
step "wp_swap_on" { select debug_waitpoint_enable('merge_chunks_before_heap_swap'); }
step "wp_swap_off" { select debug_waitpoint_release('merge_chunks_before_heap_swap'); }

# Repeatable read reader. The transaction takes its snapshot on a table
# that is not involved, so that it holds no lock on the chunk.
session "s1"
step "s1_begin" {
    start transaction isolation level repeatable read;
    select count(*) > 0 from pg_class;
}
step "s1_read" {
    select count(*), sum(value), count(*) filter (where device = 1) as dev1,
           count(*) filter (where device = 5) as dev5,
           count(*) filter (where device = 6) as dev6
      from readings;
}
step "s1_commit" { commit; }

# Writer. The single-row inserts go to the rowstore, while the bulk
# insert compresses batches directly into the compressed relation.
session "s2"
step "s2_begin" { begin; }
step "s2_insert" {
    insert into readings values ('2024-01-01 00:00:30', 5, 500);
    insert into readings values ('2024-01-01 00:01:30', 5, 501);
    insert into readings values ('2024-01-01 00:02:30', 5, 502);
}
step "s2_bulk_insert" {
    insert into readings
    select t, 6, 600 from generate_series('2024-01-01 00:00:10'::timestamptz, '2024-01-01 23:00', '10 seconds') t;
}
step "s2_delete" { delete from readings where device = 1 and time < '2024-01-01 12:00'; }
step "s2_update" { update readings set value = value + 1 where device = 2; }
step "s2_commit" { commit; }

# Compression
session "s3"
step "s3_compress" { call compress_hypercore_chunk(getchunk(), concurrently => true); }
step "s3_layout" { select * from chunk_layout(); }
step "s3_cleanup" {
    select count(*) as rewrites from _timescaledb_catalog.chunk_rewrite;
    select count(*) as slots from pg_replication_slots;
}

# Another compression of the same chunk
session "s4"
step "s4_compress" { call compress_hypercore_chunk(getchunk(), concurrently => true); }
step "s4_compress_locking" { call compress_hypercore_chunk(getchunk()); }

# Inserts during the rewrite are not blocked, and neither are readers.
# The inserts are caught up with after the rewrite.
permutation "wp_rewrite_on" "s3_compress" "s2_insert" "s2_bulk_insert" "s1_read" "wp_rewrite_off" "s3_layout" "s1_read" "s3_cleanup"

# Inserts between the two transactions of the compression are caught
# up with after locking the chunk for the swap
permutation "wp_commit_on" "s3_compress" "s2_insert" "s2_bulk_insert" "wp_commit_off" "s3_layout" "s1_read" "s3_cleanup"

# A transaction that inserts during the rewrite and is still open
# blocks the swap until it commits
permutation "wp_rewrite_on" "s3_compress" "s2_begin" "s2_insert" "s2_bulk_insert" "wp_rewrite_off" "s1_read" "s2_commit" "s3_layout" "s1_read"

# Creating the slot waits for transactions that write
permutation "s2_begin" "s2_insert" "s3_compress" "s1_read" "s2_commit" "s3_layout" "s1_read"

# A snapshot taken before compression sees the same data after it,
# including rows that were deleted before the compression and rows that
# were inserted during it
permutation "s1_begin" "s2_delete" "wp_rewrite_on" "s3_compress" "s2_insert" "s2_bulk_insert" "wp_rewrite_off" "s3_layout" "s1_read" "s1_commit" "s1_read"

# A DELETE or UPDATE during the compression is not blocked but makes
# the compression fail. Running it again cleans up and succeeds.
permutation "wp_rewrite_on" "s3_compress" "s2_delete" "wp_rewrite_off" "s3_layout" "s3_cleanup" "s3_compress" "s3_layout" "s3_cleanup" "s1_read"
permutation "wp_rewrite_on" "s3_compress" "s2_update" "wp_rewrite_off" "s3_layout" "s3_compress" "s3_layout" "s3_cleanup" "s1_read"
permutation "wp_commit_on" "s3_compress" "s2_delete" "wp_commit_off" "s3_layout" "s3_cleanup" "s3_compress" "s3_layout" "s1_read"

# Readers are only blocked during the swap
permutation "wp_swap_on" "s3_compress" "s2_insert" "s1_read" "wp_swap_off" "s3_layout" "s1_read"

# Another compression of the same chunk waits for the first one
permutation "wp_rewrite_on" "s3_compress" "s4_compress" "wp_rewrite_off" "s3_layout" "s3_cleanup"
permutation "wp_rewrite_on" "s3_compress" "s4_compress_locking" "wp_rewrite_off" "s3_layout" "s3_cleanup"
permutation "wp_rewrite_on" "s4_compress_locking" "s3_compress" "wp_rewrite_off" "s3_layout" "s3_cleanup"
