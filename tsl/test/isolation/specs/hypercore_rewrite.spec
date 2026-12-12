# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

#
# Test compression of Hypercore chunks by rewrite
# (compress_hypercore_chunk and VACUUM FULL) against concurrent readers
# and writers.
#
# The rewrite compresses only rows that every snapshot sees and keeps
# all other rows with their visibility information, so every snapshot
# must see the same rows before and after compression. In particular,
# this must hold for a snapshot that was taken before the compression
# but that did not touch the chunk until after it, since locks do not
# protect such a snapshot.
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
step "wp_before_rewrite_on" { select debug_waitpoint_enable('merge_chunks_before_rewrite'); }
step "wp_before_rewrite_off" { select debug_waitpoint_release('merge_chunks_before_rewrite'); }
step "wp_before_swap_on" { select debug_waitpoint_enable('merge_chunks_before_heap_swap'); }
step "wp_before_swap_off" { select debug_waitpoint_release('merge_chunks_before_heap_swap'); }

# Repeatable read reader. The transaction takes its snapshot on a table
# that is not involved, so that it holds no lock on the chunk.
session "s1"
step "s1_begin" {
    start transaction isolation level repeatable read;
    select count(*) > 0 from pg_class;
}
step "s1_read" {
    select count(*), sum(value), count(*) filter (where device = 1) as dev1,
           count(*) filter (where device = 5) as dev5
      from readings;
}
step "s1_commit" { commit; }

# Writer
session "s2"
step "s2_insert" {
    insert into readings
    select t, 5, 500 from generate_series('2024-01-01 00:00:30'::timestamptz, '2024-01-01 01:00', '1 minute') t;
}
step "s2_delete" { delete from readings where device = 1 and time < '2024-01-01 12:00'; }
step "s2_update" { update readings set value = value + 1 where device = 2; }

# Compression
session "s3"
step "s3_compress" { call compress_hypercore_chunk(getchunk()); }
step "s3_vacuum_full" { vacuum full readings; }
step "s3_layout" { select * from chunk_layout(); }
step "s3_rewrites" { select count(*) from _timescaledb_catalog.chunk_rewrite; }

# Another compression of the same chunk
session "s4"
step "s4_compress" { call compress_hypercore_chunk(getchunk()); }

# Reader with a cursor that is open across the swap
session "s5"
step "s5_begin" { begin; }
step "s5_declare" { declare c cursor for select device from readings order by device, time; }
step "s5_fetch" { fetch forward 2 from c; }
step "s5_count_rest" { move forward all from c; }
step "s5_commit" { commit; }

# A snapshot taken before compression sees the same data after it,
# including rows that were deleted or inserted in between. The deleted
# rows and the new rows are not visible to every snapshot, so they are
# not compressed. Once the old snapshot is gone, everything is
# compressed.
permutation "s1_begin" "s2_delete" "s2_insert" "s2_update" "s3_compress" "s3_layout" "s1_read" "s1_commit" "s1_read" "s3_compress" "s3_layout"

# Same for VACUUM FULL, which uses the same rewrite
permutation "s1_begin" "s2_delete" "s2_insert" "s3_vacuum_full" "s3_layout" "s1_read" "s1_commit" "s1_read" "s3_vacuum_full" "s3_layout"

# A reader that already read the chunk holds a lock that blocks the
# swap, so compression waits for it
permutation "s1_begin" "s1_read" "s2_delete" "s3_compress" "s1_read" "s1_commit" "s3_layout" "s1_read"

# Writers are blocked during the rewrite, readers are not
permutation "wp_before_rewrite_on" "s3_compress" "s2_insert" "s1_read" "wp_before_rewrite_off" "s3_layout" "s1_read"

# A DELETE or UPDATE locks the chunk while planning and then waits for a
# stronger lock behind the compression. Swapping in the new relations
# would deadlock, so the compression gives up and the writer
# proceeds. Running the compression again cleans up the abandoned
# relations.
permutation "wp_before_rewrite_on" "s3_compress" "s2_delete" "wp_before_rewrite_off" "s3_layout" "s1_read" "s3_compress" "s3_layout" "s3_rewrites" "s1_read"
permutation "wp_before_rewrite_on" "s3_compress" "s2_update" "wp_before_rewrite_off" "s3_layout" "s1_read" "s3_compress" "s3_layout" "s3_rewrites" "s1_read"

# Readers are blocked during the swap
permutation "wp_before_swap_on" "s3_compress" "s1_read" "wp_before_swap_off" "s3_layout"

# A second compression of the same chunk waits for the first one
permutation "wp_before_rewrite_on" "s3_compress" "s4_compress" "wp_before_rewrite_off" "s3_layout"

# An open cursor keeps reading the old relations, and the swap waits
# for it
permutation "s2_insert" "s5_begin" "s5_declare" "s5_fetch" "s3_compress" "s5_count_rest" "s5_commit" "s3_layout"
