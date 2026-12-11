# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# Concurrent inserts with unique sparse btree indexes on Hypercore
# chunks. An insert waits for a transaction that inserts the same key,
# and for a transaction that decompresses a segment with the key, and
# then fails or succeeds depending on whether that transaction commits.

setup {
	create table readings(
		time timestamptz not null,
		device int not null,
		temp float,
		primary key (time, device)
	);
	select from create_hypertable('readings', 'time', chunk_time_interval => interval '1 day');
	alter table readings set (timescaledb.compress,
		timescaledb.compress_orderby = 'time',
		timescaledb.compress_segmentby = 'device');

	insert into readings
	select t, d, d from generate_series('2024-01-02 00:00+00'::timestamptz,
										'2024-01-02 01:59+00', '1 minute') t,
						generate_series(1, 2) d;

	select from show_chunks('readings') ch,
		lateral compress_chunk(ch, hypercore_use_access_method => true);

	-- The name of the chunk constraint in the error depends on what ran
	-- before in the database, so report unique violations without it
	create function insert_reading(t timestamptz, d int, v float)
	returns text language plpgsql as $$
	begin
		insert into readings values (t, d, v);
		return 'inserted';
	exception when unique_violation then
		return 'unique violation';
	end
	$$;
}

teardown {
	drop table readings;
	drop function insert_reading;
}

session "s1"
step "s1_begin" { begin; }
step "s1_insert_new" { insert into readings values ('2024-01-02 05:00+00', 1, 10); }
step "s1_delete_compressed" { delete from readings where time = '2024-01-02 00:30+00' and device = 1; }
step "s1_update_compressed" { update readings set temp = 20 where time = '2024-01-02 00:30+00' and device = 1; }
step "s1_commit" { commit; }
step "s1_rollback" { rollback; }

session "s2"
step "s2_insert_new" { select insert_reading('2024-01-02 05:00+00', 1, 30); }
step "s2_upsert_new" {
	insert into readings values ('2024-01-02 05:00+00', 1, 30)
	on conflict (time, device) do nothing;
}
step "s2_insert_compressed" { select insert_reading('2024-01-02 00:30+00', 1, 30); }
step "s2_upsert_compressed" {
	insert into readings values ('2024-01-02 00:30+00', 1, 30)
	on conflict (time, device) do update set temp = readings.temp + excluded.temp;
}
step "s2_select" {
	select time, device, temp from readings
	where time in ('2024-01-02 05:00+00', '2024-01-02 00:30+00') and device = 1
	order by time;
}

# Two inserts of a new key
permutation "s1_begin" "s1_insert_new" "s2_insert_new" "s1_commit" "s2_select"
permutation "s1_begin" "s1_insert_new" "s2_insert_new" "s1_rollback" "s2_select"
permutation "s1_begin" "s1_insert_new" "s2_upsert_new" "s1_commit" "s2_select"

# An insert of the key of a compressed row that another transaction
# deletes or updates, which decompresses its segment
permutation "s1_begin" "s1_delete_compressed" "s2_insert_compressed" "s1_commit" "s2_select"
permutation "s1_begin" "s1_delete_compressed" "s2_insert_compressed" "s1_rollback" "s2_select"
permutation "s1_begin" "s1_update_compressed" "s2_insert_compressed" "s1_commit" "s2_select"
permutation "s1_begin" "s1_update_compressed" "s2_upsert_compressed" "s1_commit" "s2_select"

# Inserts that do not wait
permutation "s1_begin" "s1_insert_new" "s2_insert_compressed" "s1_commit" "s2_select"
