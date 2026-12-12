# Hypercore compression by rewrite

This note describes how Hypercore compresses and recompresses a chunk by
rewriting it into new relations and swapping them in. The approach is
borrowed from VACUUM FULL, merge_chunks and PostgreSQL 19's REPACK. The
goals:

1. **Speed.** One sequential pass over the data, bulk writes, and no
   per-row WAL for the source rows.
2. **Locking.** Readers are never blocked except for a short swap at the
   end. Writers are blocked only for a bounded time, or not at all in the
   concurrent mode.
3. **Visibility.** Every snapshot sees exactly the same rows before and
   after compression, at every isolation level. There is no TRUNCATE, no
   DROP and no "frozen insert plus truncate".

The current compression paths, `compress_chunk`, recompression and
`decompress_chunk`, are not touched. This is a separate code path with
simple semantics.

## Why the existing paths break visibility

PostgreSQL's MVCC rule: a row version is visible to a snapshot when its
inserting transaction (xmin) is visible to that snapshot and its deleting
transaction (xmax) is not. A rewrite that swaps in new relation files is
MVCC-safe only if every row keeps its original xmin and xmax. CLUSTER,
VACUUM FULL and merge_chunks do this through the rewriteheap module, so
they are safe.

Compression cannot keep the headers. A compressed batch is one tuple
holding up to 1000 rows that may come from different transactions, and
it has a single xmin. So the existing paths fall into two groups:

- **Non-frozen insert, then TRUNCATE or DROP of the source.** Old
  snapshots see neither the old rows, which are gone, nor the new batches,
  whose xmin is too new. Rows go missing. This covers in-memory
  recompression, compressing into an existing compressed chunk,
  decompression and REPACK CONCURRENTLY.
- **Frozen insert, then TRUNCATE.** This is `compress_chunk` with
  `truncate_only` (the default) and the old Hypercore VACUUM FULL. Old
  snapshots see the batches, but with the wrong contents. Rows the
  snapshot should still see because they were deleted later are lost.
  Rows the snapshot should not yet see because they were committed later
  show up.

## The rule: compress only what everyone already sees

VACUUM FULL freezes every tuple whose xmin precedes OldestXmin, the oldest
transaction any snapshot may still consider running (`freeze_min_age` is
0 for a rewrite). Freezing such a tuple changes nothing for any snapshot,
because they all see it already.

Compression follows the same reasoning. Classify every tuple against
OldestXmin with `HeapTupleSatisfiesVacuum()`:

| Tuple state | Action | Why it is safe |
|---|---|---|
| Live, xmin committed and before OldestXmin, xmax unset, aborted or lock-only | Compress into a **frozen** batch | Every snapshot sees it, before and after |
| Dead to everyone | Drop | No snapshot sees it |
| Anything else (recently inserted, recently dead, in progress) | Copy to the new relation **with its original header** | Visibility is unchanged |

This applies both to rowstore tuples and to existing compressed batches.
Batches are immutable in Hypercore, because a DML statement against a
compressed row decompresses the whole segment. A batch's header therefore
describes all of its rows:

- An eligible batch is decompressed and recompressed, together with the
  eligible rowstore rows of its segment, into new frozen batches. That is
  the recompression. An eligible batch whose segment has no eligible
  rowstore rows is copied unchanged, with a frozen header.
- A non-eligible batch is copied as is, keeping its header.

An update chain cannot straddle the two classes. If the newest version
is eligible, its xmin is before OldestXmin, so the previous version's xmax
is too, and that version is DEAD.

Rows that are not yet visible to everyone stay in the rowstore. The
chunk is then partially compressed, and a later run will pick them up.
Long-running transactions and replication slots hold OldestXmin back,
which makes compression less complete but never incorrect. Compression
policies work on cold chunks, so in practice nearly all rows are
eligible.

### Where the frozen batches go

A frozen tuple is visible even if its inserting transaction aborts. That
is why `COPY FREEZE` only works into a relfilenode created or truncated
in the same transaction. Frozen batches can therefore never be appended
to the live compressed relation. Instead, both relations are rewritten
into new relfilenodes and swapped in at commit:

- the new rowstore receives the non-eligible rowstore tuples through
  rewriteheap;
- the new compressed relation receives the non-eligible batches through
  rewriteheap, and the new frozen batches.

Everything written to the new compressed relation goes through one
`RewriteState`, so the raw page writes are not mixed with buffered
`heap_insert`s. A new batch is handed to `rewrite_heap_tuple()` with a
frozen template header in place of an "old tuple". rewriteheap then
treats it like any tuple that was frozen during the rewrite.

### Hot standby

The new relations hold exactly what a VACUUM FULL would hold: frozen
tuples for everything older than OldestXmin and original headers for the
rest. Standby semantics are therefore the same as for VACUUM FULL. The
swap's AccessExclusiveLock is WAL-logged and cancels standby queries that
hold a lock on the chunk.

## Shared machinery

The core is a rewrite primitive in `hypercore_rewrite.c`:

```
HypercoreRewrite *hypercore_rewrite_begin(dest_rel, new_rel, new_crel,
                                          settings, cutoffs, snapshot);
void hypercore_rewrite_add(HypercoreRewrite *rw, Relation src_rel,
                           Relation src_crel);
void hypercore_rewrite_finish(HypercoreRewrite *rw, stats);
```

It reads N source chunks, each a rowstore plus a compressed relation, and
writes one destination: a new rowstore and a new compressed relation.
Everything is written through rewriteheap, including the new batches,
which get a frozen template header.

Eligible rowstore rows go into one tuplesort and eligible existing batches,
still compressed, into another, both ordered by the segmentby columns only.
The two are then merged segment by segment:

- A segment with only existing batches is copied: its batches are written
  unchanged, without decompressing them.
- Otherwise, the segment's batches are decompressed, sorted together with
  its rowstore rows by the orderby columns, and compressed.

Sorting by segment first and by the orderby columns per segment is also
cheaper than one sort on all columns. A segmentby column usually has few
distinct values, so a sort on all columns compares nearly every pair of
rows on the orderby columns too, which reads them from the stored tuples.
Together with sorting the rows of one segment at a time instead of all
decompressed rows at once, this cut recompression time by about a third.

Everything in a segment is recompressed when a source chunk is unordered,
since copied batches would keep overlapping, and when several source
chunks have compressed relations (merge_chunks), since copying would keep
a partial batch per segment and source chunk.

It is used by three callers:

- **VACUUM FULL on a Hypercore chunk** (`relation_copy_for_cluster`).
  PostgreSQL takes the AccessExclusiveLock and swaps the rowstore. We swap
  the compressed relation. This replaces the old code, which compressed
  everything frozen and dropped recently dead tuples.
- **merge_chunks.** When every input chunk is a Hypercore chunk with a
  compressed relation and the same compression settings, the merge feeds
  all of them through the primitive. The merged chunk comes out
  recompressed instead of holding the inputs' batches side by side.
- **`compress_hypercore_chunk()`.** A merge of a single chunk, so it
  reuses merge_chunks' validation, locking, transaction handling, the
  `chunk_rewrite` catalog for cleanup, and the swap.

The legacy compression code is not used, except for the row compressor
and decompressor, which get a pluggable insert function so that batches go
through rewriteheap.

## Lock modes

### ExclusiveLock mode (`compress_hypercore_chunk(chunk)`)

This is the same protocol as `merge_chunks(..., concurrently => true)`:

1. Transaction 1 takes ExclusiveLock on the chunk and its compressed
   relation, which blocks writers while readers continue. It computes
   OldestXmin, rewrites into new relations, records `chunk_rewrite`
   entries, and takes session locks.
2. It commits. The session ExclusiveLock keeps writers out between the
   transactions.
3. Transaction 2 upgrades to AccessExclusiveLock, swaps the compressed
   relation, then the rowstore, rebuilding the indexes, and updates the
   chunk status (partial or not) and the size statistics.

Because writers are blocked the whole time, nothing changes under the
rewrite and no catch-up is needed. Readers are blocked only during step 3.

Hypercore indexes cover rows in both the rowstore and the compressed
relation, so the compressed relation is swapped first, and the rowstore
swap rebuilds the indexes (`reindex = true`). Pre-building the indexes in
step 1 would shorten step 3 but needs the index build to see the new
compressed relation.

A TimescaleDB UPDATE or DELETE locks the chunk with AccessShareLock while
planning and then waits for RowExclusiveLock behind our ExclusiveLock.
Upgrading to AccessExclusiveLock would deadlock with it. Before waiting
for the upgrade, step 3 checks the lock table for such a waiter and gives
up with an error ("could not swap in the rewritten chunk") instead, since
the writer should win over maintenance. Running the compression again
cleans up the abandoned relations. INSERTs do not hold a lock while
waiting and do not deadlock.

### Concurrent mode (`compress_hypercore_chunk(chunk, concurrently => true)`)

This is modeled on PostgreSQL 19's REPACK (CONCURRENTLY), but decodes in
the compressing backend instead of a worker (`hypercore_catchup.c`). It
requires PostgreSQL 19. Logical WAL information is enabled on demand while
a logical slot exists, so `wal_level=replica` is enough.

1. Transaction 0 validates the chunk under ShareUpdateExclusiveLock, which
   does not block DML but blocks DDL, VACUUM and other compressions, takes
   session locks and commits.
2. Transaction A is REPEATABLE READ. First thing, it creates a temporary
   logical slot, waits for a consistent point, and makes the slot's
   initial snapshot S its transaction snapshot. Like any logical slot
   creation, this waits for transactions that have an xid.
3. The rewrite runs as above, except that tuples whose inserting
   transaction S does not see are skipped (decoding delivers them).
4. A catch-up pass decodes the WAL up to its current end and keeps only
   changes to the chunk's rowstore and compressed relation:
   - an INSERT is written into the new rowstore, or into the new
     compressed relation for batches that bulk inserts compressed
     directly, **with the inserting transaction's xid as xmin**. Decoding
     only delivers committed transactions, so the header is exact, and
     every snapshot sees the row exactly when it saw the original;
   - an UPDATE, DELETE or TRUNCATE cannot be applied, since a decoded
     change does not identify the old tuple version (no TID), and the old
     version may sit in a frozen batch. The compression fails with a
     serialization error. The writer is never blocked, and running the
     compression again cleans up and succeeds.
5. Transaction A commits. Transaction B takes AccessExclusiveLock, which
   waits for all writers, runs a final catch-up pass, drops the slot, and
   swaps as in ExclusiveLock mode.

Unlike REPACK, which stamps replayed rows with its own xid, replayed
inserts keep their original xmin, so this mode is MVCC-safe for inserts.
The time-series workload this targets is append-only for cold chunks, so
the abort-on-UPDATE/DELETE rule should rarely fire.

Details that matter:

- The slot uses the `pgoutput` plugin, with its callbacks replaced by ours,
  since PostgreSQL 19 only allows plugins listed in
  `output_plugin_libraries` (default: pgoutput, test_decoding).
- Decoding runs callbacks in a subtransaction that is rolled back, so the
  callbacks only buffer tuples (in a tuplestore that survives
  subtransactions and spills to disk), and they are written after each
  pass. Toasted values are flattened since they point into reorder buffer
  memory.
- The WAL reader reallocates its buffers in the current memory context,
  so a pass runs in the decoding context, which outlives transactions.
- Replayed tuples are written through rewriteheap with the *old* relation
  as the source, since the freeze check compares xmin with the source's
  relfrozenxid, and the new relation's can be newer than a decoded
  transaction.
- The temporary slot is dropped at the end, on error, or at session exit.

## Chunk status and metadata

After the swap, the chunk is marked compressed. It is marked partial if
the new rowstore holds any tuple, and unpartial otherwise. Compression
size statistics are recomputed from the new relations. Continuous
aggregates are not invalidated, because the visible data does not change.

## Benchmark

PostgreSQL 19.0 release build, one chunk with 4.32M rows (100 devices,
30 days at one-minute intervals, segmentby device, orderby time, one
secondary index), fsync off. Size is the total size of the chunk and its
compressed relation, including indexes and TOAST, right after the
operation. "Delta" rows are inserted out of order across the whole time
range of the already compressed chunk. Each number was the same within a
few percent over two runs.

| Operation | Delta | Time | WAL | Size |
|---|---|---|---|---|
| `compress_chunk()`, heap chunk | initial | 0.68 s | 60 MB | 69 MB |
| `ALTER TABLE ... SET ACCESS METHOD hypercore` | initial | 0.84 s | 60 MB | 70 MB |
| `compress_chunk()`, hypercore chunk | initial | 3.3 s | 560 MB | 648 MB |
| `compress_hypercore_chunk()` | initial | 0.81 s | 59 MB | 69 MB |
| `compress_hypercore_chunk(concurrently)` | initial | 0.81-0.86 s | 59 MB | 69 MB |
| `VACUUM FULL`, hypercore chunk | initial | 0.82 s | 59 MB | 69 MB |
| `compress_chunk()` recompress, heap chunk | 10% | 0.82 s | 107 MB | 200 MB |
| `compress_chunk()` + `VACUUM`, heap chunk | 10% | 0.90 s | 126 MB | 172 MB |
| `compress_chunk()` + `VACUUM FULL`, heap chunk | 10% | 1.11 s | 267 MB | 87 MB |
| `compress_chunk()` recompress, hypercore chunk | 10% | 1.3 s | 187 MB | 214 MB |
| `compress_hypercore_chunk()` | 10% | 0.78 s | 80 MB | 87 MB |
| `compress_hypercore_chunk(concurrently)` | 10% | 0.79 s | 80 MB | 87 MB |
| `VACUUM FULL`, hypercore chunk | 10% | 0.87 s | 139 MB | 87 MB |
| `compress_chunk()` recompress, heap chunk | 1% | 0.69 s | 79 MB | 153 MB |
| `compress_chunk()` + `VACUUM`, heap chunk | 1% | 0.73 s | 83 MB | 150 MB |
| `compress_chunk()` + `VACUUM FULL`, heap chunk | 1% | 0.94 s | 226 MB | 80 MB |
| `compress_chunk()` recompress, hypercore chunk | 1% | 1.05 s | 135 MB | 154 MB |
| `compress_hypercore_chunk()` | 1% | 0.70 s | 74 MB | 80 MB |
| `compress_hypercore_chunk(concurrently)` | 1% | 0.71 s | 74 MB | 80 MB |
| `VACUUM FULL`, hypercore chunk | 1% | 0.78 s | 133 MB | 80 MB |

With the delta rows in only 10 of the 100 devices, so that 90% of the
segments have no new rows:

| Operation | Delta | Time | WAL | Size |
|---|---|---|---|---|
| `compress_chunk()` recompress, heap chunk | 10% | 0.09 s | 11 MB | 82 MB |
| `compress_chunk()` + `VACUUM FULL`, heap chunk | 10% | 0.30 s | 133 MB | 71 MB |
| `compress_hypercore_chunk()` | 10% | 0.18 s | 61 MB | 71 MB |
| `compress_hypercore_chunk(concurrently)` | 10% | 0.19 s | 61 MB | 71 MB |
| `VACUUM FULL`, hypercore chunk | 10% | 0.27 s | 120 MB | 71 MB |
| `compress_chunk()` recompress, heap chunk | 1% | 0.08 s | 8 MB | 77 MB |
| `compress_chunk()` + `VACUUM FULL`, heap chunk | 1% | 0.28 s | 129 MB | 70 MB |
| `compress_hypercore_chunk()` | 1% | 0.17 s | 61 MB | 70 MB |
| `compress_hypercore_chunk(concurrently)` | 1% | 0.18 s | 61 MB | 70 MB |
| `VACUUM FULL`, hypercore chunk | 1% | 0.25 s | 120 MB | 70 MB |

Observations:

- For initial compression, the rewrite matches heap `compress_chunk()` in
  WAL and size and is about 20% slower. `ALTER TABLE ... SET ACCESS
  METHOD hypercore` is equally slow, so the gap is common to the Hypercore
  path rather than specific to the rewrite. It has not been profiled.
- For recompression with new rows in every segment, the rewrite is as
  fast as legacy recompression of a heap chunk (0.70 s vs 0.69 s at 1%,
  0.78 s vs 0.82 s at 10%), and leaves a compact chunk
  (80-87 MB) while the legacy path leaves about twice the size (153-200
  MB) in dead uncompressed tuples and batches. A plain `VACUUM` barely
  helps (153 to 150 MB), since the dead batches are spread over the file
  and only trailing pages are returned. Only `VACUUM FULL` gives back the
  space, and `compress_chunk()` + `VACUUM FULL` takes 0.94-1.11 s with
  about three times the WAL (226-267 MB vs 74-80 MB), under an
  AccessExclusiveLock. Legacy `compress_chunk()` on a hypercore chunk is
  worse than the rewrite on every axis, and for initial compression of a
  hypercore rowstore it leaves the rows behind as dead tuples (648 MB).
- When most segments have no new rows, legacy recompression of a heap
  chunk is about twice as fast and writes far less WAL (8-11 MB vs 61
  MB), since it only touches the changed segments in place, while the
  rewrite copies the unchanged batches into a new relation. The rewrite
  still leaves no dead batches (70 MB vs 77-82 MB), and copying the
  unchanged segments brings it from 0.70 s down to 0.17 s.
- Concurrent mode costs nothing measurable over ExclusiveLock mode when no
  writes happen.
- VACUUM FULL writes more WAL than `compress_hypercore_chunk()` since
  PostgreSQL's rewrite also logs the rowstore copy and the index builds
  differently, but produces the same result.

Inserts during compression (4 pgbench clients inserting single rows into
the chunk, 10% delta, about 140k inserts/s): in ExclusiveLock mode,
inserts stall for the whole operation (one second at 290 inserts/s). In
concurrent mode, the rate dips to about 75% for one second during the swap
and never stalls. Legacy heap recompression does not block inserts either,
but that is the path that is not MVCC-safe.

## Testing

- **Regression tests** (`hypercore_rewrite.sql`, `hypercore_vacuum_full.sql`):
  results before and after compression are equal; a chunk with recent
  rows stays partial; repeated runs are idempotent; merges of Hypercore
  chunks compress; dropped columns; VACUUM FULL.
- **Isolation tests** (`hypercore_rewrite.spec`,
  `hypercore_compress_concurrent.spec`):
  - a REPEATABLE READ reader that took its snapshot before compression
    sees the same rows after, including rows deleted before and rows
    inserted during the compression;
  - in ExclusiveLock mode, inserts wait for the swap, and a DELETE or
    UPDATE makes the compression give up instead of deadlocking;
  - in concurrent mode, inserts during the rewrite, between the
    transactions, and in a transaction that stays open across the rewrite
    are all caught up with; a DELETE or UPDATE makes the compression fail;
    creating the slot waits for writing transactions;
  - two compressions of the same chunk, in either mode, serialize;
  - readers are blocked only during the swap; a cursor open across the
    swap.
