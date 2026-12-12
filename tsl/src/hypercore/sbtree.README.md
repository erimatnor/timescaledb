# Sparse btree indexes on Hypercore

This document explains how the sparse btree index (`sparse_btree`) should
work once finished, and compares that end state with the indexes on the
internal compressed relation that compressed chunks use today. It compares
architectures, not the current state of either implementation; the last
section lists what the sparse btree still lacks.

## Goal

The sparse btree replaces the implicit indexes on the internal compressed
relation with a first-class index on the Hypercore table itself:

- Users create and remove it with standard `CREATE INDEX` and `DROP INDEX`,
  on any column, independently of the compression settings.
- PostgreSQL's regular `IndexScan` node can use it, so planner features
  such as parameterized nested loops, `MergeAppend` across chunks, and
  ordered `LIMIT` queries work without custom paths.
- For ordered columns, it returns rows in order, also when a chunk holds
  both compressed and non-compressed data.

## Index structure

A sparse btree is a btree with one entry per compressed segment and one
entry per non-compressed (rowstore) row. An entry's key is the segment's
maximum value, and an included column stores its minimum. A rowstore row
is a segment of a single row, so its minimum and maximum are equal. Both
kinds of entries are kept in one ordered structure.

For a column with min/max metadata (an orderby column), the entries hold
the same information as the compressed relation's `_ts_meta_*` columns, so
a lookup does the same work as an index on the compressed relation: one
entry per segment, the same tree depth, and the same fetch from an entry
to its segment. Nothing in the design makes it slower.

## The two architectures

**A: indexes on the compressed relation, plus custom scan nodes.** A chunk
is two relations. The indexes on the compressed relation are created
implicitly from `compress_segmentby` and `compress_orderby`. Reading the
data correctly requires custom planner and executor code: conditions are
translated to the metadata columns, `ColumnarScan` and `ColumnarIndexScan`
read the compressed data, batch sorted merge produces ordered output,
partially compressed chunks need `Append` or `MergeAppend` plumbing to
include the non-compressed rows, and `UPDATE` and `DELETE` need a separate
path that decompresses batches.

**B: Hypercore with sparse btree indexes.** A chunk is one relation, and
its indexes are ordinary indexes. The table access method owns storage,
the mapping from TIDs to rows, and index maintenance. The sparse btree
owns pruning and ordering. Custom nodes (`ArrowScan`, `ArrowIndexScan`,
`VectorAgg`) are optimizations only.

The main difference is what the custom code is needed for. In A, the
custom nodes are needed for correct results: a plain scan of the chunk
only sees the non-compressed rows. In B, plain `SeqScan`, `IndexScan`, and
DML are correct, and the custom nodes only make them faster. Knowledge of
segments is confined to the table access method and one index access
method instead of being spread through the planner and executor.

## Comparison

| Topic | A: compressed-relation indexes | B: Hypercore + sparse btree |
|---|---|---|
| Index lifecycle | Implicit; changing an index means changing compression settings and recompressing | `CREATE INDEX`, `DROP INDEX`, `REINDEX`; any column, several indexes, composite keys |
| PostgreSQL's scan nodes | Not usable on compressed data | `SeqScan`, `IndexScan`, and DML return correct results |
| Planner features | Each one re-implemented in custom paths | Available because the index is a regular index |
| Ordered output over mixed data | Two scans combined with `MergeAppend` | One merging scan over one index |
| Pruning | Custom translation of conditions to metadata columns | Standard index conditions, translated inside the index |
| Index maintenance | Free: inserts into the compressed relation update its indexes | The table access method inserts segment entries when compressing; vacuum removes stale ones |
| Vectorized execution | Built into the required node | An optional custom node; plain `IndexScan` returns one row at a time |
| PostgreSQL dependencies | Built-in btree; the risk is in the custom planner and executor code | Table and index access method APIs, btree internals, TID encoding |
| Planning cost | No extra cost | Operator family lookups for a non-built-in index access method (about 4% planning time on PG18) |
| `UNIQUE` and primary keys | Custom checks in the insert, `ON CONFLICT` and DML paths | Checked by the index on insert, through the regular unique index paths |

## Requirements for the end state

### Regular IndexScan

Most of the pieces exist:

- The index returns segment TIDs with `xs_recheck` set, so `IndexScan`
  rechecks the index conditions on every row.
- The Hypercore table access method's `index_fetch_tuple` already returns
  the rows of a segment TID one by one through `call_again`, the protocol
  PostgreSQL uses for HOT chains. Segmentby indexes use it today.
- When `IndexScan` finds a dead row, it sets `kill_prior_tuple`, and btree
  would then mark the entry of the whole segment as dead. The sparse btree
  must pass the hint on only when every row in the segment is dead.
- The index entries hold minimum and maximum values, not row values, but
  the merge (below) knows the value of each row it returns and can form
  an index tuple from it. The planner relies on that when it looks up
  the actual minimum or maximum of a column with an index-only probe.
  Plain index-only scans would also need visibility information for
  compressed rows, so Hypercore turns them into index scans.
- Bitmap scans are optional and need table access method support for
  compressed TIDs.

### Ordered output

Returning segments one at a time gives ordered output only if they do not
overlap. In practice they do: segments of different segmentby groups cover
the same time range, non-compressed rows fall inside compressed ranges
(backfill, or recent rows next to the last segment), and partial
recompression leaves overlaps. Ordered output therefore needs a merge of
open segments, like batch sorted merge in `ColumnarScan`.

To keep the regular `IndexScan`, the merge has to happen in the index:

- `amgettuple` returns per-row TIDs in value order. Hypercore TIDs already
  encode the compressed tuple and the row within it, so these TIDs exist.
- The index reads the sort column of open segments through the table
  (`scan->heapRelation`), sharing the table access method's decompression
  cache so the following row fetch reuses that work.
- Rowstore entries take part in the merge as one-row segments. This is
  what gives ordered output over mixed data in one scan.

This makes the sparse btree a Hypercore-only index with a private contract
with the table access method. That is a deliberate trade-off. The
alternatives either break the one-TID-per-call contract of
`index_fetch_tuple` or need a custom node, which loses the regular
`IndexScan`.

With the merge in place, `amcanorder` is correct. Without it, the
index returns segments in order of their maximum, which is not row order.

### Scan direction and the span bound

With the maximum as key, the merge is exact for descending order: scan the
index backwards and, before returning a value `v`, open every segment
whose maximum is at least `v`. `ORDER BY time DESC LIMIT n` then reads
only the segments it needs. This matches the dominant time-series queries
(latest first, and `time >= c`).

Ascending order needs the segments in order of their minimum. With a bound
`W` on segment span (maximum minus minimum), kept for example in the index
metapage and widened on insert, it is enough to open every segment whose
maximum is at most `v + W`. The same bound gives equality and upper-bound
scans a stop condition (maximum greater than `c + W`); without it, they
scan to the end of the index. A single wide segment inflates `W`. Tracking
the bound per key range, or splitting wide segments when recompressing,
limits that.

Keying on the minimum instead gives the mirror image. The maximum is the
better choice for time-series data.

### The merge inside the index

The merge uses the same algorithm as batch sorted merge in `ColumnarScan`
(`batch_queue_heap.c`): a k-way merge over segments that are opened lazily
in the order of the scan. It does not reuse the `BatchQueue` code, though,
because what the index knows changes how the merge can work.

Batch sorted merge needs its input batches sorted by their first value,
which requires a `Sort` over the compressed relation or an index on it. It
decides when to open the next batch by comparing the top of the heap with
the first row of the most recently opened batch, so it always decompresses
one batch ahead, with all needed columns and filters. It is tied to
`DecompressBatchState` and the slots and filters of `ColumnarScan`, merges
full rows, and only works on orderby columns, whose batches are sorted
internally.

The index does better in several ways:

1. **Opening segments without decompressing.** The key of the next entry
   (and its included minimum) tells when the next segment must be opened,
   so a segment is decompressed only when the merge reaches it. The entries
   arrive in order, so no `Sort` is needed.
2. **Only the sort column is decompressed for merging.** The index returns
   per-row TIDs, and other columns are read only for the rows returned.
   The decompressed sort column should live in the table access method's
   decompression cache so the row fetch reuses it.
3. **Non-overlapping runs are returned in bulk.** With one open segment and
   the next entry's bound beyond it, which is the common case with
   `device = X`, rows are returned without heap operations. With a few open
   segments, a binary search for the bound in a sorted segment finds whole
   runs at once, like galloping in Timsort. When segments barely overlap,
   the merge costs close to a plain scan.
4. **Rowstore rows join the merge for free.** Their entries hold the exact
   value, so they are ordered from the index tuple alone, without a table
   fetch or per-segment state.
5. **Ordered output on any column.** Opening a segment can sort its column
   (at most 1000 values) into a permutation that the merge follows. The
   cost grows with how many segments overlap, which `ANALYZE` can measure
   with a sweep over the (minimum, maximum) intervals of the entries, so
   the planner gets real numbers for costing. For an orderby column, the
   permutation is the identity.
6. **Exact index conditions.** With per-row TIDs and per-row values of the
   sort column, the index can evaluate conditions on that column exactly
   during the merge and skip rows that fail them before they are fetched.
7. **Parallel ordered scans.** With a parallel btree scan, each worker
   merges only the entries it receives. They arrive in key order, so each
   worker's next key is a valid bound and its output is sorted.
   `Gather Merge` combines the workers without further coordination.

The costs are a call into the index and a row fetch for every row, with
TIDs alternating between open segments, so the decompression cache must
hold at least as many segments as are open at once; an API in the table
access method that returns a decompressed, cached column of the segment at
a TID; and memory for the sort column of each open segment, which is much
less than the whole decompressed batches that batch sorted merge keeps.
Vectorized consumers still want `ArrowIndexScan` to read whole segments.

### Composite keys

Segmentby values are constant within a segment, so they are exact keys in
a composite index such as `(device, time)`. With `device = X`, segments do
not overlap after compression, so the merge holds one or two segments plus
any overlapping rowstore rows.

### Incremental maintenance

Segment TIDs change on compression and recompression. The table access
method must insert entries for new segments while compressing and leave
stale entries to vacuum. Direct compression of inserted batches does this
(see below), but recompressing a Hypercore chunk still rebuilds all its
indexes with `REINDEX`.

## Costs of B in the end state

1. The index and the table access method depend on each other through the
   merge contract above.
2. Vectorized execution still needs custom nodes; plain `IndexScan` output
   is correct but processed one row at a time.
3. The design depends on PostgreSQL APIs that can change between releases:
   TID encoding limits, bitmap scan support for compressed TIDs, `ANALYZE`
   sampling, the btree internals that the sparse btree reuses (build and
   insert run with the index presented as a btree), and the PG18 planning
   cost of operator families for non-built-in index access methods. The
   NOTE in `sql/pre_install/tam.sql` describes ways to reduce that cost.
4. Incremental maintenance has to be built, while A gets it for free.

## Conclusion

B is the better architecture. The custom code in A grows with every
planner feature, because each feature needs a custom equivalent. In B, it
stays roughly constant: PostgreSQL features work automatically, and only
performance needs custom work. B returns ordered output over mixed data in
a single index scan, which A cannot do without combining two plans. And
indexes become ordinary DDL instead of a side effect of compression
settings.

The costs of B are bounded and contained in two components. The parts to
design carefully are the merge contract between the index and the table
access method, incremental maintenance when compressing, and the span
bound for the second scan direction and point lookups.

## Current implementation status

Implemented:

- Regular `IndexScan` over the sparse btree returns one TID per row, in
  index order, through the merge in `sbtree_merge.c`. Rows of compressed
  segments and rowstore rows are merged, in both directions, with NULLs
  first or last, for orderby, segmentby and other columns. Conditions on
  the indexed column are evaluated per row during the merge, so
  `xs_recheck` only guards conditions on other columns. When a segment's
  values are in order, as for orderby columns, a binary search finds the
  rows that pass instead. Integer, date and timestamp values are compared
  inline, without calling the operator's function. On PG18 the AM
  provides `amtranslatecmptype`, so the planner maps the index to the
  btree sort order and needs no `Sort`. It must not provide
  `amtranslatestrategy`: the planner would then accept the sparse btree
  opfamilies as sort orderings for common types, and pathkeys would stop
  matching regular btree indexes.
- A segment with both NULL and non-NULL values in the indexed column gets
  a second entry, with a NULL max and the segment's min. The btree places
  these entries where the index ordering puts NULLs, so the merge treats
  NULL as a value and needs no separate pass to find NULL rows. `IS NULL`
  and `IS NOT NULL` conditions select these entries exactly. Segment mode
  skips them. Indexes built before this change must be rebuilt with
  `REINDEX`.
- Composite keys: `CREATE INDEX ... USING sparse_btree (device, time)`
  stores `(device, max, min)`. Leading columns must be segmentby columns.
  Conditions on them, including `IN` lists, go to the inner btree as they
  are. The merge returns the entries with the same leading values as one
  group at a time, so `WHERE device = 7 ORDER BY time DESC LIMIT 10` reads
  only that device's newest segments. The CREATE INDEX rewrite duplicates
  the last column unless the last two columns are already the same, as in
  the definition that `pg_dump` emits.
- Key types: integers, floats, date, timestamp, timestamptz and text, each
  with a default operator class that orders values like the type's default
  btree operator class. Text keys use the index's collation: segment
  entries take the min/max metadata only when it has the index's
  collation, and otherwise compute the segment's min and max from its
  values. Text keys have no point probes, and a span bound only while
  every segment entry has a single value (see below), so equality scans
  and unique checks on an index with wider segments read the entries from
  `max >= c` on, within the group of leading columns.
  A btree index on the hypertable becomes a sparse btree on Hypercore
  chunks only if it uses the default btree operator classes, so an index
  with `text_pattern_ops` stays a btree.
- When the caller asks for index tuples, the merge returns a tuple with
  the row's leading values and its value in the max and min columns.
- `ArrowIndexScan` puts the scan in segment mode, where it returns one TID
  per candidate segment and unwraps the rows itself.
  `timescaledb.enable_arrow_index_scan` turns `ArrowIndexScan` off.
- The merge decompresses segments through an arrow slot that shares its
  arrow cache with the table fetch of the scan
  (`hypercore_index_fetch_get_arrow_cache()`), so the sort column of a
  segment is decompressed once and the fetch of its rows hits the cache.
  Open runs pin their cache entries, so the cache holds every open
  segment even when it is smaller than the number of open segments.
- The span bound `W`, the largest maximum minus minimum over the segment
  entries, for integer, date, timestamp and float keys. Types without
  arithmetic, like text, have a bound of zero as long as all segment
  entries have `min = max`, as when there are no segments, so that
  loading rows into the rowstore of a table with a unique text key does
  not read all entries above each key. It is stored in
  the btree metapage, after the btree's own metadata, and raised before a
  wider segment entry is inserted, so readers never see an entry wider
  than the stored bound. Vacuum only removes entries, so the bound never
  becomes too small. When the metapage has no bound, as after an index
  build or after btree redo, which reinitializes the metapage, the first
  reader computes it from all entries, caches it per index and metapage
  LSN, and stores it unless in recovery. Equality conditions in the merge
  and in segment mode, and the segments spanning `c` in `col <= c` and
  `col < c` in segment mode, get an extra inner condition `max <= c + W`,
  so the scan stops instead of reading to the end of the index.
- Unique sparse btree indexes, including primary keys and unique
  constraints. An insert first looks for the key among compressed rows:
  an equality scan through the index itself, with a dirty snapshot,
  that checks the segment's visibility and decompresses it to find the
  row. It waits for a transaction that inserted or deleted the segment
  and checks again. Then the btree insert with its own unique check
  handles conflicts between rowstore rows, whose entries have equal max
  and min. Checking before inserting means that a transaction that
  decompresses a segment, deleting the compressed tuple before inserting
  its rows, does not deadlock with a concurrent insert of a key in the
  segment. Building a unique index sorts all keys and checks neighbours.
  `ON CONFLICT`, `MERGE` and `UPDATE` use PostgreSQL's unique index
  paths, so Hypercore chunks need none of the custom conflict handling of
  regular compression. Deferrable constraints and `NULLS NOT DISTINCT`
  are not supported.
- Point probes (`sbtree_probe.c`) for integer, date and timestamp values
  that are not segmentby. An equality scan on all key columns, and the
  unique check, look up the value directly: an inner scan with
  `max >= v` and the span bound, then a binary search in the segment's
  values. The values of a segment are decoded once per transaction and
  kept sorted in a cache keyed by the compressed tuple and its xmin, so
  repeated probes of the same segment, as in `ON CONFLICT` over many
  rows, decode nothing. Probe hits bypass the arrow cache.
- The check among compressed rows is skipped where it cannot find a
  conflict: for rows that move out of a compressed tuple (which skip the
  btree check too), for the speculative insert of `ON CONFLICT`, whose
  arbiter scan has just looked, and for an `UPDATE` that leaves the key
  unchanged when the table has no `BEFORE UPDATE` row triggers. These
  rely on segment entries only being added by index builds, which lock
  out writes, and by direct compression, which does not run on tables
  with unique indexes.
- Direct compression. When `COPY` or a batched `INSERT` hands Hypercore a
  batch of rows through `multi_insert`, Hypercore compresses the batch
  into new segments and gives each row the compressed TID of its row in
  its segment. The executor then inserts index entries row by row: btree
  indexes get one entry per row, and the sparse btree adds the segment's
  entries (raising `W` first) when it gets the segment's first row, and
  ignores the other rows. The batched `INSERT` (`src/nodes/insert_batch.c`)
  does not even call per-segment indexes for those rows. Direct
  compression is skipped for tables with unique, exclusion, partial or
  expression indexes, and for batches smaller than
  `timescaledb.hypercore_direct_compress_min_rows`.

Not yet implemented:

- Ascending scans do not use the span bound: they read all qualifying
  entries and sort them by their minimum before merging. Descending scans
  open segments lazily, in index order.
- Bulk emission of non-overlapping runs.
- `ArrowIndexScan` does not use composite sparse btrees.
- Incremental maintenance: recompression runs `REINDEX`.
- Dead-row hints from `IndexScan` (currently never passed on, which is
  safe).
- Parallel and backward-scrollable scans (`amcanbackward` is not set).

Fixed in December 2026, with regression tests in `hypercore_sbtree`:

- `ArrowIndexScan` dropped segmentby conditions.
- A sparse btree on a column without min/max metadata got NULL keys for
  all compressed segments.
- `sbtree_beginscan()` called `GetLatestSnapshot()`, which fails in
  parallel mode.
- In segment mode, `col <= c` returned entries with `max = c` twice: once
  from the scan below `c` and once from the scan of segments that span
  `c`.
