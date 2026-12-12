/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Compressing rewrite of Hypercore chunks.
 *
 * The rewrite reads the rowstore and compressed relation of one or more
 * source chunks and writes a new rowstore and a new compressed relation that
 * the caller later swaps in. Each tuple is classified against OldestXmin:
 *
 * - Tuples visible to every snapshot are compressed into new batches, which
 *   are frozen. Since every snapshot already sees these tuples, freezing them
 *   changes nothing for any snapshot, just like when VACUUM FULL freezes
 *   tuples. Existing batches visible to every snapshot are recompressed
 *   together with the rowstore tuples of their segment, or copied unchanged
 *   when their segment has no rowstore tuples to compress.
 *
 * - Tuples dead to every snapshot are dropped.
 *
 * - All other tuples (recently inserted, recently dead, in progress) are
 *   copied with their original header via the rewriteheap module, which
 *   preserves visibility and update chains.
 *
 * - With a rewrite snapshot (concurrent mode), tuples inserted by
 *   transactions that the snapshot does not see are skipped, since the
 *   catch-up decodes them from the WAL. See hypercore_catchup.c.
 *
 * Frozen tuples are visible even if the inserting transaction aborts, so they
 * can only be written into a relation file created in the same
 * transaction. This is why the compressed relation is rewritten rather than
 * appended to. Everything written to the new compressed relation goes
 * through rewriteheap, including the new batches, which get a frozen header.
 *
 * See rewrite.README.md for the full design.
 */
#include <postgres.h>
#include <access/heapam.h>
#include <access/htup_details.h>
#include <access/multixact.h>
#include <access/rewriteheap.h>
#include <access/tableam.h>
#include <access/transam.h>
#include <access/tupconvert.h>
#include <access/xact.h>
#include <executor/tuptable.h>
#include <storage/bufmgr.h>
#include <storage/procarray.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/snapmgr.h>
#include <utils/sortsupport.h>
#include <utils/tuplesort.h>
#include <utils/tuplestore.h>

#include "compat/compat.h"
#include "compression/compression.h"
#include "hypercore_rewrite.h"
#include "ts_catalog/array_utils.h"

/*
 * A buffer of tuples that is sorted when there are sort keys.
 */
typedef struct RewriteBuffer
{
	Tuplesortstate *sort;
	Tuplestorestate *store;
} RewriteBuffer;

static void
rewrite_buffer_init(RewriteBuffer *buf, TupleDesc desc, int nkeys, AttrNumber *keys, Oid *operators,
					Oid *collations, bool *nulls_first)
{
	buf->sort = NULL;
	buf->store = NULL;

	if (nkeys > 0)
	{
		buf->sort = tuplesort_begin_heap(CreateTupleDescCopyConstr(desc),
										 nkeys,
										 keys,
										 operators,
										 collations,
										 nulls_first,
										 maintenance_work_mem,
										 NULL,
										 TUPLESORT_NONE);
	}
	else
	{
		buf->store = tuplestore_begin_heap(false, false, maintenance_work_mem);
	}
}

static void
rewrite_buffer_put_slot(RewriteBuffer *buf, TupleTableSlot *slot)
{
	if (buf->sort)
	{
		tuplesort_puttupleslot(buf->sort, slot);
	}
	else
	{
		tuplestore_puttupleslot(buf->store, slot);
	}
}

static void
rewrite_buffer_put_tuple(RewriteBuffer *buf, HeapTuple tuple)
{
	if (buf->sort)
	{
		tuplesort_putheaptuple(buf->sort, tuple);
	}
	else
	{
		tuplestore_puttuple(buf->store, tuple);
	}
}

static void
rewrite_buffer_sort(RewriteBuffer *buf)
{
	if (buf->sort)
	{
		tuplesort_performsort(buf->sort);
	}
}

static bool
rewrite_buffer_get(RewriteBuffer *buf, TupleTableSlot *slot)
{
	if (buf->sort)
	{
		return tuplesort_gettupleslot(buf->sort, true, false, slot, NULL);
	}

	return tuplestore_gettupleslot(buf->store, true, false, slot);
}

static void
rewrite_buffer_reset(RewriteBuffer *buf)
{
	if (buf->sort)
	{
		tuplesort_reset(buf->sort);
	}
	else
	{
		tuplestore_clear(buf->store);
	}
}

static void
rewrite_buffer_end(RewriteBuffer *buf)
{
	if (buf->sort)
	{
		tuplesort_end(buf->sort);
	}
	else
	{
		tuplestore_end(buf->store);
	}
}

struct HypercoreRewrite
{
	Relation dest_rel; /* relation whose layout the output has */
	Relation new_rel;  /* new rowstore */
	Relation new_crel; /* new compressed relation */
	const CompressionSettings *settings;
	struct VacuumCutoffs cutoffs;
	Snapshot snapshot;		  /* rewrite snapshot in concurrent mode, or NULL */
	TupleTableSlot *sortslot; /* dest_rel layout slot for mapped rows */

	/*
	 * Rowstore rows to compress, in dest_rel layout, and existing batches to
	 * recompress or copy, in new_crel layout. Both are sorted by segment,
	 * which is all of them when there are no segmentby columns. The rows are
	 * sorted by the orderby columns within each segment later, together with
	 * the decompressed batches of the segment, if any.
	 */
	RewriteBuffer rows;
	RewriteBuffer batches;
	int nsegkeys;
	AttrNumber *row_segkeys;   /* segmentby attnos in dest_rel */
	AttrNumber *batch_segkeys; /* segmentby attnos in new_crel */
	SortSupport segkeys;
	Oid stats_crelid;		 /* compressed relation to record decompression stats on */
	bool recompress_all;	 /* recompress segments without new rows too */
	RewriteState frozen_rws; /* rewrite state for the new frozen batches */
	HypercoreRewriteStats stats;
};

/*
 * Check that a lock-only xmax no longer holds a lock.
 */
static bool
xmax_lock_is_released(HeapTupleHeader htup)
{
	TransactionId xmax = HeapTupleHeaderGetRawXmax(htup);

	if (htup->t_infomask & HEAP_XMAX_IS_MULTI)
	{
		return !MultiXactIdIsRunning(xmax, true);
	}

	return !TransactionIdIsInProgress(xmax);
}

/*
 * Check if a snapshot sees the inserting transaction of a tuple.
 *
 * The caller has checked that the tuple is not dead, so an inserting
 * transaction that is not in progress for the snapshot has committed.
 */
static bool
xmin_visible_in_snapshot(HeapTupleHeader htup, Snapshot snapshot)
{
	TransactionId xmin = HeapTupleHeaderGetRawXmin(htup);

	if (HeapTupleHeaderXminFrozen(htup) || !TransactionIdIsNormal(xmin))
	{
		return true;
	}

	if (XidInMVCCSnapshot(xmin, snapshot))
	{
		return false;
	}

	return HeapTupleHeaderXminCommitted(htup) || TransactionIdDidCommit(xmin);
}

/*
 * Classify a tuple for the rewrite.
 *
 * The caller must hold a lock on the buffer. On PG19, an exclusive lock is
 * needed for HeapTupleSatisfiesVacuum() to set hint bits.
 *
 * A tuple is compressed only if its inserting transaction is committed and
 * precedes OldestXmin, and it is not deleted or locked. This is exactly the
 * set of tuples that every current and future snapshot sees.
 *
 * With a rewrite snapshot, tuples that the snapshot does not see as inserted
 * are skipped, since the catch-up will insert them.
 */
HypercoreRewriteAction
hypercore_rewrite_classify(HeapTuple tuple, Buffer buf, TransactionId oldest_xmin,
						   Snapshot snapshot, HypercoreRewriteStats *stats)
{
	HeapTupleHeader htup = tuple->t_data;
	HTSV_Result result = HeapTupleSatisfiesVacuum(tuple, oldest_xmin, buf);

	if (result == HEAPTUPLE_DEAD)
	{
		stats->tuples_dead += 1;
		return HYPERCORE_REWRITE_DROP;
	}

	if (snapshot != NULL && !xmin_visible_in_snapshot(htup, snapshot))
	{
		stats->tuples_skipped += 1;
		return HYPERCORE_REWRITE_SKIP;
	}

	switch (result)
	{
		case HEAPTUPLE_DEAD:
			pg_unreachable();
			break;
		case HEAPTUPLE_LIVE:
			/*
			 * LIVE means the inserter committed and the tuple is not deleted
			 * by a committed or in-progress transaction. The inserter might
			 * still be invisible to some snapshots, though, and the tuple
			 * might carry a row lock.
			 */
			if (!TransactionIdPrecedes(HeapTupleHeaderGetXmin(htup), oldest_xmin))
			{
				return HYPERCORE_REWRITE_KEEP;
			}

			if (!(htup->t_infomask & HEAP_XMAX_INVALID) &&
				(!HEAP_XMAX_IS_LOCKED_ONLY(htup->t_infomask) || !xmax_lock_is_released(htup)))
			{
				return HYPERCORE_REWRITE_KEEP;
			}

			return HYPERCORE_REWRITE_COMPRESS;
		case HEAPTUPLE_RECENTLY_DEAD:
		case HEAPTUPLE_DELETE_IN_PROGRESS:
			stats->tuples_recently_dead += 1;
			return HYPERCORE_REWRITE_KEEP;
		case HEAPTUPLE_INSERT_IN_PROGRESS:
			return HYPERCORE_REWRITE_KEEP;
	}

	elog(ERROR, "unexpected HeapTupleSatisfiesVacuum result");
	pg_unreachable();
}

/*
 * Write a new tuple through a rewrite, inserted by the given transaction.
 *
 * rewrite_heap_tuple() copies the visibility information of an "old" tuple
 * into the new one. Pass a template header that is inserted by the given
 * (committed or frozen) transaction and not deleted.
 */
void
hypercore_rewrite_insert_tuple(RewriteState rws, HeapTuple tuple, TransactionId xmin)
{
	HeapTupleHeaderData template_header;
	HeapTupleData template = {
		.t_len = tuple->t_len,
		.t_tableOid = tuple->t_tableOid,
		.t_data = &template_header,
	};

	memcpy(&template_header, tuple->t_data, SizeofHeapTupleHeader);
	template_header.t_infomask &= ~HEAP_XACT_MASK;
	template_header.t_infomask |= HEAP_XMAX_INVALID;
	template_header.t_infomask2 &= ~HEAP2_XACT_MASK;

	/* Hint bits for a normal xmin are left for readers to set */
	if (xmin == FrozenTransactionId)
	{
		template_header.t_infomask |= HEAP_XMIN_FROZEN;
	}

	HeapTupleHeaderSetXmin(&template_header, xmin);
	HeapTupleHeaderSetXmax(&template_header, InvalidTransactionId);
	HeapTupleHeaderSetCmin(&template_header, FirstCommandId);
	ItemPointerSetInvalid(&template_header.t_ctid);
	ItemPointerSetInvalid(&template.t_self);

	rewrite_heap_tuple(rws, &template, tuple);
}

/*
 * Write a new compressed batch with a frozen header, so the batch looks
 * like a tuple that the rewrite froze.
 */
static void
rewrite_insert_frozen(BulkWriter *writer, HeapTuple tuple)
{
	HypercoreRewrite *rw = writer->insert_arg;

	hypercore_rewrite_insert_tuple(rw->frozen_rws, tuple, FrozenTransactionId);
	rw->stats.batches_compressed += 1;
}

HypercoreRewrite *
hypercore_rewrite_begin(Relation dest_rel, Relation new_rel, Relation new_crel,
						const CompressionSettings *settings, const struct VacuumCutoffs *cutoffs,
						Snapshot snapshot)
{
	HypercoreRewrite *rw = palloc0_object(HypercoreRewrite);
	AttrNumber *keys;
	Oid *operators;
	Oid *collations;
	bool *nulls_first;

	rw->dest_rel = dest_rel;
	rw->new_rel = new_rel;
	rw->new_crel = new_crel;
	rw->settings = settings;
	rw->cutoffs = *cutoffs;
	rw->snapshot = snapshot;

	/*
	 * Sort rows and batches by segment only, not by all columns, and sort the
	 * rows of each segment by the orderby columns when the segment is
	 * compressed. This lets segments without new rows be copied without
	 * decompressing them. It also makes sorting cheaper: a segmentby column
	 * usually has few distinct values, so one sort on all columns compares
	 * almost every pair of rows on the orderby columns as well, through the
	 * slow path that reads them from the stored tuples.
	 */
	rw->nsegkeys = compression_get_sort_keys(settings,
											 RelationGetRelid(dest_rel),
											 COMPRESSION_SORT_SEGMENTBY,
											 &keys,
											 &operators,
											 &collations,
											 &nulls_first);
	rw->row_segkeys = keys;
	rw->batch_segkeys = palloc_array(AttrNumber, Max(rw->nsegkeys, 1));
	rw->segkeys = palloc0_array(SortSupportData, Max(rw->nsegkeys, 1));

	for (int i = 0; i < rw->nsegkeys; i++)
	{
		const char *attname = ts_array_get_element_text(settings->fd.segmentby, i + 1);

		rw->batch_segkeys[i] = get_attnum(RelationGetRelid(new_crel), attname);
		Ensure(AttributeNumberIsValid(rw->batch_segkeys[i]),
			   "segmentby column \"%s\" not found in compressed relation",
			   attname);
		rw->segkeys[i].ssup_cxt = CurrentMemoryContext;
		rw->segkeys[i].ssup_collation = collations[i];
		rw->segkeys[i].ssup_nulls_first = nulls_first[i];
		rw->segkeys[i].ssup_attno = keys[i];
		PrepareSortSupportFromOrderingOp(operators[i], &rw->segkeys[i]);
	}

	rewrite_buffer_init(&rw->batches,
						RelationGetDescr(new_crel),
						rw->nsegkeys,
						rw->batch_segkeys,
						operators,
						collations,
						nulls_first);

	/* Without segmentby columns, rows are sorted by the orderby columns */
	if (rw->nsegkeys == 0)
	{
		compression_get_sort_keys(settings,
								  RelationGetRelid(dest_rel),
								  COMPRESSION_SORT_ORDERBY,
								  &keys,
								  &operators,
								  &collations,
								  &nulls_first);
		rewrite_buffer_init(&rw->rows,
							RelationGetDescr(dest_rel),
							ts_array_length(settings->fd.orderby),
							keys,
							operators,
							collations,
							nulls_first);
	}
	else
	{
		rewrite_buffer_init(&rw->rows,
							RelationGetDescr(dest_rel),
							rw->nsegkeys,
							rw->row_segkeys,
							operators,
							collations,
							nulls_first);
	}

	rw->sortslot = MakeSingleTupleTableSlot(RelationGetDescr(dest_rel), &TTSOpsVirtual);

	return rw;
}

/*
 * Lock the buffer of a scanned tuple for classification.
 */
static void
lock_tuple_buffer(Buffer buf)
{
	/* PG19+ only sets hint bits, which the rewrite needs, under exclusive lock */
#if PG19_GE
	LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
#else
	LockBuffer(buf, BUFFER_LOCK_SHARE);
#endif
}

static RewriteState
rewrite_state_begin(HypercoreRewrite *rw, Relation old_rel, Relation new_rel)
{
	return begin_heap_rewrite(old_rel,
							  new_rel,
							  rw->cutoffs.OldestXmin,
							  rw->cutoffs.FreezeLimit,
							  rw->cutoffs.MultiXactCutoff);
}

/*
 * Rewrite the rowstore of a source chunk.
 *
 * The rowstore is scanned as a plain heap, so that a Hypercore relation does
 * not return its compressed data here.
 */
static void
rewrite_rowstore(HypercoreRewrite *rw, Relation src_rel)
{
	const TableAmRoutine *saved_tam = src_rel->rd_tableam;
	TupleConversionMap *map =
		convert_tuples_by_name(RelationGetDescr(src_rel), RelationGetDescr(rw->new_rel));
	RewriteState rws = rewrite_state_begin(rw, src_rel, rw->new_rel);

	src_rel->rd_tableam = GetHeapamTableAmRoutine();

	PG_TRY();
	{
		TableScanDesc scan = table_beginscan_compat(src_rel, SnapshotAny, 0, NULL, 0);
		TupleTableSlot *slot = table_slot_create(src_rel, NULL);
		BufferHeapTupleTableSlot *hslot = (BufferHeapTupleTableSlot *) slot;

		while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
		{
			HeapTuple tuple = ExecFetchSlotHeapTuple(slot, false, NULL);
			Buffer buf = hslot->buffer;
			HypercoreRewriteAction action;

			CHECK_FOR_INTERRUPTS();

			lock_tuple_buffer(buf);
			action = hypercore_rewrite_classify(tuple,
												buf,
												rw->cutoffs.OldestXmin,
												rw->snapshot,
												&rw->stats);
			LockBuffer(buf, BUFFER_LOCK_UNLOCK);

			switch (action)
			{
				case HYPERCORE_REWRITE_DROP:
					/* The rewrite module needs to see dead tuples for update chains */
					rewrite_heap_dead_tuple(rws, tuple);
					break;
				case HYPERCORE_REWRITE_SKIP:
					break;
				case HYPERCORE_REWRITE_KEEP:
				{
					HeapTuple newtuple =
						map ? execute_attr_map_tuple(tuple, map) : heap_copytuple(tuple);
					rewrite_heap_tuple(rws, tuple, newtuple);
					heap_freetuple(newtuple);
					rw->stats.rows_kept += 1;
					break;
				}
				case HYPERCORE_REWRITE_COMPRESS:
					if (map)
					{
						execute_attr_map_slot(map->attrMap, slot, rw->sortslot);
						rewrite_buffer_put_slot(&rw->rows, rw->sortslot);
					}
					else
					{
						rewrite_buffer_put_slot(&rw->rows, slot);
					}
					rw->stats.rows_compressed += 1;
					break;
			}
		}

		ExecDropSingleTupleTableSlot(slot);
		table_endscan(scan);
	}
	PG_FINALLY();
	{
		src_rel->rd_tableam = saved_tam;
	}
	PG_END_TRY();

	end_heap_rewrite(rws);

	if (map)
	{
		free_conversion_map(map);
	}
}

/*
 * Rewrite the compressed relation of a source chunk.
 *
 * Batches visible to every snapshot are collected for recompression or
 * copying, other live batches are copied with their header.
 */
static void
rewrite_compressed(HypercoreRewrite *rw, Relation src_rel, Relation src_crel)
{
	TupleConversionMap *map =
		convert_tuples_by_name(RelationGetDescr(src_crel), RelationGetDescr(rw->new_crel));
	RewriteState rws = rewrite_state_begin(rw, src_crel, rw->new_crel);
	RowDecompressor decompressor = build_decompressor(RelationGetDescr(src_crel),
													  RelationGetDescr(rw->dest_rel),
													  RelationGetRelid(src_crel),
													  RelationGetRelid(src_rel));
	TableScanDesc scan = table_beginscan_compat(src_crel, SnapshotAny, 0, NULL, 0);
	TupleTableSlot *slot = table_slot_create(src_crel, NULL);
	BufferHeapTupleTableSlot *hslot = (BufferHeapTupleTableSlot *) slot;

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		HeapTuple tuple = ExecFetchSlotHeapTuple(slot, false, NULL);
		Buffer buf = hslot->buffer;
		HypercoreRewriteAction action;

		CHECK_FOR_INTERRUPTS();

		lock_tuple_buffer(buf);
		action = hypercore_rewrite_classify(tuple,
											buf,
											rw->cutoffs.OldestXmin,
											rw->snapshot,
											&rw->stats);
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);

		switch (action)
		{
			case HYPERCORE_REWRITE_DROP:
				rewrite_heap_dead_tuple(rws, tuple);
				break;
			case HYPERCORE_REWRITE_SKIP:
				break;
			case HYPERCORE_REWRITE_KEEP:
			{
				HeapTuple newtuple =
					map ? execute_attr_map_tuple(tuple, map) : heap_copytuple(tuple);
				rewrite_heap_tuple(rws, tuple, newtuple);
				heap_freetuple(newtuple);
				rw->stats.batches_kept += 1;
				break;
			}
			case HYPERCORE_REWRITE_COMPRESS:
				row_decompressor_set_compressed_tuple(&decompressor, tuple);
				rw->stats.rows_compressed += decompressor.current_batch_row_count;

				if (map)
				{
					HeapTuple newtuple = execute_attr_map_tuple(tuple, map);
					rewrite_buffer_put_tuple(&rw->batches, newtuple);
					heap_freetuple(newtuple);
				}
				else
				{
					rewrite_buffer_put_slot(&rw->batches, slot);
				}
				break;
		}
	}

	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	row_decompressor_close(&decompressor);
	end_heap_rewrite(rws);

	if (map)
	{
		free_conversion_map(map);
	}
}

/*
 * Add a source chunk to the rewrite.
 *
 * Existing batches of segments without rowstore rows to compress are copied
 * unchanged, unless a source chunk is unordered or several source chunks have
 * compressed relations.
 *
 * The source compressed relation can be NULL, e.g., for a chunk that was never
 * compressed.
 */
void
hypercore_rewrite_add(HypercoreRewrite *rw, Relation src_rel, Relation src_crel, bool src_unordered)
{
	/*
	 * Copied batches of an unordered chunk would keep overlapping, and when
	 * merging chunks, copied batches would keep a partial batch per segment
	 * and chunk, so recompress everything in these cases.
	 */
	if (src_unordered || (src_crel != NULL && OidIsValid(rw->stats_crelid)))
	{
		rw->recompress_all = true;
	}

	rewrite_rowstore(rw, src_rel);

	if (src_crel != NULL)
	{
		if (!OidIsValid(rw->stats_crelid))
		{
			rw->stats_crelid = RelationGetRelid(src_crel);
		}

		rewrite_compressed(rw, src_rel, src_crel);
	}
}

/*
 * Compare the segments of two tuples. Equal when there are no segmentby
 * columns.
 */
static int
compare_segments(HypercoreRewrite *rw, TupleTableSlot *slot1, const AttrNumber *keys1,
				 TupleTableSlot *slot2, const AttrNumber *keys2)
{
	for (int i = 0; i < rw->nsegkeys; i++)
	{
		bool isnull1, isnull2;
		Datum d1 = slot_getattr(slot1, keys1[i], &isnull1);
		Datum d2 = slot_getattr(slot2, keys2[i], &isnull2);
		int cmp = ApplySortComparator(d1, isnull1, d2, isnull2, &rw->segkeys[i]);

		if (cmp != 0)
		{
			return cmp;
		}
	}

	return 0;
}

/*
 * Copy an existing batch unchanged into the new compressed relation.
 */
static void
copy_batch(HypercoreRewrite *rw, TupleTableSlot *slot)
{
	bool shouldfree;
	HeapTuple tuple = ExecFetchSlotHeapTuple(slot, false, &shouldfree);

	hypercore_rewrite_insert_tuple(rw->frozen_rws, tuple, FrozenTransactionId);
	rw->stats.batches_copied += 1;

	if (shouldfree)
	{
		heap_freetuple(tuple);
	}
}

/*
 * Decompress an existing batch into the rows of a segment.
 */
static void
decompress_batch_into(HypercoreRewrite *rw, RowDecompressor *decompressor, TupleTableSlot *slot,
					  RewriteBuffer *segment)
{
	bool shouldfree;
	HeapTuple tuple = ExecFetchSlotHeapTuple(slot, false, &shouldfree);
	int nrows;
	MemoryContext oldcxt;

	row_decompressor_set_compressed_tuple(decompressor, tuple);
	nrows = decompress_batch(decompressor, NULL, 0);
	oldcxt = MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);

	for (int i = 0; i < nrows; i++)
	{
		rewrite_buffer_put_slot(segment, decompressor->decompressed_slots[i]);
	}

	MemoryContextSwitchTo(oldcxt);
	rw->stats.batches_recompressed += 1;

	if (shouldfree)
	{
		heap_freetuple(tuple);
	}
}

/*
 * Write the new compressed relation segment by segment.
 *
 * Rows and batches are both sorted by segment, so they are merged on the
 * segment. A segment with only existing batches is copied. Otherwise, the
 * rows and decompressed batches of the segment are sorted by the orderby
 * columns and compressed.
 */
static void
compress_segments(HypercoreRewrite *rw, RowCompressor *compressor, BulkWriter *writer)
{
	TupleDesc desc = RelationGetDescr(rw->dest_rel);
	TupleDesc cdesc = RelationGetDescr(rw->new_crel);
	TupleTableSlot *rowslot = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	TupleTableSlot *batchslot = MakeSingleTupleTableSlot(cdesc, &TTSOpsMinimalTuple);
	TupleTableSlot *first = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	TupleTableSlot *first_batch = MakeSingleTupleTableSlot(cdesc, &TTSOpsMinimalTuple);
	RowDecompressor decompressor =
		build_decompressor(cdesc, desc, rw->stats_crelid, RelationGetRelid(rw->dest_rel));
	RewriteBuffer segment;
	AttrNumber *keys;
	Oid *operators;
	Oid *collations;
	bool *nulls_first;
	int nkeys = compression_get_sort_keys(rw->settings,
										  RelationGetRelid(rw->dest_rel),
										  COMPRESSION_SORT_ORDERBY,
										  &keys,
										  &operators,
										  &collations,
										  &nulls_first);
	bool have_row, have_batch;

	rewrite_buffer_init(&segment, desc, nkeys, keys, operators, collations, nulls_first);
	rewrite_buffer_sort(&rw->rows);
	rewrite_buffer_sort(&rw->batches);
	have_row = rewrite_buffer_get(&rw->rows, rowslot);
	have_batch = rewrite_buffer_get(&rw->batches, batchslot);

	while (have_row || have_batch)
	{
		int cmp;

		CHECK_FOR_INTERRUPTS();

		if (!have_row)
		{
			cmp = 1;
		}
		else if (!have_batch)
		{
			cmp = -1;
		}
		else
		{
			cmp = compare_segments(rw, rowslot, rw->row_segkeys, batchslot, rw->batch_segkeys);
		}

		/* A segment without new rows */
		if (cmp > 0 && !rw->recompress_all)
		{
			ExecCopySlot(first_batch, batchslot);

			do
			{
				copy_batch(rw, batchslot);
				have_batch = rewrite_buffer_get(&rw->batches, batchslot);
			} while (have_batch && compare_segments(rw,
													first_batch,
													rw->batch_segkeys,
													batchslot,
													rw->batch_segkeys) == 0);
			continue;
		}

		/*
		 * Recompress the segment: its existing batches, if any, and its new
		 * rows, if any. The segment is identified by its first row or batch.
		 */
		if (cmp > 0)
		{
			ExecCopySlot(first_batch, batchslot);
		}
		else
		{
			ExecCopySlot(first, rowslot);
		}

		while (have_batch &&
			   (cmp > 0 ?
					compare_segments(rw,
									 first_batch,
									 rw->batch_segkeys,
									 batchslot,
									 rw->batch_segkeys) :
					compare_segments(rw, first, rw->row_segkeys, batchslot, rw->batch_segkeys)) ==
				   0)
		{
			decompress_batch_into(rw, &decompressor, batchslot, &segment);
			have_batch = rewrite_buffer_get(&rw->batches, batchslot);
		}

		while (have_row && cmp <= 0 &&
			   compare_segments(rw, first, rw->row_segkeys, rowslot, rw->row_segkeys) == 0)
		{
			rewrite_buffer_put_slot(&segment, rowslot);
			have_row = rewrite_buffer_get(&rw->rows, rowslot);
		}

		rewrite_buffer_sort(&segment);

		while (rewrite_buffer_get(&segment, first))
		{
			row_compressor_process_ordered_slot(compressor, first, writer);
		}

		rewrite_buffer_reset(&segment);
	}

	row_compressor_finish(compressor, writer);
	rewrite_buffer_end(&segment);
	row_decompressor_close(&decompressor);
	ExecDropSingleTupleTableSlot(rowslot);
	ExecDropSingleTupleTableSlot(batchslot);
	ExecDropSingleTupleTableSlot(first);
	ExecDropSingleTupleTableSlot(first_batch);
}

/*
 * Compress all collected rows into frozen batches and finish the rewrite.
 */
void
hypercore_rewrite_finish(HypercoreRewrite *rw, HypercoreRewriteStats *stats)
{
	RowCompressor compressor;
	BulkWriter writer = {
		.out_rel = rw->new_crel,
		.insert_func = rewrite_insert_frozen,
		.insert_arg = rw,
	};

	/*
	 * The new batches are appended after the batches copied with their
	 * headers. Use a separate rewrite state for them since the earlier ones
	 * are finished.
	 */
	rw->frozen_rws = rewrite_state_begin(rw, rw->new_crel, rw->new_crel);
	row_compressor_init(&compressor,
						rw->settings,
						RelationGetDescr(rw->dest_rel),
						RelationGetDescr(rw->new_crel));
	compress_segments(rw, &compressor, &writer);
	row_compressor_close(&compressor);
	end_heap_rewrite(rw->frozen_rws);
	rw->frozen_rws = NULL;

	rewrite_buffer_end(&rw->rows);
	rewrite_buffer_end(&rw->batches);
	ExecDropSingleTupleTableSlot(rw->sortslot);

	if (stats)
	{
		*stats = rw->stats;
	}

	pfree(rw);
}
