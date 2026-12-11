/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Direct compression of inserted batches.
 *
 * A batch of rows that reaches multi_insert, as COPY makes, is compressed
 * straight into the compressed relation instead of going to the rowstore.
 * The batch is sorted by the segmentby and orderby columns and compressed
 * into one compressed tuple per segment, like compress_chunk() does.
 *
 * Each slot gets the compressed TID of its row, so the caller inserts index
 * entries, fires AFTER ROW triggers and so on as for any other insert. Index
 * AMs with per-row entries, like btree, index each row by its compressed
 * TID, as an index build does. Sparse indexes, which have one entry per
 * segment, add the segment's entry when they get the segment's first row,
 * and ignore the other rows (see sbtree_insert() and zonemap_insert()).
 *
 * Indexes that cannot work this way turn direct compression off: unique and
 * exclusion indexes, which would compare the rows of a segment with each
 * other through a single entry, partial indexes, whose predicate could hold
 * for some rows of a segment but not for its first, and expression indexes.
 */
#include <postgres.h>

#include <access/genam.h>
#include <access/htup_details.h>
#include <access/tableam.h>
#include <catalog/pg_am_d.h>
#include <catalog/pg_index.h>
#include <executor/tuptable.h>
#include <utils/memutils.h>
#include <utils/rel.h>
#include <utils/sortsupport.h>

#include "compression/compression.h"
#include "cross_module_fn.h"
#include "guc.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/direct_compress.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/sbtree.h"
#include "hypercore/zonemap.h"
#include "ts_catalog/array_utils.h"
#include "ts_catalog/compression_settings.h"

typedef struct SortKey
{
	AttrNumber attno;
	SortSupportData ssup;
} SortKey;

typedef struct DirectCompressState
{
	TupleTableSlot **slots;
	int *order; /* Slot indexes in sort order */
	int nkeys;
	SortKey *keys;
	int next; /* Position in order of the first row not yet flushed */
} DirectCompressState;

/*
 * Whether all columns of an index are segmentby columns. Hypercore gives such
 * an index one entry per segment, like a sparse index.
 */
static bool
index_is_segmentby_index(Relation index)
{
	const int2vector *indkey = &index->rd_index->indkey;
	Relation rel = RelationIdGetRelation(index->rd_index->indrelid);
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(rel);
	bool segmentby = indkey->dim1 > 0;

	for (int i = 0; i < indkey->dim1 && segmentby; i++)
	{
		const AttrNumber attno = indkey->values[i];

		segmentby = attno > 0 && hcinfo->columns[AttrNumberGetAttrOffset(attno)].is_segmentby;
	}

	RelationClose(rel);
	return segmentby;
}

/*
 * Whether an index can take the rows of a directly compressed segment.
 * Indexes on segmentby columns only can, if the caller gives them only the
 * first row of each segment.
 */
static bool
index_supports_direct_compress(Relation index, bool segment_indexes_once)
{
	const Form_pg_index indexform = index->rd_index;

	if (indexform->indisunique || indexform->indisexclusion)
	{
		return false;
	}

	if (!heap_attisnull(index->rd_indextuple, Anum_pg_index_indpred, NULL) ||
		!heap_attisnull(index->rd_indextuple, Anum_pg_index_indexprs, NULL))
	{
		return false;
	}

	if (ts_is_sbtree_index(index) || ts_is_zonemap_am(index->rd_rel->relam))
	{
		return true;
	}

	return index->rd_rel->relam == BTREE_AM_OID &&
		   (segment_indexes_once || !index_is_segmentby_index(index));
}

/*
 * Whether an index of a Hypercore relation has one entry per segment, for
 * the first row of the segment: sparse indexes (see sbtree_insert() and
 * zonemap_insert()) and indexes on segmentby columns only.
 */
bool
hypercore_index_is_per_segment(Relation index)
{
	return ts_is_sbtree_index(index) || ts_is_zonemap_am(index->rd_rel->relam) ||
		   index_is_segmentby_index(index);
}

/*
 * Whether a TID is that of a compressed row other than the first of its
 * segment. Indexes with one entry per segment add nothing for such rows.
 */
bool
hypercore_tid_is_inner_segment_row(ItemPointer tid)
{
	ItemPointerData decoded;

	return is_compressed_tid(tid) && hypercore_tid_decode(&decoded, tid) != MinTupleIndex;
}

/*
 * Whether a batch of the given size inserted into the relation should be
 * compressed directly.
 */
bool
hypercore_should_direct_compress(Relation rel, int ntuples, int options)
{
	const bool segment_indexes_once = (options & TS_TABLE_INSERT_SEGMENT_INDEXES_ONCE) != 0;

	if (ts_guc_hypercore_direct_compress_min_rows <= 0 ||
		ntuples < ts_guc_hypercore_direct_compress_min_rows)
	{
		return false;
	}

	List *indexoids = RelationGetIndexList(rel);
	ListCell *lc;
	bool supported = true;

	foreach (lc, indexoids)
	{
		Relation index = index_open(lfirst_oid(lc), AccessShareLock);

		supported = index_supports_direct_compress(index, segment_indexes_once);
		index_close(index, AccessShareLock);

		if (!supported)
		{
			break;
		}
	}

	list_free(indexoids);

	return supported;
}

static int
compare_slots(const void *a, const void *b, void *arg)
{
	const DirectCompressState *state = arg;
	const int ia = *(const int *) a;
	const int ib = *(const int *) b;
	const TupleTableSlot *sa = state->slots[ia];
	const TupleTableSlot *sb = state->slots[ib];

	for (int k = 0; k < state->nkeys; k++)
	{
		const SortKey *key = &state->keys[k];
		const int off = AttrNumberGetAttrOffset(key->attno);
		const int cmp = ApplySortComparator(sa->tts_values[off],
											sa->tts_isnull[off],
											sb->tts_values[off],
											sb->tts_isnull[off],
											(SortSupport) &key->ssup);

		if (cmp != 0)
		{
			return cmp;
		}
	}

	/* Keep the input order of equal rows */
	return (ia > ib) - (ia < ib);
}

static void
prepare_sort_keys(DirectCompressState *state, const CompressionSettings *settings, Oid relid)
{
	const int nsegmentby = ts_array_length(settings->fd.segmentby);
	const int norderby = ts_array_length(settings->fd.orderby);

	state->nkeys = nsegmentby + norderby;
	state->keys = palloc0(sizeof(SortKey) * Max(state->nkeys, 1));

	for (int k = 0; k < state->nkeys; k++)
	{
		SortKey *key = &state->keys[k];
		const char *attname =
			k < nsegmentby ? ts_array_get_element_text(settings->fd.segmentby, k + 1) :
							 ts_array_get_element_text(settings->fd.orderby, k - nsegmentby + 1);
		Oid sortop;
		Oid collation;
		bool nulls_first;

		compress_chunk_populate_sort_info_for_column(settings,
													 relid,
													 attname,
													 &key->attno,
													 &sortop,
													 &collation,
													 &nulls_first);
		key->ssup.ssup_cxt = CurrentMemoryContext;
		key->ssup.ssup_collation = collation;
		key->ssup.ssup_nulls_first = nulls_first;
		PrepareSortSupportFromOrderingOp(sortop, &key->ssup);
	}
}

/*
 * Give the rows of the compressed tuple that a flush inserted their TIDs.
 * The rows are the next ones in sort order, in the order they were
 * appended to the compressed tuple.
 */
static void
direct_compress_on_flush(RowCompressor *compressor, uint64 ntuples)
{
	DirectCompressState *state = compressor->on_flush_arg;

	for (uint64 i = 0; i < ntuples; i++)
	{
		TupleTableSlot *slot = state->slots[state->order[state->next + i]];

		hypercore_tid_encode(&slot->tts_tid, &compressor->flushed_tid, i + 1);
	}

	state->next += ntuples;
}

/*
 * Compress a batch of rows into the compressed relation of a Hypercore
 * relation, and set the TID of each slot to the compressed TID of its row.
 */
void
hypercore_direct_compress(Relation rel, TupleTableSlot **slots, int ntuples, CommandId cid,
						  int options)
{
	MemoryContext mcxt = AllocSetContextCreate(CurrentMemoryContext,
											   "Hypercore direct compression",
											   ALLOCSET_DEFAULT_SIZES);
	MemoryContext oldmcxt = MemoryContextSwitchTo(mcxt);

	/*
	 * A new chunk gets its compressed relation and compression settings
	 * when its Hypercore information is first needed, so make sure that has
	 * happened.
	 */
	RelationGetHypercoreInfo(rel);

	CompressionSettings *settings = ts_compression_settings_get(RelationGetRelid(rel));

	Ensure(settings != NULL && OidIsValid(settings->fd.compress_relid),
		   "columnstore settings not found for \"%s\"",
		   RelationGetRelationName(rel));

	DirectCompressState state = {
		.slots = slots,
		.order = palloc(sizeof(int) * ntuples),
	};

	for (int i = 0; i < ntuples; i++)
	{
		slot_getallattrs(slots[i]);
		state.order[i] = i;
	}

	prepare_sort_keys(&state, settings, RelationGetRelid(rel));
	qsort_arg(state.order, ntuples, sizeof(int), compare_slots, &state);

	Relation crel = table_open(settings->fd.compress_relid, RowExclusiveLock);
	RowCompressor compressor;
	BulkWriter writer = bulk_writer_build(crel, options);

	writer.mycid = cid;
	row_compressor_init(&compressor, settings, RelationGetDescr(rel), RelationGetDescr(crel));
	compressor.on_flush = direct_compress_on_flush;
	compressor.on_flush_arg = &state;

	for (int i = 0; i < ntuples; i++)
	{
		row_compressor_process_ordered_slot(&compressor, slots[state.order[i]], &writer);
	}

	row_compressor_finish(&compressor, &writer);
	Assert(state.next == ntuples);

	row_compressor_close(&compressor);
	bulk_writer_close(&writer);
	table_close(crel, NoLock);

	for (int i = 0; i < ntuples; i++)
	{
		slots[i]->tts_tableOid = RelationGetRelid(rel);
	}

	MemoryContextSwitchTo(oldmcxt);
	MemoryContextDelete(mcxt);
}
