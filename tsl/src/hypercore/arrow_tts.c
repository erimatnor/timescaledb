/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/attnum.h>
#include <access/htup_details.h>
#include <access/tupdesc.h>
#include <catalog/pg_attribute.h>
#include <executor/execdebug.h>
#include <executor/tuptable.h>
#include <math.h>
#include <storage/itemptr.h>
#include <utils/datum.h>
#include <utils/lsyscache.h>
#include <utils/sortsupport.h>
#include <utils/typcache.h>

#include "compat/compat.h"
#include "guc.h"

#include "arrow_array.h"
#include "arrow_cache.h"
#include "arrow_tts.h"
#include "compression/algorithms/array.h"
#include "compression/compression.h"
#include "hypercore_handler.h"
#include "utils/palloc.h"

Datum
tsl_is_compressed_tid(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(is_compressed_tid((ItemPointer) PG_GETARG_POINTER(0)));
}

/*
 * Release the pin on the cache entry of the slot's current tuple.
 */
static inline void
arrow_slot_release_cache_entry(ArrowTupleTableSlot *aslot)
{
	if (aslot->arrow_cache_entry != NULL)
	{
		arrow_column_cache_unpin_entry(aslot->arrow_cache_entry);
		aslot->arrow_cache_entry = NULL;
	}

	/* The readers read the entry or the compressed tuple of the slot */
	if (aslot->readers_set)
	{
		memset(aslot->readers,
			   0,
			   sizeof(ArrowAttrReader) * aslot->base.base.tts_tupleDescriptor->natts);
		aslot->readers_set = false;
	}
}

/*
 * The init function is called by:
 *
 * - MakeTupletableslot()
 *
 */
static void
tts_arrow_init(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	aslot->arrow_cache_entry = NULL;
	aslot->acache = &aslot->arrow_cache;
	aslot->single_pass = false;
	aslot->segment = NULL;
	aslot->point_read_key = 0;
	aslot->point_read_count = 0;
	aslot->segmentby_attrs = NULL;
	aslot->tuple_index = InvalidTupleIndex;
	aslot->total_row_count = 0;
	aslot->segment_stored = false;
	aslot->segment_key = 0;
	aslot->tid_block = InvalidBlockNumber;
	aslot->tid_row_bits = 0;
	aslot->referenced_attrs = NULL;
	aslot->referenced_attoffs = NULL;
	aslot->num_referenced_attoffs = 0;
	aslot->arrow_qual_result = NULL;
	aslot->visible_rows = NULL;
	aslot->hcinfo = NULL;

	/*
	 * Set up the child slot for non-compressed tuples, which have the same
	 * tuple descriptor as the slot. The storage backend sets up what it
	 * needs for compressed segments.
	 */
	MemoryContext oldmcxt = MemoryContextSwitchTo(slot->tts_mcxt);
	aslot->noncompressed_slot =
		MakeSingleTupleTableSlot(slot->tts_tupleDescriptor, &TTSOpsBufferHeapTuple);
	aslot->valid_attrs = palloc0(sizeof(bool) * slot->tts_tupleDescriptor->natts);
	aslot->valid_attrs_set = false;
	aslot->segmentby_attrs = palloc0(sizeof(bool) * slot->tts_tupleDescriptor->natts);
	aslot->readers = palloc0(sizeof(ArrowAttrReader) * slot->tts_tupleDescriptor->natts);
	aslot->readers_set = false;
	/* Note that aslot->referenced_attrs is initialized on demand, and not
	 * here, because NULL is a valid state for referenced_attrs. */
	MemoryContextSwitchTo(oldmcxt);
	ItemPointerSetInvalid(&slot->tts_tid);

	arrow_column_cache_init(&aslot->arrow_cache, slot->tts_mcxt);

	aslot->storage_ops = &ArrowSlotHeapPairStorage;
	aslot->storage = NULL;
	aslot->storage_ops->init(aslot);

	Assert(TTS_EMPTY(slot));
	Assert(TTS_EMPTY(aslot->noncompressed_slot));

	/* Memory context reset every new segment. Used to store, e.g., vectorized
	 * filters. Created on first use (see
	 * arrow_slot_per_segment_memory_context()). */
	aslot->per_segment_mcxt = NULL;
}

/*
 * The release function is called by:
 *
 * - ExecDropsingletupletableslot()
 * - ExecResetTupleTable()
 *
 * Should only release resources not known and released by these functions.
 */
static void
tts_arrow_release(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	arrow_slot_release_cache_entry(aslot);

	if (aslot->acache != &aslot->arrow_cache)
	{
		arrow_column_cache_unref(aslot->acache);
		aslot->acache = &aslot->arrow_cache;
	}

	/* The backend's state can be in the memory of the slot's own cache */
	aslot->storage_ops->release(aslot);
	/* The segment is in the memory of the slot's own cache */
	aslot->segment = NULL;
	arrow_column_cache_release(&aslot->arrow_cache);

	ExecDropSingleTupleTableSlot(aslot->noncompressed_slot);
	aslot->noncompressed_slot = NULL;
}

/*
 * Set the storage backend of the slot. A table access method calls this
 * before storing a segment, so that the scan node that made the slot need
 * not know where the relation keeps its segments.
 *
 * Changing the backend clears the slot and empties its own arrow cache.
 */
void
arrow_slot_set_storage(TupleTableSlot *slot, const ArrowSlotStorageOps *ops)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));

	if (likely(aslot->storage_ops == ops))
	{
		return;
	}

	const int natts = slot->tts_tupleDescriptor->natts;
	bool *referenced_attrs = NULL;
	int16 *referenced_attoffs = NULL;
	Bitmapset *index_attrs = bms_copy(aslot->index_attrs);

	ExecClearTuple(slot);
	arrow_slot_release_cache_entry(aslot);

	/* The referenced attributes are in the memory of the slot's own cache */
	if (aslot->referenced_attrs != NULL)
	{
		referenced_attrs = palloc(sizeof(bool) * natts);
		referenced_attoffs = palloc(sizeof(int16) * natts);
		memcpy(referenced_attrs, aslot->referenced_attrs, sizeof(bool) * natts);
		memcpy(referenced_attoffs, aslot->referenced_attoffs, sizeof(int16) * natts);
	}

	/* The backend's state can be in the memory of the slot's own cache */
	aslot->storage_ops->release(aslot);
	aslot->segment = NULL;
	arrow_column_cache_release(&aslot->arrow_cache);
	arrow_column_cache_init(&aslot->arrow_cache, slot->tts_mcxt);
	memset(aslot->segmentby_attrs, 0, sizeof(bool) * natts);
	aslot->segment_key = 0;

	MemoryContext oldmcxt = MemoryContextSwitchTo(aslot->arrow_cache.mcxt);
	aslot->index_attrs = bms_copy(index_attrs);

	if (referenced_attrs != NULL)
	{
		aslot->referenced_attrs = palloc(sizeof(bool) * natts);
		aslot->referenced_attoffs = palloc(sizeof(int16) * natts);
		memcpy(aslot->referenced_attrs, referenced_attrs, sizeof(bool) * natts);
		memcpy(aslot->referenced_attoffs, referenced_attoffs, sizeof(int16) * natts);
		pfree(referenced_attrs);
		pfree(referenced_attoffs);
	}

	MemoryContextSwitchTo(oldmcxt);
	bms_free(index_attrs);

	aslot->storage_ops = ops;
	aslot->storage = NULL;
	ops->init(aslot);
}

/*
 * Clear only parent, but not child slots.
 */
static void
clear_arrow_parent(TupleTableSlot *slot)
{
	Assert(TTS_IS_ARROWTUPLE(slot));

	slot->tts_nvalid = 0;
	slot->tts_flags |= TTS_FLAG_EMPTY;
	ItemPointerSetInvalid(&slot->tts_tid);
}

/*
 * Called by ExecClearTuple().
 *
 * Note that ExecClearTuple() doesn't do any work itself, so need to handle
 * all the clearing of the base slot implementation.
 */
static void
tts_arrow_clear(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	/* Clear the segment and the non-compressed tuple */
	aslot->storage_ops->clear(aslot);
	aslot->segment_stored = false;
	ExecClearTuple(aslot->noncompressed_slot);

	/* Clear parent */
	clear_arrow_parent(slot);

	/* Clear arrow slot fields */
	memset(aslot->valid_attrs, 0, sizeof(bool) * slot->tts_tupleDescriptor->natts);
	aslot->valid_attrs_set = false;
	arrow_slot_release_cache_entry(aslot);
	aslot->arrow_qual_result = NULL;
	aslot->visible_rows = NULL;
	if (aslot->per_segment_mcxt != NULL)
	{
		MemoryContextReset(aslot->per_segment_mcxt);
	}
}

/*
 * Mark the slot as storing a tuple, with the given row of a segment as its
 * current row.
 */
static inline void
arrow_slot_store_common(TupleTableSlot *slot, uint32 tuple_index)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	slot->tts_flags &= ~TTS_FLAG_EMPTY;
	slot->tts_nvalid = 0;
	aslot->tuple_index = tuple_index;
	arrow_slot_release_cache_entry(aslot);
	/* Clear valid attributes */
	if (aslot->valid_attrs_set)
	{
		memset(aslot->valid_attrs, 0, sizeof(bool) * slot->tts_tupleDescriptor->natts);
		aslot->valid_attrs_set = false;
	}
	if (aslot->per_segment_mcxt != NULL)
	{
		MemoryContextReset(aslot->per_segment_mcxt);
	}
}

/*
 * Mark the slot as storing the non-compressed tuple that its non-compressed
 * child slot holds.
 */
TupleTableSlot *
arrow_slot_store_noncompressed(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	Assert(OidIsValid(slot->tts_tableOid));

	if (unlikely(TTS_EMPTY(aslot->noncompressed_slot)))
	{
		elog(ERROR, "trying to store an empty tuple in an arrow slot");
	}

	clear_arrow_parent(slot);
	ItemPointerCopy(&aslot->noncompressed_slot->tts_tid, &slot->tts_tid);

	/* Stored a non-compressed tuple so forget any segment */
	aslot->storage_ops->clear(aslot);
	aslot->segment_stored = false;

	/*
	 * A non-compressed tuple is a "batch of one" that has not been
	 * through any vectorized filtering, so clear any qual result bitmap
	 * left over from a previously stored compressed batch.
	 */
	aslot->arrow_qual_result = NULL;
	aslot->visible_rows = NULL;

	/* Total row count is always 1 for a regular (non-compressed) tuple */
	aslot->total_row_count = 1;

	arrow_slot_store_common(slot, InvalidTupleIndex);
	Assert(!TTS_EMPTY(slot));

	return slot;
}

/*
 * Mark the slot as storing a compressed segment that its storage backend
 * holds, with the row at the given index as its current row.
 *
 * The key identifies the segment in the arrow cache, and the TID layout
 * gives the TIDs of its rows (see ArrowTupleTableSlot). Storing the segment
 * that the slot already holds keeps what the slot has computed for the
 * segment, such as the result of vectorized filters.
 *
 * A tuple index of MaxTupleIndex means the index of the "last" row of the
 * segment, which is typically used for backward scanning.
 */
TupleTableSlot *
arrow_slot_store_segment(TupleTableSlot *slot, uint64 segment_key, BlockNumber tid_block,
						 uint8 tid_row_bits, uint32 nrows, uint32 tuple_index)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const bool same_segment = aslot->segment_stored && ItemPointerIsValid(&slot->tts_tid) &&
							  aslot->segment_key == segment_key;

	Assert(TTS_IS_ARROWTUPLE(slot));
	Assert(OidIsValid(slot->tts_tableOid));
	Assert(tuple_index != InvalidTupleIndex);
	Assert(nrows > 0 && nrows < MaxTupleIndex);

	if (!same_segment)
	{
		clear_arrow_parent(slot);
	}

	/* Stored a compressed tuple so clear the non-compressed slot */
	if (!TTS_EMPTY(aslot->noncompressed_slot))
	{
		ExecClearTuple(aslot->noncompressed_slot);
	}

	aslot->segment_stored = true;
	aslot->segment_key = segment_key;
	aslot->tid_block = tid_block;
	aslot->tid_row_bits = tid_row_bits;
	aslot->total_row_count = nrows;

	/*
	 * The filter result belongs to the segment, so a new segment starts
	 * without one, also when no vectorized filters set it. Rows that are
	 * not visible are filtered from the start.
	 */
	if (!same_segment)
	{
		aslot->visible_rows = aslot->storage_ops->visible_rows(aslot);
		aslot->arrow_qual_result = aslot->visible_rows;
	}

	/* MaxTupleIndex typically used for backwards scans, so store the index
	 * pointing to the last value */
	if (tuple_index == MaxTupleIndex)
	{
		tuple_index = aslot->total_row_count;
	}

	arrow_slot_store_common(slot, tuple_index);
	arrow_slot_set_row_tid(aslot);
	Assert(!TTS_EMPTY(slot));

	return slot;
}

static void
copy_slot_values(const TupleTableSlot *from, TupleTableSlot *to, int natts)
{
	Assert(!TTS_EMPTY(from));

	for (int i = 0; i < natts; i++)
	{
		to->tts_values[i] = from->tts_values[i];
		to->tts_isnull[i] = from->tts_isnull[i];
	}

	to->tts_flags &= ~TTS_FLAG_EMPTY;
	to->tts_nvalid = natts;
}

/*
 * Materialize an Arrow slot.
 *
 * The data to materialize can be stored in the parent, the non-compressed
 * child slot or the storage backend, i.e., there are three cases:
 *
 * 1. Values stored in parent tts_values[]
 * 2. Values stored in non-compressed child slot
 * 3. A compressed segment held by the storage backend
 *
 * If the slot holds neither a non-compressed tuple nor a segment, any data
 * must be stored in the parent. This can happen if the slot is used to store
 * transient data, e.g., in an agg node. In that case, the slot is used more
 * as a VirtualTupleTableSlot.
 *
 * In all cases above, keep the invariant that data is never materialized in
 * the parent. So, if the source data is in the parent's tts_values[] array,
 * first copy it to the non-compressed child slot and materialize it there
 * instead.
 */
static void
tts_arrow_materialize(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(!TTS_EMPTY(slot));

	if (aslot->segment_stored)
	{
		aslot->storage_ops->materialize(aslot);
	}
	else
	{
		/* Check if the source data is in the parent tts_values[]. Copy it
		 * from the parent to the non-compressed child and materialize it
		 * there. */
		if (TTS_EMPTY(aslot->noncompressed_slot))
		{
			copy_slot_values(slot, aslot->noncompressed_slot, slot->tts_nvalid);
		}

		ExecMaterializeSlot(aslot->noncompressed_slot);
	}

	/* The data is now materialized in a child, so need to refetch it from
	 * there into the parent tts_values[] via getsomeattrs() */
	slot->tts_nvalid = 0;
}

/*
 * Set the value of an attribute from the arrow array of its column, which
 * is decoded for at least its first nrows rows. The slot's row is enough
 * to get the value, but a caller that wants the whole array can ask for
 * more.
 */
static pg_attribute_always_inline ArrowArray *
set_attr_value(TupleTableSlot *slot, const int16 attoff, uint32 nrows)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	ArrowArray *arrow_array = NULL;

	TS_DEBUG_LOG("attnum: %d, valid: %s, segmentby: %s",
				 AttrOffsetGetAttrNumber(attoff),
				 aslot->valid_attrs[attoff] ? "yes" : "no",
				 aslot->segmentby_attrs[attoff] ? "yes" : "no");

	Assert(aslot->segment_stored);

	if (aslot->segmentby_attrs[attoff])
	{
		/* Segment-by column. Value is not compressed so get it from the
		 * storage backend. */
		slot->tts_values[attoff] =
			aslot->storage_ops->segmentby_value(aslot, attoff, &slot->tts_isnull[attoff]);

		/* The value is the same for all rows of the segment */
		ArrowAttrReader *reader = &aslot->readers[attoff];

		reader->constvalue = slot->tts_values[attoff];
		reader->constisnull = slot->tts_isnull[attoff];
		reader->typlen = 0;
		reader->nrows = aslot->total_row_count;
		aslot->readers_set = true;
	}
	else
	{
		const AttrNumber attnum = AttrOffsetGetAttrNumber(attoff);
		ArrowArray **arrow_arrays = arrow_column_cache_read_rows(aslot, attnum, nrows);

		arrow_array = arrow_arrays[attoff];

		if (arrow_array == NULL)
		{
			/* Since the column is not the segment-by column, and there is no
			 * decompressed data, the column must be NULL. Use the default
			 * value. */
			slot->tts_values[attoff] =
				getmissingattr(slot->tts_tupleDescriptor, attnum, &slot->tts_isnull[attoff]);
		}
		else
		{
			/* Value is compressed, so get it from the decompressed arrow array. */
			const Form_pg_attribute attr = TupleDescAttr(slot->tts_tupleDescriptor, attoff);
			const Oid typid = attr->atttypid;
			const int16 typlen = attr->attlen;
			const NullableDatum datum =
				arrow_get_datum(arrow_arrays[attoff], typid, typlen, aslot->tuple_index - 1);
			slot->tts_values[attoff] = datum.value;
			slot->tts_isnull[attoff] = datum.isnull;

			/* Set up a reader for the next rows of fixed-width by-value
			 * columns. Booleans are stored as bitmaps. */
			if (attr->attbyval && typid != BOOLOID && arrow_array->dictionary == NULL &&
				(typlen == 1 || typlen == 2 || typlen == 4 || typlen == 8))
			{
				ArrowAttrReader *reader = &aslot->readers[attoff];

				reader->validity = arrow_array->buffers[0];
				reader->values = arrow_array->buffers[1];
				reader->typlen = typlen;
				reader->nrows =
					arrow_column_cache_entry_decoded_rows(aslot->arrow_cache_entry, attnum);
				aslot->readers_set = true;
			}
		}
	}

	aslot->valid_attrs[attoff] = true;
	aslot->valid_attrs_set = true;

	return arrow_array;
}

/*
 * Check if an attribute is actually used.
 *
 * If an attribute is not used in a query, it is not necessary to do the work
 * to materialize it or detoast it into the tts_values Datum array.
 *
 * The decision is based on referenced attributes which is set by inspecting
 * the query plan. If not set, all attributes are assumed necessary.
 *
 * Note that dropped attributes aren't excluded. When PostgreSQL evaluates
 * some expressions that have no referenced attributes (e.g., count(*)), it
 * expects dropped attributes to be set in the slot's tts_values Datum array.
 */
static inline bool
is_used_attr(const TupleTableSlot *slot, const int16 attoff)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;
	return aslot->referenced_attrs == NULL || aslot->referenced_attrs[attoff];
}

typedef struct PointReadArg
{
	ArrowTupleTableSlot *aslot;
	int16 attoff;
} PointReadArg;

static bool
point_read_bytes(void *arg, uint32 offset, uint32 len, char *dst)
{
	PointReadArg *pr = arg;

	return pr->aslot->storage_ops->compressed_value_read(pr->aslot, pr->attoff, offset, len, dst);
}

/*
 * Read a variable-length attribute of the slot's compressed row without
 * decompressing the column of the whole segment.
 *
 * An index scan that fetches a few rows from a segment of large values, such
 * as vectors, would otherwise read and decode every value of the segment for
 * each of them. A scan that reads many rows of a segment is better off with
 * the decompressed column, so the slot reads at most
 * hypercore_point_read_rows rows of a segment this way.
 */
static bool
arrow_slot_point_read(TupleTableSlot *slot, const int16 attoff)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	if (ts_guc_hypercore_point_read_rows == 0 ||
		aslot->storage_ops->compressed_value_read == NULL || aslot->segmentby_attrs[attoff] ||
		TupleDescAttr(slot->tts_tupleDescriptor, attoff)->attlen != -1)
	{
		return false;
	}

	if (aslot->arrow_cache_entry != NULL &&
		arrow_column_cache_entry_decoded_rows(aslot->arrow_cache_entry,
											  AttrOffsetGetAttrNumber(attoff)) >=
			aslot->tuple_index)
	{
		return false;
	}

	if (aslot->point_read_key != aslot->segment_key)
	{
		aslot->point_read_key = aslot->segment_key;
		aslot->point_read_count = 0;
	}

	if (aslot->point_read_count >= ts_guc_hypercore_point_read_rows)
	{
		return false;
	}

	const uint32 total = aslot->storage_ops->compressed_value_size(aslot, attoff);

	if (total == 0)
	{
		return false;
	}

	PointReadArg arg = { .aslot = aslot, .attoff = attoff };
	MemoryContext oldmcxt = MemoryContextSwitchTo(arrow_slot_per_segment_memory_context(slot));
	const bool found = tsl_array_compressed_fetch_row(point_read_bytes,
													  &arg,
													  total,
													  aslot->tuple_index - 1,
													  &slot->tts_values[attoff],
													  &slot->tts_isnull[attoff]);
	MemoryContextSwitchTo(oldmcxt);

	if (found)
	{
		aslot->point_read_count++;
		aslot->valid_attrs[attoff] = true;
		aslot->valid_attrs_set = true;
	}

	return found;
}

/*
 * Set the value of an attribute of the slot's compressed row, through the
 * attribute's reader if it can read the row.
 */
static pg_attribute_always_inline void
get_attr_value(TupleTableSlot *slot, const int16 attoff)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const ArrowAttrReader *reader = &aslot->readers[attoff];
	const uint32 index = aslot->tuple_index - 1;

	if (arrow_attr_reader_read(reader, index, &slot->tts_values[attoff], &slot->tts_isnull[attoff]))
	{
		aslot->valid_attrs[attoff] = true;
		aslot->valid_attrs_set = true;
	}
	else if (!arrow_slot_point_read(slot, attoff))
	{
		set_attr_value(slot, attoff, aslot->tuple_index);
	}
}

static void
tts_arrow_getsomeattrs(TupleTableSlot *slot, int natts)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Ensure((natts >= 1), "invalid number of attributes requested");

	/* According to the TupleTableSlot API, getsomeattrs() can be called with
	 * a natts higher than the available attributes, in which case tts_nvalid
	 * should be set to the number of returned columns */
	if (natts > slot->tts_tupleDescriptor->natts)
	{
		natts = slot->tts_tupleDescriptor->natts;
	}

	/* Check if attributes are already retrieved */
	if (natts <= slot->tts_nvalid)
	{
		return;
	}

	if (aslot->tuple_index == InvalidTupleIndex)
	{
		slot_getsomeattrs(aslot->noncompressed_slot, natts);

		/* The slot holds a non-compressed tuple, so just copy over the
		 * values from the child. */
		copy_slot_values(aslot->noncompressed_slot, slot, natts);
		return;
	}

	/* Build the non-compressed tuple values array from the cached data. */
	if (aslot->referenced_attoffs != NULL)
	{
		/* Visit only the referenced attributes */
		for (int i = 0; i < aslot->num_referenced_attoffs; i++)
		{
			const int16 attoff = aslot->referenced_attoffs[i];

			if (attoff >= natts)
			{
				break;
			}

			if (attoff >= slot->tts_nvalid && !aslot->valid_attrs[attoff])
			{
				get_attr_value(slot, attoff);
			}
		}
	}
	else
	{
		for (int attoff = slot->tts_nvalid; attoff < natts; attoff++)
		{
			if (!aslot->valid_attrs[attoff])
			{
				get_attr_value(slot, attoff);
			}
		}
	}

	slot->tts_nvalid = natts;
}

/*
 * Evaluate a qual that only references segmentby columns.
 *
 * Evaluating the qual deforms the slot up to the last attribute that it
 * references, which would decompress all the compressed columns before it
 * for the current row. Instead, set only the segmentby attributes, with
 * placeholders for the others, which the qual never reads. The placeholders
 * are not marked valid, so a later read of those attributes sets them
 * properly.
 */
bool
arrow_slot_exec_segmentby_qual(TupleTableSlot *slot, ExprState *qual, ExprContext *econtext)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const int natts = slot->tts_tupleDescriptor->natts;
	const int nvalid = slot->tts_nvalid;
	bool result;

	Assert(TTS_IS_ARROWTUPLE(slot));

	if (aslot->tuple_index == InvalidTupleIndex)
	{
		return ExecQual(qual, econtext);
	}

	for (int attoff = nvalid; attoff < natts; attoff++)
	{
		if (aslot->valid_attrs[attoff])
		{
			continue;
		}

		if (aslot->segmentby_attrs[attoff])
		{
			set_attr_value(slot, attoff, 1);
		}
		else
		{
			slot->tts_values[attoff] = (Datum) 0;
			slot->tts_isnull[attoff] = true;
		}
	}

	slot->tts_nvalid = natts;
	result = ExecQual(qual, econtext);
	slot->tts_nvalid = nvalid;

	return result;
}

/*
 * Fetch a system attribute of the slot's current tuple.
 */
static Datum
tts_arrow_getsysattr(TupleTableSlot *slot, int attnum, bool *isnull)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(!TTS_EMPTY(slot));

	/* System attributes are always negative. A compressed segment has the
	 * system attributes of the storage that holds it. */
	Assert(attnum < 0);

	if (aslot->segment_stored)
	{
		return aslot->storage_ops->getsysattr(aslot, attnum, isnull);
	}

	return aslot->noncompressed_slot->tts_ops->getsysattr(aslot->noncompressed_slot,
														  attnum,
														  isnull);
}

/*
 * Copy a slot tuple to an arrow slot.
 *
 * Note that the source slot could be another arrow slot or another slot
 * implementation altogether (e.g., virtual).
 *
 * If the source slot is also an arrow slot, copy its non-compressed tuple,
 * or let the storage backend copy its segment, and copy the parent state.
 *
 * If the source slot is not an arrow slot, then copy the source slot directly
 * into the non-compressed child slot and update the parent slot metadata.
 */
static void
tts_arrow_copyslot(TupleTableSlot *dstslot, TupleTableSlot *srcslot)
{
	ArrowTupleTableSlot *asrcslot = (ArrowTupleTableSlot *) srcslot;
	ArrowTupleTableSlot *adstslot = (ArrowTupleTableSlot *) dstslot;

	Assert(TTS_IS_ARROWTUPLE(dstslot));

	/*
	 * If the source and destination slots have the same implementation and
	 * the source holds neither a non-compressed tuple nor a segment, this is
	 * used as a virtual tuple and we just forward the call to the virtual
	 * method and let it deal with the copy. This can be the case for COPY
	 * FROM since it creates a slot with the type of the table being copied
	 * to and uses ExecStoreVirtualTuple to store the tuple data from the
	 * file.
	 */
	if (dstslot->tts_ops == srcslot->tts_ops && TTS_EMPTY(asrcslot->noncompressed_slot) &&
		!asrcslot->segment_stored)
	{
		Assert(!TTS_EMPTY(srcslot));
		TTSOpsVirtual.copyslot(dstslot, srcslot);
		return;
	}

	ExecClearTuple(dstslot);

	/* Check if copying from another slot implementation. */
	if (dstslot->tts_ops != srcslot->tts_ops)
	{
		/* If we are copying from another slot implementation to arrow slot,
		   we always copy the data into the non-compressed slot. */
		ExecCopySlot(adstslot->noncompressed_slot, srcslot);
		adstslot->tuple_index = InvalidTupleIndex;
	}
	else if (!TTS_EMPTY(asrcslot->noncompressed_slot))
	{
		/* The source slot is also an arrow slot. */

		/* NOTE: in practice, there might not be a case for copying one arrow
		 * slot to another, so should consider just throwing en error. */
		ExecCopySlot(adstslot->noncompressed_slot, asrcslot->noncompressed_slot);
		adstslot->tuple_index = asrcslot->tuple_index;
		ItemPointerCopy(&srcslot->tts_tid, &dstslot->tts_tid);
	}
	else
	{
		/*
		 * Since the lifetime of the new slot might be different from the
		 * lifetime of the old slot, the new slot will have its own empty
		 * arrow cache. This might be less efficient than sharing the cache
		 * since the new slot copy might have to decompress again, but this
		 * can be optimized further when necessary.
		 */
		Assert(asrcslot->segment_stored);
		Assert(adstslot->storage_ops == asrcslot->storage_ops);
		adstslot->storage_ops->copy_segment(adstslot, asrcslot);
		adstslot->segment_stored = true;
		adstslot->segment_key = asrcslot->segment_key;
		adstslot->tid_block = asrcslot->tid_block;
		adstslot->tid_row_bits = asrcslot->tid_row_bits;
		adstslot->total_row_count = asrcslot->total_row_count;
		adstslot->visible_rows = adstslot->storage_ops->visible_rows(adstslot);
		adstslot->tuple_index = asrcslot->tuple_index;
		ItemPointerCopy(&srcslot->tts_tid, &dstslot->tts_tid);
	}

	dstslot->tts_flags &= ~TTS_FLAG_EMPTY;
	dstslot->tts_nvalid = 0;
}

/*
 * Produce a HeapTuple copy from the slot Datum values.
 *
 * Exploit the non-compressed child slot to achieve this functionality since
 * it has the "right" tuple descriptor and will produce the correct tuple.
 */
static HeapTuple
tts_arrow_copy_heap_tuple(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	HeapTuple tuple;

	Assert(!TTS_EMPTY(slot));

	if (aslot->segment_stored)
	{
		/* Make sure the child slot has the parent's datums or otherwise it won't
		 * have any data to produce the tuple from */
		ExecClearTuple(aslot->noncompressed_slot);
		slot_getallattrs(slot);
		copy_slot_values(slot, aslot->noncompressed_slot, slot->tts_tupleDescriptor->natts);
	}

	/* If the non-compressed slot is empty, we are being called as if we are a
	 * virtual TTS (from function `copyfrom` in src/copy.c), so in this case
	 * we should copy the heap tuple from the "root" slot, which is
	 * virtual.
	 *
	 * We already know that the "root" slot is not empty when this function is
	 * being called.
	 *
	 * This does an extra memcpy() of the tts_values and tts_isnull, so might
	 * be possible to optimize away.
	 */
	if (TTS_EMPTY(aslot->noncompressed_slot))
	{
		copy_slot_values(slot, aslot->noncompressed_slot, slot->tts_tupleDescriptor->natts);
	}

	/* Since this tuple is generated from a baserel, there are cases when PG
	 * code expects the TID (t_self) to be set (e.g., during ANALYZE). But
	 * this doesn't happen if the tuple is formed from values similar to a
	 * virtual tuple. Therefore, explicitly set t_self here to mimic a buffer
	 * heap tuple. */
	tuple = ExecCopySlotHeapTuple(aslot->noncompressed_slot);
	ItemPointerCopy(&slot->tts_tid, &tuple->t_self);

	if (aslot->segment_stored)
	{
		/* Copy visibility information from the segment */
		aslot->storage_ops->copy_visibility(aslot, tuple);

		/* Clean up the "borrowed" non-compressed slot */
		ExecClearTuple(aslot->noncompressed_slot);
	}

	return tuple;
}

#if PG17_GE
static bool
tts_arrow_is_current_xact_tuple(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	Assert(!TTS_EMPTY(slot));

	if (aslot->segment_stored)
	{
		return aslot->storage_ops->is_current_xact_tuple(aslot);
	}

	return aslot->noncompressed_slot->tts_ops->is_current_xact_tuple(aslot->noncompressed_slot);
}
#endif

/*
 * Produce a Minimal tuple copy from the slot Datum values.
 *
 * Exploit the non-compressed child slot to achieve this functionality since
 * it has the "right" tuple descriptor and will produce the correct tuple.
 */
static MinimalTuple
tts_arrow_copy_minimal_tuple(TupleTableSlot *slot
#if PG18_GE
							 ,
							 Size extra
#endif
)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	MinimalTuple tuple;

	Assert(!TTS_EMPTY(slot));
	/* Make sure the child slot has the parent's datums or otherwise it won't
	 * have any data to produce the tuple from */
	slot_getallattrs(slot);
	copy_slot_values(slot, aslot->noncompressed_slot, slot->tts_tupleDescriptor->natts);
#if PG18_GE
	/* The caller stores data in the extra bytes before the tuple */
	tuple = ExecCopySlotMinimalTupleExtra(aslot->noncompressed_slot, extra);
#else
	tuple = ExecCopySlotMinimalTuple(aslot->noncompressed_slot);
#endif

	/* Clean up if the non-compressed slot was "borrowed" */
	if (aslot->segment_stored)
	{
		ExecClearTuple(aslot->noncompressed_slot);
	}

	return tuple;
}

/*
 * Compute min/max over an arrow array of variable-length values with the
 * type's ordering under a collation. The results are copies, since the
 * values that arrow_get_datum() returns for text share a buffer.
 */
static bool
arrow_column_minmax_varlen(const ArrowArray *arr, Oid typid, Oid collation, Datum *minval,
						   Datum *maxval)
{
	const TypeCacheEntry *tce = lookup_type_cache(typid, TYPECACHE_LT_OPR);
	SortSupportData ssup = {
		.ssup_cxt = CurrentMemoryContext,
		.ssup_collation = collation,
	};
	bool found = false;

	if (!OidIsValid(tce->lt_opr))
	{
		elog(ERROR, "no ordering operator for type %s", format_type_be(typid));
	}

	PrepareSortSupportFromOrderingOp(tce->lt_opr, &ssup);

	for (int i = 0; i < arr->length; i++)
	{
		const NullableDatum datum = arrow_get_datum(arr, typid, -1, i);

		if (datum.isnull)
		{
			continue;
		}

		if (!found)
		{
			*minval = datumCopy(datum.value, false, -1);
			*maxval = datumCopy(datum.value, false, -1);
			found = true;
		}
		else if (ApplySortComparator(datum.value, false, *minval, false, &ssup) < 0)
		{
			pfree(DatumGetPointer(*minval));
			*minval = datumCopy(datum.value, false, -1);
		}
		else if (ApplySortComparator(datum.value, false, *maxval, false, &ssup) > 0)
		{
			pfree(DatumGetPointer(*maxval));
			*maxval = datumCopy(datum.value, false, -1);
		}
	}

	return found;
}

/*
 * Compute min/max over an arrow array of batch values. Returns allnull=true
 * if the array has no non-NULL values. The collation orders values of
 * collatable types.
 *
 * The per-type loops are deliberately simple so the compiler can
 * auto-vectorize them. NaN follows PostgreSQL semantics: it is greater than
 * any non-NaN value.
 */
void
arrow_column_minmax(const ArrowArray *arr, Oid typid, Oid collation, Datum *minval, Datum *maxval,
					bool *allnull)
{
	const uint64 *validity = (const uint64 *) arr->buffers[0];
	const int n = arr->length;
	const int16 typlen = get_typlen(typid);
	bool found = false;
	Datum minv = 0, maxv = 0;

#define ARROW_MINMAX_LOOP(CTYPE, GETDATUM, IS_FLOAT)                                               \
	do                                                                                             \
	{                                                                                              \
		CTYPE mn = 0, mx = 0;                                                                      \
		bool has_nan = false;                                                                      \
		for (int i = 0; i < n; i++)                                                                \
		{                                                                                          \
			if (!arrow_row_is_valid(validity, i))                                                  \
				continue;                                                                          \
			const CTYPE v = ((const CTYPE *) arr->buffers[1])[i];                                  \
			if (IS_FLOAT && isnan((double) v))                                                     \
			{                                                                                      \
				has_nan = true;                                                                    \
				continue;                                                                          \
			}                                                                                      \
			if (!found)                                                                            \
			{                                                                                      \
				mn = mx = v;                                                                       \
				found = true;                                                                      \
			}                                                                                      \
			else                                                                                   \
			{                                                                                      \
				mn = v < mn ? v : mn;                                                              \
				mx = v > mx ? v : mx;                                                              \
			}                                                                                      \
		}                                                                                          \
		if (found)                                                                                 \
		{                                                                                          \
			minv = GETDATUM(mn);                                                                   \
			maxv = GETDATUM(mx);                                                                   \
		}                                                                                          \
		if (has_nan)                                                                               \
		{ /* NaN sorts above all non-NaN values */                                                 \
			maxv = GETDATUM((CTYPE) NAN);                                                          \
			if (!found)                                                                            \
				minv = GETDATUM((CTYPE) NAN);                                                      \
			found = true;                                                                          \
		}                                                                                          \
	} while (0)

	switch (typlen)
	{
		case 1:
			ARROW_MINMAX_LOOP(uint8, BoolGetDatum, false);
			break;
		case 2:
			ARROW_MINMAX_LOOP(int16, Int16GetDatum, false);
			break;
		case 4:
			if (typid == FLOAT4OID)
			{
				ARROW_MINMAX_LOOP(float4, Float4GetDatum, true);
			}
			else
			{
				ARROW_MINMAX_LOOP(int32, Int32GetDatum, false);
			}
			break;
		case 8:
			if (typid == FLOAT8OID)
			{
				ARROW_MINMAX_LOOP(float8, Float8GetDatum, true);
			}
			else
			{
				ARROW_MINMAX_LOOP(int64, Int64GetDatum, false);
			}
			break;
		case 16:
		{
			/* 16-byte values (e.g., UUID): lexicographic comparison */
			const char *values = (const char *) arr->buffers[1];

			for (int i = 0; i < n; i++)
			{
				if (!arrow_row_is_valid(validity, i))
				{
					continue;
				}
				const char *v = values + i * 16;
				if (!found)
				{
					minv = maxv = PointerGetDatum(v);
					found = true;
				}
				else
				{
					if (memcmp(v, DatumGetPointer(minv), 16) < 0)
					{
						minv = PointerGetDatum(v);
					}
					if (memcmp(v, DatumGetPointer(maxv), 16) > 0)
					{
						maxv = PointerGetDatum(v);
					}
				}
			}
			break;
		}
		case -1:
			found = arrow_column_minmax_varlen(arr, typid, collation, &minv, &maxv);
			break;
		default:
			elog(ERROR, "unsupported value length %d for arrow min/max", typlen);
	}

#undef ARROW_MINMAX_LOOP

	*allnull = !found;
	*minval = minv;
	*maxval = maxv;
}

/*
 * Get the compression settings of a column of the slot's relation.
 *
 * The HypercoreInfo is resolved lazily. The pointer is stable for the
 * duration of the scan since the scan holds the relation (and its relcache
 * entry) open.
 */
const ColumnCompressionSettings *
arrow_slot_get_column_settings(TupleTableSlot *slot, AttrNumber attno)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	Assert(arrow_slot_is_compressed(slot));

	if (aslot->hcinfo == NULL)
	{
		if (!OidIsValid(slot->tts_tableOid))
		{
			elog(ERROR, "cannot get column metadata without a relation");
		}

		Relation rel = RelationIdGetRelation(slot->tts_tableOid);

		Assert(rel != NULL && REL_IS_COLUMNAR_TAM(rel));
		aslot->hcinfo = RelationGetHypercoreInfo(rel);
		RelationClose(rel);
	}

	Assert(attno > 0 && attno <= aslot->hcinfo->num_columns);

	return &aslot->hcinfo->columns[AttrNumberGetAttrOffset(attno)];
}

/*
 * Get the bloom filter of a column for the segment that the slot reads, from
 * the segment's bloom filter metadata.
 *
 * Returns false if there is no bloom filter: the column has no bloom filter
 * metadata, or the segment has none because all its values are NULL or the
 * filter would have all bits set. Any value can then be in the segment.
 */
bool
arrow_slot_get_column_bloom(TupleTableSlot *slot, AttrNumber attno, Datum *bloom)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(aslot->segment_stored);

	return aslot->storage_ops->column_bloom(aslot, attno, bloom);
}

/*
 * Get the (min, max) value range for a column of the compressed batch
 * backing the arrow slot, ordered by a collation, or the column's collation
 * if it is invalid.
 *
 * For segmentby columns, the (single) segment value is returned as both min
 * and max. For orderby columns, the segment's min/max sparse-index metadata
 * is used, which has the column's collation. For other columns, and other
 * collations, the batch's values are decompressed (via the arrow cache) and
 * min/max is computed from them.
 *
 * Returns the value range in minval/maxval, and sets isnull if the column
 * has no non-NULL values in the batch.
 */
void
arrow_slot_get_column_minmax(TupleTableSlot *slot, AttrNumber attno, Oid collation, Datum *minval,
							 Datum *maxval, bool *isnull)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const ColumnCompressionSettings *column = arrow_slot_get_column_settings(slot, attno);
	const int16 attoff = AttrNumberGetAttrOffset(attno);

	Assert(aslot->segment_stored);

	if (aslot->segmentby_attrs[attoff])
	{
		/* Segmentby columns have the same value for the whole segment */
		*minval = *maxval = aslot->storage_ops->segmentby_value(aslot, attoff, isnull);
		return;
	}

	const Oid attcollation = TupleDescAttr(slot->tts_tupleDescriptor, attoff)->attcollation;

	if (!OidIsValid(collation))
	{
		collation = attcollation;
	}

	if (collation == attcollation &&
		aslot->storage_ops->column_minmax(aslot, attno, minval, maxval, isnull))
	{
		return;
	}

	/*
	 * No segment metadata for this column (it is neither segmentby nor
	 * orderby): fall back to decompressing the batch's values and computing
	 * min/max.
	 */
	const ArrowArray *arr = arrow_slot_get_array(slot, attno);

	arrow_column_minmax(arr, column->typid, collation, minval, maxval, isnull);
}

/*
 * Whether a non-segmentby column of the segment that the slot holds has NULL
 * values, which the header of its compressed data says without decompressing
 * it. A column without data in the segment has only NULL values.
 */
bool
arrow_slot_column_has_nulls(TupleTableSlot *slot, AttrNumber attno)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const int16 attoff = AttrNumberGetAttrOffset(attno);
	MemoryContext mcxt = arrow_slot_per_segment_memory_context(slot);
	bool isnull;
	bool copied;

	Assert(aslot->segment_stored);

	if (aslot->segmentby_attrs[attoff])
	{
		(void) aslot->storage_ops->segmentby_value(aslot, attoff, &isnull);
		return isnull;
	}

	Datum value = aslot->storage_ops->compressed_value(aslot, attoff, mcxt, mcxt, &isnull, &copied);

	if (isnull)
	{
		return true;
	}

	const bool hasnulls = compressed_data_has_nulls(value);

	if (copied)
	{
		pfree(DatumGetPointer(value));
	}

	return hasnulls;
}

/*
 * Set an attribute of the slot to the min or max of its column in the
 * segment, or NULL if the column has no min and max.
 */
static inline void
set_summary_attr(TupleTableSlot *slot, const int16 attoff, bool max)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const AttrNumber attno = AttrOffsetGetAttrNumber(attoff);
	Datum minval;
	Datum maxval;

	if (aslot->segmentby_attrs[attoff])
	{
		/* Segmentby columns have the same value for the whole segment */
		slot->tts_values[attoff] =
			aslot->storage_ops->segmentby_value(aslot, attoff, &slot->tts_isnull[attoff]);
		return;
	}

	if (TupleDescAttr(slot->tts_tupleDescriptor, attoff)->attisdropped ||
		!aslot->storage_ops
			 ->column_minmax(aslot, attno, &minval, &maxval, &slot->tts_isnull[attoff]))
	{
		slot->tts_values[attoff] = (Datum) 0;
		slot->tts_isnull[attoff] = true;
		return;
	}

	slot->tts_values[attoff] = max ? maxval : minval;
}

/*
 * Store the min or max row of the segment in the slot, as the values of its
 * current tuple.
 *
 * The row has the min (or max) of every column that has min/max metadata,
 * and the values of the segmentby columns, all from the segment without
 * decoding it. The other columns are NULL, and only the columns that the
 * plan uses are set. A consumer that only computes the min and max of such
 * columns, grouped by segmentby columns, gets the same result from the min
 * and max rows of a segment as from all its rows.
 *
 * The values stay until the slot moves to another row or segment.
 */
void
arrow_slot_store_segment_summary(TupleTableSlot *slot, bool max)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(arrow_slot_is_compressed(slot) && !arrow_slot_is_consumed(slot));

	/* Like getsomeattrs(), skip the attributes that are never read */
	if (aslot->referenced_attoffs != NULL)
	{
		for (int i = 0; i < aslot->num_referenced_attoffs; i++)
		{
			set_summary_attr(slot, aslot->referenced_attoffs[i], max);
		}
	}
	else
	{
		for (int attoff = 0; attoff < slot->tts_tupleDescriptor->natts; attoff++)
		{
			set_summary_attr(slot, attoff, max);
		}
	}

	slot->tts_nvalid = slot->tts_tupleDescriptor->natts;
}

/*
 * Get the arrow array of a column of the slot's segment.
 *
 * A column without an array, such as a segmentby column or a column that is
 * NULL or has its default value in all rows, has the same value in all rows
 * of the segment. Then NULL is returned and the value is set in the slot.
 */
const ArrowArray *
arrow_slot_get_array(TupleTableSlot *slot, AttrNumber attno)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const int attoff = AttrNumberGetAttrOffset(attno);
	ArrowArray **arrow_arrays;

	TS_DEBUG_LOG("attno: %d, tuple_index: %d", attno, aslot->tuple_index);

	Assert(TTS_IS_ARROWTUPLE(slot));

	if (attno > slot->tts_tupleDescriptor->natts)
	{
		elog(ERROR, "invalid attribute number");
	}

	/* Regular (non-compressed) tuple has no arrow array */
	if (aslot->tuple_index == InvalidTupleIndex)
	{
		slot_getsomeattrs(slot, attno);
		copy_slot_values(aslot->noncompressed_slot, slot, attno);
		return NULL;
	}

	if (!is_used_attr(slot, attoff))
	{
		return NULL;
	}

	/*
	 * The caller wants the whole array, not the value of the slot's row,
	 * which is set when the row is read.
	 */
	if (!aslot->segmentby_attrs[attoff])
	{
		arrow_arrays = arrow_column_cache_read_one(aslot, attno);

		if (arrow_arrays[attoff] != NULL)
		{
			return arrow_arrays[attoff];
		}
	}

	if (!aslot->valid_attrs[attoff])
	{
		set_attr_value(slot, attoff, UINT32_MAX);
	}

	return NULL;
}

/*
 * Store columns that the arrow slot will decompress.
 *
 * Also set the flag that this TTS is using column select so that we can
 * handle uses of slot_getallattrs() that are not part of normal plan
 * execution. */
void
arrow_slot_set_referenced_attrs(TupleTableSlot *slot, Bitmapset *attrs)
{
	Assert(TTS_IS_ARROWTUPLE(slot));

	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	if (aslot->referenced_attrs == NULL)
	{
		aslot->referenced_attrs =
			MemoryContextAlloc(aslot->arrow_cache.mcxt,
							   sizeof(bool) * slot->tts_tupleDescriptor->natts);
		aslot->referenced_attoffs =
			MemoryContextAlloc(aslot->arrow_cache.mcxt,
							   sizeof(int16) * slot->tts_tupleDescriptor->natts);
		for (int i = 0; i < slot->tts_tupleDescriptor->natts; i++)
		{
			aslot->referenced_attrs[i] = bms_is_member(AttrOffsetGetAttrNumber(i), attrs);

			if (aslot->referenced_attrs[i])
			{
				aslot->referenced_attoffs[aslot->num_referenced_attoffs++] = i;
			}
		}
	}
}

void
arrow_slot_set_index_is_segment(TupleTableSlot *slot, bool is_segment)
{
	Assert(TTS_IS_ARROWTUPLE(slot));
	((ArrowTupleTableSlot *) slot)->index_is_segment = is_segment;
}

void
arrow_slot_set_index_attrs(TupleTableSlot *slot, Bitmapset *attrs)
{
	Assert(TTS_IS_ARROWTUPLE(slot));

	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	MemoryContext oldmcxt = MemoryContextSwitchTo(aslot->arrow_cache.mcxt);
	aslot->index_attrs = bms_copy(attrs);
	MemoryContextSwitchTo(oldmcxt);
}

/*
 * Make the slot use a shared cache of decompressed segments, or its own
 * cache if acache is NULL. The slot is cleared if the cache changes.
 */
void
arrow_slot_set_arrow_cache(TupleTableSlot *slot, ArrowColumnCache *acache)
{
	Assert(TTS_IS_ARROWTUPLE(slot));

	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	if (acache == NULL)
	{
		acache = &aslot->arrow_cache;
	}

	if (aslot->acache == acache)
	{
		return;
	}

	ExecClearTuple(slot);
	Assert(aslot->arrow_cache_entry == NULL);

	/* A slot that uses a shared cache reads its segments from the cache */
	arrow_slot_set_single_pass(slot, false);

	if (aslot->acache != &aslot->arrow_cache)
	{
		arrow_column_cache_unref(aslot->acache);
	}

	if (acache != &aslot->arrow_cache)
	{
		arrow_column_cache_ref(acache);
	}

	aslot->acache = acache;
}

/*
 * Make the slot read segments in a single pass, without the cache, or read
 * them through the cache, which can keep segments that the slot comes back
 * to, as on a rescan. A slot that uses a shared cache always reads through
 * the cache, since the other users of the cache can come back to the
 * segments.
 */
void
arrow_slot_set_single_pass(TupleTableSlot *slot, bool single_pass)
{
	Assert(TTS_IS_ARROWTUPLE(slot));

	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	if (aslot->acache != &aslot->arrow_cache)
	{
		return;
	}

	aslot->single_pass = single_pass;

	/* Free the segment unless the slot holds a row of it */
	if (!single_pass && aslot->segment != NULL && aslot->arrow_cache_entry != aslot->segment)
	{
		arrow_column_cache_free_segment(aslot->segment);
		aslot->segment = NULL;
	}
}

const TupleTableSlotOps TTSOpsArrowTuple = {
	.base_slot_size = sizeof(ArrowTupleTableSlot),
	.init = tts_arrow_init,
	.release = tts_arrow_release,
	.clear = tts_arrow_clear,
	.getsomeattrs = tts_arrow_getsomeattrs,
	.getsysattr = tts_arrow_getsysattr,
	.materialize = tts_arrow_materialize,
	.copyslot = tts_arrow_copyslot,
	.get_heap_tuple = NULL,
	.get_minimal_tuple = NULL,
	.copy_heap_tuple = tts_arrow_copy_heap_tuple,
	.copy_minimal_tuple = tts_arrow_copy_minimal_tuple,
#if PG17_GE
	.is_current_xact_tuple = tts_arrow_is_current_xact_tuple,
#endif
};
