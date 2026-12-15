/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Heap-pair storage backend of the arrow slot.
 *
 * The Hypercore TAM stores a relation in two heaps: the relation's own heap
 * holds non-compressed tuples, and a compressed heap holds one tuple per
 * segment, with a column of compressed data per non-segmentby column, the
 * segmentby values, and metadata columns. The backend keeps the compressed
 * tuple of the slot's segment in a child slot on the compressed heap, and
 * gives the slot the segment's columns, metadata and visibility from it.
 */
#include <postgres.h>
#include <access/attnum.h>
#include <access/detoast.h>
#include <access/htup_details.h>
#include <access/tupdesc.h>
#include <catalog/pg_attribute.h>
#include <executor/tuptable.h>
#include <storage/itemptr.h>
#include <utils/rel.h>

#include "compat/compat.h"

#include "arrow_tts.h"
#include "compression/create.h"
#include "custom_type_cache.h"
#include "hypercore_handler.h"
#include "nodes/columnar_scan/detoaster.h"

typedef struct HeapPairStorage
{
	/* Holds the compressed tuple of the slot's segment */
	TupleTableSlot *compressed_slot;
	AttrNumber count_attnum; /* Attribute number of the count metadata */
	Detoaster detoaster;	 /* Keeps the TOAST index scan open between segments */
	int16 *attrs_offset_map; /* Offsets of the slot's attributes in the
							  * compressed relation */
} HeapPairStorage;

static inline HeapPairStorage *
heap_pair_storage(const ArrowTupleTableSlot *aslot)
{
	Assert(aslot->storage_ops == &ArrowSlotHeapPairStorage);
	return (HeapPairStorage *) aslot->storage;
}

bool
is_compressed_col(const TupleDesc tupdesc, AttrNumber attno)
{
	static CustomTypeInfo *typinfo = NULL;
	Oid coltypid;

	/* Check if the column is, e.g., dropped */
	if (attno == InvalidAttrNumber)
	{
		return false;
	}

	coltypid = TupleDescAttr(tupdesc, AttrNumberGetAttrOffset(attno))->atttypid;

	if (typinfo == NULL)
	{
		typinfo = ts_custom_type_cache_get(CUSTOM_TYPE_COMPRESSED_DATA);
	}

	return coltypid == typinfo->type_oid;
}

/*
 * Get a map of attribute offsets that maps non-compressed offsets to
 * compressed offsets.
 *
 * The map is needed since the compressed relation has additional metadata
 * columns that the non-compressed relation doesn't have. When adding new
 * columns, the new column's attribute number will be higher on the compressed
 * relation compared to the regular one.
 */
static const int16 *
get_attribute_offset_map_slow(ArrowTupleTableSlot *aslot)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);
	TupleTableSlot *slot = &aslot->base.base;
	const TupleDesc tupdesc = slot->tts_tupleDescriptor;
	Oid relid =
		OidIsValid(slot->tts_tableOid) ? slot->tts_tableOid : TupleDescAttr(tupdesc, 0)->attrelid;

	Assert(hp->attrs_offset_map == NULL);

	Ensure(OidIsValid(relid), "invalid relation for ArrowTupleTableSlot");

	hp->attrs_offset_map = MemoryContextAllocZero(slot->tts_mcxt, sizeof(int16) * tupdesc->natts);

	/* Get the mappings from the relation cache, but put them in the slot's
	 * memory context since the cache might become invalidated and rebuilt. */
	const Relation rel = RelationIdGetRelation(relid);
	const HypercoreInfo *hsinfo = RelationGetHypercoreInfo(rel);

	for (int i = 0; i < hsinfo->num_columns; i++)
	{
		if (hsinfo->columns[i].is_dropped)
		{
			Assert(TupleDescAttr(tupdesc, i)->attisdropped);
			hp->attrs_offset_map[i] = -1;
		}
		else
		{
			Assert(hsinfo->columns[i].attnum == TupleDescAttr(tupdesc, i)->attnum);
			Assert(hsinfo->columns[i].cattnum != InvalidAttrNumber);
			hp->attrs_offset_map[i] = AttrNumberGetAttrOffset(hsinfo->columns[i].cattnum);
		}
	}

	RelationClose(rel);

	return hp->attrs_offset_map;
}

static inline AttrNumber
compressed_attnum(ArrowTupleTableSlot *aslot, int16 attoff)
{
	const HeapPairStorage *hp = heap_pair_storage(aslot);
	const int16 *map =
		hp->attrs_offset_map ? hp->attrs_offset_map : get_attribute_offset_map_slow(aslot);

	return AttrOffsetGetAttrNumber(map[attoff]);
}

static void
fill_segmentby_attrs(ArrowTupleTableSlot *aslot)
{
	const HeapPairStorage *hp = heap_pair_storage(aslot);
	const TupleDesc tupdesc = aslot->base.base.tts_tupleDescriptor;
	const TupleDesc ctupdesc = hp->compressed_slot->tts_tupleDescriptor;

	/*
	 * Populate the segmentby map with information about *all* attributes in
	 * the non-compressed version of the tuple. That way we do not have to
	 * update this field if we start fetching more attributes.
	 */
	for (int i = 0; i < tupdesc->natts; i++)
	{
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
		{
			if (!is_compressed_col(ctupdesc, compressed_attnum(aslot, i)))
			{
				aslot->segmentby_attrs[i] = true;
			}
		}
	}
}

/*
 * Get the child slot for compressed data.
 *
 * Since the tuple format (as provided by the tuple descriptor) is different
 * from that of the (non-compressed) parent slot it is necessary to provide a
 * tuple descriptor for the compressed relation if the slot has not yet been
 * initialized. The compressed tuple descriptor is, unfortunately, not known
 * at time of the initialization of the parent, so it needs lazy
 * initialization.
 */
TupleTableSlot *
arrow_slot_get_compressed_slot(TupleTableSlot *slot, const TupleDesc tupdesc)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));

	HeapPairStorage *hp = heap_pair_storage(aslot);

	if (NULL == hp->compressed_slot)
	{
		MemoryContext oldmctx;

		if (NULL == tupdesc)
		{
			elog(ERROR, "cannot make compressed table slot without tuple descriptor");
		}

		oldmctx = MemoryContextSwitchTo(slot->tts_mcxt);
		hp->compressed_slot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsBufferHeapTuple);
		hp->count_attnum = InvalidAttrNumber;

		for (int i = 0; i < tupdesc->natts; i++)
		{
			const Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

			if (namestrcmp(&attr->attname, COMPRESSION_COLUMN_METADATA_COUNT_NAME) == 0)
			{
				hp->count_attnum = attr->attnum;
				break;
			}
		}

		Ensure(hp->count_attnum != InvalidAttrNumber,
			   "missing count metadata in compressed relation");

		/* Build a bitmap for segmentby columns/attributes */
		fill_segmentby_attrs(aslot);
		MemoryContextSwitchTo(oldmctx);
	}

	return hp->compressed_slot;
}

/*
 * Mark the slot as storing a tuple, returning the row at the given index in
 * case of storing multiple compressed rows.
 *
 * A tuple index of InvalidTupleIndex stores the non-compressed tuple of the
 * non-compressed child slot.
 *
 * A tuple index of 1 or greater stores the compressed tuple of the
 * compressed child slot, pointing to the row given by the index.
 *
 * A tuple index of MaxTupleIndex means the index of the "last" row in a
 * compressed tuple. In other words, when fetching the data, the arrow slot
 * will return the last row in the compressed tuple and is typically used for
 * backward scanning.
 */
TupleTableSlot *
ExecStoreArrowTuple(TupleTableSlot *slot, uint32 tuple_index)
{
	Assert(slot != NULL);
	Assert(slot->tts_tupleDescriptor != NULL);

	if (unlikely(!TTS_IS_ARROWTUPLE(slot)))
	{
		elog(ERROR, "trying to store an on-disk arrow tuple into wrong type of slot");
	}

	if (tuple_index == InvalidTupleIndex)
	{
		return arrow_slot_store_noncompressed(slot);
	}

	const HeapPairStorage *hp = heap_pair_storage((ArrowTupleTableSlot *) slot);
	TupleTableSlot *cslot = arrow_slot_get_compressed_slot(slot, NULL);

	if (unlikely(TTS_EMPTY(cslot)))
	{
		elog(ERROR, "trying to store an empty tuple in an arrow slot");
	}

	const ItemPointer ctid = &cslot->tts_tid;
	ItemPointerData first_tid;
	bool isnull;

	/*
	 * The TIDs of the segment's rows encode the TID of the compressed tuple
	 * and the row's index, which takes all of the offset.
	 */
	hypercore_tid_encode(&first_tid, ctid, MinTupleIndex);

	const Datum count = slot_getattr(cslot, hp->count_attnum, &isnull);
	Assert(!isnull);

	/* The compressed TID identifies the segment. Offsets are never 0, so
	 * neither is the key. */
	const uint64 segment_key =
		((uint64) ItemPointerGetBlockNumber(ctid) << 16) | ItemPointerGetOffsetNumber(ctid);

	return arrow_slot_store_segment(slot,
									segment_key,
									ItemPointerGetBlockNumber(&first_tid),
									16,
									DatumGetInt32(count),
									tuple_index);
}

static void
heap_pair_init(ArrowTupleTableSlot *aslot)
{
	HeapPairStorage *hp =
		MemoryContextAllocZero(aslot->base.base.tts_mcxt, sizeof(HeapPairStorage));

	/*
	 * The compressed relation has a different tuple descriptor that is
	 * unknown at this point, and therefore defer initialization of the
	 * compressed child slot until the tuple descriptor is known.
	 */
	hp->compressed_slot = NULL;
	hp->attrs_offset_map = NULL;

	/*
	 * The detoaster keeps its scan in the cache's context: the slot's
	 * context can be a bump context, which cannot free.
	 */
	detoaster_init(&hp->detoaster, aslot->arrow_cache.mcxt);
	aslot->storage = hp;
}

static void
heap_pair_release(ArrowTupleTableSlot *aslot)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);

	detoaster_close(&hp->detoaster);

	/* compressed slot was lazily initialized */
	if (NULL != hp->compressed_slot)
	{
		ExecDropSingleTupleTableSlot(hp->compressed_slot);
		hp->compressed_slot = NULL;
	}
}

static void
heap_pair_clear(ArrowTupleTableSlot *aslot)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);

	if (hp->compressed_slot != NULL)
	{
		ExecClearTuple(hp->compressed_slot);
	}
}

static Datum
heap_pair_segmentby_value(ArrowTupleTableSlot *aslot, int16 attoff, bool *isnull)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);

	/* The value is not compressed, so get it directly from the compressed
	 * tuple */
	return slot_getattr(hp->compressed_slot, compressed_attnum(aslot, attoff), isnull);
}

static Datum
heap_pair_compressed_value(ArrowTupleTableSlot *aslot, int16 attoff, MemoryContext mcxt,
						   MemoryContext tmpcxt, bool *isnull, bool *copied)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);
	const AttrNumber cattno = compressed_attnum(aslot, attoff);
	Datum value = slot_getattr(hp->compressed_slot, cattno, isnull);

	Assert(is_compressed_col(hp->compressed_slot->tts_tupleDescriptor, cattno));
	Assert(namestrcmp(&TupleDescAttr(aslot->base.base.tts_tupleDescriptor, attoff)->attname,
					  NameStr(TupleDescAttr(hp->compressed_slot->tts_tupleDescriptor,
											AttrNumberGetAttrOffset(cattno))
								  ->attname)) == 0);

	*copied = false;

	/*
	 * Compressed data is almost always stored out of line. Fetch it with the
	 * slot's detoaster, which keeps the TOAST index scan open between
	 * segments, instead of starting a new index scan for every value.
	 */
	if (!*isnull && VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(value)))
	{
		struct varatt_external toast_pointer;

		/* The slot might have moved on to another relation */
		VARATT_EXTERNAL_GET_POINTER(toast_pointer, DatumGetPointer(value));

		if (hp->detoaster.toastrel != NULL &&
			RelationGetRelid(hp->detoaster.toastrel) != toast_pointer.va_toastrelid)
		{
			detoaster_close(&hp->detoaster);
		}

		/*
		 * The index scan of the TOAST table allocates and frees in the
		 * current context, which can be a bump context.
		 */
		MemoryContext oldmcxt = MemoryContextSwitchTo(tmpcxt);
		value =
			PointerGetDatum(detoaster_detoast_attr_copy((struct varlena *) DatumGetPointer(value),
														&hp->detoaster,
														mcxt));
		MemoryContextSwitchTo(oldmcxt);
		*copied = true;
	}

	return value;
}

/*
 * A value that is stored out of line and not TOAST-compressed can be read in
 * slices.
 */
static uint32
heap_pair_compressed_value_size(ArrowTupleTableSlot *aslot, int16 attoff)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);
	bool isnull;
	Datum value = slot_getattr(hp->compressed_slot, compressed_attnum(aslot, attoff), &isnull);
	struct varatt_external toast_pointer;

	if (isnull || !VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(value)))
	{
		return 0;
	}

	VARATT_EXTERNAL_GET_POINTER(toast_pointer, DatumGetPointer(value));

	if (VARATT_EXTERNAL_IS_COMPRESSED(toast_pointer))
	{
		return 0;
	}

	return VARATT_EXTERNAL_GET_EXTSIZE(toast_pointer) + VARHDRSZ;
}

static bool
heap_pair_compressed_value_read(ArrowTupleTableSlot *aslot, int16 attoff, uint32 offset, uint32 len,
								char *dst)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);
	bool isnull;
	Datum value = slot_getattr(hp->compressed_slot, compressed_attnum(aslot, attoff), &isnull);

	if (isnull || offset < VARHDRSZ)
	{
		return false;
	}

	struct varlena *slice =
		detoast_attr_slice((struct varlena *) DatumGetPointer(value), offset - VARHDRSZ, len);
	const bool ok = VARSIZE(slice) - VARHDRSZ == len;

	if (ok)
	{
		memcpy(dst, VARDATA(slice), len);
	}

	pfree(slice);

	return ok;
}

static bool
heap_pair_column_minmax(ArrowTupleTableSlot *aslot, AttrNumber attno, Datum *minval, Datum *maxval,
						bool *isnull)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);
	const ColumnCompressionSettings *column =
		arrow_slot_get_column_settings(&aslot->base.base, attno);
	bool maxnull;

	if (!hypercore_column_has_minmax(column))
	{
		return false;
	}

	*minval = slot_getattr(hp->compressed_slot, column->cattnum_min, isnull);
	*maxval = slot_getattr(hp->compressed_slot, column->cattnum_max, &maxnull);
	*isnull = *isnull || maxnull;

	return true;
}

static bool
heap_pair_column_bloom(ArrowTupleTableSlot *aslot, AttrNumber attno, Datum *bloom)
{
	HeapPairStorage *hp = heap_pair_storage(aslot);
	const ColumnCompressionSettings *column =
		arrow_slot_get_column_settings(&aslot->base.base, attno);
	bool isnull;

	Assert(hp->compressed_slot != NULL && !TTS_EMPTY(hp->compressed_slot));

	if (!hypercore_column_has_bloom(column))
	{
		return false;
	}

	*bloom = slot_getattr(hp->compressed_slot, column->cattnum_bloom, &isnull);

	return !isnull;
}

static Datum
heap_pair_getsysattr(ArrowTupleTableSlot *aslot, int attnum, bool *isnull)
{
	TupleTableSlot *cslot = heap_pair_storage(aslot)->compressed_slot;

	/* System attributes are neither compressed nor mapped to different
	 * attribute numbers. */
	return cslot->tts_ops->getsysattr(cslot, attnum, isnull);
}

static bool
heap_pair_is_current_xact_tuple(ArrowTupleTableSlot *aslot)
{
#if PG17_GE
	TupleTableSlot *cslot = heap_pair_storage(aslot)->compressed_slot;

	return cslot->tts_ops->is_current_xact_tuple(cslot);
#else
	pg_unreachable();
#endif
}

static void
heap_pair_copy_visibility(ArrowTupleTableSlot *aslot, HeapTuple tuple)
{
	TupleTableSlot *cslot = heap_pair_storage(aslot)->compressed_slot;
	BufferHeapTupleTableSlot *hslot = (BufferHeapTupleTableSlot *) cslot;

	Assert(TTS_IS_BUFFERTUPLE(cslot));

#if PG19_GE
	/*
	 * The formed tuple is marked as a composite datum, but the header fields
	 * are overwritten with visibility information below, so it is no longer
	 * one.
	 */
	if (HeapTupleHeaderIsDatum(tuple->t_data))
	{
		HeapTupleHeaderClearDatum(tuple->t_data);
	}
#endif
	/* Copy visibility information from the compressed relation tuple */
	memcpy(&tuple->t_data->t_choice,
		   &hslot->base.tuple->t_data->t_choice,
		   sizeof(tuple->t_data->t_choice));
}

static void
heap_pair_materialize(ArrowTupleTableSlot *aslot)
{
	TupleTableSlot *cslot = heap_pair_storage(aslot)->compressed_slot;

	Assert(!TTS_EMPTY(cslot));
	ExecMaterializeSlot(cslot);
}

static void
heap_pair_copy_segment(ArrowTupleTableSlot *dst, ArrowTupleTableSlot *src)
{
	TupleTableSlot *src_cslot = heap_pair_storage(src)->compressed_slot;
	TupleTableSlot *dst_cslot =
		arrow_slot_get_compressed_slot(&dst->base.base, src_cslot->tts_tupleDescriptor);

	Assert(!TTS_EMPTY(src_cslot));
	ExecClearTuple(dst_cslot);
	ExecCopySlot(dst_cslot, src_cslot);
}

/*
 * The compressed tuple is visible as a whole, so all its rows are. Deleted
 * rows are deleted from the non-compressed relation after decompressing the
 * segment.
 */
static const uint64 *
heap_pair_visible_rows(ArrowTupleTableSlot *aslot)
{
	return NULL;
}

const ArrowSlotStorageOps ArrowSlotHeapPairStorage = {
	.init = heap_pair_init,
	.release = heap_pair_release,
	.clear = heap_pair_clear,
	.segmentby_value = heap_pair_segmentby_value,
	.compressed_value = heap_pair_compressed_value,
	.compressed_value_size = heap_pair_compressed_value_size,
	.compressed_value_read = heap_pair_compressed_value_read,
	.column_minmax = heap_pair_column_minmax,
	.column_bloom = heap_pair_column_bloom,
	.getsysattr = heap_pair_getsysattr,
	.is_current_xact_tuple = heap_pair_is_current_xact_tuple,
	.copy_visibility = heap_pair_copy_visibility,
	.materialize = heap_pair_materialize,
	.copy_segment = heap_pair_copy_segment,
	.visible_rows = heap_pair_visible_rows,
};
