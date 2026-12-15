/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Stripe storage backend of the arrow slot.
 *
 * A segment of a hyperstripe relation lives in a stripe: its column chunks
 * in the stripe's pages, and its segmentby values and metadata in a tuple
 * of the stripe's footer. The backend holds a reference to the relation and
 * pins the footer while the slot holds the segment, and reads column chunks
 * from the stripe's pages when the slot decompresses a column.
 */
#include <postgres.h>
#include <access/htup_details.h>
#include <access/sysattr.h>
#include <access/transam.h>
#include <access/xact.h>
#include <executor/tuptable.h>
#include <utils/rel.h>
#include <utils/relcache.h>

#include "compat/compat.h"

#include "arrow_tts.h"
#include "debug_assert.h"
#include "hyperstripe.h"

#if PG18_GE

typedef struct StripeStorage
{
	Relation rel;
	HyperstripeFooter *footer;
	int segment;
	/* Deformed metadata tuple of the segment */
	bool meta_deformed;
	int meta_capacity;
	Datum *meta_values;
	bool *meta_isnull;
	/* Table columns whose data the slot has read, for prefetching */
	bool *read_columns;
} StripeStorage;

static inline StripeStorage *
stripe_storage(const ArrowTupleTableSlot *aslot)
{
	Assert(aslot->storage_ops == &ArrowSlotStripeStorage);
	return (StripeStorage *) aslot->storage;
}

static void
stripe_init(ArrowTupleTableSlot *aslot)
{
	MemoryContext mcxt = aslot->base.base.tts_mcxt;
	StripeStorage *ss = MemoryContextAllocZero(mcxt, sizeof(StripeStorage));

	ss->read_columns =
		MemoryContextAllocZero(mcxt, sizeof(bool) * aslot->base.base.tts_tupleDescriptor->natts);
	aslot->storage = ss;
}

static void
stripe_clear(ArrowTupleTableSlot *aslot)
{
	StripeStorage *ss = stripe_storage(aslot);

	if (ss->footer != NULL)
	{
		hs_footer_unpin(ss->footer);
		ss->footer = NULL;
	}

	if (ss->rel != NULL)
	{
		RelationDecrementReferenceCount(ss->rel);
		ss->rel = NULL;
	}

	ss->segment = -1;
	ss->meta_deformed = false;
}

static void
stripe_release(ArrowTupleTableSlot *aslot)
{
	StripeStorage *ss = stripe_storage(aslot);

	stripe_clear(aslot);

	if (ss->meta_values != NULL)
	{
		pfree(ss->meta_values);
		pfree(ss->meta_isnull);
	}

	pfree(ss->read_columns);
	pfree(ss);
	aslot->storage = NULL;
}

/*
 * Set the segment that the backend holds.
 */
static void
stripe_set_segment(ArrowTupleTableSlot *aslot, Relation rel, HyperstripeFooter *footer, int segment)
{
	StripeStorage *ss = stripe_storage(aslot);
	const TupleDesc tupdesc = aslot->base.base.tts_tupleDescriptor;
	const bool new_footer = ss->footer != footer;

	if (ss->rel != rel)
	{
		if (ss->rel != NULL)
		{
			RelationDecrementReferenceCount(ss->rel);
		}

		RelationIncrementReferenceCount(rel);
		ss->rel = rel;
	}

	if (new_footer)
	{
		if (ss->footer != NULL)
		{
			hs_footer_unpin(ss->footer);
		}

		hs_footer_pin(footer);
		ss->footer = footer;

		if (ss->meta_capacity < footer->natts)
		{
			MemoryContext mcxt = aslot->base.base.tts_mcxt;

			if (ss->meta_values != NULL)
			{
				pfree(ss->meta_values);
				pfree(ss->meta_isnull);
			}

			ss->meta_values = MemoryContextAlloc(mcxt, sizeof(Datum) * footer->natts);
			ss->meta_isnull = MemoryContextAlloc(mcxt, sizeof(bool) * footer->natts);
			ss->meta_capacity = footer->natts;
		}

		/* Segmentby columns can differ between stripes */
		for (int i = 0; i < tupdesc->natts; i++)
		{
			aslot->segmentby_attrs[i] = i < footer->natts_table && footer->segmentby_attoff[i] >= 0;
		}
	}

	ss->segment = segment;
	ss->meta_deformed = false;
}

static void
stripe_deform_meta(StripeStorage *ss)
{
	if (!ss->meta_deformed)
	{
		MinimalTuple mtup = hs_footer_segment_meta(ss->footer, ss->segment);
		HeapTupleData tuple;

		tuple.t_len = mtup->t_len + MINIMAL_TUPLE_OFFSET;
		tuple.t_data = (HeapTupleHeader) ((char *) mtup - MINIMAL_TUPLE_OFFSET);
		ItemPointerSetInvalid(&tuple.t_self);
		tuple.t_tableOid = InvalidOid;
		heap_deform_tuple(&tuple, ss->footer->meta_desc, ss->meta_values, ss->meta_isnull);
		ss->meta_deformed = true;
	}
}

/*
 * A value of the segment's metadata tuple. A scan that filters segments has
 * deformed the metadata of all of them. Otherwise, deform only the tuple of
 * this segment, so that fetching a single row does not deform all.
 */
static inline Datum
stripe_meta_value(StripeStorage *ss, int16 attoff, bool *isnull)
{
	Assert(attoff >= 0 && attoff < ss->footer->natts);

	if (hs_footer_meta_is_decoded(ss->footer))
	{
		return hs_footer_meta_value(ss->footer, ss->segment, attoff, isnull);
	}

	stripe_deform_meta(ss);
	*isnull = ss->meta_isnull[attoff];
	return ss->meta_values[attoff];
}

static Datum
stripe_segmentby_value(ArrowTupleTableSlot *aslot, int16 attoff, bool *isnull)
{
	StripeStorage *ss = stripe_storage(aslot);

	Assert(attoff < ss->footer->natts_table && ss->footer->segmentby_attoff[attoff] >= 0);
	return stripe_meta_value(ss, ss->footer->segmentby_attoff[attoff], isnull);
}

static Datum
stripe_compressed_value(ArrowTupleTableSlot *aslot, int16 attoff, MemoryContext mcxt,
						MemoryContext tmpcxt, bool *isnull, bool *copied)
{
	StripeStorage *ss = stripe_storage(aslot);
	const int data_index = attoff < ss->footer->natts_table ? ss->footer->data_index[attoff] : -1;
	struct varlena *chunk;

	*copied = false;

	/* A column added after the stripe was written has no data */
	if (data_index < 0)
	{
		*isnull = true;
		return (Datum) 0;
	}

	ss->read_columns[attoff] = true;
	chunk = hs_read_chunk(ss->rel, ss->footer, ss->segment, data_index, mcxt);

	if (chunk == NULL)
	{
		*isnull = true;
		return (Datum) 0;
	}

	*isnull = false;
	*copied = true;
	return PointerGetDatum(chunk);
}

/* Smaller chunks are read whole */
#define STRIPE_MIN_RANGE_READ_SIZE 8192

static const HyperstripeChunk *
stripe_chunk(ArrowTupleTableSlot *aslot, int16 attoff)
{
	StripeStorage *ss = stripe_storage(aslot);
	const int data_index = attoff < ss->footer->natts_table ? ss->footer->data_index[attoff] : -1;

	if (data_index < 0)
	{
		return NULL;
	}

	return &ss->footer->chunks[ss->segment * ss->footer->ndata + data_index];
}

static uint32
stripe_compressed_value_size(ArrowTupleTableSlot *aslot, int16 attoff)
{
	const HyperstripeChunk *chunk = stripe_chunk(aslot, attoff);

	if (chunk == NULL || chunk->len < STRIPE_MIN_RANGE_READ_SIZE)
	{
		return 0;
	}

	return chunk->len;
}

static bool
stripe_compressed_value_read(ArrowTupleTableSlot *aslot, int16 attoff, uint32 offset, uint32 len,
							 char *dst)
{
	StripeStorage *ss = stripe_storage(aslot);
	const HyperstripeChunk *chunk = stripe_chunk(aslot, attoff);

	if (chunk == NULL || (uint64) offset + len > chunk->len)
	{
		return false;
	}

	hs_read_stream(ss->rel,
				   ss->footer->entry.stripe_id,
				   ss->footer->runs,
				   ss->footer->nruns,
				   chunk->offset + offset,
				   len,
				   dst);

	return true;
}

static bool
stripe_column_minmax(ArrowTupleTableSlot *aslot, AttrNumber attno, Datum *minval, Datum *maxval,
					 bool *isnull)
{
	StripeStorage *ss = stripe_storage(aslot);
	const int16 attoff = AttrNumberGetAttrOffset(attno);
	bool maxnull;

	if (attoff >= ss->footer->natts_table || ss->footer->min_attoff[attoff] < 0 ||
		ss->footer->max_attoff[attoff] < 0)
	{
		return false;
	}

	*minval = stripe_meta_value(ss, ss->footer->min_attoff[attoff], isnull);
	*maxval = stripe_meta_value(ss, ss->footer->max_attoff[attoff], &maxnull);
	*isnull = *isnull || maxnull;

	return true;
}

static bool
stripe_column_bloom(ArrowTupleTableSlot *aslot, AttrNumber attno, Datum *bloom)
{
	StripeStorage *ss = stripe_storage(aslot);
	const int16 attoff = AttrNumberGetAttrOffset(attno);
	bool isnull;

	if (attoff >= ss->footer->natts_table || ss->footer->bloom_attoff[attoff] < 0)
	{
		return false;
	}

	*bloom = stripe_meta_value(ss, ss->footer->bloom_attoff[attoff], &isnull);

	return !isnull;
}

/*
 * The rows of a stripe were inserted by the transaction that wrote the
 * stripe, and are never deleted or locked: changes to compressed rows are
 * refused.
 */
static Datum
stripe_getsysattr(ArrowTupleTableSlot *aslot, int attnum, bool *isnull)
{
	StripeStorage *ss = stripe_storage(aslot);

	*isnull = false;

	switch (attnum)
	{
		case MinTransactionIdAttributeNumber:
			return TransactionIdGetDatum(ss->footer->entry.xmin);
		case MaxTransactionIdAttributeNumber:
			return TransactionIdGetDatum(InvalidTransactionId);
		case MinCommandIdAttributeNumber:
		case MaxCommandIdAttributeNumber:
			return CommandIdGetDatum(FirstCommandId);
		default:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("system attribute %d is not supported for compressed rows", attnum)));
	}

	pg_unreachable();
}

static bool
stripe_is_current_xact_tuple(ArrowTupleTableSlot *aslot)
{
	return TransactionIdIsCurrentTransactionId(stripe_storage(aslot)->footer->entry.xmin);
}

static void
stripe_copy_visibility(ArrowTupleTableSlot *aslot, HeapTuple tuple)
{
	StripeStorage *ss = stripe_storage(aslot);
	HeapTupleHeader htup = tuple->t_data;

#if PG19_GE
	if (HeapTupleHeaderIsDatum(htup))
	{
		HeapTupleHeaderClearDatum(htup);
	}
#endif
	HeapTupleHeaderSetXmin(htup, ss->footer->entry.xmin);
	HeapTupleHeaderSetXmax(htup, InvalidTransactionId);
	HeapTupleHeaderSetCmin(htup, FirstCommandId);
	htup->t_infomask &= ~HEAP_XACT_MASK;
	htup->t_infomask |= HEAP_XMAX_INVALID;
}

static void
stripe_materialize(ArrowTupleTableSlot *aslot)
{
	/* The pinned footer and the relation reference keep the segment */
}

static void
stripe_copy_segment(ArrowTupleTableSlot *dst, ArrowTupleTableSlot *src)
{
	StripeStorage *srcss = stripe_storage(src);

	Assert(srcss->footer != NULL);
	stripe_set_segment(dst, srcss->rel, srcss->footer, srcss->segment);
}

static const uint64 *
stripe_visible_rows(ArrowTupleTableSlot *aslot)
{
	return NULL;
}

const ArrowSlotStorageOps ArrowSlotStripeStorage = {
	.init = stripe_init,
	.release = stripe_release,
	.clear = stripe_clear,
	.segmentby_value = stripe_segmentby_value,
	.compressed_value = stripe_compressed_value,
	.compressed_value_size = stripe_compressed_value_size,
	.compressed_value_read = stripe_compressed_value_read,
	.column_minmax = stripe_column_minmax,
	.column_bloom = stripe_column_bloom,
	.getsysattr = stripe_getsysattr,
	.is_current_xact_tuple = stripe_is_current_xact_tuple,
	.copy_visibility = stripe_copy_visibility,
	.materialize = stripe_materialize,
	.copy_segment = stripe_copy_segment,
	.visible_rows = stripe_visible_rows,
};

/*
 * Directory entry of the stripe of the segment that the slot holds.
 */
const HyperstripeDirEntry *
hs_slot_get_stripe(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(aslot->segment_stored && aslot->storage_ops == &ArrowSlotStripeStorage);
	return &stripe_storage(aslot)->footer->entry;
}

/*
 * Table columns whose data the slot has read from stripes, by attribute
 * offset, or NULL if the slot has not held a stripe segment. A scan
 * prefetches these columns for the segments ahead.
 */
const bool *
hs_slot_read_columns(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	if (aslot->storage_ops != &ArrowSlotStripeStorage)
	{
		return NULL;
	}

	return stripe_storage(aslot)->read_columns;
}

/*
 * Store a row of a stripe segment in an arrow slot. A tuple index of
 * MaxTupleIndex stores the last row.
 */
TupleTableSlot *
hs_slot_store_segment(TupleTableSlot *slot, Relation rel, HyperstripeFooter *footer, int segment,
					  uint32 tuple_index)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const HyperstripeSegment *seg = &footer->segments[segment];
	StripeStorage *ss;

	arrow_slot_set_storage(slot, &ArrowSlotStripeStorage);
	ss = stripe_storage(aslot);

	if (!aslot->segment_stored || ss->footer != footer || ss->segment != segment)
	{
		ExecClearTuple(slot);
		stripe_set_segment(aslot, rel, footer, segment);
	}

	slot->tts_tableOid = RelationGetRelid(rel);

	return arrow_slot_store_segment(slot,
									seg->first_rowid,
									HS_VIRTUAL_BLOCK_BASE +
										(BlockNumber) (seg->first_rowid >> HS_ROWS_PER_BLOCK_BITS),
									HS_ROWS_PER_BLOCK_BITS,
									seg->nrows,
									tuple_index);
}

#endif /* PG18_GE */
