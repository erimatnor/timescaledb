/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/attnum.h>
#include <access/tupdesc.h>

#include "hypercore/arrow_tts.h"
#include "hypercore/vector_quals.h"
#include <nodes/columnar_scan/compressed_batch.h>

/*
 * Vector slot functions.
 *
 * These functions provide a common interface for arrow slots and compressed
 * batches.
 *
 */

/*
 * Get the result vectorized filter bitmap.
 */
static inline const uint64 *
vector_slot_get_qual_result(const TupleTableSlot *slot, uint16 *num_rows)
{
	if (TTS_IS_ARROWTUPLE(slot))
	{
		/* TODO: widen the batch row counts of VectorAgg to uint32, as in the
		 * arrow slot. */
		Assert(arrow_slot_total_row_count(slot) <= PG_UINT16_MAX);
		*num_rows = arrow_slot_total_row_count(slot);
		return arrow_slot_get_qual_result(slot);
	}

	const DecompressBatchState *batch_state = (const DecompressBatchState *) slot;
	*num_rows = batch_state->total_batch_rows;
	return batch_state->vector_qual_result;
}

/*
 * The rows of a slot as a batch: the number of rows, the memory context for
 * results that live as long as the batch, and the result of the vectorized
 * filters. The fields are named as in DecompressBatchState, so that code
 * written for compressed batches reads arrow slots too.
 */
typedef struct VectorSlotBatch
{
	uint16 total_batch_rows;
	MemoryContext per_batch_context;
	const uint64 *vector_qual_result;
} VectorSlotBatch;

static inline VectorSlotBatch
vector_slot_batch(const TupleTableSlot *slot)
{
	if (TTS_IS_ARROWTUPLE(slot))
	{
		Assert(arrow_slot_total_row_count(slot) <= PG_UINT16_MAX);
		return (VectorSlotBatch){
			.total_batch_rows = arrow_slot_total_row_count(slot),
			.per_batch_context = arrow_slot_per_segment_memory_context((TupleTableSlot *) slot),
			.vector_qual_result = arrow_slot_get_qual_result(slot),
		};
	}

	const DecompressBatchState *batch_state = (const DecompressBatchState *) slot;
	return (VectorSlotBatch){
		.total_batch_rows = batch_state->total_batch_rows,
		.per_batch_context = batch_state->per_batch_context,
		.vector_qual_result = batch_state->vector_qual_result,
	};
}

/*
 * Return the arrow array or the datum (in case of a single scalar value) of
 * a column of an arrow slot as a CompressedColumnValues struct, without
 * copying the array.
 *
 * A column without an arrow array has a single value for the slot: a
 * segmentby column, a row of the rowstore, or a column whose values in the
 * segment are all NULL.
 */
static inline const CompressedColumnValues *
vector_slot_get_arrow_column_values(TupleTableSlot *slot, const Var *var)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const uint16 offset = AttrNumberGetAttrOffset(var->varattno);
	const Form_pg_attribute attr = TupleDescAttr(slot->tts_tupleDescriptor, offset);
	const ArrowArray *arrow = arrow_slot_get_array(slot, var->varattno);

	Assert(TTS_IS_ARROWTUPLE(slot));

	/* One struct per column, so that several columns can be read at once */
	if (aslot->ccvalues == NULL)
	{
		aslot->ccvalues = MemoryContextAllocZero(slot->tts_mcxt,
												 sizeof(CompressedColumnValues) *
													 slot->tts_tupleDescriptor->natts);
	}

	CompressedColumnValues *values = &aslot->ccvalues[offset];

	MemSet(values, 0, sizeof(CompressedColumnValues));

	if (arrow == NULL)
	{
		bool isnull;
		Datum value = slot_getattr(slot, var->varattno, &isnull);

		values->decompression_type = DT_Scalar;
		values->storage.scalar.isnull = isnull;
		values->storage.scalar.value = value;
	}
	else if (arrow->dictionary != NULL)
	{
		/* Dictionary-compressed (text) column */
		values->decompression_type = DT_ArrowTextDict;
		values->storage.buffers[0] = arrow->buffers[0];				/* validity */
		values->storage.buffers[1] = arrow->dictionary->buffers[1]; /* dict offsets */
		values->storage.buffers[2] = arrow->dictionary->buffers[2]; /* dict bodies */
		values->storage.buffers[3] = arrow->buffers[1];				/* indices */
		values->arrow = (ArrowArray *) arrow;
	}
	else if (attr->attlen < 0)
	{
		/* Variable-length (text) column */
		values->decompression_type = DT_ArrowText;
		values->storage.buffers[0] = arrow->buffers[0]; /* validity */
		values->storage.buffers[1] = arrow->buffers[1]; /* offsets */
		values->storage.buffers[2] = arrow->buffers[2]; /* bodies */
		values->arrow = (ArrowArray *) arrow;
	}
	else if (attr->attbyval && attr->attlen == 1)
	{
		/* Boolean column stored as a bitmap */
		values->decompression_type = DT_ArrowBits;
		values->storage.buffers[0] = arrow->buffers[0]; /* validity */
		values->storage.buffers[1] = arrow->buffers[1]; /* bits */
		values->arrow = (ArrowArray *) arrow;
	}
	else
	{
		/* Fixed-size by-value column, type is the size in bytes */
		values->decompression_type = attr->attlen;
		values->storage.buffers[0] = arrow->buffers[0]; /* validity */
		values->storage.buffers[1] = arrow->buffers[1]; /* values */
		values->arrow = (ArrowArray *) arrow;
	}

	return values;
}

/*
 * State for computing vectorized quals over the rows of either kind of
 * slot. The VectorQualState is first in all of them.
 */
typedef union VectorSlotQualState
{
	VectorQualState vqstate;
	CompressedBatchVectorQualState batch;
	ArrowVectorQualState arrow;
} VectorSlotQualState;

struct expr_cache_hash;

/*
 * Compute the arrow array or the datum (in case of single scalar value) for a
 * given expression as a CompressedColumnValues struct. Optionally use the
 * common subexpression cache.
 */
CompressedColumnValues vector_slot_evaluate_expression(DecompressContext *dcontext,
													   TupleTableSlot *slot, uint64 const *filter,
													   const Expr *argument,
													   struct expr_cache_hash *expr_cache);
