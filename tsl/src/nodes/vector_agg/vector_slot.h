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
		*num_rows = arrow_slot_total_row_count(slot);
		return arrow_slot_get_qual_result(slot);
	}

	const DecompressBatchState *batch_state = (const DecompressBatchState *) slot;
	*num_rows = batch_state->total_batch_rows;
	return batch_state->vector_qual_result;
}

/*
 * Get the per-batch memory context for allocating batch-scoped results
 * (used by the columnar result machinery and qual evaluation). For arrow
 * slots, this is the slot's per-segment memory context.
 */
static inline MemoryContext
vector_slot_per_batch_mcxt(TupleTableSlot *slot)
{
	if (TTS_IS_ARROWTUPLE(slot))
	{
		return arrow_slot_per_segment_memory_context(slot);
	}

	const DecompressBatchState *batch_state = (const DecompressBatchState *) slot;
	return batch_state->per_batch_context;
}

/*
 * Get the number of rows in the batch.
 */
static inline uint16
vector_slot_total_row_count(const TupleTableSlot *slot)
{
	if (TTS_IS_ARROWTUPLE(slot))
	{
		return arrow_slot_total_row_count(slot);
	}

	const DecompressBatchState *batch_state = (const DecompressBatchState *) slot;
	return batch_state->total_batch_rows;
}

/*
 * Set the qual result bitmap on the slot.
 */
static inline void
vector_slot_set_qual_result(TupleTableSlot *slot, const uint64 *qual_result)
{
	if (TTS_IS_ARROWTUPLE(slot))
	{
		arrow_slot_set_qual_result(slot, qual_result);
		return;
	}

	DecompressBatchState *batch_state = (DecompressBatchState *) slot;
	batch_state->vector_qual_result = qual_result;
}

/*
 * Get the slot to use for expression evaluation (the batch's embedded slot
 * for a DecompressBatchState, or the slot itself for an arrow slot).
 */
static inline TupleTableSlot *
vector_slot_expr_slot(TupleTableSlot *slot)
{
	if (TTS_IS_ARROWTUPLE(slot))
	{
		return slot;
	}

	DecompressBatchState *batch_state = (DecompressBatchState *) slot;
	return &batch_state->decompressed_scan_slot_data.base;
}

/*
 * Return the arrow array or the datum (in case of a single scalar value) for
 * a given attribute as a CompressedColumnValues struct. For arrow slots, the
 * value is filled into the slot's embedded ccvalues struct on demand.
 */
static inline const CompressedColumnValues *
vector_slot_get_compressed_column_values(TupleTableSlot *slot, const AttrNumber attnum)
{
	const uint16 offset = AttrNumberGetAttrOffset(attnum);

	if (TTS_IS_ARROWTUPLE(slot))
	{
		ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
		const ArrowArray *arrow = arrow_slot_get_array(slot, attnum);

		/* Allocate the per-column ccvalues array lazily on first use. */
		if (aslot->ccvalues == NULL)
		{
			aslot->ccvalues = MemoryContextAllocZero(slot->tts_mcxt,
													 sizeof(CompressedColumnValues) *
														 slot->tts_tupleDescriptor->natts);
		}

		CompressedColumnValues *values = &aslot->ccvalues[offset];
		int16 attlen = TupleDescAttr(slot->tts_tupleDescriptor, offset)->attlen;

		MemSet(values, 0, sizeof(CompressedColumnValues));

		if (arrow == NULL)
		{
			bool isnull;
			Datum value = slot_getattr(slot, attnum, &isnull);

			values->decompression_type = DT_Scalar;
			values->storage.scalar.isnull = isnull;
			values->storage.scalar.value = value;
		}
		else if (attlen > 0)
		{
			Assert(arrow->dictionary == NULL);
			values->decompression_type = attlen;
			values->arrow = (ArrowArray *) arrow;
			values->storage.buffers[0] = arrow->buffers[0];
			values->storage.buffers[1] = arrow->buffers[1];
		}
		else if (arrow->dictionary)
		{
			values->decompression_type = DT_ArrowTextDict;
			values->storage.buffers[0] = arrow->buffers[0];
			values->storage.buffers[1] = arrow->dictionary->buffers[1];
			values->storage.buffers[2] = arrow->dictionary->buffers[2];
			values->storage.buffers[3] = arrow->buffers[1];
		}
		else
		{
			values->decompression_type = DT_ArrowText;
			values->storage.buffers[0] = arrow->buffers[0];
			values->storage.buffers[1] = arrow->buffers[1];
			values->storage.buffers[2] = arrow->buffers[2];
			values->storage.buffers[3] = NULL;
		}

		return values;
	}

	const DecompressBatchState *batch_state = (const DecompressBatchState *) slot;
	const CompressedColumnValues *values = &batch_state->compressed_columns[offset];
	return values;
}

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
