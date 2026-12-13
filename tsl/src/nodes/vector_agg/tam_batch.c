/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/attnum.h>
#include <executor/executor.h>
#include <utils/memutils.h>

#include "tam_batch.h"

#include "hypercore/arrow_tts.h"
#include "nodes/vector_agg/exec.h"

/*
 * Wrap the ArrowArray of a compressed column into a CompressedColumnValues
 * struct. This is zero-copy: the buffers just point into the ArrowArray
 * owned by the slot's arrow column cache.
 */
static void
column_values_from_arrow(CompressedColumnValues *column_values, const ArrowArray *arrow,
						 const Form_pg_attribute attr)
{
	if (arrow->dictionary != NULL)
	{
		/* Dictionary-compressed (text) column */
		column_values->decompression_type = DT_ArrowTextDict;
		column_values->storage.buffers[0] = arrow->buffers[0];			   /* validity */
		column_values->storage.buffers[1] = arrow->dictionary->buffers[1]; /* dict offsets */
		column_values->storage.buffers[2] = arrow->dictionary->buffers[2]; /* dict bodies */
		column_values->storage.buffers[3] = arrow->buffers[1];			   /* indices */
	}
	else if (attr->attlen < 0)
	{
		/* Variable-length (text) column */
		column_values->decompression_type = DT_ArrowText;
		column_values->storage.buffers[0] = arrow->buffers[0]; /* validity */
		column_values->storage.buffers[1] = arrow->buffers[1]; /* offsets */
		column_values->storage.buffers[2] = arrow->buffers[2]; /* bodies */
	}
	else if (attr->attbyval && attr->attlen == 1)
	{
		/* Boolean column stored as a bitmap */
		column_values->decompression_type = DT_ArrowBits;
		column_values->storage.buffers[0] = arrow->buffers[0]; /* validity */
		column_values->storage.buffers[1] = arrow->buffers[1]; /* bits */
	}
	else
	{
		/* Fixed-size by-value column, type is the size in bytes */
		column_values->decompression_type = attr->attlen;
		column_values->storage.buffers[0] = arrow->buffers[0]; /* validity */
		column_values->storage.buffers[1] = arrow->buffers[1]; /* values */
	}

	column_values->arrow = (ArrowArray *) arrow;
}

/*
 * Fill the batch state from the given arrow slot. The slot must hold a
 * compressed tuple (i.e., a batch of rows in Arrow format).
 */
static void
tam_batch_set_arrow_slot(TamBatchState *state, TupleTableSlot *slot)
{
	DecompressBatchState *batch_state = state->batch_state;
	const TupleDesc tupdesc = slot->tts_tupleDescriptor;

	Assert(TTS_IS_ARROWTUPLE(slot));
	Assert(!arrow_slot_is_compressed(slot) || !arrow_slot_is_consumed(slot));

	/*
	 * Clear the batch slot before resetting the per-batch memory, which the
	 * previous batch's slot contents may point into, and before storing the
	 * new batch below (ExecStoreVirtualTuple() requires an empty slot). This
	 * follows compressed_batch_discard_tuples().
	 */
	ExecClearTuple(&batch_state->decompressed_scan_slot_data.base);
	MemoryContextReset(batch_state->per_batch_context);

	batch_state->total_batch_rows = arrow_slot_total_row_count(slot);
	batch_state->next_batch_row = 0;

	/*
	 * The vectorized filters of the Hypercore scan have already been applied
	 * to the slot, so pick up the resulting bitmap. A NULL bitmap means all
	 * rows pass.
	 */
	batch_state->vector_qual_result = arrow_slot_get_qual_result(slot);

	for (int i = 0; i < tupdesc->natts; i++)
	{
		const Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		CompressedColumnValues *column_values = &batch_state->compressed_columns[i];

		if (attr->attisdropped)
		{
			/* Should not be referenced by the aggregation, but mark as invalid
			 * just in case. */
			column_values->decompression_type = DT_Invalid;
			continue;
		}

		ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

		/*
		 * A compressed column that is not referenced by the aggregation and
		 * is not a segmentby column does not need to be read at all: skip it
		 * without calling arrow_slot_get_array (which does arrow cache work
		 * even when it returns NULL for unreferenced columns).
		 */
		if (TTS_IS_ARROWTUPLE(slot) && aslot->referenced_attrs != NULL &&
			!aslot->referenced_attrs[AttrNumberGetAttrOffset(attr->attnum)] &&
			!aslot->segmentby_attrs[AttrNumberGetAttrOffset(attr->attnum)])
		{
			column_values->decompression_type = DT_Invalid;
			continue;
		}

		const ArrowArray *arrow = arrow_slot_get_array(slot, attr->attnum);

		if (arrow == NULL)
		{
			/*
			 * No arrow array for this column. A compressed column that is
			 * neither segmentby nor referenced by the aggregation does not
			 * need to be read at all: skip it instead of decompressing it
			 * (reading it would trigger decompression via slot_getattr).
			 * Segmentby columns and non-compressed tuples have their value
			 * already in the slot in Postgres Datum format, and so does a
			 * referenced compressed column that has no data in the segment,
			 * because all its values are NULL or it was added after the
			 * segment was compressed.
			 */
			if (TTS_IS_ARROWTUPLE(slot) && arrow_slot_is_compressed(slot) &&
				!aslot->segmentby_attrs[AttrNumberGetAttrOffset(attr->attnum)] &&
				aslot->referenced_attrs != NULL &&
				!aslot->referenced_attrs[AttrNumberGetAttrOffset(attr->attnum)])
			{
				column_values->decompression_type = DT_Invalid;
				continue;
			}

			bool isnull;
			Datum value = slot_getattr(slot, attr->attnum, &isnull);

			column_values->decompression_type = DT_Scalar;
			column_values->output_value = NULL;
			column_values->output_isnull = NULL;
			column_values->storage.scalar.isnull = isnull;
			column_values->storage.scalar.value = value;
			column_values->arrow = NULL;
		}
		else
		{
			column_values_from_arrow(column_values, arrow, attr);
		}
	}

	/* Mark the slot as storing a tuple so that the batch state can be passed
	 * around as a regular TupleTableSlot. */
	ExecStoreVirtualTuple(&batch_state->decompressed_scan_slot_data.base);
}

/*
 * Get the next batch from the child scan. Returns the batch state as a
 * TupleTableSlot, or NULL when the input is exhausted (in which case
 * *input_ended is set to true).
 */
TupleTableSlot *
tam_batch_get_next_slot(TamBatchState *state, List *pg_quals, struct expr_cache_hash *expr_cache,
						bool *input_ended)
{
	TupleTableSlot *slot = state->arrow_slot;

	do
	{
		if (slot != NULL && !TupIsNull(slot))
		{
			Assert(TTS_IS_ARROWTUPLE(slot));

			/* The entire previous batch should have been aggregated (or
			 * filtered out) when we get here, so mark it as consumed to get
			 * the next batch (or end) when reading the next slot. */
			arrow_slot_mark_consumed(slot);
		}

		slot = ExecProcNode(state->dcontext.ps);

		if (TupIsNull(slot))
		{
			/* The input has ended. */
			*input_ended = true;
			return NULL;
		}

		/* Filtering should have happened in the scan node below, so the slot
		 * should not be consumed here. */
		Assert(TTS_IS_ARROWTUPLE(slot));

		/* The rows before the current one were filtered by the scan */
		const uint16 skipped_rows = arrow_slot_arrow_offset(slot);

		state->arrow_slot = slot;
		tam_batch_set_arrow_slot(state, slot);

		/*
		 * If we have PG quals, evaluate them in the columnar pipeline on top
		 * of the scan's vectorized filters. This mirrors
		 * compressed_batch_get_next_slot(). If the quals filter out all
		 * rows, the batch is discarded (which resets its qual result to
		 * "all rows pass"), so it must not be returned for aggregation:
		 * read the next batch instead.
		 */
		if (pg_quals)
		{
			vector_agg_evaluate_postgres_quals(&state->dcontext,
											   state->batch_state,
											   pg_quals,
											   expr_cache);
		}

		/*
		 * Update the EXPLAIN instrumentation of the child scan for the rows
		 * of the batch. The scan counted the slot as one returned row, and
		 * the rows before it as filtered, but the batch is aggregated as a
		 * whole: count all the rows that pass the filters as returned, and
		 * the others as filtered. A batch that the quals above discarded is
		 * already counted as filtered.
		 */
		if (state->dcontext.ps->instrument)
		{
			const DecompressBatchState *batch_state = state->batch_state;
			const int total_rows = batch_state->total_batch_rows;

			if (batch_state->next_batch_row >= total_rows)
			{
				state->dcontext.ps->instrument->tuplecount -= 1;
				InstrCountFiltered1(state->dcontext.ps, -skipped_rows);
			}
			else
			{
				const int passed_rows =
					arrow_num_valid(batch_state->vector_qual_result, total_rows);

				state->dcontext.ps->instrument->tuplecount += passed_rows - 1;
				InstrCountFiltered1(state->dcontext.ps, total_rows - passed_rows - skipped_rows);
			}
		}
	} while (state->batch_state->next_batch_row >= state->batch_state->total_batch_rows);

	return &state->batch_state->decompressed_scan_slot_data.base;
}

TamBatchState *
tam_batch_state_create(PlanState *child_ps, TupleDesc tupdesc)
{
	const int ncolumns = tupdesc->natts;
	TamBatchState *state = palloc0(sizeof(TamBatchState));

	/*
	 * Build a minimal decompression context. The aggregation machinery uses
	 * it for mapping uncompressed attribute numbers to column offsets and
	 * for EXPLAIN instrumentation of the child scan.
	 */
	state->dcontext = (DecompressContext){
		.ps = child_ps,
		.num_data_columns = ncolumns,
		.compressed_chunk_columns = palloc0(ncolumns * sizeof(CompressionColumnDescription)),
	};

	for (int i = 0; i < ncolumns; i++)
	{
		const Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		state->dcontext.compressed_chunk_columns[i] = (CompressionColumnDescription){
			.type = COMPRESSED_COLUMN,
			.typid = attr->atttypid,
			.value_bytes = attr->attlen,
			.by_value = attr->attbyval,
			.custom_scan_attno = attr->attnum,
			.uncompressed_chunk_attno = attr->attnum,
			.compressed_scan_attno = attr->attnum,
		};
	}

	/* Allocate the batch state with space for all data columns. This follows
	 * batch_array_init() and compressed_batch_lazy_init(). */
	state->batch_state =
		palloc0(sizeof(DecompressBatchState) + sizeof(CompressedColumnValues) * ncolumns);

	DecompressBatchState *batch_state = state->batch_state;
	batch_state->per_batch_context = AllocSetContextCreate(CurrentMemoryContext,
														   "Hypercore vectoragg batch",
														   ALLOCSET_DEFAULT_SIZES);

	/* Initialize the embedded virtual slot, following
	 * compressed_batch_lazy_init(). */
	TupleTableSlot *slot = &batch_state->decompressed_scan_slot_data.base;
	slot->type = T_TupleTableSlot;
	slot->tts_flags = TTS_FLAG_EMPTY | TTS_FLAG_FIXED;
	slot->tts_tupleDescriptor = tupdesc;
	slot->tts_mcxt = CurrentMemoryContext;
	slot->tts_nvalid = 0;
	slot->tts_values =
		palloc0(MAXALIGN(tupdesc->natts * sizeof(Datum)) + MAXALIGN(tupdesc->natts * sizeof(bool)));
	slot->tts_isnull =
		(bool *) ((char *) slot->tts_values) + MAXALIGN(tupdesc->natts * sizeof(Datum));
	memset(slot->tts_isnull, true, tupdesc->natts * sizeof(bool));

	/* The batch is passed around as a virtual tuple slot. */
	*((const TupleTableSlotOps **) &slot->tts_ops) = &TTSOpsVirtual;
	slot->tts_ops->init(slot);

	return state;
}

void
tam_batch_state_destroy(TamBatchState *state)
{
	if (state->batch_state->per_batch_context != NULL)
	{
		MemoryContextDelete(state->batch_state->per_batch_context);
		state->batch_state->per_batch_context = NULL;
	}

	pfree(state->batch_state);
	pfree(state->dcontext.compressed_chunk_columns);
	pfree(state);
}
