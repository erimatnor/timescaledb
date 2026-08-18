/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <executor/tuptable.h>
#include <nodes/execnodes.h>

#include "nodes/columnar_scan/compressed_batch.h"
#include "nodes/columnar_scan/decompress_context.h"

/*
 * Adapter that lets the vectorized aggregation node consume
 * ArrowTupleTableSlots produced by a Hypercore TAM scan (ArrowScan) as if
 * they were DecompressBatchStates coming from a ColumnarScan.
 *
 * The Hypercore TAM scan already returns decompressed data in Arrow format,
 * so the adapter only has to wrap the per-column ArrowArrays into
 * CompressedColumnValues structs (zero-copy) and provide the batch metadata
 * (row count, vectorized qual result, per-batch memory context) that the
 * vectorized aggregation machinery expects.
 */
typedef struct TamBatchState
{
	/* Minimal decompression context needed by the aggregation machinery,
	 * mostly for mapping uncompressed attribute numbers to column offsets
	 * and for EXPLAIN instrumentation. */
	DecompressContext dcontext;

	/* The batch state presented to the aggregation machinery. Allocated with
	 * space for num_data_columns CompressedColumnValues. */
	DecompressBatchState *batch_state;

	/* The current arrow slot from the child scan, if any. */
	TupleTableSlot *arrow_slot;
} TamBatchState;

extern TamBatchState *tam_batch_state_create(PlanState *child_ps, TupleDesc tupdesc);
extern void tam_batch_state_destroy(TamBatchState *state);
struct expr_cache_hash;

extern TupleTableSlot *tam_batch_get_next_slot(TamBatchState *state, List *pg_quals,
											   struct expr_cache_hash *expr_cache,
											   bool *input_ended);
