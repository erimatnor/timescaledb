/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <nodes/execnodes.h>

#include "nodes/columnar_scan/vector_quals.h"

/*
 * Vector qual state for arrow tuple table slots.
 *
 * Wraps the generic VectorQualState with the arrow slot that the quals are
 * evaluated over, so that the get_arrow_array() callback can find the arrow
 * arrays.
 */
typedef struct ArrowVectorQualState
{
	VectorQualState base;
	TupleTableSlot *slot;
} ArrowVectorQualState;

extern void vector_qual_state_init(ArrowVectorQualState *avqstate, List *quals,
								   TupleTableSlot *slot);
extern void vector_qual_state_reset(ArrowVectorQualState *avqstate);
extern const ArrowArray *vector_qual_state_get_arrow_array(VectorQualState *vqstate, Expr *expr,
														   bool *is_default_value);
extern uint16 ExecVectorQual(ArrowVectorQualState *avqstate, ExprContext *econtext);
extern bool vector_quals_satisfied_by_metadata(const List *quals, TupleTableSlot *slot);
