/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include "nodes/columnar_scan/vector_quals.h"
#include <access/nbtree.h>
#include <access/sdir.h>
#include <utils/memutils.h>
#include <utils/typcache.h>

#include "arrow_tts.h"
#include "hypercore_handler.h"
#include "vector_quals.h"

/*
 * Support functions to execute vectorized quals over arrow tuple table slots.
 */

/*
 * Initialize the vector qual state.
 */
void
vector_qual_state_init(ArrowVectorQualState *avqstate, List *quals, TupleTableSlot *slot)
{
	VectorQualState *vqstate = &avqstate->base;

	MemSet(avqstate, 0, sizeof(ArrowVectorQualState));
	vqstate->vectorized_quals_constified = quals;
	vqstate->per_vector_mcxt = arrow_slot_per_segment_memory_context(slot);
	vqstate->get_arrow_array = vector_qual_state_get_arrow_array;
	vqstate->num_results = TupIsNull(slot) ? 0 : arrow_slot_total_row_count(slot);
	avqstate->slot = slot;
}

/*
 * Reset the vector qual state.
 *
 * The function should be called when all values in the arrow array have been
 * processed.
 */
void
vector_qual_state_reset(ArrowVectorQualState *avqstate)
{
	VectorQualState *vqstate = &avqstate->base;

	MemoryContextReset(vqstate->per_vector_mcxt);
	/*
	 * The slot can be empty, e.g., when ending a scan that never returned a
	 * tuple (such as for EXPLAIN without ANALYZE) or that is exhausted.
	 */
	vqstate->num_results =
		TupIsNull(avqstate->slot) ? 0 : arrow_slot_total_row_count(avqstate->slot);
	arrow_slot_set_qual_result(avqstate->slot, NULL);

	/*
	 * Without filtering, the result is the rows that are visible. The
	 * bitmap belongs to the slot and is only read.
	 */
	vqstate->vector_qual_result = (uint64 *) arrow_slot_get_qual_result(avqstate->slot);
}

/*
 * Implementation of VectorQualState->get_arrow_array() for arrow tuple table
 * slots.
 *
 * Given a VectorQualState return the ArrowArray in the contained slot.
 */
const ArrowArray *
vector_qual_state_get_arrow_array(VectorQualState *vqstate, Expr *expr, bool *is_default_value)
{
	TupleTableSlot *slot = ((ArrowVectorQualState *) vqstate)->slot;
	const Var *var = castNode(Var, expr);
	const int attoff = AttrNumberGetAttrOffset(var->varattno);
	const ArrowArray *array = arrow_slot_get_array(slot, var->varattno);

	if (array == NULL)
	{
		Form_pg_attribute attr = TupleDescAttr(slot->tts_tupleDescriptor, attoff);
		/*
		 * If getting here, this is a non-compressed value or a compressed
		 * column with a default value. We can treat non-compressed values the
		 * same as default ones. It is not possible to fall back to the
		 * non-vectorized quals now, so build a single-value ArrowArray with
		 * this (default) value, check if it passes the predicate, and apply
		 * it to the entire batch.
		 */
		array = make_single_value_arrow(attr->atttypid,
										slot->tts_values[attoff],
										slot->tts_isnull[attoff]);
		*is_default_value = true;
	}
	else
	{
		*is_default_value = false;
	}

	return array;
}

/*
 * Execute vectorized filter over a vector/array of values.
 *
 * Returns the number of values filtered until the first valid value.
 */
uint32
ExecVectorQual(ArrowVectorQualState *avqstate, ExprContext *econtext)
{
	VectorQualState *vqstate = &avqstate->base;
	TupleTableSlot *slot = econtext->ecxt_scantuple;
	ScanDirection direction = econtext->ecxt_estate->es_direction;

	/* Compute the vector quals over both compressed and non-compressed
	 * tuples. In case a non-compressed tuple is filtered, return SomeRowsPass
	 * although only one row will pass. */
	if ((direction == ForwardScanDirection && arrow_slot_is_first(slot)) ||
		(direction == BackwardScanDirection && arrow_slot_is_last(slot)))
	{
		BatchQualSummary vector_qual_summary;

		/*
		 * If the segment's min/max metadata proves that all rows pass the
		 * quals (or none do), skip computing the vector filter (and the
		 * decompression it requires).
		 */
		if (arrow_slot_is_compressed(slot) &&
			vector_quals_satisfied_by_metadata(vqstate->vectorized_quals_constified, slot))
		{
			vector_qual_summary = AllRowsPass;
		}
		else if (vqstate->vectorized_quals_constified != NIL)
		{
			const uint64 *visible_rows;

			vector_qual_state_reset(avqstate);
			vector_qual_summary = vector_qual_compute(vqstate);
			visible_rows = arrow_slot_visible_rows(slot);

			/* Rows that are not visible do not pass */
			if (visible_rows != NULL && vector_qual_summary != NoRowsPass)
			{
				const size_t num_words = (vqstate->num_results + 63) / 64;

				for (size_t i = 0; i < num_words; i++)
				{
					vqstate->vector_qual_result[i] &= visible_rows[i];
				}

				vector_qual_summary =
					get_vector_qual_summary(vqstate->vector_qual_result, vqstate->num_results);
			}
		}
		else
		{
			vector_qual_summary = AllRowsPass;
		}

		switch (vector_qual_summary)
		{
			case NoRowsPass:
				return arrow_slot_total_row_count(slot);
			case AllRowsPass:
				/*
				 * If all rows pass, no need to test the vector qual for each
				 * row. This is a common case for time range conditions. The
				 * reset leaves only the visibility of the rows to check.
				 */
				vector_qual_state_reset(avqstate);
				break;
			case SomeRowsPass:
				arrow_slot_set_qual_result(slot, vqstate->vector_qual_result);
				break;
		}
	}

	/* Fast path when all rows have passed (i.e., no rows filtered) and all
	 * rows are visible. No need to check the qual result. */
	if (vqstate->vector_qual_result == NULL)
	{
		return 0;
	}

	const uint32 nrows = arrow_slot_total_row_count(slot);
	const uint32 off = arrow_slot_arrow_offset(slot);
	const uint64 *qual_result = arrow_slot_get_qual_result(slot);
	uint32 nfiltered = 0;

	if (direction == ForwardScanDirection)
	{
		for (uint32 i = off; i < nrows; i++)
		{
			if (arrow_row_is_valid(qual_result, i))
			{
				break;
			}
			nfiltered++;
		}
	}
	else
	{
		for (uint32 i = off; i > 0; i--)
		{
			if (arrow_row_is_valid(qual_result, i))
			{
				break;
			}
			nfiltered++;
		}
	}

	return nfiltered;
}

/* ------------------------------------------------------------------------
 * Segment metadata elision
 * ------------------------------------------------------------------------
 */

/*
 * Check whether the segment's min/max metadata proves that all rows in the
 * batch pass the given qual. Returns true only when the qual is provably
 * all-true for the entire segment (so the vector filter can be skipped,
 * avoiding decompression of the qual column).
 *
 * Only simple "Var <op> Const" range/equality quals on columns with min/max
 * metadata are elided; anything else returns false (no elision).
 */
static bool
qual_satisfied_by_metadata(Expr *qual, TupleTableSlot *slot)
{
	if (!IsA(qual, OpExpr) || list_length(((OpExpr *) qual)->args) != 2)
	{
		return false;
	}

	OpExpr *opexpr = (OpExpr *) qual;
	Expr *leftop = linitial(opexpr->args);
	Expr *rightop = lsecond(opexpr->args);
	Var *var = NULL;
	Const *arg = NULL;
	Oid opno = opexpr->opno;

	if (IsA(leftop, Var) && IsA(rightop, Const))
	{
		var = (Var *) leftop;
		arg = (Const *) rightop;
	}
	else if (IsA(rightop, Var) && IsA(leftop, Const))
	{
		var = (Var *) rightop;
		arg = (Const *) leftop;
		opno = get_commutator(opno);
	}
	else
	{
		return false;
	}

	if (!AttrNumberIsForUserDefinedAttr(var->varattno))
	{
		return false;
	}

	/*
	 * Only elide when the segment's min/max is available from metadata
	 * (segmentby or orderby column). For other columns, computing min/max
	 * would decompress the batch, which is more expensive than the vector
	 * filter we are trying to skip.
	 */
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	if (aslot->hcinfo == NULL)
	{
		if (!OidIsValid(slot->tts_tableOid))
		{
			return false;
		}
		Relation rel = RelationIdGetRelation(slot->tts_tableOid);
		if (!REL_IS_COLUMNAR_TAM(rel))
		{
			RelationClose(rel);
			return false;
		}
		aslot->hcinfo = RelationGetHypercoreInfo(rel);
		RelationClose(rel);
	}

	const HypercoreInfo *hcinfo = aslot->hcinfo;

	if (var->varattno > hcinfo->num_columns)
	{
		return false;
	}

	const ColumnCompressionSettings *ccs = &hcinfo->columns[AttrNumberGetAttrOffset(var->varattno)];

	/*
	 * Only elide for segmentby and orderby columns: segmentby values are
	 * exact for the whole segment, and orderby min/max metadata is
	 * maintained by compression. Other sparse-index min/max metadata can be
	 * stale after DML (deletes, updates, vacuum), which makes elision
	 * unsound. Without min/max metadata, computing the min/max would
	 * decompress the column, which costs as much as the filter.
	 */
	if (!ccs->is_segmentby && !(ccs->is_orderby && hypercore_column_has_minmax(ccs)))
	{
		return false;
	}

	/*
	 * The min/max metadata of an orderby column leaves out NULL values, which
	 * pass no strict qual, so the rows pass only if the column cannot be
	 * NULL. A segmentby value is the value of every row of the segment.
	 */
	if (!ccs->is_segmentby &&
		!TupleDescAttr(slot->tts_tupleDescriptor, AttrNumberGetAttrOffset(var->varattno))
			 ->attnotnull)
	{
		return false;
	}

	/* The segment's min/max for the qual column (from the segmentby value or
	 * the metadata, so this does not decompress the column). */
	Datum minval, maxval;
	bool isnull;

	arrow_slot_get_column_minmax(slot, var->varattno, InvalidOid, &minval, &maxval, &isnull);

	if (isnull)
	{
		/*
		 * The column is all-NULL in the segment. A strict comparison against
		 * a non-NULL constant is all-false (no elision possible for "all
		 * pass", but we could elide "no pass"; for simplicity, treat as
		 * not-elided).
		 */
		return false;
	}

	TypeCacheEntry *tce = lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY);
	int strategy = get_op_opfamily_strategy(opno, tce->btree_opf);
	Oid cmp_proc = get_opfamily_proc(tce->btree_opf, tce->type_id, tce->type_id, BTORDER_PROC);
	FmgrInfo cmp_finfo;

	fmgr_info(cmp_proc, &cmp_finfo);

	/*
	 * For a qual "col <op> c" to be provably all-true for the segment
	 * [min, max]:
	 *
	 *   col < c:  max < c
	 *   col <= c: max <= c
	 *   col = c:  min == max == c
	 *   col >= c: min >= c
	 *   col > c:  min > c
	 */
	Datum cmp_min = FunctionCall2Coll(&cmp_finfo, opexpr->inputcollid, minval, arg->constvalue);
	Datum cmp_max = FunctionCall2Coll(&cmp_finfo, opexpr->inputcollid, maxval, arg->constvalue);

	switch (strategy)
	{
		case BTLessStrategyNumber:
			return DatumGetInt32(cmp_max) < 0;
		case BTLessEqualStrategyNumber:
			return DatumGetInt32(cmp_max) <= 0;
		case BTEqualStrategyNumber:
			return DatumGetInt32(cmp_min) == 0 && DatumGetInt32(cmp_max) == 0;
		case BTGreaterEqualStrategyNumber:
			return DatumGetInt32(cmp_min) >= 0;
		case BTGreaterStrategyNumber:
			return DatumGetInt32(cmp_min) > 0;
		default:
			return false;
	}
}

/*
 * Check whether all vectorized quals are provably all-true for the segment
 * backing the arrow slot (so the vector filter can be skipped entirely).
 */
bool
vector_quals_satisfied_by_metadata(const List *quals, TupleTableSlot *slot)
{
	ListCell *lc;

	foreach (lc, quals)
	{
		Expr *qual = lfirst(lc);

		if (!qual_satisfied_by_metadata(qual, slot))
		{
			return false;
		}
	}

	return quals != NIL;
}
