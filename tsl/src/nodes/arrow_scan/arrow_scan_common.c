/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Shared code for arrow-producing scan nodes (ArrowScan, ArrowIndexScan).
 *
 * These nodes differ only in their tuple source (a TAM table scan vs an
 * index-driven segment scan). Everything downstream of fetching an arrow
 * slot is shared here: qual classification at plan time, segmentby and
 * vectorized qual application, and projection.
 */

#include <postgres.h>

#include <math.h>

#include <access/htup_details.h>
#include <access/relscan.h>
#include <access/tableam.h>
#include <executor/executor.h>
#include <executor/tuptable.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/paths.h>
#include <utils/lsyscache.h>
#include <utils/typcache.h>

#include "arrow_scan_common.h"
#include "guc.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/vector_quals.h"
#include "nodes/columnar_scan/vector_quals.h"

bool
match_relvar(Expr *expr, Index relid)
{
	if (IsA(expr, Var))
	{
		Var *v = castNode(Var, expr);

		if ((Index) v->varno == relid)
		{
			return true;
		}
	}
	return false;
}

static bool
segmentby_qual_walker(Node *qual, QualProcessState *qpc)
{
	if (qual == NULL)
	{
		return false;
	}

	if (IsA(qual, Var) && (Index) castNode(Var, qual)->varno == qpc->relid)
	{
		const Var *v = castNode(Var, qual);

		if (AttrNumberIsForUserDefinedAttr(v->varattno))
		{
			HypercoreInfo *hcinfo = RelationGetHypercoreInfo(qpc->rel);
			const ColumnCompressionSettings *ccs =
				&hcinfo->columns[AttrNumberGetAttrOffset(v->varattno)];
			qpc->relvar_found = true;

			if (!ccs->is_segmentby)
			{
				return true;
			}
		}
	}

	return expression_tree_walker(qual, segmentby_qual_walker, qpc);
}

/*
 * Split "quals" into those that apply on segmentby columns and those that do
 * not.
 */
static void
process_segmentby_quals(QualProcessState *qpc, List *quals)
{
	ListCell *lc;

	qpc->relvar_found = false;

	foreach (lc, quals)
	{
		Expr *qual = lfirst(lc);

		if (!segmentby_qual_walker((Node *) qual, qpc) && qpc->relvar_found)
		{
			qpc->segmentby_quals = lappend(qpc->segmentby_quals, qual);
		}
		else
		{
			qpc->nonsegmentby_quals = lappend(qpc->nonsegmentby_quals, qual);
		}
	}
}

/*
 * Process OP-like expression.
 *
 * Returns true if the qual should be kept as a regular qual filter in the
 * scan, or false if it should not be kept.
 *
 * Note that only scankeys on segmentby columns can completely replace a
 * qual. Scankeys on other (compressed) columns will be transformed into
 * scankeys on metadata columns, and those filters are not 100% accurate so
 * the original qual must be kept.
 */
static bool
process_opexpr(QualProcessState *qpi, OpExpr *opexpr)
{
	Expr *leftop, *rightop, *expr = NULL;
	Var *relvar = NULL;
	Datum scanvalue = 0;
	bool argfound = false;
	Oid opno = opexpr->opno;
	Oid vartype_left = InvalidOid;
	Oid vartype_right = InvalidOid;
	Oid vartype = InvalidOid;

	/* OpExpr always has 1 or 2 arguments */
	Assert(is_opclause(opexpr) &&
		   (list_length(opexpr->args) == 1 || list_length(opexpr->args) == 2));

	if (opexpr->opresulttype != BOOLOID)
	{
		return true;
	}

	if (list_length(opexpr->args) != 2)
	{
		return true;
	}

	leftop = (Expr *) get_leftop(opexpr);
	rightop = (Expr *) get_rightop(opexpr);

	/* Strip any relabeling */
	if (IsA(leftop, RelabelType))
	{
		vartype_left = ((RelabelType *) leftop)->resulttype;
		leftop = ((RelabelType *) leftop)->arg;
	}
	if (IsA(rightop, RelabelType))
	{
		vartype_right = ((RelabelType *) rightop)->resulttype;
		rightop = ((RelabelType *) rightop)->arg;
	}

	/*
	 * Find a Var reference in either left or right operand. If an operand was
	 * relabeled, the vartype must be the original relabel result type instead
	 * of the Var's type.
	 */
	if (match_relvar(leftop, qpi->relid))
	{
		relvar = castNode(Var, leftop);
		expr = rightop;
		vartype = OidIsValid(vartype_left) ? vartype_left : relvar->vartype;
	}
	else if (match_relvar(rightop, qpi->relid))
	{
		relvar = castNode(Var, rightop);
		expr = leftop;
		vartype = OidIsValid(vartype_right) ? vartype_right : relvar->vartype;
		opno = get_commutator(opexpr->opno);
	}
	else
	{
		/* If neither right nor left argument is a variable, we
		 * don't use it as scan key */
		return true;
	}

	if (!OidIsValid(opno) || !op_strict(opno))
	{
		return true;
	}

	Assert(expr != NULL);

	if (IsA(expr, Const))
	{
		Const *c = castNode(Const, expr);
		scanvalue = c->constvalue;
		argfound = true;
	}

	HypercoreInfo *hcinfo = RelationGetHypercoreInfo(qpi->rel);
	const ColumnCompressionSettings *ccs =
		&hcinfo->columns[AttrNumberGetAttrOffset(relvar->varattno)];

	/* Add a scankey if this is a segmentby column or the column
	 * has min/max metadata */
	if (argfound && (ccs->is_segmentby || hypercore_column_has_minmax(ccs)))
	{
		TypeCacheEntry *tce = lookup_type_cache(vartype, TYPECACHE_BTREE_OPFAMILY);
		int op_strategy = get_op_opfamily_strategy(opno, tce->btree_opf);

		if (op_strategy != InvalidStrategy)
		{
			Oid op_lefttype;
			Oid op_righttype;

			get_op_opfamily_properties(opno,
									   tce->btree_opf,
									   false,
									   &op_strategy,
									   &op_lefttype,
									   &op_righttype);

			Assert(relvar != NULL);

			if (qpi->scankeys != NULL)
			{
				ScanKeyEntryInitialize(&qpi->scankeys[qpi->nscankeys++],
									   0,
									   relvar->varattno,
									   op_strategy,
									   op_righttype,
									   opexpr->inputcollid,
									   opexpr->opfuncid,
									   scanvalue);
			}

			qpi->scankey_quals = lappend(qpi->scankey_quals, opexpr);

			return !ccs->is_segmentby;
		}
	}

	return true;
}

/*
 * Utility function to extract quals that can be used as scankeys.

 * Thus, this function is designed to be called over two passes: one at plan
 * time to split the quals into scankey quals and remaining quals, and one at
 * execution time to populate a scankey array with the scankey quals found in
 * the first pass.
 *
 * The scankey quals collected in pass 1 is used for EXPLAIN.
 *
 * Returns the remaining quals that cannot be made into scankeys. The scankey
 * quals are returned in the QualProcessInfo.
 */
List *
process_scan_key_quals(QualProcessState *qpi, const List *quals)
{
	ListCell *lc;
	List *remaining_quals = NIL;

	foreach (lc, quals)
	{
		Expr *qual = lfirst(lc);
		bool keep_qual = true;

		if (!contain_volatile_functions((Node *) qual))
		{
			switch (nodeTag(qual))
			{
				case T_OpExpr:
					keep_qual = process_opexpr(qpi, castNode(OpExpr, qual));
					break;
				case T_ScalarArrayOpExpr:
					/*
					 * Currently cannot pushing down "foo IN (1, 3)". The
					 * expression can be transformed into a scankey, but it
					 * only works for index scans.
					 */
					break;
				case T_NullTest:
					/*
					 * "foo IS NULL"
					 *
					 * Not pushed down currently.
					 */
					break;
				default:
					break;
			}
		}

		if (keep_qual)
		{
			remaining_quals = lappend(remaining_quals, qual);
		}
	}

	return remaining_quals;
}

/*
 * Classify quals into the following:
 *
 * 1. Scankey quals: quals that can be pushed down to the TAM as
 *    scankeys. This includes most quals on segmentby columns, and orderby
 *    columns that have min/max metadata.
 *
 * 2. Vectorized quals: quals that can be executed as vectorized filters.
 *
 * 3. Non-vectorized quals: regular quals that should be executed in the
 *    columnar scan node.
 *
 * Note that category (3) might include quals from category (1) (scankeys)
 * because some scankeys that apply to compressed columns that have min/max
 * metadata might not exclude all data, so the regular quals need to be
 * applied after.
 *
 * Scankey quals are only split off when scankey_pushdown is true. A scan
 * node that cannot apply table scan keys must pass false, or the quals that
 * would become scankeys are lost.
 */
void
classify_quals(QualProcessState *qpi, const VectorQualInfo *vqinfo, List *quals,
			   bool scankey_pushdown)
{
	ListCell *lc;
	List *nonscankey_quals = quals;

	Assert(qpi->relid > 0);

	if (scankey_pushdown)
	{
		nonscankey_quals = process_scan_key_quals(qpi, quals);
	}

	foreach (lc, nonscankey_quals)
	{
		Node *source_qual = lfirst(lc);
		Node *vectorized_qual = vector_qual_make(source_qual, vqinfo);

		if (vectorized_qual)
		{
			TS_DEBUG_LOG("qual identified as vectorizable: %s", nodeToString(vectorized_qual));
			qpi->vectorized_quals = lappend(qpi->vectorized_quals, vectorized_qual);
		}
		else
		{
			TS_DEBUG_LOG("qual identified as non-vectorized qual: %s", nodeToString(source_qual));
			qpi->nonvectorized_quals = lappend(qpi->nonvectorized_quals, source_qual);
		}
	}

	process_segmentby_quals(qpi, qpi->nonvectorized_quals);
}

ScanKey
create_scankeys_from_quals(Relation rel, Index relid, const List *quals)
{
	unsigned capacity = list_length(quals);
	QualProcessState qpi = {
		.rel = rel,
		.relid = relid,
		.scankeys = palloc0(sizeof(ScanKeyData) * capacity),
		.scankeys_capacity = capacity,
	};

	process_scan_key_quals(&qpi, quals);

	return qpi.scankeys;
}

pg_attribute_always_inline TupleTableSlot *
exec_projection(SimpleProjInfo *spi)
{
	TupleTableSlot *result_slot = spi->pi->pi_state.resultslot;

	/* Check for special case when projecting zero scan attributes. This could
	 * be, e.g., count(*)-type queries. */
	if (spi->numprojattrs == 0)
	{
		if (TTS_EMPTY(result_slot))
		{
			return ExecStoreVirtualTuple(result_slot);
		}

		return result_slot;
	}

	/* If there's a projection map, it is possible to do a simple projection,
	 * i.e., return a subset of the scan attributes (or a different order). */
	if (spi->projmap != NULL)
	{
		TupleTableSlot *slot = spi->pi->pi_exprContext->ecxt_scantuple;

		slot_getsomeattrs(slot, AttrOffsetGetAttrNumber(spi->maxprojattoff));

		for (int i = 0; i < spi->numprojattrs; i++)
		{
			result_slot->tts_values[i] = slot->tts_values[spi->projmap[i]];
			result_slot->tts_isnull[i] = slot->tts_isnull[spi->projmap[i]];
		}

		ExecClearTuple(result_slot);
		return ExecStoreVirtualTuple(result_slot);
	}

	/* Fall back to regular projection */
	ResetExprContext(spi->pi->pi_exprContext);

	return ExecProject(spi->pi);
}

bool
should_project(const CustomScanState *state)
{
	const CustomScan *scan = castNode(CustomScan, state->ss.ps.plan);
	return scan->flags & CUSTOMPATH_SUPPORT_PROJECTION;
}

static inline bool
should_check_segmentby_qual(ScanDirection direction, const TupleTableSlot *slot)
{
	if (likely(direction == ForwardScanDirection))
	{
		return arrow_slot_is_first(slot);
	}

	Assert(direction == BackwardScanDirection);
	return arrow_slot_is_last(slot);
}

/*
 * Filter tuple by segmentby quals.
 *
 * Quals on segmentby columns require no decompression and can filter all
 * values in the arrow slot in one go since the value of a segmentby column is
 * the same for the entire arrow array.
 *
 * Similarly, if the arrow slot passes the filter, the segmentby quals don't
 * need to be checked again until the next array is processed.
 */
bool
ExecSegmentbyQual(ExprState *qual, ExprContext *econtext)
{
	TupleTableSlot *slot = econtext->ecxt_scantuple;
	ScanDirection direction = econtext->ecxt_estate->es_direction;

	Assert(direction == ForwardScanDirection || direction == BackwardScanDirection);
	Assert(TTS_IS_ARROWTUPLE(slot));

	if (qual == NULL || !should_check_segmentby_qual(direction, slot))
	{
		return true;
	}

	Assert(!arrow_slot_is_consumed(slot));
	return arrow_slot_exec_segmentby_qual(slot, qual, econtext);
}

/*
 * Try to create simple projection state.
 *
 * A simple projection is one where it is possible to just copy a subset of
 * attribute values to the projection slot, or the attributes are in a
 * different order. No reason to fire up PostgreSQL's expression execution
 * engine for those simple cases.
 *
 * If simple projection is not possible (e.g., there are some non-Var
 * attributes), then fall back to PostgreSQL projection.
 */
void
create_simple_projection_state_if_possible(SimpleProjInfo *sprojinfo, ScanState *ss)
{
	ProjectionInfo *projinfo = ss->ps.ps_ProjInfo;
	const TupleDesc projdesc = ss->ps.ps_ResultTupleDesc;
	const List *targetlist = ss->ps.plan->targetlist;
	int16 *projmap;
	ListCell *lc;
	int i = 0;

	/* Should not try to create simple projection if there is no projection */
	Assert(projinfo);
	Assert(list_length(targetlist) == projdesc->natts);

	sprojinfo->numprojattrs = list_length(targetlist);
	sprojinfo->maxprojattoff = -1;
	sprojinfo->pi = projinfo;

	/* If there's nothing to projecct, just return */
	if (sprojinfo->numprojattrs == 0)
	{
		return;
	}

	projmap = palloc(sizeof(int16) * projdesc->natts);

	/* Check for attributes referenced in targetlist and create the simple
	 * projection map. */
	foreach (lc, targetlist)
	{
		const TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Expr *expr = tle->expr;

		switch (expr->type)
		{
			case T_Var:
			{
				const Var *var = castNode(Var, expr);
				AttrNumber attno = var->varattno;
				int16 attoff;

				if (!AttrNumberIsForUserDefinedAttr(attno))
				{
					/* Special Var, so assume simple projection is not possible */
					pfree(projmap);
					return;
				}

				attoff = AttrNumberGetAttrOffset(attno);
				Assert((Index) var->varno == ((Scan *) ss->ps.plan)->scanrelid);
				projmap[i++] = attoff;

				if (attoff > sprojinfo->maxprojattoff)
				{
					sprojinfo->maxprojattoff = attoff;
				}

				break;
			}
			default:
				/* Targetlist has a non-Var node, so simple projection not possible */
				pfree(projmap);
				return;
		}
	}

	Assert(i == sprojinfo->numprojattrs);
	sprojinfo->projmap = projmap;
}

bool *
arrow_scan_build_vector_attrs(const ColumnCompressionSettings *columns, int numcolumns)
{
	bool *vector_attrs = palloc0(sizeof(bool) * (numcolumns + 1));

	for (int i = 0; i < numcolumns; i++)
	{
		const ColumnCompressionSettings *column = &columns[i];
		AttrNumber attnum = AttrOffsetGetAttrNumber(i);

		Assert(column->attnum == attnum || column->attnum == InvalidAttrNumber);
		vector_attrs[attnum] =
			(!column->is_segmentby && column->attnum != InvalidAttrNumber &&
			 tsl_get_decompress_all_function(compression_get_default_algorithm(column->typid),
											 column->typid) != NULL);
	}
	return vector_attrs;
}

/*
 * Number of parallel workers for a scan of the relation.
 *
 * The work of a scan is proportional to the decompressed data, not to the
 * pages of the relation, which are mostly the compressed relation's TOAST
 * pages and the rowstore. Size the scan by the pages that the decompressed
 * rows would take, as ColumnarScan does for plain compressed chunks.
 */
int
arrow_scan_parallel_workers(const RelOptInfo *rel)
{
	const double bytes =
		rel->tuples * (MAXALIGN(rel->reltarget->width) + MAXALIGN(SizeofHeapTupleHeader));
	const double pages = Max(ceil(bytes / BLCKSZ), rel->pages);

	return compute_parallel_worker((RelOptInfo *) rel, pages, -1, max_parallel_workers_per_gather);
}

/* ------------------------------------------------------------------------
 * Shared qual execution
 * ------------------------------------------------------------------------
 */

/*
 * Initialize the shared qual-execution state: constify the vectorized quals
 * (folding params and stable expressions to constants), set up the vector
 * qual state, and try to create a simple projection.
 */
void
arrow_scan_quals_init(ArrowScanQualState *aqstate, ScanState *ss, List *vectorized_quals_orig)
{
	PlannerGlobal glob = {
		.boundParams = ss->ps.state->es_param_list_info,
	};
	PlannerInfo root = {
		.glob = &glob,
	};
	ListCell *lc;
	List *vectorized_quals_constified = NIL;

	foreach (lc, vectorized_quals_orig)
	{
		Node *constified = estimate_expression_value(&root, (Node *) lfirst(lc));
		vectorized_quals_constified = lappend(vectorized_quals_constified, constified);
	}

	vector_qual_state_init(&aqstate->vqstate, vectorized_quals_constified, ss->ss_ScanTupleSlot);

	if (ss->ps.ps_ProjInfo)
	{
		create_simple_projection_state_if_possible(&aqstate->sprojinfo, ss);
	}
}

/*
 * Shared scan loop for arrow-producing scan nodes, modeled on PostgreSQL's
 * ExecScan: fetch the next tuple via the fetch callback, then apply
 * segmentby quals, vectorized quals (with batch skip-ahead), regular quals,
 * and projection. The nodes only provide the fetch callback for their tuple
 * source (a TAM table scan or an index-driven segment scan).
 */
TupleTableSlot *
arrow_scan_exec_quals(ArrowScanQualState *aqstate, ScanState *ss, ArrowScanFetchFn fetch,
					  void *fetch_state)
{
	PlanState *node = &ss->ps;
	EState *estate = ss->ps.state;
	ExprContext *econtext = ss->ps.ps_ExprContext;
	ExprState *qual = ss->ps.qual;
	ScanDirection direction = estate->es_direction;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;

	bool has_vecquals = aqstate->vqstate.base.vectorized_quals_constified != NIL;
	/*
	 * The VectorAgg node could have requested no projection by unsetting the
	 * "projection support flag", so only project if the flag is still set.
	 */
	ProjectionInfo *projinfo = should_project((CustomScanState *) ss) ? ss->ps.ps_ProjInfo : NULL;

	/*
	 * If no quals to check, do the fast path and just return the raw scan
	 * tuple or a projected one.
	 */
	if (!qual && !has_vecquals && !aqstate->segmentby_exprstate)
	{
		bool gottuple = fetch(fetch_state, direction, slot);

		if (!projinfo)
		{
			return gottuple ? slot : NULL;
		}
		else
		{
			if (!gottuple)
			{
				/* Nothing to return, but be careful to use the projection result
				 * slot so it has correct tupleDesc. */
				return ExecClearTuple(projinfo->pi_state.resultslot);
			}
			else
			{
				econtext->ecxt_scantuple = slot;
				return exec_projection(&aqstate->sprojinfo);
			}
		}
	}

	ResetExprContext(econtext);

	/*
	 * Scan tuples and apply vectorized filters, followed by any remaining
	 * (non-vectorized) qual filters and projection.
	 */
	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		slot = ss->ss_ScanTupleSlot;

		if (!fetch(fetch_state, direction, slot))
		{
			/* Nothing to return, but be careful to use the projection result
			 * slot so it has correct tupleDesc. */
			if (projinfo)
			{
				return ExecClearTuple(projinfo->pi_state.resultslot);
			}
			else
			{
				return NULL;
			}
		}

		econtext->ecxt_scantuple = slot;

		if (likely(TTS_IS_ARROWTUPLE(slot)))
		{
			/*
			 * Filter on segmentby quals first. This is important for performance
			 * since segmentby quals don't need decompression and can filter all
			 * values in an arrow slot in one go.
			 */
			if (!ExecSegmentbyQual(aqstate->segmentby_exprstate, econtext))
			{
				/* The slot didn't pass filters so read the next slot */
				const uint16 nrows = arrow_slot_total_row_count(slot);
				arrow_slot_mark_consumed(slot);
				InstrCountFiltered1(node, nrows);
				ResetExprContext(econtext);
				continue;
			}

			const uint16 nfiltered = ExecVectorQual(&aqstate->vqstate, econtext);

			if (nfiltered > 0)
			{
				const uint16 total_nrows = arrow_slot_total_row_count(slot);

				/* Skip ahead with the amount filtered */
				if (direction == ForwardScanDirection)
				{
					ExecIncrArrowTuple(slot, nfiltered);
				}
				else
				{
					Assert(direction == BackwardScanDirection);
					ExecDecrArrowTuple(slot, nfiltered);
				}

				InstrCountFiltered1(node, nfiltered);

				if (nfiltered == total_nrows && total_nrows > 1)
				{
					/* A complete segment was filtered */
					Assert(arrow_slot_is_consumed(slot));
					InstrCountTuples2(node, 1);
				}

				/* If the whole segment was consumed, read next segment */
				if (arrow_slot_is_consumed(slot))
				{
					continue;
				}
			}
		}

		/* A row passed vectorized filters. Check remaining non-vectorized
		 * quals, if any, and do projection. */
		if (qual == NULL || ExecQual(qual, econtext))
		{
			if (projinfo)
			{
				return exec_projection(&aqstate->sprojinfo);
			}

			return slot;
		}
		else
		{
			InstrCountFiltered1(node, 1);
		}

		ResetExprContext(econtext);
	}
}
