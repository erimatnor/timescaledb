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
#include <optimizer/clauses.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/paths.h>
#include <parser/parsetree.h>
#include <utils/array.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/rel.h>
#include <utils/typcache.h>

#include "arrow_scan_common.h"
#include "compression/batch_metadata_builder.h"
#include "compression/sparse_index_bloom1.h"
#include "expression_utils.h"
#include "guc.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/scan_cost.h"
#include "hypercore/vector_quals.h"
#include "import/commands/explain.h"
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
 * Check whether an expression can be the value of a scankey that the
 * executor evaluates when the scan starts: it must have the same value for
 * all rows of the scan, so it cannot reference the relation or be volatile.
 *
 * The value is not computed at plan time, so a cached plan evaluates it
 * again in each execution. Subplans are left to the quals.
 */
bool
arrow_scan_is_runtime_scankey_value(Expr *expr)
{
	return !contain_var_clause((Node *) expr) && !contain_volatile_functions((Node *) expr) &&
		   !contain_subplans((Node *) expr);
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

	/* A system column, such as ctid, has no compression settings */
	if (!AttrNumberIsForUserDefinedAttr(relvar->varattno))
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
	else if (arrow_scan_is_runtime_scankey_value(expr))
	{
		/* The executor sets the value when the scan starts */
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
			qpi->scankey_values = lappend(qpi->scankey_values, expr);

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

	if (ts_guc_enable_sparse_index_bloom)
	{
		const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(qpi->rel);

		foreach (lc, quals)
		{
			Expr *qual = lfirst(lc);
			AttrNumber attno;
			Expr *value;
			bool is_array;

			if (arrow_scan_bloom_qual_parse(hcinfo, qpi->relid, qual, &attno, &value, &is_array))
			{
				qpi->bloom_quals = lappend(qpi->bloom_quals, qual);
			}
		}
	}
}

/*
 * Get the Var of an expression if it is a column of the relation with bloom
 * filter metadata.
 */
static Var *
bloom_column_var(const HypercoreInfo *hcinfo, Index relid, Expr *expr)
{
	if (!IsA(expr, Var))
	{
		return NULL;
	}

	Var *var = castNode(Var, expr);

	if ((Index) var->varno != relid || var->varlevelsup != 0 || var->varattno <= 0 ||
		var->varattno > hcinfo->num_columns)
	{
		return NULL;
	}

	const ColumnCompressionSettings *column =
		&hcinfo->columns[AttrNumberGetAttrOffset(var->varattno)];

	if (column->is_dropped || !hypercore_column_has_bloom(column))
	{
		return NULL;
	}

	return var;
}

/*
 * Check whether the bloom filters of segments can check a qual, which is
 * one of
 *
 *    column = value
 *    column = ANY(array)
 *
 * on a column with bloom filter metadata, where the value has the same value
 * for all rows of the scan (see arrow_scan_is_runtime_scankey_value()). The
 * operator must be the hash equality of the column type, with the column's
 * deterministic collation, since that is how the bloom filter hashes the
 * values of the column.
 *
 * Returns the column, the value and whether the value is an array.
 */
bool
arrow_scan_bloom_qual_parse(const HypercoreInfo *hcinfo, Index relid, Expr *qual, AttrNumber *attno,
							Expr **value, bool *is_array)
{
	Expr *left;
	Expr *right;
	Oid opno;
	Oid inputcollid;

	if (IsA(qual, OpExpr))
	{
		const OpExpr *opexpr = castNode(OpExpr, qual);

		if (opexpr->opresulttype != BOOLOID || list_length(opexpr->args) != 2)
		{
			return false;
		}

		left = linitial(opexpr->args);
		right = lsecond(opexpr->args);
		opno = opexpr->opno;
		inputcollid = opexpr->inputcollid;
		*is_array = false;
	}
	else if (IsA(qual, ScalarArrayOpExpr))
	{
		const ScalarArrayOpExpr *saop = castNode(ScalarArrayOpExpr, qual);

		if (!saop->useOr)
		{
			return false;
		}

		left = linitial(saop->args);
		right = lsecond(saop->args);
		opno = saop->opno;
		inputcollid = saop->inputcollid;
		*is_array = true;
	}
	else
	{
		return false;
	}

	left = (Expr *) ts_strip_relabel_types((Node *) left);
	right = (Expr *) ts_strip_relabel_types((Node *) right);

	Var *var = bloom_column_var(hcinfo, relid, left);

	if (var != NULL)
	{
		*value = right;
	}
	else if (!*is_array && (var = bloom_column_var(hcinfo, relid, right)) != NULL)
	{
		*value = left;
		opno = get_commutator(opno);
	}
	else
	{
		return false;
	}

	if (!OidIsValid(opno) || !arrow_scan_is_runtime_scankey_value(*value))
	{
		return false;
	}

	const TypeCacheEntry *tce = lookup_type_cache(var->vartype, TYPECACHE_HASH_OPFAMILY);

	if (!OidIsValid(tce->hash_opf) ||
		get_op_opfamily_strategy(opno, tce->hash_opf) != HTEqualStrategyNumber)
	{
		return false;
	}

	if (inputcollid != var->varcollid ||
		(OidIsValid(inputcollid) && !get_collation_isdeterministic(inputcollid)))
	{
		return false;
	}

	Oid value_type = exprType((Node *) *value);

	if (*is_array)
	{
		value_type = get_element_type(value_type);
	}

	/* The values are hashed with the hash function of their own type */
	if (!OidIsValid(value_type) || !bloom1_hash_accepts_type(value_type, var->vartype))
	{
		return false;
	}

	*attno = var->varattno;

	return true;
}

/*
 * Set up the bloom keys of a scan from its bloom quals.
 */
void
arrow_scan_bloom_keys_init(ArrowScanQualState *aqstate, ScanState *ss, List *bloom_quals)
{
	ArrowBloomKeys *bloomkeys = &aqstate->bloomkeys;
	const Index relid = ((Scan *) ss->ps.plan)->scanrelid;
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(ss->ss_currentRelation);
	ListCell *lc;

	memset(bloomkeys, 0, sizeof(*bloomkeys));

	if (bloom_quals == NIL)
	{
		return;
	}

	bloomkeys->nkeys = list_length(bloom_quals);
	bloomkeys->keys = palloc0(sizeof(ArrowBloomKey) * bloomkeys->nkeys);

	foreach (lc, bloom_quals)
	{
		ArrowBloomKey *key = &bloomkeys->keys[foreach_current_index(lc)];
		Expr *value;
		bool parsed = arrow_scan_bloom_qual_parse(hcinfo,
												  relid,
												  lfirst(lc),
												  &key->attno,
												  &value,
												  &key->is_array);

		Ensure(parsed, "unexpected bloom qual");

		key->value = ExecInitExpr(value, &ss->ps);
		key->elemtype = exprType((Node *) value);

		if (key->is_array)
		{
			key->elemtype = get_element_type(key->elemtype);
			get_typlenbyvalalign(key->elemtype, &key->elemlen, &key->elembyval, &key->elemalign);
		}

		key->hash_fn = bloom1_get_hash_function(key->elemtype, &key->hash_finfo);
		Ensure(key->hash_fn != NULL,
			   "type %s has no extended hash function",
			   format_type_be(key->elemtype));
	}

	bloomkeys->mcxt =
		AllocSetContextCreate(CurrentMemoryContext, "Arrow bloom keys", ALLOCSET_SMALL_SIZES);
}

/*
 * Evaluate and hash the values of the bloom keys. NULL values are left out,
 * since equality with NULL is never true, so a key without hashes matches
 * no segment.
 */
static void
bloom_keys_hash(ArrowBloomKeys *bloomkeys, ExprContext *econtext)
{
	MemoryContextReset(bloomkeys->mcxt);

	for (int i = 0; i < bloomkeys->nkeys; i++)
	{
		ArrowBloomKey *key = &bloomkeys->keys[i];
		bool isnull;
		const Datum value = ExecEvalExprSwitchContext(key->value, econtext, &isnull);

		key->nhashes = 0;
		key->hashes = NULL;

		if (isnull)
		{
			continue;
		}

		if (!key->is_array)
		{
			key->hashes = MemoryContextAlloc(bloomkeys->mcxt, sizeof(uint64));
			key->hashes[key->nhashes++] =
				batch_metadata_builder_bloom1_calculate_hash(key->hash_fn, key->hash_finfo, value);
			continue;
		}

		MemoryContext oldcxt = MemoryContextSwitchTo(econtext->ecxt_per_tuple_memory);
		Datum *elems;
		bool *nulls;
		int nelems;

		deconstruct_array(DatumGetArrayTypeP(value),
						  key->elemtype,
						  key->elemlen,
						  key->elembyval,
						  key->elemalign,
						  &elems,
						  &nulls,
						  &nelems);
		MemoryContextSwitchTo(oldcxt);

		key->hashes = MemoryContextAlloc(bloomkeys->mcxt, sizeof(uint64) * Max(nelems, 1));

		for (int j = 0; j < nelems; j++)
		{
			if (!nulls[j])
			{
				key->hashes[key->nhashes++] =
					batch_metadata_builder_bloom1_calculate_hash(key->hash_fn,
																 key->hash_finfo,
																 elems[j]);
			}
		}
	}

	bloomkeys->hashed = true;
}

/*
 * Check the bloom keys against the bloom filters of the segment that the
 * slot reads. Returns false if no row of the segment can match. A segment
 * without a bloom filter, because all its values are NULL or the filter
 * would have all bits set, can match.
 */
static bool
bloom_keys_match(ArrowBloomKeys *bloomkeys, ExprContext *econtext, TupleTableSlot *slot)
{
	bool match = true;

	if (!bloomkeys->hashed)
	{
		bloom_keys_hash(bloomkeys, econtext);
	}

	MemoryContext oldcxt = MemoryContextSwitchTo(econtext->ecxt_per_tuple_memory);

	for (int i = 0; i < bloomkeys->nkeys; i++)
	{
		const ArrowBloomKey *key = &bloomkeys->keys[i];
		Datum bloom;

		if (!arrow_slot_get_column_bloom(slot, key->attno, &bloom))
		{
			continue;
		}

		if (key->nhashes == 0 || !bloom1_contains_any_hash_values(bloom, key->hashes, key->nhashes))
		{
			match = false;
			break;
		}
	}

	MemoryContextSwitchTo(oldcxt);

	return match;
}

/*
 * Create the scankeys of the given scankey quals, and return the value of
 * each in values: the keys whose value is not a Const get it from the
 * executor.
 */
ScanKey
create_scankeys_from_quals(Relation rel, Index relid, const List *quals, List **values)
{
	unsigned capacity = list_length(quals);
	QualProcessState qpi = {
		.rel = rel,
		.relid = relid,
		.scankeys = palloc0(sizeof(ScanKeyData) * capacity),
		.scankeys_capacity = capacity,
	};

	process_scan_key_quals(&qpi, quals);
	Ensure(qpi.nscankeys == capacity, "unexpected number of scankeys");
	*values = qpi.scankey_values;

	return qpi.scankeys;
}

/*
 * Set up the evaluation of the scankey values that are not constants, given
 * the value of each scankey in order. A NULL constant is evaluated too, so
 * that the scan sees it.
 */
void
arrow_scan_runtime_keys_init(ArrowScanRuntimeKeys *rtkeys, PlanState *ps, const List *values)
{
	ListCell *lc;

	memset(rtkeys, 0, sizeof(*rtkeys));
	rtkeys->nkeys = list_length(values);

	foreach (lc, values)
	{
		Expr *value = lfirst(lc);

		if (IsA(value, Const) && !castNode(Const, value)->constisnull)
		{
			continue;
		}

		if (rtkeys->exprs == NULL)
		{
			rtkeys->exprs = palloc0(sizeof(ExprState *) * rtkeys->nkeys);
			rtkeys->econtext = CreateExprContext(ps->state);
		}

		rtkeys->exprs[foreach_current_index(lc)] = ExecInitExpr(value, ps);
	}
}

/*
 * Evaluate the scankey values that are not constants into the scankeys.
 * The values stay valid until the next evaluation.
 *
 * Returns false if a value is NULL: the operators of the scankeys are
 * strict, so no row matches and the scan returns nothing.
 */
bool
arrow_scan_runtime_keys_eval(ArrowScanRuntimeKeys *rtkeys, ScanKey keys)
{
	ExprContext *econtext = rtkeys->econtext;
	bool all_valid = true;

	if (rtkeys->exprs == NULL)
	{
		return true;
	}

	ResetExprContext(econtext);

	MemoryContext oldcxt = MemoryContextSwitchTo(econtext->ecxt_per_tuple_memory);

	for (int i = 0; i < rtkeys->nkeys; i++)
	{
		ExprState *keystate = rtkeys->exprs[i];
		bool isnull;

		if (keystate == NULL)
		{
			continue;
		}

		const Datum value = ExecEvalExpr(keystate, econtext, &isnull);

		if (isnull)
		{
			all_valid = false;
		}
		else
		{
			keys[i].sk_argument = value;
		}
	}

	MemoryContextSwitchTo(oldcxt);

	return all_valid;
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

	ProjectionInfo *projinfo = arrow_scan_projinfo(ss);

	/*
	 * If no quals to check, do the fast path and just return the raw scan
	 * tuple or a projected one.
	 */
	if (!arrow_scan_has_quals(aqstate, ss))
	{
		bool gottuple = fetch(fetch_state, direction, slot);

		return arrow_scan_return_tuple(aqstate, ss, slot, gottuple);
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

			/*
			 * Check the bloom filters of the segment when starting it, before
			 * any of its columns is decoded.
			 */
			if (aqstate->bloomkeys.nkeys > 0 && arrow_slot_is_compressed(slot) &&
				should_check_segmentby_qual(direction, slot) &&
				!bloom_keys_match(&aqstate->bloomkeys, econtext, slot))
			{
				const uint16 nrows = arrow_slot_total_row_count(slot);
				arrow_slot_mark_consumed(slot);
				InstrCountFiltered1(node, nrows);
				InstrCountTuples2(node, 1);
				aqstate->bloomkeys.nskipped++;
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

/* ------------------------------------------------------------------------
 * Shared cost model
 * ------------------------------------------------------------------------
 */

/*
 * Cost of decoding a value of a column for a vectorized filter. Decoding and
 * filtering the values of a segment in bulk is a fraction of the cost of
 * returning a row.
 */
#define ARROW_SCAN_DECODE_COST (0.5 * cpu_operator_cost)

/*
 * Cost of decoding a value of a column, as above for a fixed-length value.
 * A variable-length value is copied out of its segment and compared byte by
 * byte, so its cost grows with its width: decoding and matching long text
 * values takes many times longer than fixed-length ones.
 */
Cost
arrow_scan_decode_cost(const RelOptInfo *rel, Oid relid, const HypercoreInfo *hcinfo,
					   AttrNumber attno)
{
	if (attno > 0 && attno <= hcinfo->num_columns && attno <= rel->max_attr)
	{
		const Oid typid = hcinfo->columns[AttrNumberGetAttrOffset(attno)].typid;

		if (get_typlen(typid) == -1)
		{
			/* The planner sets the width of the columns that the scan returns */
			int32 width = rel->attr_widths[attno - rel->min_attr];

			if (width <= 0)
			{
				width = get_attavgwidth(relid, attno);
			}

			if (width <= 0)
			{
				width = get_typavgwidth(typid, -1);
			}

			return ARROW_SCAN_DECODE_COST * (1.0 + width / 8.0);
		}
	}

	return ARROW_SCAN_DECODE_COST;
}

/*
 * Cost of returning a row of a segment. Without filters on the rows, the
 * scans project the rows directly from the decoded values, which is cheaper
 * than returning them through the qual loop.
 */
#define ARROW_SCAN_ROW_COST (cpu_tuple_cost)
#define ARROW_SCAN_UNFILTERED_ROW_COST (0.85 * cpu_tuple_cost)

/*
 * Collect the estimates for the cost of scanning the compressed segments and
 * rowstore rows of a Hypercore TAM relation.
 *
 * The restrictions are classified as in the plans: quals on segmentby columns
 * filter whole segments, quals that become scan keys on the min and max of a
 * column skip whole segments, vectorized quals decode the values of their
 * columns and filter them in bulk, and the remaining quals are evaluated per
 * row.
 */
void
arrow_scan_cost_info_init(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info)
{
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	Relation relation = RelationIdGetRelation(rte->relid);
	HypercoreInfo *hcinfo = RelationGetHypercoreInfo(relation);
	const VectorQualInfo vqinfo = {
		.rti = rel->relid,
		.maxattno = hcinfo->num_columns,
		.vector_attrs = arrow_scan_build_vector_attrs(hcinfo->columns, hcinfo->num_columns),
	};
	double compressed_tuples;
	double noncompressed_tuples;
	List *vectorized_quals = NIL;
	List *row_quals = NIL;
	List *quals = NIL;
	Bitmapset *filter_attnos = NULL;
	ListCell *lc;
	QualCost qcost;

	memset(info, 0, sizeof(*info));
	hypercore_estimate_tuple_counts(relation, &compressed_tuples, &noncompressed_tuples);

	const double tuples = Max(rel->tuples, 1.0);

	info->num_segments = compressed_tuples;
	info->rowstore_rows = Min(noncompressed_tuples, tuples);
	info->segment_rows =
		compressed_tuples > 0 ? Max((tuples - info->rowstore_rows) / compressed_tuples, 1.0) : 0;

	foreach (lc, rel->baserestrictinfo)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

		if (rinfo->pseudoconstant)
		{
			continue;
		}

		quals = lappend(quals, rinfo);

		if (hypercore_is_segmentby_clause(hcinfo, rel->relid, (Node *) rinfo->clause))
		{
			info->segmentby_quals = lappend(info->segmentby_quals, rinfo);

			if (ts_guc_enable_hypercore_scankey_pushdown)
			{
				QualProcessState qpi = { .rel = relation, .relid = rel->relid };

				(void) process_scan_key_quals(&qpi, list_make1(rinfo->clause));
				info->num_scankeys += list_length(qpi.scankey_quals);
			}

			continue;
		}

		if (ts_guc_enable_hypercore_scankey_pushdown)
		{
			QualProcessState qpi = { .rel = relation, .relid = rel->relid };

			(void) process_scan_key_quals(&qpi, list_make1(rinfo->clause));

			if (qpi.scankey_quals != NIL)
			{
				info->minmax_quals = lappend(info->minmax_quals, rinfo);
				info->num_scankeys++;
			}
		}

		/* Segments that the min and max already skip need no bloom estimate */
		if (ts_guc_enable_sparse_index_bloom && !list_member_ptr(info->minmax_quals, rinfo))
		{
			AttrNumber attno;
			Expr *value;
			bool is_array;

			if (arrow_scan_bloom_qual_parse(hcinfo,
											rel->relid,
											rinfo->clause,
											&attno,
											&value,
											&is_array))
			{
				info->bloom_quals = lappend(info->bloom_quals, rinfo);
			}
		}

		if (vector_qual_make((Node *) rinfo->clause, &vqinfo) != NULL)
		{
			vectorized_quals = lappend(vectorized_quals, rinfo);
			pull_varattnos((Node *) rinfo->clause, rel->relid, &filter_attnos);
		}
		else
		{
			row_quals = lappend(row_quals, rinfo);
		}
	}

	info->num_filter_columns = bms_num_members(filter_attnos);
	info->filter_decode_cost = 0;

	for (int x = -1; (x = bms_next_member(filter_attnos, x)) >= 0;)
	{
		info->filter_decode_cost +=
			arrow_scan_decode_cost(rel, rte->relid, hcinfo, x + FirstLowInvalidHeapAttributeNumber);
	}
	info->filter_attnos = filter_attnos;
	info->has_row_filters = vectorized_quals != NIL || row_quals != NIL;
	RelationClose(relation);

	const double compressed_rows = info->num_segments * info->segment_rows;
	const Selectivity filtered_sel =
		clauselist_selectivity(root,
							   list_concat_copy(info->segmentby_quals, vectorized_quals),
							   rel->relid,
							   JOIN_INNER,
							   NULL);
	const Selectivity output_sel =
		clauselist_selectivity(root, quals, rel->relid, JOIN_INNER, NULL);

	info->filtered_rows = compressed_rows * filtered_sel;
	info->output_rows = Min(compressed_rows * output_sel, info->filtered_rows);

	cost_qual_eval(&qcost, info->segmentby_quals, root);
	info->segment_qual_cost = qcost.per_tuple;
	cost_qual_eval(&qcost, row_quals, root);
	info->row_qual_cost = qcost.per_tuple;
	cost_qual_eval(&qcost, quals, root);
	info->qual_cost = qcost.per_tuple;
}

/*
 * Estimate the number of segments that pass the given quals (see
 * hypercore_estimate_segments()). The estimate of the segmentby groups is
 * kept in the info, since several paths need it.
 */
double
arrow_scan_estimate_segments(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info,
							 List *quals)
{
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	Relation relation = RelationIdGetRelation(rte->relid);
	const double segments = hypercore_estimate_segments(root,
														rel,
														relation,
														info->num_segments,
														info->segment_rows,
														&info->num_groups,
														quals);

	RelationClose(relation);
	return segments;
}

/*
 * CPU cost of processing the given number of segments and rowstore rows:
 * reading the segments, decoding the columns of the vectorized filters,
 * evaluating the other quals on the rows that pass, and returning the rows.
 */
Cost
arrow_scan_segments_cost(const ArrowScanCostInfo *info, double segments, double rowstore_rows)
{
	const double segment_rows = segments * info->segment_rows;
	const double filtered_rows = Min(segment_rows, info->filtered_rows);
	const double output_rows = Min(filtered_rows, info->output_rows);

	return segments * (ARROW_SCAN_SEGMENT_COST + info->segment_qual_cost) +
		   segment_rows * info->filter_decode_cost + filtered_rows * info->row_qual_cost +
		   output_rows *
			   (info->has_row_filters ? ARROW_SCAN_ROW_COST : ARROW_SCAN_UNFILTERED_ROW_COST) +
		   rowstore_rows * (cpu_tuple_cost + info->qual_cost);
}

/*
 * Cost of a step of the vectorized aggregation per row, which adds a value
 * to an aggregate. The aggregation processes the
 * decoded values of a segment in bulk, which is a fraction of the cost of
 * calling an aggregate's transition function for a row.
 */
#define ARROW_SCAN_VECTOR_AGG_ROW_COST (0.1 * cpu_operator_cost)

/*
 * Cost of a scan with an aggregation that VectorAgg does on its segments
 * (see vector_agg_tam_adjust_paths()).
 *
 * VectorAgg aggregates the segments that pass the filters in bulk instead of
 * the scan returning their rows: it decodes the columns that the filters and
 * the aggregation read, and takes a step per row for each of the
 * num_row_steps aggregates that read the rows. The
 * rowstore rows are aggregated one by one. The attnos are the columns that
 * the aggregation reads, offset by FirstLowInvalidHeapAttributeNumber.
 */
Cost
arrow_scan_vector_agg_cost(PlannerInfo *root, const Path *path, const Bitmapset *attnos,
						   int num_row_steps)
{
	RelOptInfo *rel = path->parent;
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	Relation relation = RelationIdGetRelation(rte->relid);
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(relation);
	ArrowScanCostInfo info;
	Cost decode_cost;
	int x = -1;

	arrow_scan_cost_info_init(root, rel, &info);

	/* The columns to decode, besides the ones of the filters */
	decode_cost = info.filter_decode_cost;

	while ((x = bms_next_member(attnos, x)) >= 0)
	{
		const AttrNumber attno = x + FirstLowInvalidHeapAttributeNumber;

		if (attno > 0 && attno <= hcinfo->num_columns &&
			!hcinfo->columns[AttrNumberGetAttrOffset(attno)].is_segmentby &&
			!bms_is_member(x, info.filter_attnos))
		{
			decode_cost += arrow_scan_decode_cost(rel, rte->relid, hcinfo, attno);
		}
	}

	RelationClose(relation);

	const double segments =
		arrow_scan_estimate_segments(root,
									 rel,
									 &info,
									 list_concat(list_concat_copy(info.segmentby_quals,
																  info.minmax_quals),
												 info.bloom_quals));
	const double segment_rows = segments * info.segment_rows;
	const double filtered_rows = Min(segment_rows, info.filtered_rows);
	const double output_rows = Min(filtered_rows, info.output_rows);
	Cost cpu_run_cost = info.num_segments * (info.num_scankeys + list_length(info.bloom_quals)) *
							cpu_operator_cost +
						segments * (ARROW_SCAN_SEGMENT_COST + info.segment_qual_cost) +
						segment_rows * decode_cost + filtered_rows * info.row_qual_cost +
						output_rows * num_row_steps * ARROW_SCAN_VECTOR_AGG_ROW_COST +
						info.rowstore_rows * (cpu_tuple_cost + info.qual_cost);

	cpu_run_cost /= arrow_scan_parallel_divisor(path);

	return seq_page_cost * rel->pages + cpu_run_cost;
}

/*
 * The share of the work of a parallel scan done by each participant, as in
 * PostgreSQL's get_parallel_divisor().
 */
double
arrow_scan_parallel_divisor(const Path *path)
{
	double divisor = path->parallel_workers;

	if (divisor <= 0)
	{
		return 1.0;
	}

	if (parallel_leader_participation)
	{
		const double leader_contribution = 1.0 - (0.3 * path->parallel_workers);

		if (leader_contribution > 0)
		{
			divisor += leader_contribution;
		}
	}

	return divisor;
}

/*
 * Show how many segments the bloom filters skipped. "Batches Removed by
 * Filter" also counts the segments that the vectorized filters remove
 * completely, so it does not tell whether the bloom filters helped.
 *
 * TODO: The count of a parallel worker is not added to the leader's.
 */
void
arrow_scan_explain_bloom(const ArrowScanQualState *aqstate, ExplainState *es)
{
	if (es->analyze && aqstate->bloomkeys.nkeys > 0)
	{
		ExplainPropertyInteger("Batches Skipped by Bloom Filter",
							   NULL,
							   (int64) aqstate->bloomkeys.nskipped,
							   es);
	}
}
