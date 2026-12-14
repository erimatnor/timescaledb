/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * ArrowIndexScan: an index-driven, vectorized scan node for Hypercore.
 *
 * ArrowIndexScan is the index-driven sibling of ArrowScan: instead of
 * scanning all segments of a chunk via the table access method and pruning
 * them with pushed-down scankeys, it reads candidate segment (and rowstore)
 * TIDs from a sparse index (e.g., zonemap) through the regular index scan
 * interface. Everything downstream of fetching an arrow slot is shared with
 * ArrowScan (see arrow_scan_common.c): segmentby quals, vectorized quals,
 * regular quals, and projection.
 *
 * The index returns one TID per matching segment (a compressed TID pointing
 * at the batch) or rowstore row; the Hypercore TAM's index fetch unwraps
 * batches into arrow slots. Quals pushed to the index only guarantee
 * overlap, so they are also applied as (vectorized) quals on the fetched
 * batches, which is more efficient than the per-row recheck a regular index
 * scan would perform.
 *
 * A sparse btree with segmentby prefix columns can also give rows ordered
 * by the prefix and then by the value column in the opposite direction of
 * the index, such as "ORDER BY device, time" with an index on (device, time
 * DESC). A regular index scan cannot return that order, so ArrowIndexScan
 * then reads rows one at a time from an ordered scan of the index (see
 * sbtree_merge.c) instead of whole segments, and filters them as an index
 * scan does.
 */

#include <postgres.h>
#include <math.h>

#include <access/genam.h>
#include <access/parallel.h>
#include <access/relscan.h>
#include <access/table.h>
#include <access/tableam.h>
#include <executor/executor.h>
#include <nodes/extensible.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <optimizer/paths.h>
#include <optimizer/restrictinfo.h>
#include <parser/parsetree.h>
#include <port/atomics.h>
#include <storage/bufmgr.h>
#include <storage/shm_toc.h>
#include <storage/smgr.h>
#include <utils/lsyscache.h>
#include <utils/rel.h>
#include <utils/selfuncs.h>
#include <utils/typcache.h>

#include "arrow_index_scan.h"
#include "guc.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/sbtree.h"
#include "hypercore/vector_quals.h"
#include "hypercore/zonemap.h"
#include "import/commands/explain.h"
#include "nodes/arrow_scan/arrow_scan.h"
#include "nodes/arrow_scan/arrow_scan_common.h"
#include "nodes/columnar_scan/vector_quals.h"
#include <commands/explain.h>
#include <optimizer/planmain.h>
#include <utils.h>

#define ARROW_INDEX_SCAN_NODE_NAME "ArrowIndexScan"

/* ------------------------------------------------------------------------
 * Path
 * ------------------------------------------------------------------------
 */

typedef struct ArrowIndexScanPath
{
	CustomPath custom_path;
	Oid indexoid;		   /* OID of the index driving the scan */
	List *indexquals;	   /* RestrictInfos pushed to the index for pruning */
	List *indexqual_exprs; /* The qual exprs (scan-var form) pushed to the index */

	/*
	 * Index quals that the index applies exactly to the segments it returns,
	 * so they need no filter on the rows
	 */
	List *exact_qual_exprs;

	/*
	 * Direction of the index scan for a path ordered by the segmentby prefix
	 * of a sparse btree, or NoMovementScanDirection for an unordered path
	 */
	ScanDirection indexdir;

	/*
	 * Rows are read one at a time, ordered by the prefix of a sparse btree
	 * in indexdir and by the value column in the opposite direction
	 */
	bool reverse_values;
} ArrowIndexScanPath;

/* ------------------------------------------------------------------------
 * State
 * ------------------------------------------------------------------------
 */

typedef struct ArrowIndexScanState
{
	CustomScanState css;
	ArrowScanQualState aqstate;
	List *vectorized_quals_orig;
	List *segmentby_quals;
	List *indexqual_exprs;
	List *bloom_quals;

	/* Index scan state */
	Oid indexoid;
	ScanDirection indexdir; /* See ArrowIndexScanPath */
	bool reverse_values;	/* See ArrowIndexScanPath */
	Relation index_rel;
	ScanKey scankeys;
	int nscankeys;
	ArrowScanRuntimeKeys runtime_keys;
	bool keys_null; /* A scankey is NULL, so no row matches */
	IndexScanDesc index_scandesc;

	/* Parallel scan state, NULL if the scan is not parallel */
	struct ArrowIndexScanParallel *pstate;
	BlockNumber compressed_nblocks; /* Sizes for the parallel state */
	BlockNumber rowstore_nblocks;
} ArrowIndexScanState;

/*
 * Shared state of a parallel ArrowIndexScan.
 *
 * Neither the sparse btree nor the zonemap supports parallel scans, so every
 * participant scans the whole index, which is cheap since it has an entry
 * per segment or rowstore row. The expensive part is fetching and processing
 * the segments and rows, which the participants divide between them: a
 * participant claims a TID before fetching it, and skips TIDs that another
 * participant has claimed. A scan of the index in segment mode returns each
 * TID once, so a claim is a test-and-set of a bit for the TID's tuple slot,
 * in the compressed relation for segments and in the rowstore for rows.
 *
 * The bitmap covers the blocks of the relations when the scan started.
 * Tuples in later blocks are invisible to the scan's snapshot, which was
 * taken before, so they are skipped.
 */
typedef struct ArrowIndexScanParallel
{
	BlockNumber compressed_nblocks;
	BlockNumber rowstore_nblocks;
	pg_atomic_uint32 claimed[FLEXIBLE_ARRAY_MEMBER];
} ArrowIndexScanParallel;

/* ------------------------------------------------------------------------
 * Exec
 * ------------------------------------------------------------------------
 */

/*
 * A scankey with the expression of its value, for sorting the scankeys in
 * index column order.
 */
typedef struct IndexScanKeyValue
{
	ScanKeyData key;
	Expr *value;
} IndexScanKeyValue;

static int
scankey_attno_cmp(const void *a, const void *b)
{
	const IndexScanKeyValue *ka = a;
	const IndexScanKeyValue *kb = b;

	return (ka->key.sk_attno > kb->key.sk_attno) - (ka->key.sk_attno < kb->key.sk_attno);
}

/*
 * Build the index scankeys from the index quals that compare an index column
 * to a constant, or to a value that the executor evaluates when the scan
 * starts (see arrow_scan_is_runtime_scankey_value()). Other index quals do
 * not become scankeys, and the scan filters the rows on them instead.
 */
static void
arrow_index_scan_build_scankeys(ArrowIndexScanState *cstate, const List *qual_exprs)
{
	Relation index_rel = cstate->index_rel;
	const int2vector *indkeys = &index_rel->rd_index->indkey;
	IndexScanKeyValue *keyvalues = palloc0(list_length(qual_exprs) * sizeof(IndexScanKeyValue));
	List *values = NIL;
	ListCell *lc;
	int nkeys = 0;

	foreach (lc, qual_exprs)
	{
		Expr *qual = lfirst(lc);

		if (!IsA(qual, OpExpr) || list_length(((OpExpr *) qual)->args) != 2)
		{
			continue;
		}

		OpExpr *opexpr = (OpExpr *) qual;
		Expr *leftop = linitial(opexpr->args);
		Expr *rightop = lsecond(opexpr->args);
		Var *var = NULL;
		Expr *arg = NULL;
		Oid opno = opexpr->opno;

		if (IsA(leftop, Var) && arrow_scan_is_runtime_scankey_value(rightop))
		{
			var = (Var *) leftop;
			arg = rightop;
		}
		else if (IsA(rightop, Var) && arrow_scan_is_runtime_scankey_value(leftop))
		{
			var = (Var *) rightop;
			arg = leftop;
			opno = get_commutator(opno);
		}
		else
		{
			continue;
		}

		/* Map the chunk attno to the index column number */
		int index_attno = 0;

		for (int i = 0; i < indkeys->dim1; i++)
		{
			if (indkeys->values[i] == var->varattno)
			{
				index_attno = i + 1;
				break;
			}
		}

		if (index_attno == 0 || !OidIsValid(opno))
		{
			continue;
		}

		TypeCacheEntry *tce = lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY);
		int strategy = get_op_opfamily_strategy(opno, tce->btree_opf);

		if (strategy == InvalidStrategy)
		{
			continue;
		}

		/* A constant value is set here, and others when the scan starts */
		Datum value = 0;

		if (IsA(arg, Const))
		{
			value = castNode(Const, arg)->constvalue;
		}

		ScanKeyEntryInitialize(&keyvalues[nkeys].key,
							   0,
							   index_attno,
							   strategy,
							   exprType((Node *) arg),
							   opexpr->inputcollid,
							   opexpr->opfuncid,
							   value);
		keyvalues[nkeys].value = arg;
		nkeys++;
	}

	/*
	 * A btree index requires its scan keys in the order of the index
	 * columns, but the quals come in the order of the query.
	 */
	qsort(keyvalues, nkeys, sizeof(IndexScanKeyValue), scankey_attno_cmp);

	cstate->scankeys = palloc0(Max(nkeys, 1) * sizeof(ScanKeyData));

	for (int i = 0; i < nkeys; i++)
	{
		cstate->scankeys[i] = keyvalues[i].key;
		values = lappend(values, keyvalues[i].value);
	}

	cstate->nscankeys = nkeys;
	arrow_scan_runtime_keys_init(&cstate->runtime_keys, &cstate->css.ss.ps, values);
	pfree(keyvalues);
}

/*
 * Claim a TID for this participant. Returns false if another participant
 * claimed it, or if it is outside the relations as they were when the scan
 * started.
 */
static bool
arrow_index_scan_claim(ArrowIndexScanParallel *pstate, ItemPointer tid)
{
	ItemPointerData ctid;
	uint64 bit;

	if (is_compressed_tid(tid))
	{
		hypercore_tid_decode(&ctid, tid);

		if (ItemPointerGetBlockNumber(&ctid) >= pstate->compressed_nblocks)
		{
			return false;
		}

		bit = (uint64) ItemPointerGetBlockNumber(&ctid) * MaxHeapTuplesPerPage;
	}
	else
	{
		ctid = *tid;

		if (ItemPointerGetBlockNumber(&ctid) >= pstate->rowstore_nblocks)
		{
			return false;
		}

		bit = ((uint64) pstate->compressed_nblocks + ItemPointerGetBlockNumber(&ctid)) *
			  MaxHeapTuplesPerPage;
	}

	Assert(ItemPointerGetOffsetNumber(&ctid) >= FirstOffsetNumber &&
		   ItemPointerGetOffsetNumber(&ctid) <= MaxHeapTuplesPerPage);
	bit += ItemPointerGetOffsetNumber(&ctid) - FirstOffsetNumber;

	const uint32 mask = (uint32) 1 << (bit % 32);

	return (pg_atomic_fetch_or_u32(&pstate->claimed[bit / 32], mask) & mask) == 0;
}

static bool
arrow_index_scan_fetch(void *fetch_state, ScanDirection direction, TupleTableSlot *slot)
{
	ArrowIndexScanState *cstate = fetch_state;

	/*
	 * Continue consuming the current batch directly from the slot
	 * (slot-driven unwrapping, as in ArrowScan). Only fetch a new batch
	 * from the index once the current one is consumed.
	 */
	if (arrow_slot_try_getnext(slot, direction))
	{
		slot->tts_tableOid = RelationGetRelid(cstate->css.ss.ss_currentRelation);
		return true;
	}

	/*
	 * Need a new batch from the index. The index fetch machinery's
	 * continuation state (xs_heap_continue) may be stale since the
	 * slot was consumed outside of it, so force a fresh TID fetch.
	 */
	IndexScanDesc scan = cstate->index_scandesc;
	const ScanDirection indexdir =
		ScanDirectionIsNoMovement(cstate->indexdir) ? direction : cstate->indexdir;

	scan->xs_heap_continue = false;

	if (cstate->pstate == NULL)
	{
		return index_getnext_slot(scan, indexdir, slot);
	}

	/* As index_getnext_slot(), but only fetch the TIDs this participant claims */
	for (;;)
	{
		if (!scan->xs_heap_continue)
		{
			ItemPointer tid = index_getnext_tid(scan, indexdir);

			if (tid == NULL)
			{
				return false;
			}

			if (!arrow_index_scan_claim(cstate->pstate, tid))
			{
				continue;
			}
		}

		if (index_fetch_heap(scan, slot))
		{
			return true;
		}
	}
}

/*
 * Get the next row of a scan with reversed values. The index returns one row
 * at a time, in order.
 */
static TupleTableSlot *
arrow_index_scan_next_row(ScanState *ss)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;

	if (index_getnext_slot(cstate->index_scandesc, cstate->indexdir, slot))
	{
		return slot;
	}

	return ExecClearTuple(slot);
}

/* All quals are in the plan's quals, so there is nothing to recheck */
static bool
arrow_index_scan_recheck_row(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
arrow_index_scan_exec(CustomScanState *node)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;
	EState *estate = node->ss.ps.state;

	if (estate->es_direction != ForwardScanDirection)
	{
		elog(ERROR, "ArrowIndexScan does not support backward scans");
	}

	if (cstate->index_scandesc == NULL)
	{
		cstate->keys_null = !arrow_scan_runtime_keys_eval(&cstate->runtime_keys, cstate->scankeys);
	}

	if (cstate->keys_null)
	{
		return NULL;
	}

	if (cstate->index_scandesc == NULL)
	{
		cstate->index_scandesc = index_beginscan_compat(node->ss.ss_currentRelation,
														cstate->index_rel,
														estate->es_snapshot,
														NULL,
														cstate->nscankeys,
														0);

		/*
		 * ArrowIndexScan reads whole segments, not rows in index order,
		 * unless it returns the values in reverse order
		 */
		if (cstate->reverse_values)
		{
			ts_sbtree_scan_set_reverse_values(cstate->index_scandesc);
		}
		else if (ts_is_sbtree_index(cstate->index_rel))
		{
			ts_sbtree_scan_set_segment_mode(cstate->index_scandesc);
		}

		index_rescan(cstate->index_scandesc, cstate->scankeys, cstate->nscankeys, NULL, 0);
	}

	if (cstate->reverse_values)
	{
		return ExecScan(&node->ss, arrow_index_scan_next_row, arrow_index_scan_recheck_row);
	}

	/* Without quals, project the rows of a segment directly when possible */
	if (!arrow_scan_has_quals(&cstate->aqstate, &node->ss))
	{
		TupleTableSlot *slot = arrow_scan_project_next(&cstate->aqstate, &node->ss);

		if (slot != NULL)
		{
			return slot;
		}
	}

	return arrow_scan_exec_quals(&cstate->aqstate, &node->ss, arrow_index_scan_fetch, cstate);
}

static void
arrow_index_scan_begin(CustomScanState *node, EState *estate, int eflags)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;

	if (cstate->segmentby_quals != NIL)
	{
		cstate->aqstate.segmentby_exprstate = ExecInitQual(cstate->segmentby_quals, &node->ss.ps);
	}

	/* Open the index relation */
	cstate->index_rel = index_open(cstate->indexoid, AccessShareLock);

	/*
	 * The scan reads each segment once, so its slot only needs a small cache
	 * until a rescan reads the segments again. A scan that reads rows in
	 * order goes back and forth between the segments that overlap.
	 */
	if (TTS_IS_ARROWTUPLE(node->ss.ss_ScanTupleSlot) && !cstate->reverse_values)
	{
		arrow_slot_set_single_pass(node->ss.ss_ScanTupleSlot, true);
	}

	/* Initialize the shared qual-execution state */
	arrow_scan_quals_init(&cstate->aqstate, &node->ss, cstate->vectorized_quals_orig);
	arrow_scan_bloom_keys_init(&cstate->aqstate, &node->ss, cstate->bloom_quals);

	/* Build the index scankeys from the index quals */
	arrow_index_scan_build_scankeys(cstate, cstate->indexqual_exprs);
}

static void
arrow_index_scan_end(CustomScanState *node)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;

	if (cstate->index_scandesc != NULL)
	{
		index_endscan(cstate->index_scandesc);
	}

	if (cstate->index_rel != NULL)
	{
		index_close(cstate->index_rel, AccessShareLock);
	}

	vector_qual_state_reset(&cstate->aqstate.vqstate);
}

static void
arrow_index_scan_rescan(CustomScanState *node)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;

	/* A rescan reads the same segments again, so cache all it can */
	if (TTS_IS_ARROWTUPLE(node->ss.ss_ScanTupleSlot))
	{
		arrow_slot_set_single_pass(node->ss.ss_ScanTupleSlot, false);
	}

	/*
	 * The values of the scankeys can change between scans, for instance when
	 * they reference a Param, so evaluate them again.
	 */
	cstate->keys_null = !arrow_scan_runtime_keys_eval(&cstate->runtime_keys, cstate->scankeys);
	arrow_scan_bloom_keys_reset(&cstate->aqstate);

	if (cstate->index_scandesc != NULL)
	{
		index_rescan(cstate->index_scandesc, cstate->scankeys, cstate->nscankeys, NULL, 0);
	}

	/* Reset the scan slot so any partially consumed batch is dropped */
	ExecScanReScan((ScanState *) node);
}

static void
arrow_index_scan_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;

	ExplainPropertyText("Index", RelationGetRelationName(cstate->index_rel), es);

	if (ScanDirectionIsBackward(cstate->indexdir))
	{
		ExplainPropertyText("Scan Direction", "Backward", es);
	}

	if (cstate->reverse_values)
	{
		ExplainPropertyText("Value Order", "Reversed", es);
	}

	if (cstate->indexqual_exprs != NIL)
	{
		ts_show_scan_qual(cstate->indexqual_exprs, "Pruning Cond", &node->ss.ps, ancestors, es);
	}

	ts_show_scan_qual(cstate->segmentby_quals, "Segment Filter", &node->ss.ps, ancestors, es);
	ts_show_scan_qual(cstate->bloom_quals, "Bloom Filter", &node->ss.ps, ancestors, es);
	ts_show_scan_qual(cstate->vectorized_quals_orig,
					  "Vectorized Filter",
					  &node->ss.ps,
					  ancestors,
					  es);

	if (!node->ss.ps.plan->qual && cstate->vectorized_quals_orig)
	{
		/*
		 * The normal explain won't show this if there are no normal quals but
		 * only the vectorized ones.
		 */
		ts_show_instrumentation_count("Rows Removed by Filter", 1, &node->ss.ps, es);
	}

	arrow_scan_explain_bloom(&cstate->aqstate, es);

	if (es->analyze && cstate->index_scandesc != NULL &&
		ts_is_zonemap_am(cstate->index_rel->rd_rel->relam))
	{
		uint64 evaluated, matched;

		ts_zonemap_scan_prune_stats(cstate->index_scandesc, &evaluated, &matched);
		ExplainPropertyInteger("Segments Evaluated", NULL, (int64) evaluated, es);
		ExplainPropertyInteger("Segments Pruned", NULL, (int64) (evaluated - matched), es);
	}
}

/* ------------------------------------------------------------------------
 * Parallel scan support
 * ------------------------------------------------------------------------
 */

static Size
arrow_index_scan_parallel_size(BlockNumber compressed_nblocks, BlockNumber rowstore_nblocks)
{
	const uint64 nbits = ((uint64) compressed_nblocks + rowstore_nblocks) * MaxHeapTuplesPerPage;

	return add_size(offsetof(ArrowIndexScanParallel, claimed),
					mul_size(sizeof(pg_atomic_uint32), (nbits + 31) / 32));
}

static Size
arrow_index_scan_estimate_dsm(CustomScanState *node, ParallelContext *pcxt)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;
	Relation rel = node->ss.ss_currentRelation;
	Relation crel = table_open(RelationGetHypercoreInfo(rel)->compressed_relid, AccessShareLock);

	/* The rowstore is the main fork of the relation */
	cstate->rowstore_nblocks = smgrnblocks(RelationGetSmgr(rel), MAIN_FORKNUM);
	cstate->compressed_nblocks = RelationGetNumberOfBlocks(crel);
	table_close(crel, AccessShareLock);

	return arrow_index_scan_parallel_size(cstate->compressed_nblocks, cstate->rowstore_nblocks);
}

static void
arrow_index_scan_parallel_reset(ArrowIndexScanParallel *pstate, bool init)
{
	const Size nwords =
		(arrow_index_scan_parallel_size(pstate->compressed_nblocks, pstate->rowstore_nblocks) -
		 offsetof(ArrowIndexScanParallel, claimed)) /
		sizeof(pg_atomic_uint32);

	for (Size i = 0; i < nwords; i++)
	{
		if (init)
		{
			pg_atomic_init_u32(&pstate->claimed[i], 0);
		}
		else
		{
			pg_atomic_write_u32(&pstate->claimed[i], 0);
		}
	}
}

static void
arrow_index_scan_initialize_dsm(CustomScanState *node, ParallelContext *pcxt, void *coordinate)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;
	ArrowIndexScanParallel *pstate = coordinate;

	pstate->compressed_nblocks = cstate->compressed_nblocks;
	pstate->rowstore_nblocks = cstate->rowstore_nblocks;
	arrow_index_scan_parallel_reset(pstate, true);
	cstate->pstate = pstate;
}

static void
arrow_index_scan_reinitialize_dsm(CustomScanState *node, ParallelContext *pcxt, void *coordinate)
{
	arrow_index_scan_parallel_reset(coordinate, false);
}

static void
arrow_index_scan_initialize_worker(CustomScanState *node, shm_toc *toc, void *coordinate)
{
	ArrowIndexScanState *cstate = (ArrowIndexScanState *) node;

	cstate->pstate = coordinate;
}

/* ------------------------------------------------------------------------
 * Plan
 * ------------------------------------------------------------------------
 */

static CustomPathMethods arrow_index_scan_path_methods;
static CustomScanMethods arrow_index_scan_plan_methods;
static CustomExecMethods arrow_index_scan_exec_methods;

static Plan *
arrow_index_scan_plan_create(PlannerInfo *root, RelOptInfo *rel, CustomPath *best_path, List *tlist,
							 List *scan_clauses, List *custom_plans)
{
	ArrowIndexScanPath *aipath = (ArrowIndexScanPath *) best_path;
	CustomScan *plan = makeNode(CustomScan);
	RangeTblEntry *rte = root->simple_rte_array[rel->relid];
	Relation relation = RelationIdGetRelation(rte->relid);
	HypercoreInfo *hcinfo = RelationGetHypercoreInfo(relation);
	QualProcessState qpi = {
		.rel = relation,
		.relid = rel->relid,
	};
	VectorQualInfo vqinfo = {
		.rti = rel->relid,
		.maxattno = hcinfo->num_columns,
		.vector_attrs = arrow_scan_build_vector_attrs(hcinfo->columns, hcinfo->num_columns),
	};

	Assert(rel->rtekind == RTE_RELATION);

	plan->flags = best_path->flags;
	plan->methods = &arrow_index_scan_plan_methods;
	plan->scan.scanrelid = rel->relid;
	plan->scan.plan.targetlist = tlist;

	scan_clauses = extract_actual_clauses(scan_clauses, false);

	plan->custom_private = list_make3(makeInteger((int) aipath->indexoid),
									  makeInteger((int) aipath->indexdir),
									  makeBoolean(aipath->reverse_values));

	/*
	 * A scan that reads rows one at a time filters each row on all quals,
	 * as an index scan does
	 */
	if (aipath->reverse_values)
	{
		plan->scan.plan.qual = scan_clauses;
		plan->custom_exprs = list_make4(NIL, NIL, aipath->indexqual_exprs, NIL);
		RelationClose(relation);
		return &plan->scan.plan;
	}

	/*
	 * Classify quals into vectorized, segmentby and regular quals. No
	 * scankey pushdown to the TAM: the index does the segment pruning
	 * instead, and this node never applies table scan keys, so all quals
	 * must stay in the other lists.
	 */
	classify_quals(&qpi, &vqinfo, scan_clauses, false);

	/* The index applies these quals exactly, so the rows need no filter */
	qpi.segmentby_quals = list_difference(qpi.segmentby_quals, aipath->exact_qual_exprs);

	plan->scan.plan.qual = qpi.nonsegmentby_quals;
	/*
	 * The index quals are expressions that the executor evaluates, so they
	 * go in the expressions of the plan, which the planner fixes up like
	 * other expressions of the plan.
	 */
	plan->custom_exprs = list_make4(qpi.vectorized_quals,
									qpi.segmentby_quals,
									aipath->indexqual_exprs,
									qpi.bloom_quals);

	RelationClose(relation);

	return &plan->scan.plan;
}

static Node *
arrow_index_scan_state_create(CustomScan *cscan)
{
	ArrowIndexScanState *cstate =
		(ArrowIndexScanState *) newNode(sizeof(ArrowIndexScanState), T_CustomScanState);

	cstate->css.methods = &arrow_index_scan_exec_methods;
	cstate->css.slotOps = &TTSOpsArrowTuple;
	cstate->vectorized_quals_orig = linitial(cscan->custom_exprs);
	cstate->segmentby_quals = lsecond(cscan->custom_exprs);
	cstate->indexqual_exprs = lthird(cscan->custom_exprs);
	cstate->bloom_quals = lfourth(cscan->custom_exprs);
	cstate->indexoid = (Oid) intVal(linitial(cscan->custom_private));
	cstate->indexdir = (ScanDirection) intVal(lsecond(cscan->custom_private));
	cstate->reverse_values = boolVal(lthird(cscan->custom_private));

	/*
	 * The segmentby quals are initialized in arrow_index_scan_begin() since
	 * the executor state is not yet set up when this function is called.
	 */
	return (Node *) &cstate->css;
}

/* ------------------------------------------------------------------------
 * Path generation
 * ------------------------------------------------------------------------
 */

static CustomPathMethods arrow_index_scan_path_methods = {
	.CustomName = ARROW_INDEX_SCAN_NODE_NAME,
	.PlanCustomPath = arrow_index_scan_plan_create,
};

static CustomScanMethods arrow_index_scan_plan_methods = {
	.CustomName = ARROW_INDEX_SCAN_NODE_NAME,
	.CreateCustomScanState = arrow_index_scan_state_create,
};

static struct CustomExecMethods arrow_index_scan_exec_methods = {
	.CustomName = ARROW_INDEX_SCAN_NODE_NAME,
	.BeginCustomScan = arrow_index_scan_begin,
	.ExecCustomScan = arrow_index_scan_exec,
	.EndCustomScan = arrow_index_scan_end,
	.ReScanCustomScan = arrow_index_scan_rescan,
	.EstimateDSMCustomScan = arrow_index_scan_estimate_dsm,
	.InitializeDSMCustomScan = arrow_index_scan_initialize_dsm,
	.ReInitializeDSMCustomScan = arrow_index_scan_reinitialize_dsm,
	.InitializeWorkerCustomScan = arrow_index_scan_initialize_worker,
	.ExplainCustomScan = arrow_index_scan_explain,
};

Relation
arrow_index_scan_index_relation(const PlanState *planstate)
{
	Assert(is_arrow_index_scan(planstate->plan));
	return ((const ArrowIndexScanState *) planstate)->index_rel;
}

/*
 * Whether the scan reads whole segments from the index, which the table
 * fetch unwraps, instead of one row at a time
 */
bool
arrow_index_scan_reads_segments(const PlanState *planstate)
{
	Assert(is_arrow_index_scan(planstate->plan));
	return !((const ArrowIndexScanState *) planstate)->reverse_values;
}

bool
is_arrow_index_scan(const Plan *plan)
{
	return IsA(plan, CustomScan) &&
		   ((const CustomScan *) plan)->methods == &arrow_index_scan_plan_methods;
}

/*
 * Cost an ArrowIndexScan with the cost model of ArrowScan (see
 * arrow_scan_cost_info_init()), for the segments and rowstore rows that the
 * index returns instead of all of them.
 *
 * The index quals on segmentby columns select the segments exactly, while
 * the quals on other columns select the segments whose range of values
 * overlaps them. Other quals on segmentby columns then filter the fetched
 * segments before their values are decoded. Every participant of a parallel
 * scan scans the index, but they divide the segments and rows.
 */
static void
cost_arrow_index_scan(ArrowIndexScanPath *aipath, PlannerInfo *root, RelOptInfo *rel,
					  ArrowScanCostInfo *info)
{
	Path *path = &aipath->custom_path.path;
	List *range_quals = NIL;
	ListCell *lc;

	/*
	 * The other quals on segmentby columns, and the bloom filters, also apply
	 * to fetched segments
	 */
	foreach (lc, aipath->indexquals)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

		if (!list_member_ptr(info->segmentby_quals, rinfo))
		{
			range_quals = lappend(range_quals, rinfo);
		}
	}

	foreach (lc, info->bloom_quals)
	{
		if (!list_member_ptr(aipath->indexquals, lfirst(lc)))
		{
			range_quals = lappend(range_quals, lfirst(lc));
		}
	}

	const double fetched_segments =
		arrow_scan_estimate_segments(root, rel, info, aipath->indexquals);
	const double segments =
		Min(arrow_scan_estimate_segments(root,
										 rel,
										 info,
										 list_concat_copy(info->segmentby_quals, range_quals)),
			fetched_segments);
	const Selectivity index_sel =
		clauselist_selectivity(root, aipath->indexquals, rel->relid, JOIN_INNER, NULL);
	const double rowstore_rows = info->rowstore_rows * index_sel;
	const double entries = fetched_segments + rowstore_rows;
	const double all_entries = info->num_segments + info->rowstore_rows;

	/*
	 * Cost of descending the index: zonemap indexes are scanned sequentially,
	 * while the sparse btree is descended, as in its own cost estimate.
	 */
	Cost index_cost;

	if (ts_is_zonemap_am(ts_get_rel_am(aipath->indexoid)))
	{
		index_cost = ts_zonemap_estimate_scan_cost(aipath->indexoid);
	}
	else
	{
		index_cost = log(all_entries + 1.0) * cpu_operator_cost * 50.0;
	}

	/* The entries returned and the segments fetched but filtered out */
	Cost cpu_run_cost = entries * cpu_index_tuple_cost +
						(fetched_segments - segments) * ARROW_SCAN_SEGMENT_COST +
						arrow_scan_segments_cost(info, segments, rowstore_rows);

	/*
	 * The pages of the relation that hold the entries. The values of the
	 * segments are mostly stored out of line, and decoding them is part of
	 * the cost per segment.
	 */
	const Cost disk_run_cost =
		seq_page_cost * rel->pages * (all_entries > 0 ? Min(entries / all_entries, 1.0) : 1.0);

	path->rows = rel->rows;
	cpu_run_cost += path->pathtarget->cost.per_tuple * path->rows;

	if (path->parallel_workers > 0)
	{
		const double divisor = arrow_scan_parallel_divisor(path);

		cpu_run_cost /= divisor;
		path->rows = clamp_row_est(path->rows / divisor);
	}

	path->startup_cost = index_cost + path->pathtarget->cost.startup;
	path->total_cost = path->startup_cost + cpu_run_cost + disk_run_cost;
}

/*
 * Check whether a restriction clause can be used as a pruning qual for a
 * zonemap index: an OpExpr with a Var on one of the index's columns and an
 * operator in the index's operator family.
 */
static bool
match_restriction_to_zonemap(RestrictInfo *rinfo, IndexOptInfo *index, int ncolumns)
{
	Expr *clause = rinfo->clause;

	if (!IsA(clause, OpExpr) || list_length(((OpExpr *) clause)->args) != 2)
	{
		return false;
	}

	OpExpr *opexpr = (OpExpr *) clause;
	Expr *leftop = linitial(opexpr->args);
	Expr *rightop = lsecond(opexpr->args);
	Var *var = NULL;

	if (IsA(leftop, Var))
	{
		var = (Var *) leftop;
	}
	else if (IsA(rightop, Var))
	{
		var = (Var *) rightop;
	}
	else
	{
		return false;
	}

	for (int i = 0; i < ncolumns; i++)
	{
		if (index->indexkeys[i] != var->varattno)
		{
			continue;
		}

		/*
		 * Check that the operator is a btree comparison operator for the
		 * column's type. Use the type's btree opfamily rather than the
		 * index's opclass family: the sparse index AMs (zonemap, sparse
		 * btree) declare their own opclasses in separate opfamilies, but the
		 * query's operators live in the type's standard btree opfamily.
		 */
		TypeCacheEntry *tce = lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY);

		if (tce->btree_opf == InvalidOid || !op_in_opfamily(opexpr->opno, tce->btree_opf))
		{
			continue;
		}

		/*
		 * A sparse btree scans its entries with a btree scan, which needs a
		 * comparison function in the index's opfamily for the operator's
		 * types. The opfamilies only have same-type comparison functions, so
		 * cross-type operators (e.g., timestamptz >= date) cannot be used.
		 */
		if (index->relam != InvalidOid && ts_is_sbtree_am(index->relam) &&
			!op_in_opfamily(opexpr->opno, index->opfamily[i]))
		{
			continue;
		}

		return true;
	}

	return false;
}

/*
 * Check whether the index applies a qual exactly to the segments and rows it
 * returns, so that the scan does not need to filter the rows on it.
 *
 * A sparse btree with prefix columns returns segments in segment mode, which
 * ArrowIndexScan always uses, by scanning its inner btree with the scan keys
 * on the prefix columns. The prefix columns are segmentby columns, whose
 * entries hold the value of the segment, or of the row for a rowstore row, so
 * the btree applies the keys exactly. The qual must become such a scan key
 * for sure: it must compare the column to a value that does not depend on
 * the row, which arrow_index_scan_build_scankeys() always turns into a scan
 * key, with the collation of the index column. A NULL value matches no rows,
 * and the scan then returns none. A qual on a column that is not a segmentby
 * column is not dropped either, since the planner only drops quals from the
 * segmentby quals.
 */
static bool
is_exact_prefix_qual(RelOptInfo *rel, IndexOptInfo *index, Expr *clause)
{
	const int nprefix = index->nkeycolumns - 2;

	if (nprefix <= 0 || !ts_is_sbtree_am(index->relam))
	{
		return false;
	}

	if (!IsA(clause, OpExpr) || list_length(((OpExpr *) clause)->args) != 2)
	{
		return false;
	}

	OpExpr *opexpr = (OpExpr *) clause;
	Expr *leftop = linitial(opexpr->args);
	Expr *rightop = lsecond(opexpr->args);
	Var *var;

	if (IsA(leftop, Var) && arrow_scan_is_runtime_scankey_value(rightop))
	{
		var = (Var *) leftop;
	}
	else if (IsA(rightop, Var) && arrow_scan_is_runtime_scankey_value(leftop))
	{
		var = (Var *) rightop;

		if (!OidIsValid(get_commutator(opexpr->opno)))
		{
			return false;
		}
	}
	else
	{
		return false;
	}

	if ((Index) var->varno != rel->relid)
	{
		return false;
	}

	for (int i = 0; i < nprefix; i++)
	{
		if (index->indexkeys[i] == var->varattno)
		{
			return opexpr->inputcollid == index->indexcollations[i];
		}
	}

	return false;
}

static Path *
arrow_index_scan_path_create(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info,
							 IndexOptInfo *index, List *indexquals, int parallel_workers)
{
	ArrowIndexScanPath *aipath =
		(ArrowIndexScanPath *) newNode(sizeof(ArrowIndexScanPath), T_CustomPath);
	Path *cpath = &aipath->custom_path.path;
	ListCell *lc;

	cpath->pathtype = T_CustomScan;
	cpath->parent = rel;
	cpath->pathtarget = rel->reltarget;
	cpath->param_info = NULL;
	cpath->parallel_aware = parallel_workers > 0;
	cpath->parallel_safe = rel->consider_parallel;
	cpath->parallel_workers = parallel_workers;
	cpath->pathkeys = NIL;

	aipath->custom_path.flags = CUSTOMPATH_SUPPORT_PROJECTION;
	aipath->custom_path.methods = &arrow_index_scan_path_methods;
	aipath->indexoid = index->indexoid;
	aipath->indexquals = indexquals;
	aipath->indexqual_exprs = NIL;
	aipath->exact_qual_exprs = NIL;
	aipath->indexdir = NoMovementScanDirection;
	aipath->reverse_values = false;

	foreach (lc, indexquals)
	{
		RestrictInfo *rinfo = lfirst(lc);
		aipath->indexqual_exprs = lappend(aipath->indexqual_exprs, rinfo->clause);

		if (is_exact_prefix_qual(rel, index, rinfo->clause))
		{
			aipath->exact_qual_exprs = lappend(aipath->exact_qual_exprs, rinfo->clause);
		}
	}

	cost_arrow_index_scan(aipath, root, rel, info);

	return cpath;
}

/*
 * Match the relation's restriction clauses to the first columns of an index.
 */
static List *
match_restrictions(RelOptInfo *rel, IndexOptInfo *index, int ncolumns)
{
	List *indexquals = NIL;
	ListCell *lc;

	foreach (lc, rel->baserestrictinfo)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

		if (rinfo->pseudoconstant)
		{
			continue;
		}

		/* The qual must reference only this relation */
		if (!bms_equal(rinfo->clause_relids, rel->relids))
		{
			continue;
		}

		if (match_restriction_to_zonemap(rinfo, index, ncolumns))
		{
			indexquals = lappend(indexquals, rinfo);
		}
	}

	return indexquals;
}

/*
 * Add paths ordered by the prefix columns of a sparse btree.
 *
 * The leading columns of a sparse btree are segmentby columns, and the inner
 * btree orders its entries by them, so a scan of the entries in segment mode
 * returns the segments and rowstore rows in the order of the prefix. The rows
 * of a segment all have the segment's prefix. A query that only needs the
 * order of the prefix, such as "max(device)" or "ORDER BY device", can then
 * read segments without decompressing the value column to order their rows,
 * as a regular index scan on the index must.
 */
static void
add_prefix_ordered_paths(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info,
						 IndexOptInfo *index)
{
	const int nprefix = index->nkeycolumns - 2;
	IndexOptInfo prefix_index = *index;
	List *indexquals = match_restrictions(rel, index, nprefix);
	static const ScanDirection dirs[] = { ForwardScanDirection, BackwardScanDirection };

	Assert(nprefix > 0);

	/*
	 * The path reads only as many segments as the query needs, so it is for
	 * queries with a limit on the number of rows, such as the subqueries of
	 * min() and max(). Without one, a scan of the table is as good, and the
	 * path could push out an index path with the same pathkeys, which
	 * SkipScan needs for DISTINCT.
	 */
	if (root->limit_tuples <= 0)
	{
		return;
	}

	/* The pathkeys of the prefix columns only */
	prefix_index.nkeycolumns = nprefix;

	for (size_t i = 0; i < lengthof(dirs); i++)
	{
		List *pathkeys = build_index_pathkeys(root, &prefix_index, dirs[i]);

		/*
		 * Only offer the path when the order of the prefix is all the query
		 * needs. A query that also needs the order of the value column is
		 * better served by an ordered scan of the index, which merges the
		 * rows of the segments, than by sorting the rows of each prefix
		 * group on top of this path.
		 */
		if (pathkeys == NIL || root->query_pathkeys == NIL ||
			!pathkeys_contained_in(root->query_pathkeys, pathkeys))
		{
			continue;
		}

		ArrowIndexScanPath *aipath = (ArrowIndexScanPath *)
			arrow_index_scan_path_create(root, rel, info, index, indexquals, 0);

		aipath->indexdir = dirs[i];
		aipath->custom_path.path.pathkeys = pathkeys;
		add_path(rel, &aipath->custom_path.path);
	}
}

/*
 * Get the index column of the Var in a qual that match_restrictions() found
 * for the index.
 */
static int
qual_index_column(const IndexOptInfo *index, const RestrictInfo *rinfo)
{
	const OpExpr *opexpr = castNode(OpExpr, rinfo->clause);
	const Var *var =
		IsA(linitial(opexpr->args), Var) ? linitial(opexpr->args) : lsecond(opexpr->args);

	for (int i = 0; i < index->nkeycolumns; i++)
	{
		if (index->indexkeys[i] == var->varattno)
		{
			return i;
		}
	}

	pg_unreachable();
}

/*
 * Cost a scan with reversed values as an ordered index scan of the index,
 * which reads the same rows. Before it returns the first row of a prefix
 * group, the scan also reads all entries of the group.
 */
static void
cost_reverse_values(ArrowIndexScanPath *aipath, PlannerInfo *root, RelOptInfo *rel,
					IndexOptInfo *index, int nprefix)
{
	Path *path = &aipath->custom_path.path;
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	List *indexclauses = NIL;
	List *groupexprs = NIL;
	ListCell *lc;

	foreach (lc, aipath->indexquals)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);
		IndexClause *iclause = makeNode(IndexClause);

		iclause->rinfo = rinfo;
		iclause->indexquals = list_make1(rinfo);
		iclause->lossy = false;
		iclause->indexcol = qual_index_column(index, rinfo);
		iclause->indexcols = NIL;
		indexclauses = lappend(indexclauses, iclause);
	}

	const IndexPath *ipath = create_index_path(root,
											   index,
											   indexclauses,
											   NIL,
											   NIL,
											   NIL,
											   aipath->indexdir,
											   false,
											   NULL,
											   1.0,
											   false);

	for (int i = 0; i < nprefix; i++)
	{
		Oid typid;
		int32 typmod;
		Oid collid;

		get_atttypetypmodcoll(rte->relid, index->indexkeys[i], &typid, &typmod, &collid);
		groupexprs =
			lappend(groupexprs, makeVar(rel->relid, index->indexkeys[i], typid, typmod, collid, 0));
	}

	double num_entries;
	double batch_rows;

	sbtree_estimate_entries(root, rel, &num_entries, &batch_rows);

	const double ngroups = estimate_num_groups(root, groupexprs, num_entries, NULL, NULL);
	const Cost group_cost = (num_entries / Max(ngroups, 1.0)) * cpu_index_tuple_cost;

	path->rows = ipath->path.rows;
	path->startup_cost = ipath->path.startup_cost + group_cost;
	path->total_cost = ipath->path.total_cost + group_cost;
}

/*
 * Add paths ordered by the prefix columns of a sparse btree and then by the
 * value column in the opposite direction of the index, such as "device,
 * time" for an index on (device, time DESC). Such a path reads the rows of
 * each group from an ordered scan, while a regular index scan would have to
 * sort all rows of the first groups.
 */
static void
add_reverse_values_paths(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info,
						 IndexOptInfo *index)
{
	const int nprefix = index->nkeycolumns - 2;
	IndexOptInfo reverse_index = *index;
	static const ScanDirection dirs[] = { ForwardScanDirection, BackwardScanDirection };

	Assert(nprefix > 0);

	/* As for the paths ordered by the prefix, see add_prefix_ordered_paths() */
	if (root->limit_tuples <= 0 || root->query_pathkeys == NIL)
	{
		return;
	}

	/* The prefix columns, and the value column in reverse order */
	reverse_index.nkeycolumns = nprefix + 1;
	reverse_index.reverse_sort = palloc(sizeof(bool) * (nprefix + 1));
	reverse_index.nulls_first = palloc(sizeof(bool) * (nprefix + 1));
	memcpy(reverse_index.reverse_sort, index->reverse_sort, sizeof(bool) * (nprefix + 1));
	memcpy(reverse_index.nulls_first, index->nulls_first, sizeof(bool) * (nprefix + 1));
	reverse_index.reverse_sort[nprefix] = !index->reverse_sort[nprefix];
	reverse_index.nulls_first[nprefix] = !index->nulls_first[nprefix];

	for (size_t i = 0; i < lengthof(dirs); i++)
	{
		IndexOptInfo prefix_index = reverse_index;
		int ncommon;

		prefix_index.nkeycolumns = nprefix;

		/*
		 * Without pathkeys for the prefix, as with an equality qual on each
		 * prefix column, a regular index scan gives the order
		 */
		const List *prefix_pathkeys = build_index_pathkeys(root, &prefix_index, dirs[i]);
		List *pathkeys = build_index_pathkeys(root, &reverse_index, dirs[i]);

		if (prefix_pathkeys == NIL || list_length(pathkeys) <= list_length(prefix_pathkeys))
		{
			continue;
		}

		/* The query must need the order of the value column */
		pathkeys_count_contained_in(root->query_pathkeys, pathkeys, &ncommon);

		if (ncommon <= list_length(prefix_pathkeys))
		{
			continue;
		}

		ArrowIndexScanPath *aipath = (ArrowIndexScanPath *)
			arrow_index_scan_path_create(root,
										 rel,
										 info,
										 index,
										 match_restrictions(rel, index, nprefix + 1),
										 0);

		aipath->indexdir = dirs[i];
		aipath->reverse_values = true;
		aipath->custom_path.path.pathkeys = pathkeys;
		cost_reverse_values(aipath, root, rel, index, nprefix);
		add_path(rel, &aipath->custom_path.path);
	}
}

/*
 * Add an unordered path that scans the segments that match the quals on the
 * prefix columns of a sparse btree, and a path that sorts it.
 *
 * For example, with a sparse btree on (device, time), a query with "device
 * = 5" reads only the segments of the device. With an ORDER BY on another
 * column, each chunk can then sort its rows under a MergeAppend (see
 * arrow_scan_sort_pathkeys()).
 */
static void
add_prefix_unordered_paths(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info,
						   IndexOptInfo *index)
{
	const int nprefix = index->nkeycolumns - 2;
	List *indexquals = match_restrictions(rel, index, nprefix);

	/* Without quals on the prefix, the path would read all segments */
	if (indexquals == NIL)
	{
		return;
	}

	add_path(rel, arrow_index_scan_path_create(root, rel, info, index, indexquals, 0));

	List *sort_pathkeys = arrow_scan_sort_pathkeys(root, rel);

	if (sort_pathkeys != NIL)
	{
		arrow_scan_add_sorted_path(root,
								   rel,
								   arrow_index_scan_path_create(root,
																rel,
																info,
																index,
																indexquals,
																0),
								   sort_pathkeys);
	}
}

/*
 * Generate ArrowIndexScan paths for zonemap indexes on the relation: match
 * the relation's restriction clauses to each zonemap index and create a path
 * that uses the index for segment pruning.
 */
void
arrow_index_scan_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Hypertable *ht)
{
	ListCell *lc;
	ArrowScanCostInfo info;
	bool have_info = false;

	foreach (lc, rel->indexlist)
	{
		IndexOptInfo *index = lfirst_node(IndexOptInfo, lc);

		if (!ts_is_zonemap_am(ts_get_rel_am(index->indexoid)) &&
			!ts_is_sbtree_am(ts_get_rel_am(index->indexoid)))
		{
			continue;
		}

		/* Partial indexes are not supported */
		if (index->indpred != NIL)
		{
			continue;
		}

		if (!have_info)
		{
			arrow_scan_cost_info_init(root, rel, &info);
			have_info = true;
		}

		/*
		 * Segment mode prunes segments on the value column only for a sparse
		 * btree on a single column. An index with leading segmentby columns
		 * gives paths ordered by those columns.
		 */
		if (ts_is_sbtree_am(ts_get_rel_am(index->indexoid)) && index->nkeycolumns > 2)
		{
			add_prefix_ordered_paths(root, rel, &info, index);
			add_reverse_values_paths(root, rel, &info, index);
			add_prefix_unordered_paths(root, rel, &info, index);
			continue;
		}

		/* Match restriction clauses to the index */
		List *indexquals = match_restrictions(rel, index, index->nkeycolumns);

		if (indexquals == NIL)
		{
			continue;
		}

		add_path(rel, arrow_index_scan_path_create(root, rel, &info, index, indexquals, 0));

		List *sort_pathkeys = arrow_scan_sort_pathkeys(root, rel);

		if (sort_pathkeys != NIL)
		{
			arrow_scan_add_sorted_path(root,
									   rel,
									   arrow_index_scan_path_create(root,
																	rel,
																	&info,
																	index,
																	indexquals,
																	0),
									   sort_pathkeys);
		}

		if (rel->consider_parallel && rel->lateral_relids == NULL)
		{
			const int parallel_workers = arrow_scan_parallel_workers(rel);

			if (parallel_workers > 0)
			{
				add_partial_path(rel,
								 arrow_index_scan_path_create(root,
															  rel,
															  &info,
															  index,
															  indexquals,
															  parallel_workers));
			}
		}
	}
}

void
_arrow_index_scan_init(void)
{
	TryRegisterCustomScanMethods(&arrow_index_scan_plan_methods);
}
