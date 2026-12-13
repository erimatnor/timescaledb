/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/attnum.h>
#include <access/sdir.h>
#include <access/skey.h>
#include <access/tableam.h>
#include <catalog/pg_attribute.h>
#include <executor/tuptable.h>
#include <miscadmin.h>
#include <nodes/execnodes.h>
#include <nodes/extensible.h>
#include <nodes/nodeFuncs.h>
#include <nodes/nodes.h>
#include <nodes/parsenodes.h>
#include <nodes/pathnodes.h>
#include <nodes/pg_list.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <optimizer/paths.h>
#include <parser/parsetree.h>
#include <planner.h>
#include <planner/planner.h>
#include <utils/palloc.h>
#include <utils/rel.h>
#include <utils/snapmgr.h>
#include <utils/typcache.h>

#include "arrow_scan.h"
#include "arrow_scan_common.h"
#include "compression/compression.h"
#include "guc.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/vector_quals.h"
#include "import/commands/explain.h"
#include "utils.h"

typedef struct ArrowScanState
{
	CustomScanState css;
	ArrowScanQualState aqstate;
	ScanKey scankeys;
	int nscankeys;
	List *scankey_quals;

	ArrowScanRuntimeKeys runtime_keys;
	bool keys_null; /* A scankey is NULL, so no row matches */
	List *quals_orig;
	List *vectorized_quals_orig;
	List *segmentby_quals;
	List *bloom_quals;
} ArrowScanState;

static pg_attribute_always_inline bool
getnextslot(TableScanDesc scandesc, ScanDirection direction, TupleTableSlot *slot)
{
	if (arrow_slot_try_getnext(slot, direction))
	{
		slot->tts_tableOid = RelationGetRelid(scandesc->rs_rd);
		return true;
	}

	return table_scan_getnextslot(scandesc, direction, slot);
}

static bool
arrow_scan_fetch(void *fetch_state, ScanDirection direction, TupleTableSlot *slot)
{
	return getnextslot((TableScanDesc) fetch_state, direction, slot);
}

/*
 * Evaluate the values of the scankeys that are not constants.
 */
static void
arrow_scan_eval_runtime_keys(ArrowScanState *cstate)
{
	cstate->keys_null = !arrow_scan_runtime_keys_eval(&cstate->runtime_keys, cstate->scankeys);
}

static TupleTableSlot *
arrow_scan_exec(CustomScanState *state)
{
	ArrowScanState *cstate = (ArrowScanState *) state;
	TableScanDesc scandesc = state->ss.ss_currentScanDesc;

	TS_DEBUG_LOG("relation: %s", RelationGetRelationName(state->ss.ss_currentRelation));

	if (scandesc == NULL)
	{
		arrow_scan_eval_runtime_keys(cstate);
	}

	if (cstate->keys_null)
	{
		return NULL;
	}

	if (scandesc == NULL)
	{
		/*
		 * We reach here if the scan is not parallel, or if we're serially
		 * executing a scan that was planned to be parallel.
		 */
		scandesc = table_beginscan_compat(state->ss.ss_currentRelation,
										  state->ss.ps.state->es_snapshot,
										  cstate->nscankeys,
										  cstate->scankeys,
										  0);
		state->ss.ss_currentScanDesc = scandesc;
	}

	/* Without quals, read the scan tuples directly */
	if (!arrow_scan_has_quals(&cstate->aqstate, &state->ss))
	{
		TupleTableSlot *slot = arrow_scan_project_next(&cstate->aqstate, &state->ss);

		if (slot != NULL)
		{
			return slot;
		}

		slot = state->ss.ss_ScanTupleSlot;
		bool gottuple = getnextslot(scandesc, state->ss.ps.state->es_direction, slot);

		return arrow_scan_return_tuple(&cstate->aqstate, &state->ss, slot, gottuple);
	}

	return arrow_scan_exec_quals(&cstate->aqstate, &state->ss, arrow_scan_fetch, scandesc);
}

static void
arrow_scan_begin(CustomScanState *state, EState *estate, int eflags)
{
	ArrowScanState *cstate = (ArrowScanState *) state;

#if PG16_LT
	/* Since PG16, one can specify state->slotOps to initialize a CustomScan
	 * with a custom scan slot. But pre-PG16, the CustomScan state always
	 * created a scan slot of type TTSOpsVirtual, even if one sets
	 * scan->scanrelid to a valid index to indicate scan of a base relation.
	 * To ensure the base relation's scan slot type is used, we recreate the
	 * scan slot here with the slot type used by the underlying base
	 * relation. It is not necessary (or possible) to drop the existing slot
	 * since it is registered in the tuple table and will be released when the
	 * executor finishes. */
	Relation rel = state->ss.ss_currentRelation;
	ExecInitScanTupleSlot(estate,
						  &state->ss,
						  RelationGetDescr(rel),
						  table_slot_callbacks(state->ss.ss_currentRelation));

	/* Must reinitialize projection for the new slot type as well, including
	 * ExecQual state for the new slot. */
	ExecInitResultTypeTL(&state->ss.ps);
	ExecAssignScanProjectionInfo(&state->ss);
	state->ss.ps.qual = ExecInitQual(state->ss.ps.plan->qual, (PlanState *) state);
#endif
	if (cstate->nscankeys > 0)
	{
		Scan *scan = (Scan *) state->ss.ps.plan;
		List *values = NIL;

		cstate->scankeys = create_scankeys_from_quals(state->ss.ss_currentRelation,
													  scan->scanrelid,
													  cstate->scankey_quals,
													  &values);

		arrow_scan_runtime_keys_init(&cstate->runtime_keys, &state->ss.ps, values);
	}

	/*
	 * Initialize the shared qual-execution state (constifies vectorized
	 * quals, sets up vector qual state and simple projection).
	 */
	arrow_scan_quals_init(&cstate->aqstate, &state->ss, cstate->vectorized_quals_orig);

	cstate->aqstate.segmentby_exprstate =
		ExecInitQual(cstate->segmentby_quals, (PlanState *) state);
	arrow_scan_bloom_keys_init(&cstate->aqstate, &state->ss, cstate->bloom_quals);

	/*
	 * The scan reads each segment once, so its slot only needs a small cache
	 * until a rescan reads the segments again.
	 */
	if (TTS_IS_ARROWTUPLE(state->ss.ss_ScanTupleSlot))
	{
		arrow_slot_set_single_pass(state->ss.ss_ScanTupleSlot, true);
	}
}

static void
arrow_scan_end(CustomScanState *state)
{
	TableScanDesc scandesc = state->ss.ss_currentScanDesc;

	/*
	 * Free the exprcontext. Not needed for PG17.
	 */
#if PG17_LT
	ExecFreeExprContext(&state->ss.ps);
#endif

	/*
	 * clean out the tuple table
	 */
	if (state->ss.ps.ps_ResultTupleSlot)
	{
		ExecClearTuple(state->ss.ps.ps_ResultTupleSlot);
	}
	ExecClearTuple(state->ss.ss_ScanTupleSlot);

	/*
	 * close the scan
	 */
	if (scandesc)
	{
		table_endscan(scandesc);
	}
}

static void
arrow_scan_rescan(CustomScanState *state)
{
	ArrowScanState *cstate = (ArrowScanState *) state;
	TableScanDesc scandesc = state->ss.ss_currentScanDesc;

	/*
	 * The values of the scankeys can change between scans, for instance when
	 * they reference a Param, so evaluate them again.
	 */
	arrow_scan_eval_runtime_keys(cstate);
	arrow_scan_bloom_keys_reset(&cstate->aqstate);

	if (NULL != scandesc)
	{
		table_rescan(scandesc,
					 arrow_scan_has_runtime_keys(&cstate->runtime_keys) ? cstate->scankeys : NULL);
	}

	/* A rescan reads the same segments again, so cache all it can */
	if (TTS_IS_ARROWTUPLE(state->ss.ss_ScanTupleSlot))
	{
		arrow_slot_set_single_pass(state->ss.ss_ScanTupleSlot, false);
	}

	ExecScanReScan((ScanState *) state);
}

static void
arrow_scan_explain(CustomScanState *state, List *ancestors, ExplainState *es)
{
	ArrowScanState *cstate = (ArrowScanState *) state;

	if (cstate->scankey_quals != NIL)
	{
		ts_show_scan_qual(cstate->scankey_quals, "Scankey", &state->ss.ps, ancestors, es);
	}

	ts_show_scan_qual(cstate->segmentby_quals, "Segment Filter", &state->ss.ps, ancestors, es);
	ts_show_scan_qual(cstate->bloom_quals, "Bloom Filter", &state->ss.ps, ancestors, es);
	ts_show_scan_qual(cstate->vectorized_quals_orig,
					  "Vectorized Filter",
					  &state->ss.ps,
					  ancestors,
					  es);

	if (!state->ss.ps.plan->qual && (cstate->vectorized_quals_orig || cstate->segmentby_quals))
	{
		/*
		 * The normal explain won't show this if there are no normal quals but
		 * only the vectorized and segmentby ones.
		 */
		ts_show_instrumentation_count("Rows Removed by Filter", 1, &state->ss.ps, es);
	}

	if (es->analyze && es->verbose &&
		(state->ss.ps.instrument->ntuples2 > 0 || es->format != EXPLAIN_FORMAT_TEXT))
	{
		ExplainPropertyFloat("Batches Removed by Filter",
							 NULL,
							 state->ss.ps.instrument->ntuples2,
							 0,
							 es);
	}

	arrow_scan_explain_bloom(&cstate->aqstate, es);
}

/* ----------------------------------------------------------------
 *						Parallel Scan Support
 * ----------------------------------------------------------------
 */

/*
 * Local version of table_beginscan_parallel() to pass on scankeys to the
 * table access method callback.
 *
 * The PostgreSQL version of this function does _not_ pass on the given
 * scankeys (key parameter) to the underlying table access method's
 * scan_begin() (last call in the function). The local version imported here
 * fixes that.
 */
static TableScanDesc
ts_table_beginscan_parallel(Relation relation, ParallelTableScanDesc pscan, int nkeys,
							struct ScanKeyData *key)
{
	Snapshot snapshot;
	uint32 flags = SO_TYPE_SEQSCAN | SO_ALLOW_STRAT | SO_ALLOW_SYNC | SO_ALLOW_PAGEMODE;

#if PG18_GE
	Assert(RelFileLocatorEquals(relation->rd_locator, pscan->phs_locator));
#else
	Assert(RelationGetRelid(relation) == pscan->phs_relid);
#endif

	if (!pscan->phs_snapshot_any)
	{
		/* Snapshot was serialized -- restore it */
		snapshot = RestoreSnapshot((char *) pscan + pscan->phs_snapshot_off);
		RegisterSnapshot(snapshot);
		flags |= SO_TEMP_SNAPSHOT;
	}
	else
	{
		/* SnapshotAny passed by caller (not serialized) */
		snapshot = SnapshotAny;
	}

	return relation->rd_tableam->scan_begin(relation, snapshot, nkeys, key, pscan, flags);
}

static Size
arrow_scan_estimate_dsm(CustomScanState *node, ParallelContext *pcxt)
{
	EState *estate = node->ss.ps.state;
	return table_parallelscan_estimate(node->ss.ss_currentRelation, estate->es_snapshot);
}

static void
arrow_scan_initialize_dsm(CustomScanState *node, ParallelContext *pcxt, void *arg)
{
	ArrowScanState *cstate = (ArrowScanState *) node;
	EState *estate = node->ss.ps.state;
	ParallelTableScanDesc pscan = (ParallelTableScanDesc) arg;

	table_parallelscan_initialize(node->ss.ss_currentRelation, pscan, estate->es_snapshot);
	arrow_scan_eval_runtime_keys(cstate);
	node->ss.ss_currentScanDesc = ts_table_beginscan_parallel(node->ss.ss_currentRelation,
															  pscan,
															  cstate->nscankeys,
															  cstate->scankeys);
}

static void
arrow_scan_reinitialize_dsm(CustomScanState *node, ParallelContext *pcxt, void *arg)
{
	ParallelTableScanDesc pscan = (ParallelTableScanDesc) arg;

	table_parallelscan_reinitialize(node->ss.ss_currentRelation, pscan);
}

static void
arrow_scan_initialize_worker(CustomScanState *node, shm_toc *toc, void *arg)
{
	ArrowScanState *cstate = (ArrowScanState *) node;
	ParallelTableScanDesc pscan = (ParallelTableScanDesc) arg;

	arrow_scan_eval_runtime_keys(cstate);
	node->ss.ss_currentScanDesc = ts_table_beginscan_parallel(node->ss.ss_currentRelation,
															  pscan,
															  cstate->nscankeys,
															  cstate->scankeys);
}

static CustomExecMethods arrow_scan_state_methods = {
	.CustomName = "ArrowScan",
	.BeginCustomScan = arrow_scan_begin,
	.ExecCustomScan = arrow_scan_exec,
	.EndCustomScan = arrow_scan_end,
	.ReScanCustomScan = arrow_scan_rescan,
	.ExplainCustomScan = arrow_scan_explain,
	.EstimateDSMCustomScan = arrow_scan_estimate_dsm,
	.InitializeDSMCustomScan = arrow_scan_initialize_dsm,
	.ReInitializeDSMCustomScan = arrow_scan_reinitialize_dsm,
	.InitializeWorkerCustomScan = arrow_scan_initialize_worker,
};

static Node *
arrow_scan_state_create(CustomScan *cscan)
{
	ArrowScanState *cstate;

	cstate = (ArrowScanState *) newNode(sizeof(ArrowScanState), T_CustomScanState);
	cstate->css.methods = &arrow_scan_state_methods;
	cstate->vectorized_quals_orig = linitial(cscan->custom_exprs);
	cstate->scankey_quals = lsecond(cscan->custom_exprs);
	cstate->segmentby_quals = lthird(cscan->custom_exprs);
	cstate->bloom_quals = lfourth(cscan->custom_exprs);
	cstate->nscankeys = list_length(cstate->scankey_quals);
	cstate->scankeys = NULL;
#if PG16_GE
	cstate->css.slotOps = &TTSOpsArrowTuple;
#endif
	cstate->quals_orig = list_concat_copy(cstate->vectorized_quals_orig, cscan->scan.plan.qual);

	return (Node *) cstate;
}

static CustomScanMethods arrow_scan_plan_methods = {
	.CustomName = "ArrowScan",
	.CreateCustomScanState = arrow_scan_state_create,
};

bool
is_arrow_scan(const Plan *plan)
{
	return IsA(plan, CustomScan) &&
		   ((const CustomScan *) plan)->methods == &arrow_scan_plan_methods;
}

typedef struct VectorQualInfoHypercore
{
	VectorQualInfo vqinfo;
} VectorQualInfoHypercore;

static Plan *
arrow_scan_plan_create(PlannerInfo *root, RelOptInfo *rel, CustomPath *best_path, List *tlist,
					   List *scan_clauses, List *custom_plans)
{
	CustomScan *arrow_scan_plan = makeNode(CustomScan);
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	Relation relation = RelationIdGetRelation(rte->relid);
	HypercoreInfo *hcinfo = RelationGetHypercoreInfo(relation);
	QualProcessState qpi = {
		.rel = relation,
		.relid = rel->relid,
	};
	VectorQualInfoHypercore vqih = {
		.vqinfo = {
			.rti = rel->relid,
			.maxattno = hcinfo->num_columns,
			.vector_attrs = arrow_scan_build_vector_attrs(hcinfo->columns, hcinfo->num_columns),
		},
	};
	Assert(best_path->path.parent->rtekind == RTE_RELATION);

	arrow_scan_plan->flags = best_path->flags;
	arrow_scan_plan->methods = &arrow_scan_plan_methods;
	arrow_scan_plan->scan.scanrelid = rel->relid;

	/* output target list */
	arrow_scan_plan->scan.plan.targetlist = tlist;

	scan_clauses = extract_actual_clauses(scan_clauses, false);
	classify_quals(&qpi, &vqih.vqinfo, scan_clauses, ts_guc_enable_hypercore_scankey_pushdown);

	arrow_scan_plan->scan.plan.qual = qpi.nonsegmentby_quals;
	arrow_scan_plan->custom_exprs =
		list_make4(qpi.vectorized_quals, qpi.scankey_quals, qpi.segmentby_quals, qpi.bloom_quals);

	RelationClose(relation);

	return &arrow_scan_plan->scan.plan;
}

static CustomPathMethods arrow_scan_path_methods = {
	.CustomName = "ArrowScan",
	.PlanCustomPath = arrow_scan_plan_create,
};

/*
 * Cost an ArrowScan, which reads all the segments and rowstore rows of the
 * relation. The scan keys skip segments while reading them, and vectorized
 * filters process the segments that remain in bulk.
 */
static void
cost_arrow_scan(Path *path, PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info)
{
	const double segments =
		arrow_scan_estimate_segments(root,
									 rel,
									 info,
									 list_concat(list_concat_copy(info->segmentby_quals,
																  info->minmax_quals),
												 info->bloom_quals));
	const double divisor = arrow_scan_parallel_divisor(path);
	Cost startup_cost = 0;

	/* The scan keys and bloom filters are checked on all segments, including
	 * skipped ones */
	Cost cpu_run_cost = info->num_segments * (info->num_scankeys + list_length(info->bloom_quals)) *
							cpu_operator_cost +
						arrow_scan_segments_cost(info, segments, info->rowstore_rows);

	path->rows = path->param_info ? path->param_info->ppi_rows : rel->rows;

	/* As cost_seqscan(): the pages are read by all participants together */
	const Cost disk_run_cost = seq_page_cost * rel->pages;

	startup_cost += path->pathtarget->cost.startup;
	cpu_run_cost += path->pathtarget->cost.per_tuple * path->rows;

	if (path->parallel_workers > 0)
	{
		cpu_run_cost /= divisor;
		path->rows = clamp_row_est(path->rows / divisor);
	}

#if PG18_GE
	path->disabled_nodes = enable_seqscan ? 0 : 1;
#else
	if (!enable_seqscan)
	{
		startup_cost += disable_cost;
	}
#endif

	path->startup_cost = startup_cost;
	path->total_cost = startup_cost + cpu_run_cost + disk_run_cost;
}

ArrowScanPath *
arrow_scan_path_create(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info,
					   Relids required_outer, int parallel_workers)
{
	ArrowScanPath *cspath;
	Path *path;

	cspath = (ArrowScanPath *) newNode(sizeof(ArrowScanPath), T_CustomPath);
	path = &cspath->custom_path.path;
	path->pathtype = T_CustomScan;
	path->parent = rel;
	path->pathtarget = rel->reltarget;
	path->param_info = get_baserel_parampathinfo(root, rel, required_outer);
	path->parallel_aware = (parallel_workers > 0);
	path->parallel_safe = rel->consider_parallel;
	path->parallel_workers = parallel_workers;
	path->pathkeys = NIL; /* currently has unordered result, but if pathkeys
						   * match the orderby,segmentby settings we could do
						   * ordering */

	cspath->custom_path.flags = CUSTOMPATH_SUPPORT_BACKWARD_SCAN;
	cspath->custom_path.flags |= CUSTOMPATH_SUPPORT_PROJECTION;
	cspath->custom_path.methods = &arrow_scan_path_methods;

	cost_arrow_scan(path, root, rel, info);

	return cspath;
}

/*
 * Return the pathkeys to sort a scan of a chunk on, or NIL if a sorted path
 * is not useful.
 *
 * A Sort over the scan of each chunk lets the planner use a MergeAppend of
 * per-chunk sorts for an ORDER BY over an Append of chunks, instead of
 * sorting the Append. The rows then go directly from each scan to its sort,
 * and each sort only keeps the top rows of its chunk. Columnar scans of
 * compressed chunks offer the same sorted paths.
 *
 * The pathkeys are the longest prefix of the query pathkeys that the chunk
 * can be sorted on, and none are returned if the chunk already has a path
 * with them. They are only returned for a LIMIT directly above the
 * sort, which bounds the per-chunk sorts. Without it, the per-chunk sorts
 * save little, and they can push out better plans, like a vectorized
 * aggregation for a GROUP BY whose pathkeys are the query pathkeys.
 */
List *
arrow_scan_sort_pathkeys(PlannerInfo *root, RelOptInfo *rel)
{
	List *pathkeys = NIL;
	ListCell *lc;

	if (rel->reloptkind != RELOPT_OTHER_MEMBER_REL || root->query_pathkeys == NIL ||
		root->limit_tuples <= 0 || !ts_guc_enable_optimizations)
	{
		return NIL;
	}

	foreach (lc, root->query_pathkeys)
	{
		PathKey *pk = lfirst_node(PathKey, lc);

		if (pk->pk_eclass->ec_has_volatile)
		{
			break;
		}

		List *ems = ts_find_ems_for_rel(pk->pk_eclass, rel);

		/*
		 * A set-returning function is expanded by a ProjectSet node above the
		 * scan, so the scan cannot be sorted on it.
		 */
		if (ems == NIL ||
			expression_returns_set((Node *) castNode(EquivalenceMember, linitial(ems))->em_expr))
		{
			break;
		}

		pathkeys = lappend(pathkeys, pk);
	}

	/*
	 * A path that already has the order, such as an ordered index scan, can
	 * go directly under the MergeAppend, so a sort is only for the chunks
	 * that have no such path. The sorted paths added for the chunk are not
	 * such paths.
	 */
	foreach (lc, rel->pathlist)
	{
		Path *path = lfirst(lc);

		if (!IsA(path, SortPath) && pathkeys != NIL &&
			pathkeys_contained_in(pathkeys, path->pathkeys))
		{
			return NIL;
		}
	}

	return pathkeys;
}

/*
 * Add a path that sorts an unordered, non-partial scan path of a chunk on the
 * given pathkeys (see arrow_scan_sort_pathkeys()).
 *
 * Only non-partial paths get a sort, because parallel plans typically sort
 * under the Gather node.
 */
void
arrow_scan_add_sorted_path(PlannerInfo *root, RelOptInfo *rel, Path *subpath, List *pathkeys)
{
	Assert(subpath->pathkeys == NIL);
	Assert(subpath->parallel_workers == 0);
	Assert(pathkeys != NIL);

	Path *sorted_path = (Path *) create_sort_path(root, rel, subpath, pathkeys, root->limit_tuples);

	/* Set in create_sort_path() in PG18 and later */
	sorted_path->param_info = subpath->param_info;

	/*
	 * Like for compressed chunks, add a startup cost that is quadratic in
	 * the chunk index, because creating a sort plan for many chunks is
	 * quadratic in the number of chunks (see prepare_sort_from_pathkeys()).
	 * With many chunks, sorting the Append is then preferred.
	 */
	const int parent_relindex = bms_next_member(rel->top_parent_relids, -1);

	if (parent_relindex > 0)
	{
		const int chunk_index = rel->relid - parent_relindex;

		sorted_path->startup_cost += cpu_operator_cost * chunk_index * chunk_index;
		sorted_path->total_cost += cpu_operator_cost * chunk_index * chunk_index;
	}

	add_path(rel, sorted_path);
}

/*
 * Remove the sequential scan paths from a list of paths.
 */
static List *
remove_seqscan_paths(List *paths)
{
	List *result = NIL;
	ListCell *lc;

	foreach (lc, paths)
	{
		Path *path = lfirst(lc);

		if (path->pathtype != T_SeqScan)
		{
			result = lappend(result, path);
		}
	}

	return result;
}

void
arrow_scan_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Hypertable *ht)
{
	ArrowScanPath *cspath;
	Relids required_outer;
	ArrowScanCostInfo info;

	/*
	 * A sequential scan reads the same segments and rows as ArrowScan, but a
	 * row at a time, so ArrowScan replaces it.
	 */
	rel->pathlist = remove_seqscan_paths(rel->pathlist);
	rel->partial_pathlist = remove_seqscan_paths(rel->partial_pathlist);

	arrow_scan_cost_info_init(root, rel, &info);

	/*
	 * We don't support pushing join clauses into the quals of a seqscan, but
	 * it could still have required parameterization due to LATERAL refs in
	 * its tlist.
	 */
	required_outer = rel->lateral_relids;
	cspath = arrow_scan_path_create(root, rel, &info, required_outer, 0);
	add_path(rel, &cspath->custom_path.path);

	List *sort_pathkeys = arrow_scan_sort_pathkeys(root, rel);

	if (sort_pathkeys != NIL)
	{
		cspath = arrow_scan_path_create(root, rel, &info, required_outer, 0);
		arrow_scan_add_sorted_path(root, rel, &cspath->custom_path.path, sort_pathkeys);
	}

	if (rel->consider_parallel && required_outer == NULL)
	{
		int parallel_workers;

		parallel_workers = arrow_scan_parallel_workers(rel);

		/* If any limit was set to zero, the user doesn't want a parallel scan. */
		if (parallel_workers > 0)
		{
			/* Add an unordered partial path based on a parallel sequential scan. */
			cspath = arrow_scan_path_create(root, rel, &info, required_outer, parallel_workers);
			add_partial_path(rel, &cspath->custom_path.path);
		}
	}
}

void
_arrow_scan_init(void)
{
	TryRegisterCustomScanMethods(&arrow_scan_plan_methods);
}
