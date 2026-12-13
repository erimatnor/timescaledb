/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Costs of the aggregations that VectorAgg does on Hypercore TAM relations.
 *
 * VectorAgg replaces an Agg over an ArrowScan in the finished plan, so the
 * planner chooses between the aggregation paths with the costs of a regular
 * Agg, which calls the transition functions for every row that the scan
 * returns. VectorAgg instead aggregates the segments in bulk, which costs a
 * fraction of that. With the costs of the regular Agg, a parallel plan
 * often looks cheaper than it is, since it divides the work that VectorAgg
 * doesn't do between the workers, while the cost of starting the workers
 * stays.
 *
 * Here the aggregation paths that VectorAgg will replace get the costs of
 * the vectorized aggregation, and the paths above them get the difference.
 */
#include <postgres.h>
#include <nodes/pathnodes.h>
#include <optimizer/appendinfo.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <optimizer/prep.h>
#include <optimizer/tlist.h>

#include "guc.h"
#include "nodes/arrow_scan/arrow_scan.h"
#include "nodes/chunk_append/chunk_append.h"
#include "plan.h"

typedef struct CostDelta
{
	Cost startup;
	Cost total;
} CostDelta;

typedef struct AdjustContext
{
	PlannerInfo *root;
	Index parent_relid;

	/* The grouping expressions and aggregates of the query */
	List *grouping_exprs;
	List *aggrefs;

	/* The paths already adjusted and their cost differences, since paths
	 * can share subpaths */
	List *adjusted_paths;
	List *deltas;
} AdjustContext;

/*
 * Get the ArrowScan that is the input of an aggregation path in the plan,
 * if any. Projections go into the scan, and the plan leaves out an Append
 * with a single child when they are both parallel-aware or not (see
 * set_append_references()).
 */
static Path *
vector_agg_tam_input(Path *path)
{
	for (;;)
	{
		if (IsA(path, ProjectionPath))
		{
			path = castNode(ProjectionPath, path)->subpath;
		}
		else if (IsA(path, AppendPath) && list_length(castNode(AppendPath, path)->subpaths) == 1 &&
				 ((Path *) linitial(castNode(AppendPath, path)->subpaths))->parallel_aware ==
					 path->parallel_aware)
		{
			path = linitial(castNode(AppendPath, path)->subpaths);
		}
		else
		{
			break;
		}
	}

	return is_arrow_scan_path(path) ? path : NULL;
}

/*
 * Get the cost of the aggregation path over the given ArrowScan, if
 * VectorAgg will replace it, otherwise a negative cost.
 */
static Cost
vector_agg_tam_cost(AdjustContext *ctx, AggPath *agg, Path *scan)
{
	RelOptInfo *rel = scan->parent;
	List *grouping_exprs = ctx->grouping_exprs;
	List *aggrefs = ctx->aggrefs;
	Bitmapset *attnos = NULL;
	ListCell *lc;

	/* VectorAgg can't check the HAVING clause */
	if (agg->qual != NIL)
	{
		return -1;
	}

	/* The expressions of the query refer to the parent of the scanned chunk */
	if (rel->relid != ctx->parent_relid)
	{
		AppendRelInfo *appinfo = ctx->root->append_rel_array[rel->relid];

		if (appinfo == NULL || appinfo->parent_relid != ctx->parent_relid)
		{
			return -1;
		}

		grouping_exprs =
			(List *) adjust_appendrel_attrs(ctx->root, (Node *) grouping_exprs, 1, &appinfo);
		aggrefs = (List *) adjust_appendrel_attrs(ctx->root, (Node *) aggrefs, 1, &appinfo);
	}

	/*
	 * The hashed grouping looks up the groups of the rows one by one, which
	 * costs about as much as in a regular Agg, so only the aggregation of
	 * whole batches gets the vectorized costs.
	 */
	if (vector_agg_tam_grouping_type(ctx->root, rel, grouping_exprs, aggrefs) != VAGT_Batch)
	{
		return -1;
	}

	int num_row_steps = 0;

	foreach (lc, aggrefs)
	{
		Aggref *aggref = lfirst_node(Aggref, lc);

		/* A count(*) of a segment is its number of rows */
		if (aggref->args != NIL || aggref->aggfilter != NULL)
		{
			num_row_steps++;
		}

		pull_varattnos((Node *) aggref, rel->relid, &attnos);
	}

	return arrow_scan_vector_agg_cost(ctx->root, scan, attnos, num_row_steps) +
		   agg->path.rows * (cpu_tuple_cost + agg->path.pathtarget->cost.per_tuple);
}

static CostDelta adjust_path(AdjustContext *ctx, Path *path);

/*
 * Adjust the subpaths of an Append-like path, and get the difference in the
 * cost of the path. The children of a Parallel Append share the workers, so
 * it gets a share of their differences.
 */
static CostDelta
adjust_append_subpaths(AdjustContext *ctx, Path *path, List *subpaths, bool merge)
{
	CostDelta delta = { 0, 0 };
	Cost old_total = 0;
	ListCell *lc;

	foreach (lc, subpaths)
	{
		Path *subpath = lfirst(lc);
		const CostDelta subdelta = adjust_path(ctx, subpath);

		old_total += subpath->total_cost + subdelta.total;
		delta.total += subdelta.total;

		/* An Append starts with its first child, a MergeAppend with all */
		if (merge || foreach_current_index(lc) == 0)
		{
			delta.startup += subdelta.startup;
		}
	}

	if (path->parallel_aware && old_total > 0)
	{
		delta.total *= Min(path->total_cost / old_total, 1.0);
		delta.startup = Min(delta.startup, delta.total);
	}

	return delta;
}

/*
 * Lower the costs of the aggregation paths that VectorAgg will replace in
 * the path tree, and of the paths above them. Returns the difference in the
 * cost of the path.
 */
static CostDelta
adjust_path(AdjustContext *ctx, Path *path)
{
	CostDelta delta = { 0, 0 };
	CostDelta *result;
	ListCell *lc;
	ListCell *lc2;

	forboth (lc, ctx->adjusted_paths, lc2, ctx->deltas)
	{
		if (lfirst(lc) == path)
		{
			return *(CostDelta *) lfirst(lc2);
		}
	}

	switch (nodeTag(path))
	{
		case T_AggPath:
		{
			AggPath *agg = castNode(AggPath, path);
			Path *scan = NULL;

			if (agg->aggsplit == AGGSPLIT_SIMPLE || agg->aggsplit == AGGSPLIT_INITIAL_SERIAL)
			{
				scan = vector_agg_tam_input(agg->subpath);
			}

			const Cost cost = scan ? vector_agg_tam_cost(ctx, agg, scan) : -1;

			if (cost >= 0)
			{
				/* VectorAgg reads all its input before returning */
				if (cost < path->total_cost)
				{
					delta.total = path->total_cost - cost;
					delta.startup = Max(path->startup_cost - cost, 0);
				}
			}
			else
			{
				const CostDelta subdelta = adjust_path(ctx, agg->subpath);

				delta.total = subdelta.total;
				delta.startup = agg->aggstrategy == AGG_SORTED ? subdelta.startup : subdelta.total;
			}
			break;
		}
		case T_GatherPath:
			delta = adjust_path(ctx, castNode(GatherPath, path)->subpath);
			break;
		case T_GatherMergePath:
			delta = adjust_path(ctx, castNode(GatherMergePath, path)->subpath);
			break;
		case T_ProjectionPath:
			delta = adjust_path(ctx, castNode(ProjectionPath, path)->subpath);
			break;
		case T_SortPath:
		case T_IncrementalSortPath:
		{
			/* Sorting reads all the input before returning */
			const CostDelta subdelta = adjust_path(ctx, ((SortPath *) path)->subpath);

			delta.total = subdelta.total;
			delta.startup = subdelta.total;
			break;
		}
		case T_AppendPath:
			delta = adjust_append_subpaths(ctx, path, castNode(AppendPath, path)->subpaths, false);
			break;
		case T_MergeAppendPath:
			delta =
				adjust_append_subpaths(ctx, path, castNode(MergeAppendPath, path)->subpaths, true);
			break;
		case T_CustomPath:
			if (ts_is_chunk_append_path(path))
			{
				delta = adjust_append_subpaths(ctx,
											   path,
											   castNode(CustomPath, path)->custom_paths,
											   path->pathkeys != NIL);
			}
			break;
		default:
			break;
	}

	path->total_cost -= delta.total;
	path->startup_cost = Min(path->startup_cost - delta.startup, path->total_cost);

	result = palloc(sizeof(CostDelta));
	*result = delta;
	ctx->adjusted_paths = lappend(ctx->adjusted_paths, path);
	ctx->deltas = lappend(ctx->deltas, result);

	return delta;
}

/*
 * Check if the aggregation can be done by VectorAgg on Hypercore TAM scans,
 * and collect the grouping expressions and aggregates of the query.
 */
static bool
adjust_context_init(AdjustContext *ctx, PlannerInfo *root, RelOptInfo *input_rel,
					RelOptInfo *output_rel)
{
	List *exprs;
	ListCell *lc;

	if (!ts_guc_enable_vectorized_aggregation || input_rel == NULL || output_rel == NULL ||
		IS_DUMMY_REL(input_rel) || root->parse->groupingSets != NIL || root->hasNonPartialAggs ||
		root->hasNonSerialAggs || bms_membership(input_rel->relids) != BMS_SINGLETON)
	{
		return false;
	}

	*ctx = (AdjustContext){
		.root = root,
		.parent_relid = bms_singleton_member(input_rel->relids),
	};

	/*
	 * As in insert_vector_agg(), all the expressions outside of the
	 * aggregates are grouping columns.
	 */
	foreach (lc, root->processed_groupClause)
	{
		SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);

		ctx->grouping_exprs =
			list_append_unique(ctx->grouping_exprs,
							   get_sortgroupclause_expr(sgc, root->processed_tlist));
	}

	exprs =
		pull_var_clause((Node *) list_make2(output_rel->reltarget->exprs, root->parse->havingQual),
						PVC_INCLUDE_AGGREGATES | PVC_RECURSE_PLACEHOLDERS);

	foreach (lc, exprs)
	{
		if (IsA(lfirst(lc), Aggref))
		{
			ctx->aggrefs = list_append_unique(ctx->aggrefs, lfirst(lc));
		}
		else
		{
			ctx->grouping_exprs = list_append_unique(ctx->grouping_exprs, lfirst(lc));
		}
	}

	return true;
}

/*
 * Check if the path has an ArrowScan as input, directly or in an Append.
 */
static bool
has_arrow_scan_input(Path *path)
{
	ListCell *lc;

	while (IsA(path, ProjectionPath))
	{
		path = castNode(ProjectionPath, path)->subpath;
	}

	if (IsA(path, AppendPath))
	{
		foreach (lc, castNode(AppendPath, path)->subpaths)
		{
			if (has_arrow_scan_input(lfirst(lc)))
			{
				return true;
			}
		}
		return false;
	}

	return is_arrow_scan_path(path);
}

/*
 * Add a non-parallel aggregation path over the Hypercore TAM scans.
 *
 * PostgreSQL already compared it with the parallel paths using the costs of
 * the regular Agg, and might have discarded it, before the costs are
 * adjusted in vector_agg_tam_adjust_paths(). The chunkwise aggregation also
 * creates its paths from it.
 */
void
vector_agg_tam_add_serial_path(PlannerInfo *root, RelOptInfo *input_rel, RelOptInfo *output_rel,
							   void *extra)
{
	GroupPathExtraData *extra_data = (GroupPathExtraData *) extra;
	AdjustContext ctx;
	AggClauseCosts agg_costs;
	AggStrategy strategy;
	double num_groups = -1;
	ListCell *lc;

	if (!adjust_context_init(&ctx, root, input_rel, output_rel) ||
		input_rel->cheapest_total_path == NULL ||
		!has_arrow_scan_input(input_rel->cheapest_total_path))
	{
		return;
	}

	foreach (lc, output_rel->pathlist)
	{
		if (IsA(lfirst(lc), AggPath))
		{
			num_groups = castNode(AggPath, lfirst(lc))->numGroups;
			break;
		}
	}

	if (num_groups < 0)
	{
		return;
	}

	if (root->processed_groupClause == NIL)
	{
		strategy = AGG_PLAIN;
	}
	else if (extra_data->flags & GROUPING_CAN_USE_HASH)
	{
		strategy = AGG_HASHED;
	}
	else
	{
		return;
	}

	MemSet(&agg_costs, 0, sizeof(AggClauseCosts));
	get_agg_clause_costs(root, AGGSPLIT_SIMPLE, &agg_costs);

	add_path(output_rel,
			 (Path *) create_agg_path(root,
									  output_rel,
									  input_rel->cheapest_total_path,
									  output_rel->reltarget,
									  strategy,
									  AGGSPLIT_SIMPLE,
									  root->processed_groupClause,
									  (List *) extra_data->havingQual,
									  &agg_costs,
									  num_groups));
}

/*
 * Give the aggregation paths that VectorAgg will replace the costs of the
 * vectorized aggregation.
 */
void
vector_agg_tam_adjust_paths(PlannerInfo *root, RelOptInfo *input_rel, RelOptInfo *output_rel,
							void *extra)
{
	AdjustContext ctx;
	List *paths;
	ListCell *lc;

	if (!adjust_context_init(&ctx, root, input_rel, output_rel))
	{
		return;
	}

	/* Add the paths again, since their order by cost can change */
	paths = output_rel->pathlist;
	output_rel->pathlist = NIL;

	foreach (lc, paths)
	{
		adjust_path(&ctx, lfirst(lc));
	}

	foreach (lc, paths)
	{
		add_path(output_rel, lfirst(lc));
	}
}
