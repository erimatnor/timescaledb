/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Planner estimates for Hypercore TAM relations, shared by ArrowScan,
 * ArrowIndexScan and the sparse indexes.
 */
#include <postgres.h>
#include <access/attnum.h>
#include <nodes/makefuncs.h>
#include <optimizer/optimizer.h>
#include <utils/rel.h>
#include <utils/selfuncs.h>

#include "scan_cost.h"

/*
 * Check whether all the columns that a clause references are segmentby
 * columns, so that it has the same result for all rows of a segment.
 */
bool
hypercore_is_segmentby_clause(const HypercoreInfo *hcinfo, Index relid, Node *clause)
{
	List *vars = pull_var_clause(clause, 0);
	ListCell *lc;
	bool found = false;

	foreach (lc, vars)
	{
		Var *var = lfirst_node(Var, lc);

		if (var->varno != (int) relid || var->varattno <= 0 ||
			var->varattno > hcinfo->num_columns ||
			!hcinfo->columns[AttrNumberGetAttrOffset(var->varattno)].is_segmentby)
		{
			return false;
		}

		found = true;
	}

	return found;
}

/*
 * Estimate the number of segmentby groups, that is, the distinct values of the
 * segmentby columns.
 */
static double
estimate_segmentby_groups(PlannerInfo *root, RelOptInfo *rel, Relation relation,
						  const HypercoreInfo *hcinfo, double num_segments)
{
	TupleDesc tupdesc = RelationGetDescr(relation);
	List *exprs = NIL;

	for (int i = 0; i < hcinfo->num_columns; i++)
	{
		if (!hcinfo->columns[i].is_segmentby)
		{
			continue;
		}

		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		exprs = lappend(exprs,
						makeVar(rel->relid,
								AttrOffsetGetAttrNumber(i),
								attr->atttypid,
								attr->atttypmod,
								attr->attcollation,
								0));
	}

	if (exprs == NIL)
	{
		return 1.0;
	}

	const double groups = estimate_num_groups(root, exprs, rel->tuples, NULL, NULL);

	return Max(Min(groups, num_segments), 1.0);
}

/*
 * Check whether all the columns that a clause references are the first
 * orderby column. The segments of a segmentby group then cover consecutive
 * ranges of its values, so a range of values overlaps few segments.
 */
static bool
is_clustered_clause(const HypercoreInfo *hcinfo, Index relid, Node *clause)
{
	List *vars = pull_var_clause(clause, 0);
	ListCell *lc;
	bool found = false;

	foreach (lc, vars)
	{
		Var *var = lfirst_node(Var, lc);

		if (var->varno != (int) relid || var->varattno <= 0 || var->varattno > hcinfo->num_columns)
		{
			return false;
		}

		const ColumnCompressionSettings *column =
			&hcinfo->columns[AttrNumberGetAttrOffset(var->varattno)];

		if (!column->is_orderby || column->orderby_pos != 1)
		{
			return false;
		}

		found = true;
	}

	return found;
}

/*
 * Estimate the number of segments of a relation whose values can match the
 * given quals, out of the given number of segments with the given average
 * number of rows.
 *
 * Quals on segmentby columns select whole segments. A range of values of the
 * first orderby column overlaps the segments it covers, plus about one more
 * at the end of the range in each segmentby group. The values of other
 * columns are spread over the segments, so the range of values of a segment
 * spans most of their domain and overlaps any range of values inside it.
 * Only ranges at the edges of the domain, which match fewer rows than a
 * segment holds, skip segments.
 *
 * The number of segmentby groups is estimated when first needed and kept in
 * num_groups, which is 0 until then.
 */
double
hypercore_estimate_segments(PlannerInfo *root, RelOptInfo *rel, Relation relation,
							double num_segments, double segment_rows, double *num_groups,
							List *quals)
{
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(relation);
	List *segmentby_quals = NIL;
	List *clustered_quals = NIL;
	List *other_quals = NIL;
	ListCell *lc;

	if (num_segments <= 0)
	{
		return 0;
	}

	foreach (lc, quals)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

		if (hypercore_is_segmentby_clause(hcinfo, rel->relid, (Node *) rinfo->clause))
		{
			segmentby_quals = lappend(segmentby_quals, rinfo);
		}
		else if (is_clustered_clause(hcinfo, rel->relid, (Node *) rinfo->clause))
		{
			clustered_quals = lappend(clustered_quals, rinfo);
		}
		else
		{
			other_quals = lappend(other_quals, rinfo);
		}
	}

	const Selectivity segmentby_sel =
		clauselist_selectivity(root, segmentby_quals, rel->relid, JOIN_INNER, NULL);
	const double max_segments = num_segments * segmentby_sel;
	double segments = max_segments;

	if (clustered_quals != NIL)
	{
		const Selectivity sel =
			clauselist_selectivity(root, clustered_quals, rel->relid, JOIN_INNER, NULL);

		if (*num_groups <= 0)
		{
			*num_groups = estimate_segmentby_groups(root, rel, relation, hcinfo, num_segments);
		}

		segments = Min(max_segments * sel + *num_groups * segmentby_sel, max_segments);
	}

	if (other_quals != NIL)
	{
		const Selectivity sel =
			clauselist_selectivity(root, other_quals, rel->relid, JOIN_INNER, NULL);

		segments *= Min(sel * Max(segment_rows, 1.0), 1.0);
	}

	return Max(segments, 1.0);
}
