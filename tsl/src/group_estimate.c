/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Group count estimates for time_bucket() expressions.
 *
 * PostgreSQL estimates the number of groups of an expression without
 * statistics of its own from the distinct count of the columns it
 * references. For time_bucket(width, time) this means the distinct count
 * of the time column, which is close to the row count, while the actual
 * number of buckets is the time range divided by the bucket width. The
 * overestimate makes hash aggregation and sorts of the aggregated result
 * look far more expensive than they are.
 *
 * Here we estimate the number of buckets from the range of the time column,
 * taken from its statistics and narrowed by the restriction clauses of the
 * relation.
 */
#include <postgres.h>

#include <math.h>

#include <access/stratnum.h>
#include <catalog/pg_statistic.h>
#include <catalog/pg_type.h>
#include <datatype/timestamp.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <utils/date.h>
#include <utils/lsyscache.h>
#include <utils/selfuncs.h>
#include <utils/typcache.h>

#include "func_cache.h"
#include "group_estimate.h"
#include "utils.h"

static bool
is_supported_time_type(Oid type)
{
	switch (type)
	{
		case TIMESTAMPTZOID:
		case TIMESTAMPOID:
		case DATEOID:
		case INT2OID:
		case INT4OID:
		case INT8OID:
			return true;
		default:
			return false;
	}
}

/*
 * Convert a time value to the internal representation. Returns false for
 * infinite values, which do not tell anything about the range.
 */
static bool
time_value_to_internal(Datum value, Oid type, int64 *result)
{
	switch (type)
	{
		case TIMESTAMPTZOID:
		case TIMESTAMPOID:
			if (TIMESTAMP_NOT_FINITE(DatumGetTimestamp(value)))
			{
				return false;
			}
			break;
		case DATEOID:
			if (DATE_NOT_FINITE(DatumGetDateADT(value)))
			{
				return false;
			}
			break;
		default:
			break;
	}

	*result = ts_time_value_to_internal(value, type);
	return true;
}

static void
update_range(Datum value, Oid type, int64 *min, int64 *max)
{
	int64 v;

	if (!time_value_to_internal(value, type, &v))
	{
		return;
	}

	*min = Min(*min, v);
	*max = Max(*max, v);
}

/*
 * Get the range of the variable from its histogram and most common values.
 */
static bool
get_stats_range(VariableStatData *vardata, Oid type, int64 *min, int64 *max)
{
	AttStatsSlot sslot;

	*min = PG_INT64_MAX;
	*max = PG_INT64_MIN;

	if (!HeapTupleIsValid(vardata->statsTuple))
	{
		return false;
	}

	if (get_attstatsslot(&sslot,
						 vardata->statsTuple,
						 STATISTIC_KIND_HISTOGRAM,
						 InvalidOid,
						 ATTSTATSSLOT_VALUES))
	{
		if (sslot.nvalues > 0)
		{
			update_range(sslot.values[0], type, min, max);
			update_range(sslot.values[sslot.nvalues - 1], type, min, max);
		}
		free_attstatsslot(&sslot);
	}

	if (get_attstatsslot(&sslot,
						 vardata->statsTuple,
						 STATISTIC_KIND_MCV,
						 InvalidOid,
						 ATTSTATSSLOT_VALUES))
	{
		for (int i = 0; i < sslot.nvalues; i++)
		{
			update_range(sslot.values[i], type, min, max);
		}
		free_attstatsslot(&sslot);
	}

	return *min <= *max;
}

/*
 * Narrow the range with the restriction clauses on the variable, such as
 * "time >= c1 AND time < c2".
 */
static void
narrow_range_by_clauses(PlannerInfo *root, Var *var, int64 *min, int64 *max)
{
	RelOptInfo *rel;
	TypeCacheEntry *tce;
	ListCell *lc;

	if (var->varlevelsup != 0 || var->varno <= 0 || var->varno >= root->simple_rel_array_size)
	{
		return;
	}

	rel = root->simple_rel_array[var->varno];
	if (rel == NULL)
	{
		return;
	}

	tce = lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY);
	if (!OidIsValid(tce->btree_opf))
	{
		return;
	}

	foreach (lc, rel->baserestrictinfo)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);
		OpExpr *opexpr;
		Node *left;
		Node *right;
		Const *c;
		bool var_on_left;
		int strategy;
		int64 value;

		if (!IsA(rinfo->clause, OpExpr))
		{
			continue;
		}

		opexpr = castNode(OpExpr, rinfo->clause);
		if (list_length(opexpr->args) != 2)
		{
			continue;
		}

		left = strip_implicit_coercions(linitial(opexpr->args));
		right = strip_implicit_coercions(lsecond(opexpr->args));

		if (IsA(right, Const) && equal(left, var))
		{
			c = castNode(Const, right);
			var_on_left = true;
		}
		else if (IsA(left, Const) && equal(right, var))
		{
			c = castNode(Const, left);
			var_on_left = false;
		}
		else
		{
			continue;
		}

		if (c->constisnull || c->consttype != var->vartype)
		{
			continue;
		}

		strategy = get_op_opfamily_strategy(opexpr->opno, tce->btree_opf);
		if (strategy == 0 || !time_value_to_internal(c->constvalue, c->consttype, &value))
		{
			continue;
		}

		if (!var_on_left)
		{
			/* "c < var" is "var > c" */
			if (strategy == BTLessStrategyNumber)
			{
				strategy = BTGreaterStrategyNumber;
			}
			else if (strategy == BTLessEqualStrategyNumber)
			{
				strategy = BTGreaterEqualStrategyNumber;
			}
			else if (strategy == BTGreaterStrategyNumber)
			{
				strategy = BTLessStrategyNumber;
			}
			else if (strategy == BTGreaterEqualStrategyNumber)
			{
				strategy = BTLessEqualStrategyNumber;
			}
		}

		switch (strategy)
		{
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				*max = Min(*max, value);
				break;
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				*min = Max(*min, value);
				break;
			case BTEqualStrategyNumber:
				*min = Max(*min, value);
				*max = Min(*max, value);
				break;
			default:
				break;
		}
	}
}

/*
 * Get the bucket width of a time_bucket() call in the internal time
 * representation. Variable-length intervals (months) are not supported.
 */
static bool
get_bucket_width(Node *node, int64 *width)
{
	Const *c;

	if (!IsA(node, Const))
	{
		return false;
	}

	c = castNode(Const, node);
	if (c->constisnull)
	{
		return false;
	}

	switch (c->consttype)
	{
		case INTERVALOID:
		{
			Interval *interval = DatumGetIntervalP(c->constvalue);

			if (interval->month != 0)
			{
				return false;
			}

			*width = interval->time + interval->day * USECS_PER_DAY;
			break;
		}
		case INT2OID:
			*width = DatumGetInt16(c->constvalue);
			break;
		case INT4OID:
			*width = DatumGetInt32(c->constvalue);
			break;
		case INT8OID:
			*width = DatumGetInt64(c->constvalue);
			break;
		default:
			return false;
	}

	return *width > 0;
}

/*
 * Estimate the number of buckets of a time_bucket(width, time) expression.
 * Returns a negative value when there is no estimate.
 */
static double
estimate_time_bucket_groups(PlannerInfo *root, Node *expr)
{
	FuncExpr *func;
	FuncInfo *finfo;
	Node *time_arg;
	Var *var;
	VariableStatData vardata;
	int64 width;
	int64 min;
	int64 max;
	bool valid;

	if (!IsA(expr, FuncExpr))
	{
		return -1;
	}

	func = castNode(FuncExpr, expr);
	finfo = ts_func_cache_get_bucketing_func(func->funcid);
	if (finfo == NULL || strcmp(finfo->funcname, "time_bucket") != 0 || list_length(func->args) < 2)
	{
		return -1;
	}

	if (!get_bucket_width(linitial(func->args), &width))
	{
		return -1;
	}

	time_arg = strip_implicit_coercions(lsecond(func->args));
	if (!IsA(time_arg, Var))
	{
		return -1;
	}

	var = castNode(Var, time_arg);
	if (!is_supported_time_type(var->vartype))
	{
		return -1;
	}

	examine_variable(root, (Node *) var, 0, &vardata);
	valid = get_stats_range(&vardata, var->vartype, &min, &max);
	ReleaseVariableStats(vardata);

	if (!valid)
	{
		return -1;
	}

	narrow_range_by_clauses(root, var, &min, &max);

	if (max < min)
	{
		return 1;
	}

	/* A range can touch one more bucket than it spans */
	return floor((double) max / width - (double) min / width) + 1;
}

/*
 * Estimate the number of groups, like estimate_num_groups(), but with
 * time_bucket() expressions estimated from the time range. Sets *bucketed
 * if a time_bucket() estimate was used.
 */
double
ts_estimate_num_groups(PlannerInfo *root, List *group_exprs, double path_rows, bool *bucketed)
{
	double pg_estimate = estimate_num_groups(root, group_exprs, path_rows, NULL, NULL);
	double estimate = 1;
	List *other_exprs = NIL;
	ListCell *lc;

	*bucketed = false;

	foreach (lc, group_exprs)
	{
		Node *expr = lfirst(lc);
		double buckets = estimate_time_bucket_groups(root, expr);

		if (buckets > 0)
		{
			estimate *= buckets;
			*bucketed = true;
		}
		else
		{
			other_exprs = lappend(other_exprs, expr);
		}
	}

	if (!*bucketed)
	{
		return pg_estimate;
	}

	if (other_exprs != NIL)
	{
		estimate *= estimate_num_groups(root, other_exprs, path_rows, NULL, NULL);
	}

	return clamp_row_est(Min(estimate, pg_estimate));
}
