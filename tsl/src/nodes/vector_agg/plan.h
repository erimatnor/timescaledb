/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <nodes/pathnodes.h>
#include <nodes/plannodes.h>
#include <utils/relcache.h>

#include "nodes/columnar_scan/vector_quals.h"
#include "nodes/vector_agg/grouping_policy.h"

/*
 * The indexes of settings that we have to pass through the custom_private list.
 */
typedef enum
{
	VASI_GroupingType = 0,
	VASI_PostgresQuals,
	VASI_Count
} VectorAggSettingsIndex;

extern void _vector_agg_init(void);
extern void vectoragg_plan_columnar_scan(Plan *childplan, VectorQualInfo *vqi);
extern void vectoragg_plan_tam(Plan *childplan, const List *rtable, VectorQualInfo *vqi);
extern void vectoragg_tam_vqinfo(Oid relid, Index rti, VectorQualInfo *vqi);
extern VectorAggGroupingType vector_agg_tam_grouping_type(PlannerInfo *root, RelOptInfo *rel,
														  List *grouping_exprs, List *aggrefs);
extern void vector_agg_tam_add_serial_path(PlannerInfo *root, RelOptInfo *input_rel,
										   RelOptInfo *output_rel, void *extra);
extern void vector_agg_tam_adjust_paths(PlannerInfo *root, RelOptInfo *input_rel,
										RelOptInfo *output_rel, void *extra);
Plan *try_insert_vector_agg_node(Plan *plan, List *rtable);
bool has_vector_agg_node(Plan *plan, bool *has_some_agg);
bool ts_is_vector_agg_plan(Plan *plan);
