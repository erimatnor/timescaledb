/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#ifndef TIMESCALEDB_ARROW_SCAN_H
#define TIMESCALEDB_ARROW_SCAN_H

#include <postgres.h>
#include <nodes/bitmapset.h>
#include <nodes/extensible.h>

#include "arrow_scan_common.h"
#include "hypertable.h"

typedef struct ArrowScanPath
{
	CustomPath custom_path;
} ArrowScanPath;

extern ArrowScanPath *arrow_scan_path_create(PlannerInfo *root, RelOptInfo *rel,
											 ArrowScanCostInfo *info, Relids required_outer,
											 int parallel_workers);
extern void arrow_scan_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Hypertable *ht);
extern List *arrow_scan_sort_pathkeys(PlannerInfo *root, RelOptInfo *rel);
extern void arrow_scan_add_sorted_path(PlannerInfo *root, RelOptInfo *rel, Path *subpath,
									   List *pathkeys);
extern bool is_arrow_scan(const Plan *plan);
extern void _arrow_scan_init(void);

#endif /* TIMESCALEDB_ARROW_SCAN_H */
