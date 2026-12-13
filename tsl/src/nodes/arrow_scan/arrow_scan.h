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

/*
 * The rows of a segment summary: the min and max rows of a segment (see
 * arrow_slot_store_segment_summary()).
 */
#define ARROW_SEGMENT_SUMMARY_MIN 0x1
#define ARROW_SEGMENT_SUMMARY_MAX 0x2

typedef struct ArrowScanPath
{
	CustomPath custom_path;

	/*
	 * The summary rows to output for each segment, instead of its rows, or 0
	 * to output the rows
	 */
	uint8 segment_summary;
} ArrowScanPath;

extern ArrowScanPath *arrow_scan_path_create(PlannerInfo *root, RelOptInfo *rel,
											 ArrowScanCostInfo *info, Relids required_outer,
											 int parallel_workers);
extern void arrow_scan_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Hypertable *ht);
extern List *arrow_scan_sort_pathkeys(PlannerInfo *root, RelOptInfo *rel);
extern void arrow_scan_add_sorted_path(PlannerInfo *root, RelOptInfo *rel, Path *subpath,
									   List *pathkeys);
extern bool is_arrow_scan(const Plan *plan);
extern bool is_arrow_scan_segment_summary(const Plan *plan);
extern bool is_arrow_scan_path(const Path *path);
extern void _arrow_scan_init(void);

#endif /* TIMESCALEDB_ARROW_SCAN_H */
