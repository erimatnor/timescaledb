/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <nodes/extensible.h>

#include "hypertable.h"

extern void arrow_index_scan_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Hypertable *ht);
extern bool is_arrow_index_scan(const Plan *plan);
extern Relation arrow_index_scan_index_relation(const PlanState *planstate);
extern bool arrow_index_scan_reads_segments(const PlanState *planstate);
extern void _arrow_index_scan_init(void);
