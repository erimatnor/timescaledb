/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <nodes/pathnodes.h>
#include <nodes/pg_list.h>
#include <utils/relcache.h>

#include "hypercore_handler.h"

/*
 * Planner estimates shared by the scans and sparse indexes of Hypercore TAM
 * relations.
 */
extern bool hypercore_is_segmentby_clause(const HypercoreInfo *hcinfo, Index relid, Node *clause);
extern double hypercore_estimate_segments(PlannerInfo *root, RelOptInfo *rel, Relation relation,
										  double num_segments, double segment_rows,
										  double *num_groups, List *quals);
