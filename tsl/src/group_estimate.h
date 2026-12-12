/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <nodes/pathnodes.h>

extern double ts_estimate_num_groups(PlannerInfo *root, List *group_exprs, double path_rows,
									 bool *bucketed);
