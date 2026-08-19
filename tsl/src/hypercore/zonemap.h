/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>

extern void _zonemap_init(void);
extern Datum ts_zonemap_handler(PG_FUNCTION_ARGS);
extern bool ts_is_zonemap_am(Oid amoid);
extern Cost ts_zonemap_estimate_scan_cost(Oid indexoid);
extern void ts_zonemap_scan_prune_stats(IndexScanDesc scan, uint64 *evaluated, uint64 *matched);
