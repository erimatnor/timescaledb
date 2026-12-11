/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/genam.h>
#include <fmgr.h>
#include <nodes/parsenodes.h>
#include <utils/relcache.h>

extern Datum ts_sbtree_handler(PG_FUNCTION_ARGS);
extern bool ts_is_sbtree_am(Oid amoid);
extern bool ts_is_sbtree_index(Relation index);
extern void ts_sbtree_scan_set_segment_mode(IndexScanDesc scan);
extern bool sbtree_span_upper_bound(Relation index, Relation heaprel, Datum value, Datum *bound);
extern bool sbtree_span_scankey(Relation index, Relation heaprel, AttrNumber attno, Datum value,
								Oid valuetype, Oid collation, ScanKey key);
extern void sbtree_process_index_stmt(IndexStmt *stmt);
extern bool sbtree_process_add_constraint(AlterTableStmt *alterstmt, Constraint *con);
extern void _sbtree_init(void);
