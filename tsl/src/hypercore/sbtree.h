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
#include <optimizer/cost.h>
#include <utils/relcache.h>

extern Datum ts_sbtree_handler(PG_FUNCTION_ARGS);
extern bool ts_is_sbtree_am(Oid amoid);
extern bool ts_is_sbtree_index(Relation index);
extern void ts_sbtree_scan_set_segment_mode(IndexScanDesc scan);
extern void ts_sbtree_scan_set_skip_compressed(IndexScanDesc scan);
extern void ts_sbtree_scan_set_reverse_values(IndexScanDesc scan);
extern IndexScanDesc sbtree_inner_beginscan(Relation rel, int nkeys);

/* The span bound of a sparse btree: the largest max minus min of an entry */
typedef struct SBTreeSpan
{
	Oid typid;	  /* Type of the value column */
	int64 ispan;  /* The bound for integer, date and timestamp types */
	double fspan; /* The bound for floating point types */
} SBTreeSpan;

extern bool sbtree_span_fetch(Relation index, Relation heaprel, SBTreeSpan *span);
extern bool sbtree_span_add(const SBTreeSpan *span, Datum value, Datum *bound);
extern bool sbtree_span_upper_bound(Relation index, Relation heaprel, Datum value, Datum *bound);
extern bool sbtree_span_scankey(Relation index, Relation heaprel, AttrNumber attno, Datum value,
								Oid valuetype, Oid collation, ScanKey key);
extern void sbtree_process_index_stmt(IndexStmt *stmt);
extern bool sbtree_process_add_constraint(AlterTableStmt *alterstmt, Constraint *con);
extern void _sbtree_init(void);

struct PlannerInfo;
struct RelOptInfo;
/*
 * Costs of an index scan that returns the rows of compressed segments one at
 * a time through the table access method: setting up a candidate segment,
 * and returning a row, which costs about twice as much as returning a row
 * from a vectorized scan of the same segments.
 */
#define SBTREE_SEGMENT_COST 0.25
#define SBTREE_ROW_COST (1.25 * cpu_tuple_cost)

extern void sbtree_estimate_entries(struct PlannerInfo *root, struct RelOptInfo *rel,
									double *num_entries, double *batch_rows);

/*
 * Nonzero while rows of a compressed tuple that was just deleted are
 * inserted into the indexes of the non-compressed relation. The rows are
 * unique among themselves and no other segment can have their keys, so a
 * unique sparse btree only needs to check them against the rowstore.
 */
extern int sbtree_moving_compressed_rows;
