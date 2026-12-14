/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/genam.h>
#include <catalog/pg_type_d.h>
#include <fmgr.h>
#include <nodes/parsenodes.h>
#include <optimizer/cost.h>
#include <utils/date.h>
#include <utils/relcache.h>
#include <utils/timestamp.h>

extern Datum ts_sbtree_handler(PG_FUNCTION_ARGS);
extern bool ts_is_sbtree_am(Oid amoid);
extern bool ts_is_sbtree_index(Relation index);
extern void ts_sbtree_scan_set_segment_mode(IndexScanDesc scan);
extern void ts_sbtree_scan_set_skip_compressed(IndexScanDesc scan);
extern void ts_sbtree_scan_set_reverse_values(IndexScanDesc scan);
extern IndexScanDesc sbtree_inner_beginscan(Relation rel, int nkeys);

/*
 * Check if a type is an integer type, or a date or timestamp type, whose
 * values are stored as integers. The btree order of such a type is the
 * order of its stored integers, so the index can compare and do arithmetic
 * on them directly.
 */
static inline bool
sbtree_type_is_integer(Oid typid)
{
	switch (typid)
	{
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case DATEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			return true;
		default:
			return false;
	}
}

/*
 * Get the stored integer of a value of a type that sbtree_type_is_integer()
 * accepts: days for a date and microseconds for a timestamp, including the
 * values for infinity.
 */
static inline int64
sbtree_integer_value(Oid typid, Datum value)
{
	switch (typid)
	{
		case INT2OID:
			return DatumGetInt16(value);
		case INT4OID:
			return DatumGetInt32(value);
		case INT8OID:
			return DatumGetInt64(value);
		case DATEOID:
			return DatumGetDateADT(value);
		case TIMESTAMPOID:
			return DatumGetTimestamp(value);
		case TIMESTAMPTZOID:
			return DatumGetTimestampTz(value);
		default:
			pg_unreachable();
	}
}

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
