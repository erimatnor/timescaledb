/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/heapam.h>
#include <access/htup_details.h>
#include <access/tableam.h>
#include <catalog/index.h>
#include <funcapi.h>
#include <utils/snapmgr.h>

#include "compat/compat.h"
#include "export.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "test_utils.h"

/*
 * Test that Hypercore rescan API works correctly.
 *
 * In particular, test that scanning only non-compressed data across rescans
 * work.
 */
static void
test_rescan_hypercore(Oid relid)
{
	Relation rel = table_open(relid, AccessShareLock);
	TupleTableSlot *slot = table_slot_create(rel, NULL);
	TableScanDesc scan;
	Snapshot snapshot = RegisterSnapshot(GetTransactionSnapshot());
	unsigned int compressed_tuple_count = 0;
	unsigned int noncompressed_tuple_count = 0;
	unsigned int prev_noncompressed_tuple_count = 0;
	unsigned int prev_compressed_tuple_count = 0;

	TestAssertTrue(TTS_IS_ARROWTUPLE(slot));

	/* Scan only non-compressed data */
	scan = table_beginscan_compat(rel, snapshot, 0, NULL, 0);
	hypercore_scan_set_skip_compressed(scan, true);

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		if (is_compressed_tid(&slot->tts_tid))
		{
			compressed_tuple_count++;
		}
		else
		{
			noncompressed_tuple_count++;
		}
	}

	TestAssertTrue(compressed_tuple_count == 0);
	TestAssertTrue(noncompressed_tuple_count > 0);
	prev_noncompressed_tuple_count = noncompressed_tuple_count;
	prev_compressed_tuple_count = compressed_tuple_count;
	compressed_tuple_count = 0;
	noncompressed_tuple_count = 0;

	/* Skipping compressed data should be sticky, so a rescan should also
	 * return only non-compressed data */
	table_rescan(scan, NULL);

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		if (is_compressed_tid(&slot->tts_tid))
		{
			compressed_tuple_count++;
		}
		else
		{
			noncompressed_tuple_count++;
		}
	}

	TestAssertTrue(compressed_tuple_count == 0);
	TestAssertTrue(noncompressed_tuple_count == prev_noncompressed_tuple_count);
	TestAssertTrue(compressed_tuple_count == prev_compressed_tuple_count);
	prev_noncompressed_tuple_count = noncompressed_tuple_count;
	prev_compressed_tuple_count = compressed_tuple_count;
	compressed_tuple_count = 0;
	noncompressed_tuple_count = 0;

	/* Rescan both compressed and non-compressed */
	hypercore_scan_set_skip_compressed(scan, false);
	table_rescan(scan, NULL);

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		if (is_compressed_tid(&slot->tts_tid))
		{
			compressed_tuple_count++;
		}
		else
		{
			noncompressed_tuple_count++;
		}
	}

	TestAssertTrue(noncompressed_tuple_count == prev_noncompressed_tuple_count);
	TestAssertTrue(compressed_tuple_count > 0);

	table_endscan(scan);
	UnregisterSnapshot(snapshot);
	table_close(rel, NoLock);
	ExecDropSingleTupleTableSlot(slot);
}

TS_FUNCTION_INFO_V1(ts_test_hypercore);

Datum
ts_test_hypercore(PG_FUNCTION_ARGS)
{
	Oid relid = PG_GETARG_OID(0);
	test_rescan_hypercore(relid);
	PG_RETURN_VOID();
}

typedef struct RangeScanCounts
{
	int64 rows;
	int64 compressed_rows;
} RangeScanCounts;

static void
count_index_build_row(Relation index, ItemPointer tid, Datum *values, bool *isnull,
					  bool tupleIsAlive, void *state)
{
	RangeScanCounts *counts = state;

	counts->rows++;

	if (is_compressed_tid(tid))
	{
		counts->compressed_rows++;
	}
}

TS_FUNCTION_INFO_V1(ts_test_hypercore_index_build_range_scan);

/*
 * Count the rows that an index build gets from a block range of the index's
 * table, and how many of them are compressed. A NULL number of blocks scans
 * to the end of the relation.
 */
Datum
ts_test_hypercore_index_build_range_scan(PG_FUNCTION_ARGS)
{
	Oid indexrelid = PG_GETARG_OID(0);
	BlockNumber start_blockno = (BlockNumber) PG_GETARG_INT64(1);
	BlockNumber numblocks = PG_ARGISNULL(2) ? InvalidBlockNumber : (BlockNumber) PG_GETARG_INT64(2);
	Relation rel = table_open(IndexGetRelation(indexrelid, false), ShareLock);
	Relation index = index_open(indexrelid, AccessShareLock);
	RangeScanCounts counts = { 0 };
	TupleDesc tupdesc;
	Datum values[2];
	bool nulls[2] = { false, false };

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
	{
		elog(ERROR, "function returning record called in context that cannot accept type record");
	}

	table_index_build_range_scan(rel,
								 index,
								 BuildIndexInfo(index),
								 /* allow_sync = */ false,
								 /* anyvisible = */ false,
								 /* progress = */ false,
								 start_blockno,
								 numblocks,
								 count_index_build_row,
								 &counts,
								 NULL);

	index_close(index, AccessShareLock);
	table_close(rel, ShareLock);

	values[0] = Int64GetDatum(counts.rows);
	values[1] = Int64GetDatum(counts.compressed_rows);

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(BlessTupleDesc(tupdesc), values, nulls)));
}
