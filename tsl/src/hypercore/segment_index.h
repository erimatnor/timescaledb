/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

/*
 * Segment indexes: indexes with one entry per compressed segment.
 *
 * The contract between columnar table access methods and such indexes is
 * described in segment_index.c. This module implements the parts that do not
 * depend on how a table access method stores its segments: which indexes are
 * segment indexes, what their entries hold, and how to form the entries.
 */

#include <postgres.h>
#include <access/attnum.h>
#include <access/relscan.h>
#include <executor/tuptable.h>
#include <nodes/execnodes.h>
#include <utils/relcache.h>

/*
 * How a table access method stores the entries of an index.
 */
typedef enum SegmentIndexKind
{
	/* One entry per row, as in a heap */
	SEGMENT_INDEX_NONE,

	/*
	 * An index on segmentby columns only. Its keys are the same for every row
	 * of a segment, so the table access method may store one entry per
	 * segment instead of one per row. It need not.
	 */
	SEGMENT_INDEX_SEGMENTBY,

	/*
	 * An index access method whose entries are defined per segment, like the
	 * sparse btree. Its entries are those that segment_index_form() makes,
	 * one or two per segment.
	 */
	SEGMENT_INDEX_SPARSE,

	/*
	 * An index access method that keeps its own summary of each segment,
	 * which it reads from the segment by its TID, like the zonemap. It
	 * builds itself and gets a segment's first row on insert.
	 */
	SEGMENT_INDEX_SUMMARY,
} SegmentIndexKind;

/* What a key column of a segment index holds */
typedef enum SegmentIndexKeyKind
{
	SEGMENT_INDEX_KEY_VALUE, /* the value of a segmentby column */
	SEGMENT_INDEX_KEY_MAX,	 /* the max of the range column */
	SEGMENT_INDEX_KEY_MIN,	 /* the min of the range column */
} SegmentIndexKeyKind;

typedef struct SegmentIndexKey
{
	AttrNumber attno; /* column of the table */
	SegmentIndexKeyKind kind;
} SegmentIndexKey;

/*
 * Layout of the entries of a segment index.
 */
typedef struct SegmentIndex
{
	SegmentIndexKind kind;
	int nkeys; /* number of index attributes, key and INCLUDE */
	SegmentIndexKey keys[INDEX_MAX_KEYS];

	/*
	 * The column that the entries summarize by its max and min, if any, and
	 * the positions of the max and min in the entries. The max and min are
	 * in the index's collation of the max.
	 */
	AttrNumber range_attno;
	int max_pos;
	int min_pos;
	Oid range_typid;
	Oid range_collation;
	bool range_notnull;
} SegmentIndex;

/* Summary of the range column in a segment */
typedef struct SegmentIndexRange
{
	Datum min;
	Datum max;
	bool allnull;  /* the segment has no non-NULL value */
	bool hasnulls; /* the segment has NULL values */
} SegmentIndexRange;

/* A segment has at most an entry for its values and one for its NULLs */
#define SEGMENT_INDEX_MAX_ENTRIES 2

typedef struct SegmentIndexEntries
{
	int nentries;
	Datum values[SEGMENT_INDEX_MAX_ENTRIES][INDEX_MAX_KEYS];
	bool isnull[SEGMENT_INDEX_MAX_ENTRIES][INDEX_MAX_KEYS];
} SegmentIndexEntries;

extern SegmentIndexKind segment_index_kind(Relation index, Relation heaprel);
struct ArrowColumnCache;
extern struct ArrowColumnCache *segment_index_fetch_arrow_cache(IndexFetchTableData *fetch);
extern bool segment_index_is_per_segment(Relation index);
extern void segment_index_sparse_range_attnums(Relation index, AttrNumber *max_attnum,
											   AttrNumber *min_attnum);
extern void segment_index_init(SegmentIndex *si, Relation index, Relation heaprel);

extern void segment_index_form(const SegmentIndex *si, const Datum *values, const bool *isnull,
							   const SegmentIndexRange *range, SegmentIndexEntries *entries);
extern void segment_index_form_from_slot(const SegmentIndex *si, TupleTableSlot *slot,
										 SegmentIndexEntries *entries);

extern void segment_index_insert(Relation index, IndexInfo *indexInfo, Relation heaprel,
								 TupleTableSlot *slot, EState *estate);
extern void segment_index_insert_moved_row(Relation index, IndexInfo *indexInfo, Relation heaprel,
										   TupleTableSlot *slot, EState *estate);

extern bool segment_index_get_value(const SegmentIndex *si, const Datum *values, const bool *isnull,
									AttrNumber attno, Datum *value, bool *valuenull);
extern bool segment_index_get_max(const SegmentIndex *si, const Datum *values, const bool *isnull,
								  AttrNumber attno, Datum *max, bool *maxnull);
extern bool segment_index_get_min(const SegmentIndex *si, const Datum *values, const bool *isnull,
								  AttrNumber attno, Datum *min, bool *minnull);
extern bool segment_index_is_null_entry(const SegmentIndex *si, const Datum *values,
										const bool *isnull);
