/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Segment indexes: the contract between columnar table access methods and
 * indexes with one entry per compressed segment.
 *
 * PostgreSQL's interface between a table and its indexes is per row: an index
 * build gets one (TID, values) per row from the table access method, and an
 * insert gets the same. A columnar table access method (the Hypercore TAM and
 * Hyperstripe) stores rows in compressed segments, and some indexes have one
 * entry per segment instead. This contract says which indexes those are,
 * what their entries hold, and what each side does. Both table access
 * methods implement it; neither knows about particular index access methods,
 * and the index access methods (PostgreSQL's own included) see only Datums.
 *
 * Kinds of index (segment_index_kind())
 * -------------------------------------
 *
 * - SEGMENT_INDEX_NONE: one entry per row, as in a heap.
 *
 * - SEGMENT_INDEX_SEGMENTBY: an index whose columns are all segmentby
 *   columns. The keys are the same for every row of a segment, so a table
 *   access method MAY store one entry per segment. If it does, its index
 *   fetch must return every row of the segment for the segment's TID, and it
 *   must keep index-only scans off such indexes. Otherwise it stores one
 *   entry per row.
 *
 * - SEGMENT_INDEX_SPARSE: an index access method whose entries are defined
 *   per segment (the sparse btree). A table access method MUST store its
 *   entries per segment, as described below. Its leading key columns must be
 *   segmentby columns, so the max and min of its range are its last two key
 *   columns (segment_index_sparse_range_attnums()).
 *
 * - SEGMENT_INDEX_SUMMARY: an index access method that keeps its own summary
 *   of each segment (the zonemap). It builds itself, without the table
 *   access method's index_build_range_scan(), and on insert gets the first
 *   row of a segment, whose TID it reads the segment by.
 *
 * Entries (segment_index_init(), segment_index_form())
 * ----------------------------------------------------
 *
 * The entries of SEGMENT_INDEX_SEGMENTBY and SEGMENT_INDEX_SPARSE indexes
 * hold, for each index column in order:
 *
 * - a segmentby column: the segment's value of the column;
 * - any other column: it must appear twice in a row, and the first gets the
 *   max and the second the min of the column's non-NULL values in the
 *   segment, in the index's collation of the first. NULL if the segment has
 *   no non-NULL value. An index has at most one such "range" column.
 *
 * A segment whose range column has both NULL and non-NULL values gets a
 * second entry, equal to the first but with a NULL max. It places the
 * segment's NULL values where the index orders NULLs, so that a search for
 * NULLs, or an ordered scan, finds them. The min of that entry is not NULL,
 * which tells it apart from the entry of an all-NULL segment or of a rowstore
 * row with a NULL value.
 *
 * Every entry of a segment points at the TID of the segment's first row.
 *
 * Build
 * -----
 *
 * The table access method's index_build_range_scan() calls the index's build
 * callback once per entry of every segment that the build includes, with the
 * segment's TID and liveness, and counts all rows of the segment in the
 * tuples it returns. Rowstore rows are indexed per row as usual.
 *
 * The predicate of a partial segment index may reference only segmentby
 * columns, and is evaluated once per segment.
 *
 * How the table access method gets the max, min and NULL flag is up to it:
 * segment_index_form() takes them as a SegmentIndexRange, and
 * segment_index_form_from_slot() reads them from an arrow slot that holds
 * the segment.
 *
 * Insert
 * ------
 *
 * The writer of a segment inserts its entries, not the index: an inserter
 * that adds whole segments passes segment indexes only the first row of
 * each segment, through segment_index_insert(), which inserts the entries
 * described above with UNIQUE_CHECK_NO. Segment indexes thus never see the
 * other rows of a segment, and need not tell segment entries from those of
 * rowstore rows. Writers of segments do not support unique segment indexes.
 *
 * A mover of rows out of a segment into the rowstore, like decompression,
 * deletes the segment and inserts its rows into SEGMENT_INDEX_SPARSE indexes
 * through segment_index_insert_moved_row(), without a uniqueness check: the
 * rows were unique, and a concurrent insert of one of their keys finds the
 * deleted segment and waits for the mover.
 *
 * Scan
 * ----
 *
 * Scans of SEGMENT_INDEX_SEGMENTBY indexes stored per segment and of
 * SEGMENT_INDEX_SUMMARY indexes return segment TIDs, which the table access
 * method's index fetch expands into the segment's rows. Such scans cannot be
 * index-only. Scans of SEGMENT_INDEX_SPARSE indexes return the TIDs of the
 * matching rows, in index order, and can be index-only.
 *
 * Reading segments
 * ----------------
 *
 * The rows of segments have TIDs with the highest bit of the block number
 * set (is_compressed_tid()), and rowstore rows have heap TIDs. An index
 * access method reads a segment through the table access method's index
 * fetch, by the TID of a row of the segment, into an arrow slot of the
 * table: the fetch checks the segment's visibility to the snapshot, and the
 * slot gives the segment's columns, rows, the TIDs of its rows and its
 * system columns. Its segment key and xmin together identify the segment.
 * An index access method that decompresses segments that the table fetch
 * of the scan then reads again can share the fetch's cache of decompressed
 * segments (segment_index_fetch_arrow_cache()).
 */
#include <postgres.h>
#include <access/genam.h>
#include <access/htup_details.h>
#include <access/sysattr.h>
#include <access/tableam.h>
#include <catalog/index.h>
#include <catalog/pg_index.h>
#include <executor/executor.h>
#include <nodes/bitmapset.h>
#include <optimizer/optimizer.h>
#include <utils/lsyscache.h>
#include <utils/rel.h>
#include <utils/relcache.h>
#include <utils/snapmgr.h>

#include "arrow_cache.h"
#include "arrow_tts.h"
#include "hypercore_handler.h"
#include "sbtree.h"
#include "segment_index.h"
#include "zonemap.h"

/*
 * The kind of an index on a relation.
 */
SegmentIndexKind
segment_index_kind(Relation index, Relation heaprel)
{
	if (!REL_IS_COLUMNAR_TAM(heaprel))
	{
		return SEGMENT_INDEX_NONE;
	}

	/* Does not look at relam, which the sparse btree changes at times */
	if (ts_is_sbtree_index(index))
	{
		return SEGMENT_INDEX_SPARSE;
	}

	if (ts_is_zonemap_am(index->rd_rel->relam))
	{
		return SEGMENT_INDEX_SUMMARY;
	}

	const int2vector *indkey = &index->rd_index->indkey;
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(heaprel);

	if (indkey->dim1 == 0)
	{
		return SEGMENT_INDEX_NONE;
	}

	for (int i = 0; i < indkey->dim1; i++)
	{
		const AttrNumber attno = indkey->values[i];

		if (attno <= 0 || !hcinfo->columns[AttrNumberGetAttrOffset(attno)].is_segmentby)
		{
			return SEGMENT_INDEX_NONE;
		}
	}

	return SEGMENT_INDEX_SEGMENTBY;
}

/*
 * The index attribute numbers of the max and min of a SEGMENT_INDEX_SPARSE
 * index's range column. All leading key columns of a sparse index are
 * segmentby columns (see segment_index_init()), so these are its last two
 * key columns. In a sparse index on a segmentby column, both hold the
 * segment's value.
 *
 * Takes only the index, so that the index access method can read its
 * entries without the table.
 */
void
segment_index_sparse_range_attnums(Relation index, AttrNumber *max_attnum, AttrNumber *min_attnum)
{
	const int nkeyatts = IndexRelationGetNumberOfKeyAttributes(index);

	Assert(nkeyatts >= 2);
	Assert(index->rd_index->indkey.values[nkeyatts - 2] ==
		   index->rd_index->indkey.values[nkeyatts - 1]);

	*max_attnum = nkeyatts - 1;
	*min_attnum = nkeyatts;
}

/*
 * Whether an index can have one entry per segment. Inserters pass segment
 * indexes only the first row of a segment.
 */
bool
segment_index_is_per_segment(Relation index)
{
	Relation heaprel = RelationIdGetRelation(index->rd_index->indrelid);
	const SegmentIndexKind kind = segment_index_kind(index, heaprel);

	RelationClose(heaprel);
	return kind != SEGMENT_INDEX_NONE;
}

static void
check_predicate(Relation index, const HypercoreInfo *hcinfo)
{
	List *predicate = RelationGetIndexPredicate(index);
	Bitmapset *attrs = NULL;
	int attr = -1;

	pull_varattnos((Node *) predicate, 1, &attrs);

	while ((attr = bms_next_member(attrs, attr)) >= 0)
	{
		const AttrNumber attno = attr + FirstLowInvalidHeapAttributeNumber;

		if (attno <= 0 || !hcinfo->columns[AttrNumberGetAttrOffset(attno)].is_segmentby)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("predicate of index \"%s\" can only reference segmentby columns",
							RelationGetRelationName(index))));
		}
	}
}

/*
 * Set up the layout of the entries of a segment index.
 */
void
segment_index_init(SegmentIndex *si, Relation index, Relation heaprel)
{
	const int2vector *indkey = &index->rd_index->indkey;
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(heaprel);

	memset(si, 0, sizeof(*si));
	si->kind = segment_index_kind(index, heaprel);
	si->nkeys = indkey->dim1;
	si->range_attno = InvalidAttrNumber;
	si->max_pos = -1;
	si->min_pos = -1;

	Ensure(si->kind == SEGMENT_INDEX_SEGMENTBY || si->kind == SEGMENT_INDEX_SPARSE,
		   "index \"%s\" has no segment entries",
		   RelationGetRelationName(index));

	if (si->kind == SEGMENT_INDEX_SPARSE)
	{
		check_predicate(index, hcinfo);

		/*
		 * A sparse btree keeps the max and min of its value column in its
		 * last two key columns, so all leading key columns must be segmentby
		 * columns.
		 */
		for (int i = 0; i < IndexRelationGetNumberOfKeyAttributes(index) - 2; i++)
		{
			const AttrNumber attno = indkey->values[i];

			if (attno <= 0 || !hcinfo->columns[AttrNumberGetAttrOffset(attno)].is_segmentby)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("leading columns of a sparse btree index must be segmentby "
								"columns")));
			}
		}
	}

	for (int i = 0; i < si->nkeys; i++)
	{
		const AttrNumber attno = indkey->values[i];
		SegmentIndexKey *key = &si->keys[i];

		if (attno <= 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("index \"%s\" cannot have expressions",
							RelationGetRelationName(index))));
		}

		key->attno = attno;

		if (hcinfo->columns[AttrNumberGetAttrOffset(attno)].is_segmentby)
		{
			key->kind = SEGMENT_INDEX_KEY_VALUE;
		}
		else if (si->range_attno == InvalidAttrNumber)
		{
			key->kind = SEGMENT_INDEX_KEY_MAX;
			si->range_attno = attno;
			si->max_pos = i;
		}
		else if (attno == si->range_attno && si->min_pos < 0 && i == si->max_pos + 1)
		{
			key->kind = SEGMENT_INDEX_KEY_MIN;
			si->min_pos = i;
		}
		else
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("index \"%s\" can only summarize one non-segmentby column",
							RelationGetRelationName(index)),
					 errdetail("A non-segmentby column must appear twice in a row, for its "
							   "max and min.")));
		}
	}

	if (si->range_attno != InvalidAttrNumber)
	{
		const Form_pg_attribute attr =
			TupleDescAttr(RelationGetDescr(heaprel), AttrNumberGetAttrOffset(si->range_attno));

		if (si->min_pos < 0 || si->min_pos >= IndexRelationGetNumberOfKeyAttributes(index))
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("index \"%s\" needs key columns for the max and min of \"%s\"",
							RelationGetRelationName(index),
							NameStr(attr->attname))));
		}

		si->range_typid = attr->atttypid;
		si->range_collation = index->rd_indcollation[si->max_pos];
		si->range_notnull = attr->attnotnull;
	}

#ifdef USE_ASSERT_CHECKING
	if (si->kind == SEGMENT_INDEX_SPARSE && si->range_attno != InvalidAttrNumber)
	{
		AttrNumber max_attnum;
		AttrNumber min_attnum;

		segment_index_sparse_range_attnums(index, &max_attnum, &min_attnum);
		Assert(si->max_pos == AttrNumberGetAttrOffset(max_attnum));
		Assert(si->min_pos == AttrNumberGetAttrOffset(min_attnum));
	}
#endif
}

/*
 * Form the entries of a segment.
 *
 * values and isnull hold the values of the segmentby columns at the
 * positions of their keys, as FormIndexDatum() gives them for any row of the
 * segment. The range column's positions are ignored, and its summary comes
 * from range, which may be NULL if the index has no range column. The
 * entries can point into values and range.
 */
void
segment_index_form(const SegmentIndex *si, const Datum *values, const bool *isnull,
				   const SegmentIndexRange *range, SegmentIndexEntries *entries)
{
	Datum *evalues = entries->values[0];
	bool *eisnull = entries->isnull[0];

	Assert(range != NULL || si->range_attno == InvalidAttrNumber);
	entries->nentries = 1;

	for (int i = 0; i < si->nkeys; i++)
	{
		switch (si->keys[i].kind)
		{
			case SEGMENT_INDEX_KEY_VALUE:
				evalues[i] = values[i];
				eisnull[i] = isnull[i];
				break;
			case SEGMENT_INDEX_KEY_MAX:
				evalues[i] = range->allnull ? (Datum) 0 : range->max;
				eisnull[i] = range->allnull;
				break;
			case SEGMENT_INDEX_KEY_MIN:
				evalues[i] = range->allnull ? (Datum) 0 : range->min;
				eisnull[i] = range->allnull;
				break;
		}
	}

	if (range != NULL && !range->allnull && range->hasnulls)
	{
		memcpy(entries->values[1], evalues, sizeof(Datum) * si->nkeys);
		memcpy(entries->isnull[1], eisnull, sizeof(bool) * si->nkeys);
		entries->values[1][si->max_pos] = (Datum) 0;
		entries->isnull[1][si->max_pos] = true;
		entries->nentries = 2;
	}
}

/*
 * Form the entries of the segment that an arrow slot holds. The entries can
 * point into the slot's memory, so they are valid only while the slot holds
 * the segment.
 */
void
segment_index_form_from_slot(const SegmentIndex *si, TupleTableSlot *slot,
							 SegmentIndexEntries *entries)
{
	Datum values[INDEX_MAX_KEYS];
	bool isnull[INDEX_MAX_KEYS];
	SegmentIndexRange range;

	Assert(TTS_IS_ARROWTUPLE(slot) && arrow_slot_is_compressed(slot));

	for (int i = 0; i < si->nkeys; i++)
	{
		if (si->keys[i].kind == SEGMENT_INDEX_KEY_VALUE)
		{
			values[i] = slot_getattr(slot, si->keys[i].attno, &isnull[i]);
		}
	}

	if (si->range_attno == InvalidAttrNumber)
	{
		segment_index_form(si, values, isnull, NULL, entries);
		return;
	}

	arrow_slot_get_column_minmax(slot,
								 si->range_attno,
								 si->range_collation,
								 &range.min,
								 &range.max,
								 &range.allnull);
	range.hasnulls =
		!range.allnull && !si->range_notnull && arrow_slot_column_has_nulls(slot, si->range_attno);
	segment_index_form(si, values, isnull, &range, entries);
}

/*
 * Insert the entries of a segment that an inserter added, given the
 * segment's first row. The index has no unique or exclusion constraint, no
 * expressions and no predicate, which writers of segments check.
 */
void
segment_index_insert(Relation index, IndexInfo *indexInfo, Relation heaprel, TupleTableSlot *slot,
					 EState *estate)
{
	ExprContext *econtext = GetPerTupleExprContext(estate);
	Datum values[INDEX_MAX_KEYS];
	bool isnull[INDEX_MAX_KEYS];

	Assert(!index->rd_index->indisunique && indexInfo->ii_Predicate == NIL);
	econtext->ecxt_scantuple = slot;

	if (segment_index_kind(index, heaprel) != SEGMENT_INDEX_SPARSE)
	{
		/* The first row's keys are the segment's */
		FormIndexDatum(indexInfo, slot, estate, values, isnull);
		index_insert(index,
					 values,
					 isnull,
					 &slot->tts_tid,
					 heaprel,
					 UNIQUE_CHECK_NO,
					 false,
					 indexInfo);
		return;
	}

	SegmentIndex si;
	SegmentIndexEntries entries;
	TupleTableSlot *segslot = table_slot_create(heaprel, NULL);

	segment_index_init(&si, index, heaprel);

	if (!table_tuple_fetch_row_version(heaprel, &slot->tts_tid, SnapshotAny, segslot))
	{
		elog(ERROR, "segment for index \"%s\" not found", RelationGetRelationName(index));
	}

	segment_index_form_from_slot(&si, segslot, &entries);

	for (int i = 0; i < entries.nentries; i++)
	{
		index_insert(index,
					 entries.values[i],
					 entries.isnull[i],
					 &slot->tts_tid,
					 heaprel,
					 UNIQUE_CHECK_NO,
					 false,
					 indexInfo);
	}

	ExecDropSingleTupleTableSlot(segslot);
}

/*
 * Insert the entry of a row that moves out of a segment into the rowstore,
 * as decompression does, into a segment index.
 *
 * The mover deletes the segment and inserts its rows. They were unique, and
 * a concurrent insert of one of their keys finds the segment, and waits for
 * the mover to end, so no uniqueness check is needed. The entry is a
 * rowstore row's, so the index sees it as any other row.
 */
void
segment_index_insert_moved_row(Relation index, IndexInfo *indexInfo, Relation heaprel,
							   TupleTableSlot *slot, EState *estate)
{
	ExprContext *econtext = GetPerTupleExprContext(estate);
	Datum values[INDEX_MAX_KEYS];
	bool isnull[INDEX_MAX_KEYS];

	econtext->ecxt_scantuple = slot;

	if (indexInfo->ii_Predicate != NIL)
	{
		if (indexInfo->ii_PredicateState == NULL)
		{
			indexInfo->ii_PredicateState = ExecPrepareQual(indexInfo->ii_Predicate, estate);
		}

		if (!ExecQual(indexInfo->ii_PredicateState, econtext))
		{
			return;
		}
	}

	FormIndexDatum(indexInfo, slot, estate, values, isnull);
	index_insert(index, values, isnull, &slot->tts_tid, heaprel, UNIQUE_CHECK_NO, false, indexInfo);
}

/*
 * Accessors of an entry's values by table column. Each returns false if the
 * entry has no such value for the column. The value of a segmentby column is
 * also its max and min.
 */
static int
value_pos(const SegmentIndex *si, AttrNumber attno)
{
	for (int i = 0; i < si->nkeys; i++)
	{
		if (si->keys[i].attno == attno && si->keys[i].kind == SEGMENT_INDEX_KEY_VALUE)
		{
			return i;
		}
	}

	return -1;
}

static bool
get_pos(const Datum *values, const bool *isnull, int pos, Datum *value, bool *valuenull)
{
	if (pos < 0)
	{
		return false;
	}

	*value = values[pos];
	*valuenull = isnull[pos];
	return true;
}

bool
segment_index_get_value(const SegmentIndex *si, const Datum *values, const bool *isnull,
						AttrNumber attno, Datum *value, bool *valuenull)
{
	return get_pos(values, isnull, value_pos(si, attno), value, valuenull);
}

bool
segment_index_get_max(const SegmentIndex *si, const Datum *values, const bool *isnull,
					  AttrNumber attno, Datum *max, bool *maxnull)
{
	const int pos = attno == si->range_attno ? si->max_pos : value_pos(si, attno);

	return get_pos(values, isnull, pos, max, maxnull);
}

bool
segment_index_get_min(const SegmentIndex *si, const Datum *values, const bool *isnull,
					  AttrNumber attno, Datum *min, bool *minnull)
{
	const int pos = attno == si->range_attno ? si->min_pos : value_pos(si, attno);

	return get_pos(values, isnull, pos, min, minnull);
}

/*
 * Whether an entry is the extra entry of a segment's NULL values: a NULL max
 * with a non-NULL min.
 */
bool
segment_index_is_null_entry(const SegmentIndex *si, const Datum *values, const bool *isnull)
{
	return si->range_attno != InvalidAttrNumber && isnull[si->max_pos] && !isnull[si->min_pos];
}

/*
 * Get the cache of decompressed segments of a table access method's index
 * fetch, to read segments through an arrow slot that the index fetch's
 * slots share it with. The cache is created on first use.
 */
ArrowColumnCache *
segment_index_fetch_arrow_cache(IndexFetchTableData *fetch)
{
	if (REL_IS_HYPERSTRIPE(fetch->rel))
	{
		return hyperstripe_index_fetch_get_arrow_cache(fetch);
	}

	Assert(REL_IS_HYPERCORE(fetch->rel));
	return hypercore_index_fetch_get_arrow_cache(fetch);
}
