/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Ordered scans of sparse btree indexes.
 *
 * A sparse btree has one entry per compressed segment, with the segment's
 * maximum value as key and its minimum value as second column, and one entry
 * per rowstore row. Segments can overlap, so returning segments one at a
 * time does not give rows in order. This file implements an ordered scan
 * that merges the rows of the segments (and rowstore rows) that overlap and
 * returns one TID per row, so that a regular IndexScan node can use the
 * index for ordered output also when a chunk has both compressed and
 * non-compressed data.
 *
 * The merge is a k-way merge over "runs": the rows of one segment that pass
 * the scan keys, sorted by the indexed column, or a single rowstore row. A
 * binary heap holds the open runs, ordered by their current row. Before
 * returning the row at the top of the heap, the merge opens every index
 * entry that can contain a row that comes before it:
 *
 * - For descending output, the inner btree is scanned in descending key
 *   (maximum) order. An entry that is not yet opened can only contain rows
 *   up to its maximum, so the merge opens entries until the next entry's
 *   maximum is not greater than the top of the heap. Segments are opened
 *   lazily, so "ORDER BY ... DESC LIMIT n" reads only the segments it needs.
 *
 * - For ascending output, entries must be opened in order of their minimum.
 *   The inner btree is scanned in ascending maximum order, and the entries
 *   read wait in a heap ordered by their minimum. An entry that is not yet
 *   read has a maximum of at least that of the last entry read, and so a
 *   minimum of at least that maximum minus the span bound W of the index
 *   (the largest maximum minus minimum of an entry). The entry with the
 *   smallest minimum in the heap can therefore be opened once the last
 *   entry read has a maximum of at least its minimum plus W. Entries are
 *   read lazily, so "ORDER BY ... LIMIT n" reads only the entries up to the
 *   segments it needs plus W. Without a bound, the entries of a prefix
 *   group are all read before the first one is opened.
 *
 * Opening a compressed segment decompresses only the indexed column, applies
 * the scan keys on the indexed column to each row, and sorts the remaining
 * rows unless they are already sorted (as for orderby columns). Rowstore rows
 * are ordered by the value in their index entry, without a table fetch.
 *
 * The rows of a segment are sorted on the first orderby column, so a run on
 * that column reads its values in place from the decompressed array when the
 * values have a fixed length and no NULLs. The scan keys then narrow the run
 * by binary search, and opening the segment takes no work per row. This
 * matters when a scan reads only a few rows of each segment, as each search
 * of a SkipScan does.
 *
 * If the output order is the order of the rows in the segment, the run also
 * decodes the column lazily, a chunk of rows at a time: it decodes until it
 * finds the first row that passes the scan keys, and decodes more rows only
 * as it advances. A scan that reads the first rows of a segment then
 * decompresses only those.
 *
 * Segments are read through an arrow slot that shares its cache of
 * decompressed segments with the table fetch of the index scan, so the fetch
 * of a row finds the indexed column decompressed. An open run pins its cache
 * entry: the run's values can point into the entry's arrays, and the entry
 * stays cached until the run's rows are fetched.
 *
 * NULL values have their own entries: a segment with NULL values in the
 * indexed column has an entry with a NULL max (and its min, if it also has
 * non-NULL values), and a rowstore row with a NULL value has an entry with
 * NULL max and min. The btree places these entries where the index ordering
 * puts NULLs, so the merge treats NULL as a value: the run of such an entry
 * holds the segment's NULL rows, and comparisons order NULLs as the index
 * does.
 *
 * An index can have leading segmentby columns, the prefix, before the value
 * column. A segment has a single value in each prefix column, so the btree
 * orders the entries by prefix first, and the entries with the same prefix
 * form a group. The merge returns the groups one at a time: an entry of the
 * next group is opened only when all runs of the current group are
 * exhausted. The heap thus holds runs of one group only, and runs are
 * compared by their value alone.
 *
 * A scan can also return the rows of each group in the opposite order of
 * the value column, for example "ORDER BY device, time" on an index on
 * (device, time DESC), which a regular index scan cannot give in either
 * direction. The inner btree is then scanned in the direction that gives
 * the groups in order, and the entries of a group arrive in the opposite
 * order of their bound. The merge reads all entries of a group into the
 * heap of pending entries before it opens the first one, and opens them in
 * order of their bound, as for ascending output without a span bound.
 */
#include <postgres.h>

#include <access/genam.h>
#include <access/itup.h>
#include <access/nbtree.h>
#include <access/relscan.h>
#include <access/skey.h>
#include <access/stratnum.h>
#include <access/tableam.h>
#include <catalog/pg_index.h>
#include <catalog/pg_type_d.h>
#include <executor/tuptable.h>
#include <miscadmin.h>
#include <utils/builtins.h>
#include <utils/datum.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/rel.h>
#include <utils/sortsupport.h>
#include <utils/typcache.h>

#include "compat/compat.h"
#include "compression/arrow_c_data_interface.h"
#include "hypercore/arrow_array.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/sbtree.h"
#include "hypercore/sbtree_merge.h"

/* An index entry: a compressed segment or a rowstore row */
typedef struct SBTreeEntry
{
	ItemPointerData tid;
	Datum min;
	Datum max;
	bool maxnull; /* The entry holds the NULL values of its segment or row */
	Datum bound;  /* First value of the entry's rows in output order */
	bool boundnull;
	int group;	   /* Number of the entry's prefix group in output order */
	Datum *prefix; /* Values of the prefix columns */
	bool *prefixnull;
} SBTreeEntry;

typedef struct SBTreeRowValue
{
	Datum value;
	uint16 row; /* Row in the segment, starting from 0 */
} SBTreeRowValue;

/*
 * A run of rows in order: the rows of a compressed segment that pass the
 * scan keys, or a single rowstore row.
 */
typedef struct SBTreeRun
{
	ItemPointerData tid; /* Compressed relation TID or rowstore TID */
	bool compressed;
	int nvalues;
	int pos;					  /* Current row, as a position in values */
	SBTreeRowValue *values;		  /* Sorted in ascending order */
	const char *buffer;			  /* Values read in place, if not NULL */
	int first_row;				  /* Row in buffer of the first value */
	int step;					  /* Rows between consecutive values: 1 or -1 */
	int16 typlen;				  /* Length of a value in buffer */
	bool lazy;					  /* The run decodes its rows as it advances */
	bool check_keys;			  /* A lazy run checks the scan keys on its rows */
	int row;					  /* Current row of a lazy run */
	int count;					  /* Rows in the segment of a lazy run */
	int ndecoded;				  /* Rows of the segment known to be decoded */
	SBTreeRowValue single;		  /* Storage for a rowstore row */
	bool isnull;				  /* All values of the run are NULL */
	MemoryContext mcxt;			  /* Memory of a compressed segment's run */
	ArrowColumnCacheEntry *entry; /* Pinned cache entry of a compressed segment */
} SBTreeRun;

/* A filter on an entry's minimum value, from an upper bound scan key */
typedef struct SBTreeEntryFilter
{
	FmgrInfo finfo;
	Datum arg;
	Oid collation;
} SBTreeEntryFilter;

/*
 * An item in the heap of open runs. The run's current value is kept in the
 * item so that sifting compares values in the heap array instead of
 * following a pointer to each run.
 */
typedef struct SBTreeHeapItem
{
	Datum value;
	bool isnull;
	SBTreeRun *run;
} SBTreeHeapItem;

/*
 * How values of the indexed column are compared. Integer-like types, such
 * as timestamps, are compared inline instead of through the SortSupport
 * comparator.
 */
typedef enum SBTreeCompareKind
{
	SBTREE_COMPARE_GENERIC,
	SBTREE_COMPARE_INT64,
	SBTREE_COMPARE_INT32,
} SBTreeCompareKind;

/* A prefix column of the index */
typedef struct SBTreePrefixColumn
{
	int16 typlen;
	bool typbyval;
	SortSupportData ssup; /* Comparator in index order */
} SBTreePrefixColumn;

struct SBTreeMerge
{
	IndexScanDesc btree_scan; /* Inner btree scan, owned by the caller */
	bool skip_compressed;	  /* Return only rowstore rows */
	bool reverse_values;	  /* Values in the opposite order of the groups */
	Relation index;

	/* Information about the indexed column, set up on first use */
	bool rel_initialized;
	int nprefix;		  /* Number of leading segmentby columns */
	AttrNumber val_attno; /* Index column of the value's max */
	SBTreePrefixColumn *prefix_cols;
	Oid typid;
	int16 typlen;
	bool typbyval;
	bool is_segmentby;
	bool is_first_orderby;	  /* Segments are sorted on the column */
	bool orderby_desc;		  /* The segments are sorted in descending order */
	AttrNumber attno;		  /* Column in the table */
	AttrNumber cattno;		  /* Column in the compressed relation */
	AttrNumber count_cattno;  /* Count column in the compressed relation */
	SortSupportData ssup;	  /* Ascending comparator of the index's sort order */
	SortSupportData ssup_out; /* Comparator in output order, set per scan */
	SBTreeCompareKind compare_kind;
	Oid collation;
	bool index_desc;
	bool index_nulls_first;
	Relation crel;
	IndexFetchTableData *cfetch;
	TupleTableSlot *aslot;	 /* Arrow slot that segments are read through */
	TupleTableSlot *cslot;	 /* Compressed child slot of aslot */
	bool shares_arrow_cache; /* aslot uses the table fetch's arrow cache */

	MemoryContext mcxt;		  /* Lives as long as the scan */
	MemoryContext scan_mcxt;  /* Reset on rescan */
	MemoryContext entry_mcxt; /* Reset for each lookahead entry */
	MemoryContext itup_mcxt;  /* Index tuple of the returned row */
	MemoryContext group_mcxt; /* Prefix of the current group */

	/* Scan keys, set on rescan */
	bool no_rows;	   /* A scan key can never be true */
	bool need_recheck; /* Some scan keys are not applied exactly */
	ScanKey row_keys;  /* Evaluated on each row's value */
	int nrow_keys;
	bool *row_key_inline; /* The key is evaluated with compare_values() */
	ScanKey inner_keys;	  /* Prefix keys and lower bounds on the entries' max */
	int ninner_keys;
	ScanKeyData eq_key; /* An equality key on the value, for the span bound */
	bool have_eq_key;
	SBTreeEntryFilter *entry_filters; /* Upper bounds on the entries' minimum */
	int nentry_filters;

	/* Scan state, set up on the first call after a rescan */
	bool started;
	bool asc;		  /* Rows are returned in ascending order */
	bool use_pending; /* Entries are opened from the pending heap */
	bool nulls_first; /* NULL values are returned first */
	bool backward;	  /* The index is scanned backward */
	ScanDirection inner_dir;

	/* The prefix group of the runs in the heap */
	int cur_group;
	Datum *cur_prefix;
	bool *cur_prefixnull;

	/*
	 * For ascending output, or reversed values: the entries of the current
	 * prefix group that are read but not opened, in a heap ordered by their
	 * bound, and the maximum of the last entry read
	 */
	SBTreeEntry *pending;
	int npending;
	int pending_capacity;
	bool group_done; /* All entries of the current group are read */
	int read_group;	 /* Group of the last entry read */
	Datum last_max;
	bool last_maxnull;
	bool have_span;
	SBTreeSpan span; /* Span bound of the index, if have_span */

	/*
	 * Next entry of the inner scan: for descending output, the next entry to
	 * open, and for ascending output, the first entry of the next group
	 */
	SBTreeEntry lookahead;
	bool have_lookahead;
	bool inner_done;

	/* Binary heap of open runs, ordered by their current row */
	SBTreeHeapItem *heap;
	int heap_size;
	int heap_capacity;
};

/* ------------------------------------------------------------------------
 * Comparisons
 * ------------------------------------------------------------------------
 */

/*
 * Compare two non-NULL values in ascending order. SortSupport gives direct
 * comparisons for common types, such as integers and timestamps, instead of
 * a function call through fmgr.
 */
static pg_attribute_always_inline int
compare_values(const SBTreeMerge *merge, Datum a, Datum b)
{
	switch (merge->compare_kind)
	{
#if SIZEOF_DATUM >= 8
		case SBTREE_COMPARE_INT64:
		{
			const int64 x = DatumGetInt64(a);
			const int64 y = DatumGetInt64(b);

			return (x > y) - (x < y);
		}
#endif
		case SBTREE_COMPARE_INT32:
		{
			const int32 x = DatumGetInt32(a);
			const int32 y = DatumGetInt32(b);

			return (x > y) - (x < y);
		}
		default:
			return ApplySortComparator(a, false, b, false, (SortSupport) &merge->ssup);
	}
}

/* Compare two values, which can be NULL, in output order */
static pg_attribute_always_inline int
compare_output(const SBTreeMerge *merge, Datum a, bool anull, Datum b, bool bnull)
{
	if (merge->compare_kind != SBTREE_COMPARE_GENERIC && !anull && !bnull)
	{
		const int cmp = compare_values(merge, a, b);

		return merge->ssup_out.ssup_reverse ? -cmp : cmp;
	}

	return ApplySortComparator(a, anull, b, bnull, (SortSupport) &merge->ssup_out);
}

/* Compare the prefixes of two entries in the order of the index scan */
static int
compare_prefix(const SBTreeMerge *merge, const Datum *a, const bool *anull, const Datum *b,
			   const bool *bnull)
{
	for (int i = 0; i < merge->nprefix; i++)
	{
		const int cmp = ApplySortComparator(a[i],
											anull[i],
											b[i],
											bnull[i],
											(SortSupport) &merge->prefix_cols[i].ssup);

		if (cmp != 0)
		{
			return merge->backward ? -cmp : cmp;
		}
	}

	return 0;
}

static int
compare_row_values(const void *a, const void *b, void *arg)
{
	const SBTreeRowValue *ra = a;
	const SBTreeRowValue *rb = b;
	const int cmp = compare_values(arg, ra->value, rb->value);

	if (cmp != 0)
	{
		return cmp;
	}

	/* Keep rows with equal values in the order of the segment */
	return (ra->row > rb->row) - (ra->row < rb->row);
}

/* Check if an entry's first row comes before another's in output order */
static inline bool
entry_before(const SBTreeMerge *merge, const SBTreeEntry *a, const SBTreeEntry *b)
{
	return compare_output(merge, a->bound, a->boundnull, b->bound, b->boundnull) < 0;
}

/*
 * Check if a row value passes a scan key on the indexed column. A key whose
 * argument has the column's type is evaluated with an inline comparison when
 * there is one, instead of calling the operator's function.
 */
static pg_attribute_always_inline bool
row_passes_key(const SBTreeMerge *merge, int i, Datum value)
{
	const ScanKey key = &merge->row_keys[i];

	if (merge->row_key_inline[i])
	{
		const int cmp = compare_values(merge, value, key->sk_argument);

		switch (key->sk_strategy)
		{
			case BTLessStrategyNumber:
				return cmp < 0;
			case BTLessEqualStrategyNumber:
				return cmp <= 0;
			case BTEqualStrategyNumber:
				return cmp == 0;
			case BTGreaterEqualStrategyNumber:
				return cmp >= 0;
			case BTGreaterStrategyNumber:
				return cmp > 0;
			default:
				pg_unreachable();
		}
	}

	return DatumGetBool(
		FunctionCall2Coll(&key->sk_func, key->sk_collation, value, key->sk_argument));
}

/*
 * Check if a row value passes the scan keys on the indexed column.
 */
static inline bool
row_passes_keys(const SBTreeMerge *merge, Datum value)
{
	for (int i = 0; i < merge->nrow_keys; i++)
	{
		if (!row_passes_key(merge, i, value))
		{
			return false;
		}
	}

	return true;
}

/*
 * Check if all rows of an entry pass the scan keys, given the entry's minimum
 * and maximum. The keys are btree comparisons, so a lower bound holds for
 * all rows if it holds for the minimum, and an upper bound if it holds for
 * the maximum.
 */
static bool
entry_rows_all_pass(const SBTreeMerge *merge, const SBTreeEntry *entry)
{
	if (entry->maxnull)
	{
		return false;
	}

	for (int i = 0; i < merge->nrow_keys; i++)
	{
		bool pass;

		switch (merge->row_keys[i].sk_strategy)
		{
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				pass = row_passes_key(merge, i, entry->min);
				break;
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				pass = row_passes_key(merge, i, entry->max);
				break;
			case BTEqualStrategyNumber:
				pass = row_passes_key(merge, i, entry->min) && row_passes_key(merge, i, entry->max);
				break;
			default:
				pass = false;
				break;
		}

		if (!pass)
		{
			return false;
		}
	}

	return true;
}

/*
 * Check if an entry, given its minimum value, can contain rows that pass the
 * upper bound scan keys.
 */
static inline bool
entry_passes_filters(const SBTreeMerge *merge, Datum min)
{
	for (int i = 0; i < merge->nentry_filters; i++)
	{
		const SBTreeEntryFilter *filter = &merge->entry_filters[i];

		if (!DatumGetBool(FunctionCall2Coll((FmgrInfo *) &filter->finfo,
											filter->collation,
											min,
											filter->arg)))
		{
			return false;
		}
	}

	return true;
}

/* ------------------------------------------------------------------------
 * Binary heap of runs
 * ------------------------------------------------------------------------
 */

/* The value of a row of a run that reads its values in place */
static pg_attribute_always_inline Datum
run_buffer_value(const SBTreeRun *run, int row)
{
	return fetch_att(&run->buffer[row * run->typlen], true, run->typlen);
}

/* The value at a position of a run */
static pg_attribute_always_inline Datum
run_value_at(const SBTreeRun *run, int pos)
{
	if (run->buffer != NULL)
	{
		const int row = run->first_row + pos * run->step;

		return run_buffer_value(run, row);
	}

	return run->values[pos].value;
}

/* The row in the segment of a position of a run */
static inline int
run_row_at(const SBTreeRun *run, int pos)
{
	if (run->buffer != NULL)
	{
		return run->first_row + pos * run->step;
	}

	return run->values[pos].row;
}

/* The current value of a run */
static inline Datum
run_value(const SBTreeRun *run)
{
	if (run->lazy)
	{
		return run_buffer_value(run, run->row);
	}

	return run_value_at(run, run->pos);
}

/* The row in the segment of the current value of a run */
static inline int
run_row(const SBTreeRun *run)
{
	if (run->lazy)
	{
		return run->row;
	}

	return run_row_at(run, run->pos);
}

static inline bool
item_before(const SBTreeMerge *merge, const SBTreeHeapItem *a, const SBTreeHeapItem *b)
{
	return compare_output(merge, a->value, a->isnull, b->value, b->isnull) < 0;
}

/*
 * Restore the heap order after the item at the top has changed.
 *
 * If the item still comes first, it stays at the top. Otherwise it moves
 * down with bottom-up sifting: the hole at the top moves down to a leaf
 * along the smaller children, one comparison per level, and the item then
 * moves up from there. A replaced item usually belongs near the bottom, so
 * this takes about half the comparisons of moving the item down level by
 * level, which compares both children and the item at each level.
 */
static void
heap_sift_top(SBTreeMerge *merge)
{
	SBTreeHeapItem *heap = merge->heap;
	const int size = merge->heap_size;
	const SBTreeHeapItem item = heap[0];

	if (size <= 1)
	{
		return;
	}

	int child = 1;

	if (size > 2 && item_before(merge, &heap[2], &heap[1]))
	{
		child = 2;
	}

	if (!item_before(merge, &heap[child], &item))
	{
		return;
	}

	/* Move the hole down to a leaf, shifting the smaller children up */
	int i = 0;

	for (;;)
	{
		heap[i] = heap[child];
		i = child;

		const int left = 2 * i + 1;

		if (left >= size)
		{
			break;
		}

		child = left;

		if (left + 1 < size && item_before(merge, &heap[left + 1], &heap[left]))
		{
			child = left + 1;
		}
	}

	/* Move the item up from the leaf to its place */
	while (i > 0)
	{
		const int parent = (i - 1) / 2;

		if (!item_before(merge, &item, &heap[parent]))
		{
			break;
		}

		heap[i] = heap[parent];
		i = parent;
	}

	heap[i] = item;
}

static void
heap_push(SBTreeMerge *merge, SBTreeRun *run)
{
	if (merge->heap_size >= merge->heap_capacity)
	{
		merge->heap_capacity = merge->heap_capacity == 0 ? 16 : merge->heap_capacity * 2;

		if (merge->heap == NULL)
		{
			merge->heap =
				MemoryContextAlloc(merge->scan_mcxt, sizeof(SBTreeHeapItem) * merge->heap_capacity);
		}
		else
		{
			merge->heap = repalloc(merge->heap, sizeof(SBTreeHeapItem) * merge->heap_capacity);
		}
	}

	const SBTreeHeapItem item = { .value = run_value(run), .isnull = run->isnull, .run = run };
	int i = merge->heap_size++;

	/* Move the item up, shifting larger parents down into the hole */
	while (i > 0)
	{
		const int parent = (i - 1) / 2;

		if (!item_before(merge, &item, &merge->heap[parent]))
		{
			break;
		}

		merge->heap[i] = merge->heap[parent];
		i = parent;
	}

	merge->heap[i] = item;
}

static void
run_release(SBTreeMerge *merge, SBTreeRun *run)
{
	if (run->compressed)
	{
		if (run->entry != NULL)
		{
			arrow_column_cache_unpin_entry(run->entry);
		}

		/* The run and its values are allocated in its memory context */
		MemoryContextDelete(run->mcxt);
	}
	else
	{
		if (!merge->typbyval && !run->isnull)
		{
			pfree(DatumGetPointer(run->single.value));
		}

		pfree(run);
	}
}

/*
 * Release the runs in the heap, which unpins their cache entries.
 */
static void
release_runs(SBTreeMerge *merge)
{
	for (int i = 0; i < merge->heap_size; i++)
	{
		run_release(merge, merge->heap[i].run);
	}

	merge->heap_size = 0;
}

/* ------------------------------------------------------------------------
 * Reading index entries and opening runs
 * ------------------------------------------------------------------------
 */

static void
merge_init_rel(SBTreeMerge *merge, Relation heaprel)
{
	Relation index = merge->index;
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(heaprel);
	const TupleDesc tupdesc = RelationGetDescr(heaprel);

	/* The last two key columns hold the max and min of the value column */
	merge->nprefix = Max(IndexRelationGetNumberOfKeyAttributes(index) - 2, 0);
	merge->val_attno = merge->nprefix + 1;

	const int val = merge->nprefix;
	const AttrNumber attno = index->rd_index->indkey.values[val];
	const Form_pg_attribute attr = TupleDescAttr(tupdesc, AttrNumberGetAttrOffset(attno));
	const ColumnCompressionSettings *column = &hcinfo->columns[AttrNumberGetAttrOffset(attno)];

	merge->typid = attr->atttypid;
	merge->typlen = attr->attlen;
	merge->typbyval = attr->attbyval;
	merge->is_segmentby = column->is_segmentby;
	merge->is_first_orderby = column->orderby_pos == 1;
	merge->orderby_desc = column->orderby_desc;
	merge->attno = attno;
	merge->cattno = column->cattnum;
	merge->count_cattno = hcinfo->count_cattno;
	merge->collation = index->rd_indcollation[val];
	merge->index_desc = (index->rd_indoption[val] & INDOPTION_DESC) != 0;
	merge->index_nulls_first = (index->rd_indoption[val] & INDOPTION_NULLS_FIRST) != 0;

	/*
	 * The sparse btree opclasses mirror the default btree opclasses of the
	 * types, so the type's "<" operator gives the index's sort order.
	 */
	if (merge->nprefix > 0)
	{
		merge->prefix_cols =
			MemoryContextAllocZero(merge->mcxt, sizeof(SBTreePrefixColumn) * merge->nprefix);
	}

	for (int i = 0; i < merge->nprefix; i++)
	{
		SBTreePrefixColumn *col = &merge->prefix_cols[i];
		const Form_pg_attribute pattr =
			TupleDescAttr(tupdesc, AttrNumberGetAttrOffset(index->rd_index->indkey.values[i]));
		const TypeCacheEntry *ptce = lookup_type_cache(pattr->atttypid, TYPECACHE_LT_OPR);

		if (!OidIsValid(ptce->lt_opr))
		{
			elog(ERROR, "no ordering operator for type %s", format_type_be(pattr->atttypid));
		}

		col->typlen = pattr->attlen;
		col->typbyval = pattr->attbyval;
		col->ssup.ssup_cxt = merge->mcxt;
		col->ssup.ssup_collation = index->rd_indcollation[i];
		col->ssup.ssup_nulls_first = (index->rd_indoption[i] & INDOPTION_NULLS_FIRST) != 0;
		col->ssup.abbreviate = false;
		PrepareSortSupportFromOrderingOp(ptce->lt_opr, &col->ssup);
		/* Set after preparing, which sets it from the operator */
		col->ssup.ssup_reverse = (index->rd_indoption[i] & INDOPTION_DESC) != 0;
	}

	const TypeCacheEntry *tce = lookup_type_cache(merge->typid, TYPECACHE_LT_OPR);

	if (!OidIsValid(tce->lt_opr))
	{
		elog(ERROR, "no ordering operator for type %s", format_type_be(merge->typid));
	}

	SortSupportData *ssups[] = { &merge->ssup, &merge->ssup_out };

	for (size_t i = 0; i < lengthof(ssups); i++)
	{
		SortSupport ssup = ssups[i];

		memset(ssup, 0, sizeof(SortSupportData));
		ssup->ssup_cxt = merge->mcxt;
		ssup->ssup_collation = merge->collation;
		ssup->ssup_nulls_first = false;
		ssup->abbreviate = false;
		PrepareSortSupportFromOrderingOp(tce->lt_opr, ssup);
	}

	merge->compare_kind = SBTREE_COMPARE_GENERIC;

#if SIZEOF_DATUM >= 8
	if (merge->ssup.comparator == ssup_datum_signed_cmp)
	{
		merge->compare_kind = SBTREE_COMPARE_INT64;
	}
#endif

	if (merge->ssup.comparator == ssup_datum_int32_cmp)
	{
		merge->compare_kind = SBTREE_COMPARE_INT32;
	}

	MemoryContext oldmcxt = MemoryContextSwitchTo(merge->mcxt);
	merge->crel = table_open(hcinfo->compressed_relid, AccessShareLock);
	merge->cfetch = table_index_fetch_begin_compat(merge->crel, 0);
	merge->aslot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsArrowTuple);
	merge->aslot->tts_tableOid = RelationGetRelid(heaprel);
	merge->cslot = arrow_slot_get_compressed_slot(merge->aslot, RelationGetDescr(merge->crel));
	MemoryContextSwitchTo(oldmcxt);

	merge->rel_initialized = true;
}

static void
inner_rescan(SBTreeMerge *merge, ScanKey keys, int nkeys)
{
	merge->btree_scan->numberOfKeys = nkeys;
	btrescan(merge->btree_scan, nkeys > 0 ? keys : NULL, nkeys, NULL, 0);
}

/*
 * Read the next index entry from the inner btree scan, skipping entries that
 * cannot contain rows passing the scan keys. Values are copied into the given
 * memory context.
 */
static bool
inner_next_entry(SBTreeMerge *merge, ScanDirection dir, MemoryContext mcxt, SBTreeEntry *entry)
{
	IndexScanDesc bscan = merge->btree_scan;
	const TupleDesc itupdesc = RelationGetDescr(merge->index);

	while (btgettuple(bscan, dir))
	{
		bool maxnull;
		bool minnull;
		Datum max = index_getattr(bscan->xs_itup, merge->val_attno, itupdesc, &maxnull);
		Datum min = index_getattr(bscan->xs_itup, merge->val_attno + 1, itupdesc, &minnull);

		CHECK_FOR_INTERRUPTS();

		if (maxnull)
		{
			/*
			 * An entry with a NULL max holds the NULL values of a segment or
			 * a rowstore row. The scan keys on the value column are strict,
			 * so no NULL value passes them.
			 */
			if (merge->nrow_keys > 0)
			{
				continue;
			}
		}
		else if (!entry_passes_filters(merge, min))
		{
			continue;
		}

		MemoryContext oldmcxt = MemoryContextSwitchTo(mcxt);
		entry->tid = bscan->xs_heaptid;
		entry->maxnull = maxnull;
		entry->max = maxnull ? (Datum) 0 : datumCopy(max, merge->typbyval, merge->typlen);
		entry->min =
			(maxnull || minnull) ? (Datum) 0 : datumCopy(min, merge->typbyval, merge->typlen);
		entry->boundnull = maxnull;
		entry->bound = maxnull ? (Datum) 0 : (merge->asc ? entry->min : entry->max);
		entry->group = 0;
		entry->prefix = NULL;
		entry->prefixnull = NULL;

		if (merge->nprefix > 0)
		{
			entry->prefix = palloc(sizeof(Datum) * merge->nprefix);
			entry->prefixnull = palloc(sizeof(bool) * merge->nprefix);

			for (int i = 0; i < merge->nprefix; i++)
			{
				const SBTreePrefixColumn *col = &merge->prefix_cols[i];
				const Datum value =
					index_getattr(bscan->xs_itup, i + 1, itupdesc, &entry->prefixnull[i]);

				entry->prefix[i] =
					entry->prefixnull[i] ? (Datum) 0 : datumCopy(value, col->typbyval, col->typlen);
			}
		}

		MemoryContextSwitchTo(oldmcxt);
		return true;
	}

	return false;
}

static bool
fetch_compressed(SBTreeMerge *merge, const ItemPointerData *tid, Snapshot snapshot,
				 ItemPointerData *ctid)
{
	bool call_again = false;
	bool all_dead = false;

	hypercore_tid_decode(ctid, tid);

	if (!table_index_fetch_tuple(merge->cfetch,
								 ctid,
								 snapshot,
								 merge->cslot,
								 &call_again,
								 &all_dead))
	{
		return false;
	}

	/* Store the segment in the arrow slot to read it from the arrow cache */
	ExecStoreArrowTuple(merge->aslot, 1);

	return true;
}

/*
 * Get the indexed column of the segment in the arrow slot, decompressed. The
 * array is NULL if all values are NULL.
 */
static ArrowArray *
read_segment_column(SBTreeMerge *merge)
{
	ArrowArray **arrays =
		arrow_column_cache_read_one((ArrowTupleTableSlot *) merge->aslot, merge->attno);

	return arrays[AttrNumberGetAttrOffset(merge->attno)];
}

/*
 * Collect the non-NULL values of a fixed-length, by-value column from its
 * arrow buffers, and note whether they are in ascending or descending order.
 * Rows with equal values count as both. The type length is a constant in
 * each call, so that the compiler can specialize the loop for it.
 */
static pg_attribute_always_inline int
collect_fixed_values(const SBTreeMerge *merge, const ArrowArray *arrow, int count, int typlen,
					 SBTreeRowValue *values, bool *ascending, bool *descending)
{
	const uint64 *validity = arrow->buffers[0];
	const char *buffer = arrow->buffers[1];
	bool asc = true;
	bool desc = true;
	int n = 0;

	for (int i = 0; i < count; i++)
	{
		if (!arrow_row_is_valid(validity, i))
		{
			continue;
		}

		const Datum value = fetch_att(&buffer[i * typlen], true, typlen);

		if (n > 0)
		{
			const int cmp = compare_values(merge, values[n - 1].value, value);

			asc = asc && cmp <= 0;
			desc = desc && cmp >= 0;
		}

		values[n].value = value;
		values[n].row = i;
		n++;
	}

	*ascending = asc;
	*descending = desc;
	return n;
}

/* Like collect_fixed_values(), for any type */
static int
collect_values(const SBTreeMerge *merge, const ArrowArray *arrow, int count, SBTreeRowValue *values,
			   bool *ascending, bool *descending)
{
	if (merge->typbyval && merge->typlen > 0 && merge->typid != BOOLOID)
	{
		switch (merge->typlen)
		{
#if SIZEOF_DATUM >= 8
			case 8:
				return collect_fixed_values(merge, arrow, count, 8, values, ascending, descending);
#endif
			case 4:
				return collect_fixed_values(merge, arrow, count, 4, values, ascending, descending);
			case 2:
				return collect_fixed_values(merge, arrow, count, 2, values, ascending, descending);
			case 1:
				return collect_fixed_values(merge, arrow, count, 1, values, ascending, descending);
			default:
				break;
		}
	}

	bool asc = true;
	bool desc = true;
	int n = 0;

	for (int i = 0; i < count; i++)
	{
		const NullableDatum datum = arrow_get_datum(arrow, merge->typid, merge->typlen, i);

		if (datum.isnull)
		{
			continue;
		}

		if (n > 0)
		{
			const int cmp = compare_values(merge, values[n - 1].value, datum.value);

			asc = asc && cmp <= 0;
			desc = desc && cmp >= 0;
		}

		/* Values of text share a buffer, so they are copied */
		values[n].value =
			merge->typbyval ? datum.value : datumCopy(datum.value, false, merge->typlen);
		values[n].row = i;
		n++;
	}

	*ascending = asc;
	*descending = desc;
	return n;
}

/*
 * Find the first of the run's values in [lo, hi), which are in ascending
 * order, for which the scan key's result is "result". The key must be false
 * for the values before it and true after it, or the other way around: a
 * btree comparison is monotone on ordered values.
 */
static int
search_key_change(const SBTreeMerge *merge, int key, const SBTreeRun *run, int lo, int hi,
				  bool result)
{
	while (lo < hi)
	{
		const int mid = lo + (hi - lo) / 2;

		if (row_passes_key(merge, key, run_value_at(run, mid)) == result)
		{
			hi = mid;
		}
		else
		{
			lo = mid + 1;
		}
	}

	return lo;
}

/*
 * Narrow the values of a run, in ascending order, to those that pass the
 * scan keys, which are a contiguous range since each key is a btree
 * comparison. Returns false if a key cannot be searched for, which is an
 * equality key that is not evaluated with an inline comparison.
 */
static bool
search_passing_range(const SBTreeMerge *merge, const SBTreeRun *run, int *lo, int *hi)
{
	int first = 0;
	int end = run->nvalues;

	for (int i = 0; i < merge->nrow_keys && first < end; i++)
	{
		const ScanKey key = &merge->row_keys[i];

		switch (key->sk_strategy)
		{
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				/* False and then true: find the first value that passes */
				first = search_key_change(merge, i, run, first, end, true);
				break;
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				/* True and then false: find the first value that fails */
				end = search_key_change(merge, i, run, first, end, false);
				break;
			case BTEqualStrategyNumber:
			{
				if (!merge->row_key_inline[i])
				{
					return false;
				}

				/* The values equal to the argument */
				int l = first;
				int h = end;

				while (l < h)
				{
					const int mid = l + (h - l) / 2;

					if (compare_values(merge, run_value_at(run, mid), key->sk_argument) >= 0)
					{
						h = mid;
					}
					else
					{
						l = mid + 1;
					}
				}

				first = l;
				h = end;

				while (l < h)
				{
					const int mid = l + (h - l) / 2;

					if (compare_values(merge, run_value_at(run, mid), key->sk_argument) > 0)
					{
						h = mid;
					}
					else
					{
						l = mid + 1;
					}
				}

				end = l;
				break;
			}
			default:
				return false;
		}
	}

	*lo = first;
	*hi = Max(first, end);
	return true;
}

/*
 * Set up a run that reads the values of a segment in place from the array of
 * the indexed column, if the column is the first orderby column, which the
 * segment's rows are sorted on, and its values have a fixed length and no
 * NULLs. The run is narrowed to the rows that pass the scan keys by binary
 * search. Returns false if the values cannot be read in place.
 */
static bool
read_sorted_in_place(const SBTreeMerge *merge, const SBTreeEntry *entry, const ArrowArray *arrow,
					 int count, SBTreeRun *run)
{
	if (!merge->is_first_orderby || !merge->typbyval || merge->typid == BOOLOID ||
		arrow->null_count != 0 || arrow->length != count || count == 0)
	{
		return false;
	}

	switch (merge->typlen)
	{
#if SIZEOF_DATUM >= 8
		case 8:
#endif
		case 4:
		case 2:
		case 1:
			break;
		default:
			return false;
	}

	run->buffer = arrow->buffers[1];
	run->typlen = merge->typlen;
	run->nvalues = count;

	/* The rows are sorted in ascending or descending order */
	const Datum first = fetch_att(&run->buffer[0], true, run->typlen);
	const Datum last = fetch_att(&run->buffer[(count - 1) * run->typlen], true, run->typlen);

	if (compare_values(merge, first, last) <= 0)
	{
		run->first_row = 0;
		run->step = 1;
	}
	else
	{
		run->first_row = count - 1;
		run->step = -1;
	}

#ifdef USE_ASSERT_CHECKING
	for (int i = 1; i < count; i++)
	{
		Assert(compare_values(merge, run_value_at(run, i - 1), run_value_at(run, i)) <= 0);
	}
#endif

	if (merge->nrow_keys > 0 && !entry_rows_all_pass(merge, entry))
	{
		int lo;
		int hi;

		if (!search_passing_range(merge, run, &lo, &hi))
		{
			return false;
		}

		run->first_row += lo * run->step;
		run->nvalues = hi - lo;
	}

	return true;
}

/*
 * Check if a row of a lazy run comes at or after the first row that passes
 * the scan keys, in output order. The rows of the run are in output order,
 * so this is false for some rows and then true for the rest.
 */
static bool
lazy_row_started(const SBTreeMerge *merge, Datum value)
{
	for (int i = 0; i < merge->nrow_keys; i++)
	{
		const ScanKey key = &merge->row_keys[i];

		switch (key->sk_strategy)
		{
			case BTEqualStrategyNumber:
			{
				const int cmp = compare_values(merge, value, key->sk_argument);

				if (merge->asc ? cmp < 0 : cmp > 0)
				{
					return false;
				}
				break;
			}
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				/* A lower bound starts the passing rows of ascending output */
				if (merge->asc && !row_passes_key(merge, i, value))
				{
					return false;
				}
				break;
			default:
				if (!merge->asc && !row_passes_key(merge, i, value))
				{
					return false;
				}
				break;
		}
	}

	return true;
}

/*
 * Check if a row of a lazy run comes after the last row that passes the
 * scan keys, in output order.
 */
static bool
lazy_row_ended(const SBTreeMerge *merge, Datum value)
{
	for (int i = 0; i < merge->nrow_keys; i++)
	{
		const ScanKey key = &merge->row_keys[i];

		switch (key->sk_strategy)
		{
			case BTEqualStrategyNumber:
			{
				const int cmp = compare_values(merge, value, key->sk_argument);

				if (merge->asc ? cmp > 0 : cmp < 0)
				{
					return true;
				}
				break;
			}
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				/* A lower bound ends the passing rows of descending output */
				if (!merge->asc && !row_passes_key(merge, i, value))
				{
					return true;
				}
				break;
			default:
				if (merge->asc && !row_passes_key(merge, i, value))
				{
					return true;
				}
				break;
		}
	}

	return false;
}

/*
 * Advance a lazy run to its next row, decoding more rows if needed. Returns
 * false if the run has no more rows that pass the scan keys.
 */
static bool
lazy_run_next(SBTreeMerge *merge, SBTreeRun *run)
{
#ifdef USE_ASSERT_CHECKING
	const Datum prev = run_value(run);
#endif

	run->row++;

	if (run->row >= run->count)
	{
		return false;
	}

	if (run->row >= run->ndecoded)
	{
		run->ndecoded = arrow_column_cache_entry_decode(run->entry, merge->attno, run->row + 1);
	}

	Assert(run->row < run->ndecoded);
	Assert(compare_output(merge, prev, false, run_value(run), false) <= 0);

	return !run->check_keys || !lazy_row_ended(merge, run_value(run));
}

/*
 * Set up a lazy run on a segment in the arrow slot, if the indexed column is
 * the first orderby column, the output order is the order of the segment's
 * rows, and the values have a fixed length and no NULLs. The run starts at
 * the first row that passes the scan keys, which is found by decoding a chunk
 * of rows at a time and searching the chunk that has it. Sets the run's
 * nvalues to zero if no row passes. Returns false if the segment cannot be
 * read lazily.
 */
static bool
read_lazily(SBTreeMerge *merge, const SBTreeEntry *entry, int count, SBTreeRun *run)
{
	if (!merge->is_first_orderby || merge->asc == merge->orderby_desc || !merge->typbyval ||
		merge->typid == BOOLOID || count == 0)
	{
		return false;
	}

	switch (merge->typlen)
	{
#if SIZEOF_DATUM >= 8
		case 8:
#endif
		case 4:
		case 2:
		case 1:
			break;
		default:
			return false;
	}

	/* Equality keys are compared inline, since they start and end the rows */
	for (int i = 0; i < merge->nrow_keys; i++)
	{
		if (merge->row_keys[i].sk_strategy == BTEqualStrategyNumber && !merge->row_key_inline[i])
		{
			return false;
		}
	}

	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) merge->aslot;
	ArrowArray **arrays = arrow_column_cache_read_rows(aslot, merge->attno, 1);
	const ArrowArray *arrow = arrays[AttrNumberGetAttrOffset(merge->attno)];

	/* The NULL count can be unknown until all rows are decoded */
	if (arrow == NULL || arrow->null_count != 0 || arrow->length != count)
	{
		return false;
	}

	ArrowColumnCacheEntry *cache_entry = arrow_column_cache_get_entry(aslot);

	run->lazy = true;
	run->buffer = arrow->buffers[1];
	run->typlen = merge->typlen;
	run->count = count;
	run->ndecoded = arrow_column_cache_entry_decode(cache_entry, merge->attno, 1);
	run->check_keys = merge->nrow_keys > 0 && !entry_rows_all_pass(merge, entry);
	run->row = 0;
	run->nvalues = 1;

	if (!run->check_keys)
	{
		return true;
	}

	/* Decode chunks until the last decoded row is a started row */
	int lo = 0;

	while (!lazy_row_started(merge, run_buffer_value(run, run->ndecoded - 1)))
	{
		if (run->ndecoded >= count)
		{
			/* No row passes */
			run->nvalues = 0;
			return true;
		}

		lo = run->ndecoded;
		run->ndecoded = arrow_column_cache_entry_decode(cache_entry, merge->attno, lo + 1);
	}

	/* Find the first started row in the last chunk */
	int hi = run->ndecoded - 1;

	while (lo < hi)
	{
		const int mid = lo + (hi - lo) / 2;

		if (lazy_row_started(merge, run_buffer_value(run, mid)))
		{
			hi = mid;
		}
		else
		{
			lo = mid + 1;
		}
	}

	run->row = lo;

	if (lazy_row_ended(merge, run_buffer_value(run, lo)))
	{
		run->nvalues = 0;
	}

	return true;
}

/*
 * Open a compressed segment: decompress the indexed column and collect the
 * rows that pass the scan keys, in ascending order.
 */
static SBTreeRun *
open_segment(SBTreeMerge *merge, const SBTreeEntry *entry, Snapshot snapshot)
{
	const ItemPointerData *tid = &entry->tid;
	ItemPointerData ctid;

	if (!fetch_compressed(merge, tid, snapshot, &ctid))
	{
		/* The segment is not visible to the scan */
		return NULL;
	}

	bool isnull;
	const int32 count = DatumGetInt32(slot_getattr(merge->cslot, merge->count_cattno, &isnull));
	Datum cdatum = slot_getattr(merge->cslot, merge->cattno, &isnull);
	MemoryContext run_mcxt =
		AllocSetContextCreate(merge->scan_mcxt, "Sparse btree segment", ALLOCSET_DEFAULT_SIZES);
	MemoryContext oldmcxt = MemoryContextSwitchTo(run_mcxt);
	const size_t values_size = sizeof(SBTreeRowValue) * Max(count, 1);
	SBTreeRowValue *values = NULL;
	SBTreeRun direct = { 0 };
	int nvalues = 0;

	if (entry->maxnull)
	{
		/* The run of a NULL entry holds the segment's NULL values */
		ArrowArray *arrow = NULL;

		if (!isnull && !merge->is_segmentby)
		{
			arrow = read_segment_column(merge);
		}

		if (isnull || !merge->is_segmentby)
		{
			/* No array means that all values are NULL */
			const uint64 *validity = arrow != NULL ? arrow->buffers[0] : NULL;

			values = palloc(values_size);

			for (int i = 0; i < count; i++)
			{
				if (arrow == NULL || !arrow_row_is_valid(validity, i))
				{
					values[nvalues].value = (Datum) 0;
					values[nvalues].row = i;
					nvalues++;
				}
			}
		}
	}
	else if (merge->is_segmentby)
	{
		/* All rows of the segment have the same, uncompressed value */
		if (!isnull)
		{
			Datum value = datumCopy(cdatum, merge->typbyval, merge->typlen);

			if (row_passes_keys(merge, value))
			{
				values = palloc(values_size);

				for (int i = 0; i < count; i++)
				{
					values[nvalues].value = value;
					values[nvalues].row = i;
					nvalues++;
				}
			}
		}
	}
	else if (!isnull && read_lazily(merge, entry, count, &direct))
	{
		nvalues = direct.nvalues;
	}
	else if (!isnull)
	{
		ArrowArray *arrow = read_segment_column(merge);

		/* No array means that all values are NULL */
		if (arrow != NULL && read_sorted_in_place(merge, entry, arrow, count, &direct))
		{
			nvalues = direct.nvalues;
		}
		else if (arrow != NULL)
		{
			bool ascending;
			bool descending;

			values = palloc(values_size);
			nvalues = collect_values(merge, arrow, count, values, &ascending, &descending);

			/*
			 * Values in descending order are reversed. This puts rows with
			 * equal values in reverse segment order, which is allowed.
			 */
			if (!ascending && descending)
			{
				for (int i = 0, j = nvalues - 1; i < j; i++, j--)
				{
					SBTreeRowValue tmp = values[i];
					values[i] = values[j];
					values[j] = tmp;
				}

				ascending = true;
			}

			/* Skip evaluating the keys when the entry shows that all rows pass */
			if (merge->nrow_keys > 0 && !entry_rows_all_pass(merge, entry))
			{
				int lo;
				int hi;

				const SBTreeRun view = { .values = values, .nvalues = nvalues };

				if (ascending && search_passing_range(merge, &view, &lo, &hi))
				{
					/*
					 * The values are in order, as they are for orderby
					 * columns, so the passing rows are found by binary search
					 * instead of evaluating the keys on each row.
					 */
					values += lo;
					nvalues = hi - lo;
				}
				else
				{
					int n = 0;

					for (int i = 0; i < nvalues; i++)
					{
						if (row_passes_keys(merge, values[i].value))
						{
							values[n++] = values[i];
						}
					}

					nvalues = n;
				}
			}

			if (!ascending)
			{
				qsort_arg(values, nvalues, sizeof(SBTreeRowValue), compare_row_values, merge);
			}
		}
	}

	MemoryContextSwitchTo(oldmcxt);

	if (nvalues == 0)
	{
		ExecClearTuple(merge->aslot);
		MemoryContextDelete(run_mcxt);
		return NULL;
	}

	/*
	 * Pin the cache entry for as long as the run is open: the values of a
	 * by-reference type point into its arrays, and the table fetch of the
	 * run's rows should find the column decompressed. Values from a
	 * segmentby column are copies and need no pin.
	 */
	ArrowColumnCacheEntry *cache_entry = NULL;

	if (!merge->is_segmentby)
	{
		cache_entry = arrow_column_cache_get_entry((ArrowTupleTableSlot *) merge->aslot);
		arrow_column_cache_pin_entry(cache_entry);
	}

	ExecClearTuple(merge->aslot);

	SBTreeRun *run = MemoryContextAllocZero(run_mcxt, sizeof(SBTreeRun));
	run->tid = ctid;
	run->compressed = true;
	run->isnull = entry->maxnull;
	run->values = values;
	run->nvalues = nvalues;
	run->buffer = direct.buffer;
	run->first_row = direct.first_row;
	run->step = direct.step;
	run->typlen = direct.typlen;
	run->lazy = direct.lazy;
	run->check_keys = direct.check_keys;
	run->row = direct.row;
	run->count = direct.count;
	run->ndecoded = direct.ndecoded;
	run->mcxt = run_mcxt;
	run->entry = cache_entry;

	return run;
}

static void
open_entry(SBTreeMerge *merge, const SBTreeEntry *entry, Snapshot snapshot)
{
	SBTreeRun *run;

	if (is_compressed_tid(&entry->tid))
	{
		if (merge->skip_compressed)
		{
			return;
		}

		run = open_segment(merge, entry, snapshot);

		if (run == NULL)
		{
			return;
		}
	}
	else
	{
		/*
		 * A rowstore row: its value is in the index entry. Visibility is
		 * checked when the row is fetched from the table.
		 */
		if (!entry->maxnull && !row_passes_keys(merge, entry->max))
		{
			return;
		}

		run = MemoryContextAllocZero(merge->scan_mcxt, sizeof(SBTreeRun));
		run->tid = entry->tid;
		run->compressed = false;
		run->isnull = entry->maxnull;
		run->single.value =
			entry->maxnull ? (Datum) 0 : datumCopy(entry->max, merge->typbyval, merge->typlen);
		run->values = &run->single;
		run->nvalues = 1;
	}

	run->pos = merge->asc ? 0 : run->nvalues - 1;
	heap_push(merge, run);
}

/*
 * Add an entry to the heap of pending entries, for ascending output.
 */
static void
pending_push(SBTreeMerge *merge, const SBTreeEntry *entry)
{
	if (merge->npending >= merge->pending_capacity)
	{
		merge->pending_capacity = merge->pending_capacity == 0 ? 16 : merge->pending_capacity * 2;

		if (merge->pending == NULL)
		{
			merge->pending =
				MemoryContextAlloc(merge->scan_mcxt, sizeof(SBTreeEntry) * merge->pending_capacity);
		}
		else
		{
			merge->pending =
				repalloc(merge->pending, sizeof(SBTreeEntry) * merge->pending_capacity);
		}
	}

	int i = merge->npending++;

	while (i > 0)
	{
		const int parent = (i - 1) / 2;

		if (!entry_before(merge, entry, &merge->pending[parent]))
		{
			break;
		}

		merge->pending[i] = merge->pending[parent];
		i = parent;
	}

	merge->pending[i] = *entry;
}

/*
 * Remove the entry at the top of the heap of pending entries.
 */
static void
pending_pop(SBTreeMerge *merge)
{
	Assert(merge->npending > 0);

	const SBTreeEntry last = merge->pending[--merge->npending];
	const int n = merge->npending;
	int i = 0;

	if (n == 0)
	{
		return;
	}

	for (;;)
	{
		int child = 2 * i + 1;

		if (child >= n)
		{
			break;
		}

		if (child + 1 < n &&
			entry_before(merge, &merge->pending[child + 1], &merge->pending[child]))
		{
			child++;
		}

		if (!entry_before(merge, &merge->pending[child], &last))
		{
			break;
		}

		merge->pending[i] = merge->pending[child];
		i = child;
	}

	merge->pending[i] = last;
}

/*
 * Check if no entry that is not yet read can have a row before the first row
 * of a pending entry, for ascending output. The entries of a group are read
 * in ascending maximum order, with the NULL entries where the index puts
 * NULLs.
 */
static bool
pending_entry_is_first(const SBTreeMerge *merge, const SBTreeEntry *entry)
{
	/* With reversed values, the whole group is read first */
	if (merge->reverse_values)
	{
		return false;
	}

	/* NULLs first are output first, and NULLs last are read last */
	if (entry->boundnull)
	{
		return true;
	}

	/* With NULLs last, all non-NULL entries are read before a NULL entry */
	if (merge->last_maxnull)
	{
		return !merge->nulls_first;
	}

	/* An entry not yet read has a minimum of at least last_max - W */
	Datum limit;

	return merge->have_span && sbtree_span_add(&merge->span, entry->bound, &limit) &&
		   compare_values(merge, limit, merge->last_max) <= 0;
}

/*
 * Get the next entry to open for ascending output or reversed values,
 * without consuming it. Entries are read until the pending entry with the
 * first bound is known to come first.
 */
static SBTreeEntry *
peek_next_entry_asc(SBTreeMerge *merge)
{
	for (;;)
	{
		if (merge->npending > 0)
		{
			SBTreeEntry *top = &merge->pending[0];

			if (merge->group_done || pending_entry_is_first(merge, top))
			{
				return top;
			}
		}
		else if (merge->group_done)
		{
			if (!merge->have_lookahead)
			{
				return NULL;
			}

			/* Start reading the next group with its first entry */
			merge->have_lookahead = false;
			merge->group_done = merge->inner_done;
			merge->last_max = merge->lookahead.max;
			merge->last_maxnull = merge->lookahead.maxnull;
			pending_push(merge, &merge->lookahead);
			continue;
		}

		SBTreeEntry entry;

		if (!inner_next_entry(merge, merge->inner_dir, merge->scan_mcxt, &entry))
		{
			merge->inner_done = true;
			merge->group_done = true;
			continue;
		}

		/*
		 * The entries arrive in index order, so an entry starts a new group
		 * if its prefix differs from that of the last entry read.
		 */
		const bool new_group =
			merge->read_group == 0 ||
			(merge->nprefix > 0 && compare_prefix(merge,
												  entry.prefix,
												  entry.prefixnull,
												  merge->lookahead.prefix,
												  merge->lookahead.prefixnull) != 0);

		if (new_group)
		{
			merge->read_group++;
		}

		entry.group = merge->read_group;

		if (new_group && merge->read_group > 1)
		{
			/* Hold the entry until the current group is done */
			merge->lookahead = entry;
			merge->have_lookahead = true;
			merge->group_done = true;
			continue;
		}

		/* The last entry read, for comparing prefixes */
		merge->lookahead = entry;
		merge->last_max = entry.max;
		merge->last_maxnull = entry.maxnull;
		pending_push(merge, &entry);
	}
}

/*
 * Get the next entry to open, without consuming it.
 */
static SBTreeEntry *peek_next_entry_asc(SBTreeMerge *merge);

static SBTreeEntry *
peek_next_entry(SBTreeMerge *merge)
{
	if (merge->use_pending)
	{
		return peek_next_entry_asc(merge);
	}

	if (!merge->have_lookahead && !merge->inner_done)
	{
		MemoryContextReset(merge->entry_mcxt);

		if (inner_next_entry(merge, merge->inner_dir, merge->entry_mcxt, &merge->lookahead))
		{
			/*
			 * The entries arrive in index order, so the lookahead starts a
			 * new group if its prefix differs from that of the previous
			 * entry, which is the current group.
			 */
			SBTreeEntry *entry = &merge->lookahead;
			const bool new_group =
				merge->cur_group == 0 ||
				(merge->nprefix > 0 && compare_prefix(merge,
													  entry->prefix,
													  entry->prefixnull,
													  merge->cur_prefix,
													  merge->cur_prefixnull) != 0);

			entry->group = merge->cur_group + (new_group ? 1 : 0);
			merge->have_lookahead = true;
		}
		else
		{
			merge->inner_done = true;
		}
	}

	return merge->have_lookahead ? &merge->lookahead : NULL;
}

/*
 * Consume the next entry, which becomes part of the current group.
 */
static void
consume_next_entry(SBTreeMerge *merge, const SBTreeEntry *entry)
{
	if (entry->group != merge->cur_group)
	{
		merge->cur_group = entry->group;

		if (merge->nprefix > 0)
		{
			MemoryContext oldmcxt;

			MemoryContextReset(merge->group_mcxt);
			oldmcxt = MemoryContextSwitchTo(merge->group_mcxt);
			merge->cur_prefix = palloc(sizeof(Datum) * merge->nprefix);
			merge->cur_prefixnull = palloc(sizeof(bool) * merge->nprefix);

			for (int i = 0; i < merge->nprefix; i++)
			{
				const SBTreePrefixColumn *col = &merge->prefix_cols[i];

				merge->cur_prefixnull[i] = entry->prefixnull[i];
				merge->cur_prefix[i] = entry->prefixnull[i] ?
										   (Datum) 0 :
										   datumCopy(entry->prefix[i], col->typbyval, col->typlen);
			}

			MemoryContextSwitchTo(oldmcxt);
		}
	}

	if (merge->use_pending)
	{
		Assert(entry == &merge->pending[0]);
		pending_pop(merge);
	}
	else
	{
		merge->have_lookahead = false;
	}
}

/* ------------------------------------------------------------------------
 * Scan
 * ------------------------------------------------------------------------
 */

SBTreeMerge *
sbtree_merge_begin(IndexScanDesc btree_scan)
{
	SBTreeMerge *merge = palloc0(sizeof(SBTreeMerge));

	merge->btree_scan = btree_scan;
	merge->index = btree_scan->indexRelation;
	merge->mcxt = AllocSetContextCreate(CurrentMemoryContext,
										"Sparse btree ordered scan",
										ALLOCSET_DEFAULT_SIZES);
	merge->scan_mcxt = AllocSetContextCreate(merge->mcxt,
											 "Sparse btree ordered scan state",
											 ALLOCSET_DEFAULT_SIZES);
	merge->entry_mcxt =
		AllocSetContextCreate(merge->mcxt, "Sparse btree entry", ALLOCSET_SMALL_SIZES);
	merge->itup_mcxt =
		AllocSetContextCreate(merge->mcxt, "Sparse btree index tuple", ALLOCSET_SMALL_SIZES);
	merge->group_mcxt =
		AllocSetContextCreate(merge->mcxt, "Sparse btree group", ALLOCSET_SMALL_SIZES);
	return merge;
}

static void
add_entry_filter(SBTreeMerge *merge, Oid procoid, Datum arg, Oid collation)
{
	SBTreeEntryFilter *filter = &merge->entry_filters[merge->nentry_filters++];

	fmgr_info_cxt(procoid, &filter->finfo, merge->scan_mcxt);
	filter->arg = arg;
	filter->collation = collation;
}

/*
 * Translate the scan keys, which have row semantics, into keys for the inner
 * btree scan, upper bounds on the entries' minimum (to skip entries), and
 * keys on the rows' values.
 *
 * Keys on the prefix columns are exact for all rows of an entry, so they are
 * passed to the inner scan as is. Keys on the value column become lower
 * bounds on the entries' maximum, upper bounds on their minimum, and keys
 * on each row's value. IS NULL and IS NOT NULL keys on the value column
 * select the entries with or without a NULL max, which hold exactly the
 * NULL or non-NULL rows.
 *
 * Array keys on the value column and row comparisons are not used for the
 * scan, and keys on the min column are not applied. That is correct since
 * the rows returned are then rechecked.
 */
static void
merge_set_keys(SBTreeMerge *merge, ScanKey keys, int nkeys)
{
	Relation index = merge->index;
	const int nprefix = Max(IndexRelationGetNumberOfKeyAttributes(index) - 2, 0);
	const AttrNumber val_attno = nprefix + 1;
	const Oid opfamily = index->rd_opfamily[nprefix];
	const Oid opcintype = index->rd_opcintype[nprefix];
	MemoryContext oldmcxt = MemoryContextSwitchTo(merge->scan_mcxt);

	merge->row_keys = palloc(sizeof(ScanKeyData) * Max(nkeys, 1));
	/* Leave room for the span bound of an equality key */
	merge->inner_keys = palloc(sizeof(ScanKeyData) * (nkeys + 1));
	merge->entry_filters = palloc(sizeof(SBTreeEntryFilter) * Max(nkeys, 1));

	for (int i = 0; i < nkeys; i++)
	{
		const ScanKey key = &keys[i];

		if (key->sk_attno > val_attno || (key->sk_flags & (SK_ROW_HEADER | SK_ROW_MEMBER)))
		{
			/* Left to the recheck */
			merge->need_recheck = true;
			continue;
		}

		if (key->sk_attno < val_attno || merge->skip_compressed)
		{
			/*
			 * A key on a prefix column, including an array key, which the
			 * inner btree scan evaluates. Without segments, every entry is a
			 * rowstore row, whose value is the key of the entry, so the inner
			 * btree scan evaluates the keys on the value column too.
			 */
			merge->inner_keys[merge->ninner_keys++] = *key;
			continue;
		}

		if (key->sk_flags & SK_SEARCHARRAY)
		{
			/* An array key on the value column is left to the recheck */
			merge->need_recheck = true;
			continue;
		}

		if (key->sk_flags & (SK_SEARCHNULL | SK_SEARCHNOTNULL))
		{
			merge->inner_keys[merge->ninner_keys++] = *key;
			continue;
		}

		if (key->sk_flags & SK_ISNULL)
		{
			/* The operators are strict, so a NULL argument matches no rows */
			merge->no_rows = true;
			continue;
		}

		const Oid subtype = OidIsValid(key->sk_subtype) ? key->sk_subtype : opcintype;

		merge->row_keys[merge->nrow_keys++] = *key;

		switch (key->sk_strategy)
		{
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				/* A row above c can only be in an entry whose max is above c */
				merge->inner_keys[merge->ninner_keys++] = *key;
				break;
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				/* A row below c can only be in an entry whose min is below c */
				add_entry_filter(merge, key->sk_func.fn_oid, key->sk_argument, key->sk_collation);
				break;
			case BTEqualStrategyNumber:
			{
				/* A row equal to c needs an entry with min <= c <= max */
				const Oid ge_opno =
					get_opfamily_member(opfamily, opcintype, subtype, BTGreaterEqualStrategyNumber);
				const Oid le_opno =
					get_opfamily_member(opfamily, opcintype, subtype, BTLessEqualStrategyNumber);

				if (OidIsValid(ge_opno))
				{
					ScanKeyEntryInitialize(&merge->inner_keys[merge->ninner_keys++],
										   0,
										   val_attno,
										   BTGreaterEqualStrategyNumber,
										   key->sk_subtype,
										   key->sk_collation,
										   get_opcode(ge_opno),
										   key->sk_argument);
				}

				if (OidIsValid(le_opno))
				{
					add_entry_filter(merge,
									 get_opcode(le_opno),
									 key->sk_argument,
									 key->sk_collation);
				}

				if (!merge->have_eq_key)
				{
					merge->eq_key = *key;
					merge->have_eq_key = true;
				}
				break;
			}
			default:
				break;
		}
	}

	MemoryContextSwitchTo(oldmcxt);
}

void
sbtree_merge_rescan(SBTreeMerge *merge, ScanKey scankeys, int nscankeys)
{
	release_runs(merge);
	MemoryContextReset(merge->scan_mcxt);
	MemoryContextReset(merge->entry_mcxt);
	MemoryContextReset(merge->group_mcxt);

	merge->no_rows = false;
	merge->need_recheck = false;
	merge->nrow_keys = 0;
	merge->ninner_keys = 0;
	merge->have_eq_key = false;
	merge->nentry_filters = 0;
	merge->started = false;
	merge->cur_group = 0;
	merge->cur_prefix = NULL;
	merge->cur_prefixnull = NULL;
	merge->pending = NULL;
	merge->npending = 0;
	merge->pending_capacity = 0;
	merge->group_done = false;
	merge->read_group = 0;
	merge->last_maxnull = false;
	merge->have_span = false;
	merge->have_lookahead = false;
	merge->inner_done = false;
	merge->heap = NULL;
	merge->heap_size = 0;
	merge->heap_capacity = 0;

	if (merge->cfetch != NULL)
	{
		table_index_fetch_reset(merge->cfetch);
	}

	merge_set_keys(merge, scankeys, nscankeys);
}

static void
merge_start(SBTreeMerge *merge, IndexScanDesc scan, ScanDirection dir)
{
	const bool backward = ScanDirectionIsBackward(dir);

	if (!merge->rel_initialized)
	{
		merge_init_rel(merge, scan->heapRelation);
	}

	/*
	 * Share decompressed segments with the table fetch of the scan. There is
	 * no table fetch when the caller only needs TIDs.
	 */
	if (!merge->shares_arrow_cache && scan->xs_heapfetch != NULL &&
		REL_IS_HYPERCORE(scan->heapRelation))
	{
		arrow_slot_set_arrow_cache(merge->aslot,
								   hypercore_index_fetch_get_arrow_cache(scan->xs_heapfetch));
		merge->shares_arrow_cache = true;
	}

	/*
	 * Scan keys whose argument has the column's type can use the inline
	 * comparison. The opclasses mirror the default btree opclasses, so the
	 * strategy gives the result of the comparison.
	 */
	merge->row_key_inline =
		MemoryContextAllocZero(merge->scan_mcxt, sizeof(bool) * Max(merge->nrow_keys, 1));

	for (int i = 0; i < merge->nrow_keys; i++)
	{
		const ScanKey key = &merge->row_keys[i];
		const Oid argtype = OidIsValid(key->sk_subtype) ?
								key->sk_subtype :
								merge->index->rd_opcintype[merge->nprefix];

		merge->row_key_inline[i] =
			merge->compare_kind != SBTREE_COMPARE_GENERIC && argtype == merge->typid &&
			key->sk_strategy >= BTLessStrategyNumber && key->sk_strategy <= BTGreaterStrategyNumber;
	}

	/*
	 * An index on a descending column scanned backward gives ascending
	 * order. Reversed values have the opposite order of the scan.
	 */
	merge->asc = (merge->index_desc == backward) != merge->reverse_values;
	merge->nulls_first = (merge->index_nulls_first != backward) != merge->reverse_values;
	merge->use_pending = merge->asc || merge->reverse_values;
	merge->backward = backward;
	merge->ssup_out.ssup_reverse = !merge->asc;
	merge->ssup_out.ssup_nulls_first = merge->nulls_first;
	merge->inner_dir = backward ? BackwardScanDirection : ForwardScanDirection;
	merge->btree_scan->xs_snapshot = scan->xs_snapshot;
	merge->btree_scan->heapRelation = scan->heapRelation;

#if PG18_GE
	/* Report the scan as one index search in EXPLAIN ANALYZE */
	if (scan->instrument != NULL)
	{
		scan->instrument->nsearches++;
	}
#endif

	/*
	 * An entry with a row equal to c has max <= c + W, where W is the span
	 * bound of the index, so the scan can stop there.
	 */
	if (merge->have_eq_key && sbtree_span_scankey(merge->index,
												  scan->heapRelation,
												  merge->val_attno,
												  merge->eq_key.sk_argument,
												  merge->eq_key.sk_subtype,
												  merge->eq_key.sk_collation,
												  &merge->inner_keys[merge->ninner_keys]))
	{
		merge->ninner_keys++;
		merge->have_eq_key = false;
	}

	inner_rescan(merge, merge->inner_keys, merge->ninner_keys);

	/*
	 * Ascending output reads entries lazily within the span bound. With
	 * reversed values, the entries arrive in the opposite order, so the
	 * bound does not apply.
	 */
	if (merge->asc && !merge->reverse_values)
	{
		merge->have_span = sbtree_span_fetch(merge->index, scan->heapRelation, &merge->span);
	}

	merge->started = true;
}

/*
 * Return the next row of the merge in output order.
 */
static bool
merge_next_row(SBTreeMerge *merge, Snapshot snapshot, ItemPointer tid, Datum *value, bool *isnull)
{
	/*
	 * Open entries until no entry that is not yet opened can contain a row
	 * that comes before the row at the top of the heap. The entries are
	 * opened in the order of their bound: the minimum for ascending output
	 * and the maximum for descending output. An entry of the next group
	 * comes after all rows of the current group.
	 */
	for (;;)
	{
		const SBTreeEntry *next = peek_next_entry(merge);

		if (next == NULL)
		{
			break;
		}

		if (merge->heap_size > 0)
		{
			if (next->group != merge->cur_group)
			{
				break;
			}

			if (compare_output(merge,
							   next->bound,
							   next->boundnull,
							   merge->heap[0].value,
							   merge->heap[0].isnull) >= 0)
			{
				break;
			}
		}

		open_entry(merge, next, snapshot);
		consume_next_entry(merge, next);
	}

	if (merge->heap_size == 0)
	{
		return false;
	}

	SBTreeRun *run = merge->heap[0].run;

	if (run->compressed)
	{
		hypercore_tid_encode(tid, &run->tid, run_row(run) + 1);
	}
	else
	{
		*tid = run->tid;
	}

	/* Copy the value before the run can be released */
	*isnull = run->isnull;

	if (value != NULL && !run->isnull)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(merge->itup_mcxt);
		*value = datumCopy(run_value(run), merge->typbyval, merge->typlen);
		MemoryContextSwitchTo(oldcxt);
	}

	bool exhausted;

	if (run->lazy)
	{
		exhausted = !lazy_run_next(merge, run);
	}
	else
	{
		run->pos += merge->asc ? 1 : -1;
		exhausted = run->pos < 0 || run->pos >= run->nvalues;
	}

	if (exhausted)
	{
		/* The run is exhausted, so replace it with the last run in the heap */
		merge->heap[0] = merge->heap[--merge->heap_size];
		run_release(merge, run);
	}
	else
	{
		merge->heap[0].value = run_value(run);
		merge->heap[0].isnull = run->isnull;
	}

	if (merge->heap_size > 0)
	{
		heap_sift_top(merge);
	}

	return true;
}

/*
 * Get the TID of the next row. When value is not NULL, the row's value is
 * returned in *value, and *isnull is set for NULL values.
 */
static bool
merge_next_tid(SBTreeMerge *merge, IndexScanDesc scan, ScanDirection dir, ItemPointer tid,
			   Datum *value, bool *isnull)
{
	if (!merge->started)
	{
		merge_start(merge, scan, dir);
	}

	if (merge->no_rows)
	{
		return false;
	}

	return merge_next_row(merge, scan->xs_snapshot, tid, value, isnull);
}

bool
sbtree_merge_next(SBTreeMerge *merge, IndexScanDesc scan, ScanDirection dir, ItemPointer tid)
{
	Datum value = (Datum) 0;
	bool isnull = true;

	if (!scan->xs_want_itup)
	{
		return merge_next_tid(merge, scan, dir, tid, NULL, &isnull);
	}

	/*
	 * The caller wants the index tuple of the row, for example the planner
	 * when it looks up the actual minimum or maximum of the column. The
	 * merge knows the value of each row, so form a tuple that has the
	 * group's prefix in the prefix columns and the value in the max and min
	 * columns: a row is its own minimum and maximum.
	 */
	MemoryContextReset(merge->itup_mcxt);
	scan->xs_itup = NULL;

	if (!merge_next_tid(merge, scan, dir, tid, &value, &isnull))
	{
		return false;
	}

	TupleDesc itupdesc = RelationGetDescr(merge->index);
	Datum values[INDEX_MAX_KEYS];
	bool nulls[INDEX_MAX_KEYS];
	MemoryContext oldcxt = MemoryContextSwitchTo(merge->itup_mcxt);

	for (int i = 0; i < itupdesc->natts; i++)
	{
		if (i < merge->nprefix)
		{
			values[i] = merge->cur_prefix[i];
			nulls[i] = merge->cur_prefixnull[i];
		}
		else
		{
			values[i] = value;
			nulls[i] = isnull;
		}
	}

	scan->xs_itupdesc = itupdesc;
	scan->xs_itup = index_form_tuple(itupdesc, values, nulls);
	MemoryContextSwitchTo(oldcxt);

	return true;
}

/*
 * Whether the rows returned need a recheck of the scan keys. Keys on the
 * indexed column are evaluated exactly on each row's value, but some keys,
 * such as keys on other columns and array keys, are not applied.
 */
bool
sbtree_merge_needs_recheck(const SBTreeMerge *merge)
{
	return merge->need_recheck;
}

void
sbtree_merge_end(SBTreeMerge *merge)
{
	if (merge->rel_initialized)
	{
		release_runs(merge);
		/* The compressed child slot is dropped with the arrow slot */
		ExecDropSingleTupleTableSlot(merge->aslot);
		table_index_fetch_end(merge->cfetch);
		table_close(merge->crel, AccessShareLock);
	}

	MemoryContextDelete(merge->mcxt);
	pfree(merge);
}

/*
 * Return only the rowstore rows, as for a scan that skips compressed rows.
 */
void
sbtree_merge_set_skip_compressed(SBTreeMerge *merge, bool skip)
{
	merge->skip_compressed = skip;
}

/*
 * Return the rows of each prefix group in the opposite order of the value
 * column, while the groups come in the order of the scan direction.
 */
void
sbtree_merge_set_reverse_values(SBTreeMerge *merge, bool reverse)
{
	merge->reverse_values = reverse;
}
