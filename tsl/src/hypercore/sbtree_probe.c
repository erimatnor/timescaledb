/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Equality probes of a sparse btree (see sbtree_probe.h).
 *
 * A probe for the key (p1, ..., pn, c) reads the index entries with the
 * prefix (p1, ..., pn) and "c <= max <= c + W", where W is the span bound
 * (see sbtree.c), and keeps those with "min <= c". A rowstore entry has
 * max = min = its value, so it matches if its value is c. A segment entry
 * only says that the segment can contain c. The probe then checks that the
 * segment is visible to the snapshot and looks c up in the segment's values.
 *
 * The segment is read through the table access method's index fetch into an
 * arrow slot, which checks its visibility and decompresses the column (see
 * "Reading segments" in segment_index.c).
 *
 * Looking a value up needs the segment's values in order. Decompressing the
 * column and sorting it costs more than everything else in a probe, and the
 * probes of a statement often hit the same segments, as when many rows are
 * inserted into one time range. The sorted values are therefore kept in a
 * cache for the rest of the transaction, keyed by the segment's key and
 * validated against its xmin: a removed segment's key can be reused, but not
 * by a segment with the same xmin.
 *
 * Only integer-like values (integers, dates and timestamps) are supported,
 * which is what time columns are. Other types use the ordered merge.
 */
#include <postgres.h>
#include <access/nbtree.h>
#include <access/relscan.h>
#include <access/sysattr.h>
#include <access/tableam.h>
#include <catalog/pg_type_d.h>
#include <executor/tuptable.h>
#include <miscadmin.h>
#include <utils/hsearch.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/rel.h>

#include "compat/compat.h"
#include "hypercore/arrow_array.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/sbtree.h"
#include "hypercore/sbtree_probe.h"

/* A value of a segment and its row number, starting from 0 */
typedef struct ProbeValue
{
	int64 value;
	uint16 row;
} ProbeValue;

typedef struct ProbeCacheKey
{
	Oid relid;
	AttrNumber attno;
	uint64 segment_key;
} ProbeCacheKey;

/* The non-NULL values of a segment's column, in ascending order */
typedef struct ProbeCacheEntry
{
	ProbeCacheKey key;
	TransactionId xmin;
	int nvalues;
	ProbeValue *values;
} ProbeCacheEntry;

/*
 * Limit on the memory of the cache, after which it is emptied. Sixteen
 * bytes per row make about 16 kB for a segment of 1000 rows.
 */
#define PROBE_CACHE_MAX_BYTES (64 * 1024 * 1024)

static MemoryContext probe_cache_mcxt = NULL;
static HTAB *probe_cache = NULL;
static Size probe_cache_bytes = 0;

struct SBTreeProbe
{
	Relation index;
	Relation heaprel;
	IndexScanDesc bscan; /* Inner btree scan */
	bool own_bscan;		 /* The probe ends the inner scan when freed */
	MemoryContext mcxt;

	/* The value column */
	int nprefix;
	AttrNumber val_attno; /* Index column of the max; the min follows */
	Oid opcintype;
	Oid collation;
	RegProcedure ge_proc;
	int16 typlen;
	AttrNumber attno; /* The value column in the table */

	/* The current probe */
	bool active;
	bool compressed_only;
	bool skip_compressed; /* Return only rowstore rows */
	int64 value;
	Snapshot snapshot;
	IndexFetchTableData *fetch; /* Table fetch of segments, set up on first use */
	TupleTableSlot *slot;		/* Arrow slot that segments are read into, with fetch */
	ScanKeyData *keys;
	ItemPointerData *matches; /* Matches of the current entry */
	int nmatches;
	int next_match;
	int matches_capacity;
};

static void
probe_cache_reset_callback(void *arg)
{
	probe_cache_mcxt = NULL;
	probe_cache = NULL;
	probe_cache_bytes = 0;
}

static HTAB *
probe_cache_get(void)
{
	if (probe_cache == NULL)
	{
		HASHCTL ctl = { 0 };
		MemoryContextCallback *cb;

		probe_cache_mcxt = AllocSetContextCreate(TopTransactionContext,
												 "Sparse btree probe cache",
												 ALLOCSET_DEFAULT_SIZES);
		cb = MemoryContextAlloc(probe_cache_mcxt, sizeof(MemoryContextCallback));
		cb->func = probe_cache_reset_callback;
		cb->arg = NULL;
		MemoryContextRegisterResetCallback(probe_cache_mcxt, cb);

		ctl.keysize = sizeof(ProbeCacheKey);
		ctl.entrysize = sizeof(ProbeCacheEntry);
		ctl.hcxt = probe_cache_mcxt;
		probe_cache = hash_create("Sparse btree probe cache",
								  256,
								  &ctl,
								  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
		probe_cache_bytes = 0;
	}

	return probe_cache;
}

static bool
type_is_supported(Oid typid)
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

static pg_attribute_always_inline int64
datum_to_int64(Datum value, int16 typlen)
{
	switch (typlen)
	{
		case 2:
			return DatumGetInt16(value);
		case 4:
			return DatumGetInt32(value);
		default:
			return DatumGetInt64(value);
	}
}

/*
 * Check whether probes can be used for the index: the value column must be
 * an integer-like column that is compressed.
 */
bool
sbtree_probe_supported(Relation index, Relation heaprel)
{
	const int nkeyatts = IndexRelationGetNumberOfKeyAttributes(index);

	if (nkeyatts < 2 || !REL_IS_COLUMNAR_TAM(heaprel))
	{
		return false;
	}

	const int nprefix = nkeyatts - 2;
	const AttrNumber attno = index->rd_index->indkey.values[nprefix];

	if (attno == InvalidAttrNumber)
	{
		return false;
	}

	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(heaprel);
	const Form_pg_attribute attr =
		TupleDescAttr(RelationGetDescr(heaprel), AttrNumberGetAttrOffset(attno));

	return !hcinfo->columns[AttrNumberGetAttrOffset(attno)].is_segmentby &&
		   type_is_supported(attr->atttypid) && attr->atttypid == index->rd_opcintype[nprefix];
}

/*
 * Create a probe for the index. The inner btree scan is created unless it is
 * given, in which case the caller owns it.
 */
SBTreeProbe *
sbtree_probe_create(Relation index, Relation heaprel, IndexScanDesc btree_scan)
{
	SBTreeProbe *probe = palloc0(sizeof(SBTreeProbe));

	probe->index = index;
	probe->heaprel = heaprel;
	probe->mcxt = CurrentMemoryContext;
	probe->nprefix = IndexRelationGetNumberOfKeyAttributes(index) - 2;
	probe->val_attno = probe->nprefix + 1;
	probe->opcintype = index->rd_opcintype[probe->nprefix];
	probe->collation = index->rd_indcollation[probe->nprefix];
	probe->ge_proc = get_opcode(get_opfamily_member(index->rd_opfamily[probe->nprefix],
													probe->opcintype,
													probe->opcintype,
													BTGreaterEqualStrategyNumber));

	probe->attno = index->rd_index->indkey.values[probe->nprefix];
	probe->typlen =
		TupleDescAttr(RelationGetDescr(heaprel), AttrNumberGetAttrOffset(probe->attno))->attlen;

	/* The prefix keys, the lower bound on the max and the span bound */
	probe->keys = palloc(sizeof(ScanKeyData) * (probe->nprefix + 2));

	if (btree_scan != NULL)
	{
		probe->bscan = btree_scan;
	}
	else
	{
		probe->bscan = sbtree_inner_beginscan(index, probe->nprefix + 2);
		probe->own_bscan = true;
	}

	probe->matches_capacity = 16;
	probe->matches = palloc(sizeof(ItemPointerData) * probe->matches_capacity);

	return probe;
}

void
sbtree_probe_free(SBTreeProbe *probe)
{
	sbtree_probe_end(probe);

	if (probe->own_bscan)
	{
		btendscan(probe->bscan);
	}

	pfree(probe->keys);
	pfree(probe->matches);
	pfree(probe);
}

/*
 * Start a probe for the rows with the given prefix and value. The prefix
 * keys are equality keys on the leading index columns, in column order.
 *
 * Segments are returned if they are visible to the snapshot. Rowstore rows
 * are returned without checking their visibility, which the table fetch of
 * the row does, unless only compressed rows are asked for.
 */
void
sbtree_probe_begin(SBTreeProbe *probe, const ScanKeyData *prefix_keys, Datum value,
				   Snapshot snapshot, bool compressed_only)
{
	int nkeys = probe->nprefix;

	sbtree_probe_end(probe);

	if (probe->nprefix > 0)
	{
		memcpy(probe->keys, prefix_keys, sizeof(ScanKeyData) * probe->nprefix);
	}

	ScanKeyEntryInitialize(&probe->keys[nkeys++],
						   0,
						   probe->val_attno,
						   BTGreaterEqualStrategyNumber,
						   probe->opcintype,
						   probe->collation,
						   probe->ge_proc,
						   value);

	/* Stop at the entries that are too far above the value to contain it */
	if (sbtree_span_scankey(probe->index,
							probe->heaprel,
							probe->val_attno,
							value,
							probe->opcintype,
							probe->collation,
							&probe->keys[nkeys]))
	{
		nkeys++;
	}

	probe->bscan->xs_snapshot = snapshot;
	probe->bscan->heapRelation = probe->heaprel;
	probe->bscan->numberOfKeys = nkeys;
	btrescan(probe->bscan, probe->keys, nkeys, NULL, 0);

	probe->value = datum_to_int64(value, probe->typlen);
	probe->snapshot = snapshot;
	probe->compressed_only = compressed_only;
	probe->nmatches = 0;
	probe->next_match = 0;
	probe->active = true;
}

/*
 * End the probe, which releases the buffer pin of the inner scan, the table
 * fetch and its slot. Probes can stay alive across statements (in the
 * index's ii_AmCache), and a pin, relation or tuple descriptor held after
 * the statement would leak.
 */
void
sbtree_probe_end(SBTreeProbe *probe)
{
	if (!probe->active)
	{
		return;
	}

	btrescan(probe->bscan, NULL, 0, NULL, 0);

	if (probe->fetch != NULL)
	{
		table_index_fetch_end(probe->fetch);
		probe->fetch = NULL;
	}

	if (probe->slot != NULL)
	{
		ExecDropSingleTupleTableSlot(probe->slot);
		probe->slot = NULL;
	}

	probe->active = false;
}

static int
compare_probe_values(const void *a, const void *b)
{
	const int64 x = ((const ProbeValue *) a)->value;
	const int64 y = ((const ProbeValue *) b)->value;

	if (x != y)
	{
		return x < y ? -1 : 1;
	}

	return (int) ((const ProbeValue *) a)->row - (int) ((const ProbeValue *) b)->row;
}

/*
 * Collect the non-NULL values of a column of fixed length, in ascending
 * order. Values of orderby columns are usually in order already, so they
 * are sorted only when they are not.
 */
static pg_attribute_always_inline int
collect_values(const ArrowArray *arrow, int count, int typlen, ProbeValue *values)
{
	const uint64 *validity = arrow->buffers[0];
	const char *buffer = arrow->buffers[1];
	bool ascending = true;
	int n = 0;

	for (int i = 0; i < count; i++)
	{
		if (!arrow_row_is_valid(validity, i))
		{
			continue;
		}

		int64 value;

		switch (typlen)
		{
			case 2:
				value = ((const int16 *) buffer)[i];
				break;
			case 4:
				value = ((const int32 *) buffer)[i];
				break;
			default:
				value = ((const int64 *) buffer)[i];
				break;
		}

		ascending = ascending && (n == 0 || values[n - 1].value <= value);
		values[n].value = value;
		values[n].row = i;
		n++;
	}

	if (!ascending)
	{
		qsort(values, n, sizeof(ProbeValue), compare_probe_values);
	}

	return n;
}

/*
 * Collect the values of the value column of the segment in the slot into a
 * cache entry.
 */
static void
decode_segment(SBTreeProbe *probe, ProbeCacheEntry *entry)
{
	const uint32 count = arrow_slot_total_row_count(probe->slot);
	const ArrowArray *arrow = arrow_slot_get_array(probe->slot, probe->attno);

	entry->nvalues = 0;
	entry->values = NULL;

	/* No array means that all values are NULL */
	if (arrow == NULL)
	{
		return;
	}

	Assert(arrow->length == count);
	ProbeValue *values = MemoryContextAlloc(probe_cache_mcxt, sizeof(ProbeValue) * count);

	switch (probe->typlen)
	{
		case 2:
			entry->nvalues = collect_values(arrow, count, 2, values);
			break;
		case 4:
			entry->nvalues = collect_values(arrow, count, 4, values);
			break;
		default:
			entry->nvalues = collect_values(arrow, count, 8, values);
			break;
	}

	entry->values = values;
	probe_cache_bytes += sizeof(ProbeValue) * count;
}

static void
add_match(SBTreeProbe *probe, const ItemPointerData *tid)
{
	if (probe->nmatches == probe->matches_capacity)
	{
		probe->matches_capacity *= 2;
		probe->matches =
			repalloc(probe->matches, sizeof(ItemPointerData) * probe->matches_capacity);
	}

	probe->matches[probe->nmatches++] = *tid;
}

/*
 * Find the rows of a segment that have the value, if the segment is visible
 * to the snapshot.
 */
static void
probe_segment(SBTreeProbe *probe, const ItemPointerData *tid)
{
	bool call_again = false;
	bool all_dead = false;

	if (probe->fetch == NULL)
	{
		MemoryContext oldmcxt = MemoryContextSwitchTo(probe->mcxt);

		probe->fetch = table_index_fetch_begin_compat(probe->heaprel, 0);
		probe->slot = table_slot_create(probe->heaprel, NULL);
		MemoryContextSwitchTo(oldmcxt);
	}

	TupleTableSlot *slot = probe->slot;

	/*
	 * The first version of the segment that is visible to the snapshot is
	 * enough: all versions of a segment have the same rows.
	 */
	if (!table_index_fetch_tuple(probe->fetch,
								 (ItemPointer) tid,
								 probe->snapshot,
								 slot,
								 &call_again,
								 &all_dead))
	{
		return;
	}

	ProbeCacheKey key;
	bool found;
	bool isnull;

	memset(&key, 0, sizeof(key));
	key.relid = RelationGetRelid(probe->heaprel);
	key.attno = probe->attno;
	key.segment_key = arrow_slot_segment_key(slot);

	HTAB *cache = probe_cache_get();
	ProbeCacheEntry *entry = hash_search(cache, &key, HASH_ENTER, &found);
	const TransactionId xmin =
		DatumGetTransactionId(slot_getsysattr(slot, MinTransactionIdAttributeNumber, &isnull));

	if (!found)
	{
		/* No segment has an invalid xmin, so this is decoded below */
		entry->xmin = InvalidTransactionId;
		entry->nvalues = 0;
		entry->values = NULL;
	}

	if (!found || entry->xmin != xmin)
	{
		if (entry->values != NULL)
		{
			pfree(entry->values);
			entry->values = NULL;
			entry->nvalues = 0;
		}

		decode_segment(probe, entry);
		entry->xmin = xmin;
	}

	/* Find the rows with the value */
	const ProbeValue *values = entry->values;
	const uint64 *visible = arrow_slot_visible_rows(slot);
	int lo = 0;
	int hi = entry->nvalues;

	while (lo < hi)
	{
		const int mid = lo + (hi - lo) / 2;

		if (values[mid].value < probe->value)
		{
			lo = mid + 1;
		}
		else
		{
			hi = mid;
		}
	}

	for (int i = lo; i < entry->nvalues && values[i].value == probe->value; i++)
	{
		ItemPointerData rowtid;

		if (visible != NULL && !arrow_row_is_valid(visible, values[i].row))
		{
			continue;
		}

		arrow_slot_segment_row_tid(slot, values[i].row, &rowtid);
		add_match(probe, &rowtid);
	}

	ExecClearTuple(slot);

	/*
	 * Empty the cache when it gets too big. The matches are already
	 * copied, so this cannot invalidate anything still in use.
	 */
	if (probe_cache_bytes > PROBE_CACHE_MAX_BYTES)
	{
		MemoryContextDelete(probe_cache_mcxt);
	}
}

/*
 * Get the next row with the key. Returns false when there are no more.
 */
bool
sbtree_probe_next(SBTreeProbe *probe, ItemPointer tid)
{
	IndexScanDesc bscan = probe->bscan;
	const TupleDesc itupdesc = RelationGetDescr(probe->index);

	if (!probe->active)
	{
		return false;
	}

	while (probe->next_match >= probe->nmatches)
	{
		bool maxnull;
		bool minnull;

		probe->nmatches = 0;
		probe->next_match = 0;

		if (!btgettuple(bscan, ForwardScanDirection))
		{
			sbtree_probe_end(probe);
			return false;
		}

		CHECK_FOR_INTERRUPTS();

		const Datum max = index_getattr(bscan->xs_itup, probe->val_attno, itupdesc, &maxnull);
		const Datum min = index_getattr(bscan->xs_itup, probe->val_attno + 1, itupdesc, &minnull);

		/* Entries with a NULL max hold NULL values, which equal nothing */
		if (maxnull || minnull || datum_to_int64(min, probe->typlen) > probe->value ||
			datum_to_int64(max, probe->typlen) < probe->value)
		{
			continue;
		}

		if (!is_compressed_tid(&bscan->xs_heaptid))
		{
			/* A rowstore entry has its row's value as max and min */
			if (!probe->compressed_only && datum_to_int64(max, probe->typlen) == probe->value)
			{
				add_match(probe, &bscan->xs_heaptid);
			}

			continue;
		}

		if (!probe->skip_compressed)
		{
			probe_segment(probe, &bscan->xs_heaptid);
		}
	}

	*tid = probe->matches[probe->next_match++];
	return true;
}

/*
 * Return only the rowstore rows with the key, as for a scan that skips
 * compressed rows.
 */
void
sbtree_probe_set_skip_compressed(SBTreeProbe *probe, bool skip)
{
	probe->skip_compressed = skip;
}
