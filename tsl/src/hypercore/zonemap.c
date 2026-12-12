/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Zonemap index access method for Hypercore tables.
 *
 * A zonemap index maintains a compact summary (min/max per indexed column,
 * row count, TID) for every compressed segment and every rowstore row of a
 * Hypercore chunk. This allows index scans on the chunk to skip segments
 * whose value ranges cannot match the query, reading only the few matching
 * segments instead of decompressing the whole chunk.
 *
 * The index is a first-class index on the chunk relation: the internal
 * compressed relation is invisible to users. Index scans on the chunk return
 * compressed TIDs of candidate batches (or regular TIDs of rowstore rows),
 * which the Hypercore TAM's index fetch machinery unwraps into individual
 * rows.
 *
 * Storage layout
 * --------------
 *
 * Page 0 holds a metapage tuple. Each data page holds a single heap tuple
 * whose payload is a *columnar batch* of entries: for each indexed column,
 * the minimum values of all entries are stored in one contiguous array and
 * the maximum values in another, followed by arrays of entry kinds, row
 * counts and TIDs. This structure-of-arrays layout makes pruning a dense,
 * auto-vectorizable pass over the min/max arrays: a range qual decomposes
 * into "min <= k" and/or "max >= k" vector-const predicates, evaluated with
 * the same kernels used for vectorized quals on compressed data. Storing the
 * batch inside a heap tuple keeps generic WAL logging safe (generic_xlog
 * regenerates the page's free space, so content must live in line pointers).
 *
 * A column with NULL values stores the type's (-inf, +inf) range, which
 * conservatively keeps the entry for any range qual without needing validity
 * bitmaps in the qual path.
 */

#include <postgres.h>

#include <access/amapi.h>
#include <access/generic_xlog.h>
#include <access/htup_details.h>
#include <access/nbtree.h>
#include <access/relscan.h>
#include <access/table.h>
#include <access/tableam.h>
#include <catalog/pg_type.h>
#include <commands/defrem.h>
#include <fmgr.h>
#include <optimizer/clauses.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <parser/parsetree.h>
#include <storage/bufmgr.h>
#include <storage/itemptr.h>
#include <storage/lockdefs.h>
#include <utils/builtins.h>
#include <utils/date.h>
#include <utils/float.h>
#include <utils/fmgroids.h>
#include <utils/lsyscache.h>
#include <utils/rel.h>
#include <utils/snapmgr.h>
#include <utils/timestamp.h>
#include <utils/typcache.h>
#include <utils/uuid.h>

#include "compression/arrow_c_data_interface.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/sbtree.h"
#include "hypercore/scan_cost.h"
#include "hypercore/zonemap.h"
#include "hypertable.h"
#include "nodes/columnar_scan/vector_predicates.h"

/* ------------------------------------------------------------------------
 * On-disk format
 * ------------------------------------------------------------------------
 */

#define ZONEMAP_MAGIC 0x5A4F4E45 /* "ZONE" */
#define ZONEMAP_VERSION 2
#define ZONEMAP_METAPAGE_BLKNO 0
#define ZONEMAP_METAPAGE_OFF 1 /* Offset of the metapage tuple on page 0 */
#define ZONEMAP_FIRST_DATA_BLKNO 1
#define ZONEMAP_MAX_KEY_LEN 16
#define ZONEMAP_MAX_COLUMNS 8

/*
 * Per-indexed-column description. Only fixed-length types with a length of at
 * most 16 bytes are currently supported (bool, int2/4/8, float4/8, date,
 * timestamp(tz), uuid).
 */
typedef struct ZonemapColumn
{
	AttrNumber attno;	/* Column attno in the chunk */
	Oid typid;			/* Type OID */
	int16 typlen;		/* Type length (fixed-length types only) */
	Oid cmp_proc;		/* B-tree comparison function for range checks */
	FmgrInfo cmp_finfo; /* Cached fmgr info for cmp_proc */
	Oid btree_opf;		/* B-tree operator family for resolving vector predicates */
} ZonemapColumn;

typedef struct ZonemapMetapage
{
	uint32 magic;
	uint32 version;
	uint32 ncolumns;
	uint32 batch_capacity; /* Max entries per data page */
	uint64 total_entries;
	uint64 segment_entries;
	uint64 row_entries;
} ZonemapMetapage;

#define ZONEMAP_ENTRY_FLAG_SEGMENT 0x01
#define ZONEMAP_ENTRY_FLAG_DEAD 0x02

/*
 * In-memory state for the zonemap index (built from the metapage + pg_index).
 */
typedef struct ZonemapInfo
{
	Relation index_rel;
	Relation chunk_rel;
	bool is_hypertable;		/* The indexed relation is a hypertable (no storage) */
	AttrNumber count_attno; /* Attno of the row count metadata column in the compressed chunk */
	int ncolumns;
	ZonemapColumn columns[ZONEMAP_MAX_COLUMNS];
	uint32 batch_capacity; /* Max entries per data page */
} ZonemapInfo;

/*
 * Layout of a columnar batch with `n` entries. Offsets are computed from n,
 * since data pages (except the last) are full to the batch capacity.
 */
typedef struct ZonemapBatchLayout
{
	uint32 kind_off;					  /* uint8[n] */
	uint32 count_off;					  /* uint32[n] */
	uint32 tid_off;						  /* ItemPointerData[n] */
	uint32 null_off[ZONEMAP_MAX_COLUMNS]; /* uint8 bitmap, ceil(n/8) bytes */
	uint32 min_off[ZONEMAP_MAX_COLUMNS];  /* typlen[n] per column */
	uint32 max_off[ZONEMAP_MAX_COLUMNS];  /* typlen[n] per column */
	uint32 total_size;
} ZonemapBatchLayout;

typedef struct ZonemapBatchHeader
{
	uint32 nentries;
	uint32 padding; /* Keeps the arrays 8-byte aligned */
} ZonemapBatchHeader;

/* ------------------------------------------------------------------------
 * Forward declarations
 * ------------------------------------------------------------------------
 */

static IndexBuildResult *zonemap_build(Relation heap, Relation index, IndexInfo *indexInfo);
static void zonemap_buildempty(Relation index);
static bool zonemap_insert(Relation rel, Datum *values, bool *isnull, ItemPointer ht_ctid,
						   Relation heapRel, IndexUniqueCheck checkUnique, bool indexUnchanged,
						   IndexInfo *indexInfo);
static IndexBulkDeleteResult *zonemap_bulkdelete(IndexVacuumInfo *info,
												 IndexBulkDeleteResult *stats,
												 IndexBulkDeleteCallback callback,
												 void *callback_state);
static IndexBulkDeleteResult *zonemap_vacuumcleanup(IndexVacuumInfo *info,
													IndexBulkDeleteResult *stats);
static IndexScanDesc zonemap_beginscan(Relation rel, int nkeys, int norderbys);
static bool zonemap_gettuple(IndexScanDesc scan, ScanDirection dir);
static void zonemap_endscan(IndexScanDesc scan);
static void zonemap_rescan(IndexScanDesc scan, ScanKey scankey, int nscankeys, ScanKey orderbys,
						   int norderbys);
static void zonemap_costestimate(struct PlannerInfo *root, struct IndexPath *path,
								 double loop_count, Cost *indexStartupCost, Cost *indexTotalCost,
								 Selectivity *indexSelectivity, double *indexCorrelation,
								 double *indexPages);
static bytea *zonemap_options(Datum reloptions, bool validate);
static bool zonemap_validate(Oid opclassoid);

/* ------------------------------------------------------------------------
 * Batch layout and accessors
 * ------------------------------------------------------------------------
 */

#define ZONEMAP_BITMAP_BYTES(n) (((n) + 7) / 8)

/*
 * Compute the offsets of all arrays in a batch with `n` entries, and the
 * total payload size.
 */
static void
zonemap_batch_layout(const ZonemapInfo *info, uint32 n, ZonemapBatchLayout *layout)
{
	uint32 off = sizeof(ZonemapBatchHeader);

	layout->kind_off = off;
	off += n * sizeof(uint8);
	off = MAXALIGN(off);

	layout->count_off = off;
	off += n * sizeof(uint32);

	layout->tid_off = off;
	off += n * sizeof(ItemPointerData);
	off = MAXALIGN(off);

	for (int i = 0; i < info->ncolumns; i++)
	{
		layout->null_off[i] = off;
		off += ZONEMAP_BITMAP_BYTES(n);
		off = MAXALIGN(off);

		layout->min_off[i] = off;
		off += n * info->columns[i].typlen;
		off = MAXALIGN(off);

		layout->max_off[i] = off;
		off += n * info->columns[i].typlen;
		off = MAXALIGN(off);
	}

	layout->total_size = off;
}

/*
 * Maximum number of entries in a batch. The payload must fit in a single heap
 * tuple on one page, with room for the tuple header and line pointer.
 */
static uint32
zonemap_batch_capacity(const ZonemapInfo *info)
{
	const uint32 budget = BLCKSZ - SizeOfPageHeaderData - MAXALIGN(sizeof(ItemIdData)) -
						  sizeof(HeapTupleHeaderData) - VARHDRSZ;
	ZonemapBatchLayout layout;
	uint32 n = 1;

	while (n < BLCKSZ)
	{
		zonemap_batch_layout(info, n + 1, &layout);
		if (layout.total_size > budget)
		{
			break;
		}
		n++;
	}

	return n;
}

/*
 * Convert a Datum of a supported fixed-length type to its C value for
 * storage, and back. Values are stored in natural type width.
 */
static inline void
zonemap_store_value(char *dest, Oid typid, int16 typlen, Datum value)
{
	switch (typlen)
	{
		case 1:
			*(uint8 *) dest = (uint8) DatumGetBool(value);
			break;
		case 2:
			*(int16 *) dest = DatumGetInt16(value);
			break;
		case 4:
			*(int32 *) dest = DatumGetInt32(value);
			break;
		case 8:
			*(int64 *) dest = DatumGetInt64(value);
			break;
		case 16:
			memcpy(dest, DatumGetPointer(value), 16);
			break;
		default:
			elog(ERROR, "unsupported zonemap value length %d", typlen);
	}
}

static inline Datum
zonemap_load_value(const char *src, Oid typid, int16 typlen)
{
	switch (typlen)
	{
		case 1:
			return BoolGetDatum((bool) *(const uint8 *) src);
		case 2:
			return Int16GetDatum(*(const int16 *) src);
		case 4:
			return Int32GetDatum(*(const int32 *) src);
		case 8:
			return Int64GetDatum(*(const int64 *) src);
		case 16:
			return PointerGetDatum(src);
		default:
			elog(ERROR, "unsupported zonemap value length %d", typlen);
			return (Datum) 0;
	}
}

/*
 * The (-infinity, +infinity) value pair for a type, used for columns with
 * NULL values so that any range qual conservatively keeps the entry.
 */
static void
zonemap_infinite_range(Oid typid, int16 typlen, Datum *minval, Datum *maxval)
{
	switch (typid)
	{
		case INT2OID:
			*minval = Int16GetDatum(PG_INT16_MIN);
			*maxval = Int16GetDatum(PG_INT16_MAX);
			break;
		case INT4OID:
			*minval = Int32GetDatum(PG_INT32_MIN);
			*maxval = Int32GetDatum(PG_INT32_MAX);
			break;
		case INT8OID:
			*minval = Int64GetDatum(PG_INT64_MIN);
			*maxval = Int64GetDatum(PG_INT64_MAX);
			break;
		case FLOAT4OID:
			*minval = Float4GetDatum(-get_float4_infinity());
			*maxval = Float4GetDatum(get_float4_infinity());
			break;
		case FLOAT8OID:
			*minval = Float8GetDatum(-get_float8_infinity());
			*maxval = Float8GetDatum(get_float8_infinity());
			break;
		case DATEOID:
			*minval = Int32GetDatum(DATEVAL_NOBEGIN);
			*maxval = Int32GetDatum(DATEVAL_NOEND);
			break;
		case TIMESTAMPOID:
			*minval = TimestampGetDatum(DT_NOBEGIN);
			*maxval = TimestampGetDatum(DT_NOEND);
			break;
		case TIMESTAMPTZOID:
			*minval = TimestampTzGetDatum(DT_NOBEGIN);
			*maxval = TimestampTzGetDatum(DT_NOEND);
			break;
		case BOOLOID:
			*minval = BoolGetDatum(false);
			*maxval = BoolGetDatum(true);
			break;
		case UUIDOID:
		{
			/* All-zeros / all-ones UUIDs */
			static const pg_uuid_t uuid_min = { .data = { 0 } };
			static const pg_uuid_t uuid_max = { .data = { 0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff,
														  0xff } };

			*minval = PointerGetDatum(&uuid_min);
			*maxval = PointerGetDatum(&uuid_max);
			break;
		}
		default:
			elog(ERROR, "unsupported zonemap type %u", typid);
	}
}

/*
 * Append an entry to a batch payload. Returns false if the batch is full.
 */
static bool
zonemap_batch_append(const ZonemapInfo *info, char *payload, uint32 capacity, uint16 flags,
					 uint32 count, ItemPointer tid, const Datum *minvals, const Datum *maxvals,
					 const bool *nulls)
{
	ZonemapBatchHeader *header = (ZonemapBatchHeader *) payload;
	uint32 n = header->nentries;

	if (n >= capacity)
	{
		return false;
	}

	ZonemapBatchLayout layout;
	zonemap_batch_layout(info, n + 1, &layout);

	/*
	 * The layout grows with n, so adding an entry requires moving the tail
	 * arrays. To keep it simple and safe, write through a temporary copy of
	 * the payload arranged for n+1 entries.
	 */
	char *tmp = palloc(layout.total_size);
	ZonemapBatchLayout old_layout;

	if (n > 0)
	{
		zonemap_batch_layout(info, n, &old_layout);

		memcpy(tmp + layout.kind_off, payload + old_layout.kind_off, n * sizeof(uint8));
		memcpy(tmp + layout.count_off, payload + old_layout.count_off, n * sizeof(uint32));
		memcpy(tmp + layout.tid_off, payload + old_layout.tid_off, n * sizeof(ItemPointerData));

		for (int i = 0; i < info->ncolumns; i++)
		{
			memcpy(tmp + layout.null_off[i],
				   payload + old_layout.null_off[i],
				   ZONEMAP_BITMAP_BYTES(n));
			memcpy(tmp + layout.min_off[i],
				   payload + old_layout.min_off[i],
				   n * info->columns[i].typlen);
			memcpy(tmp + layout.max_off[i],
				   payload + old_layout.max_off[i],
				   n * info->columns[i].typlen);
		}
	}

	/* Append the new entry */
	((uint8 *) (tmp + layout.kind_off))[n] = (uint8) flags;
	((uint32 *) (tmp + layout.count_off))[n] = count;
	((ItemPointerData *) (tmp + layout.tid_off))[n] = *tid;

	for (int i = 0; i < info->ncolumns; i++)
	{
		uint8 *nullmap = (uint8 *) (tmp + layout.null_off[i]);
		char *minarr = tmp + layout.min_off[i];
		char *maxarr = tmp + layout.max_off[i];

		if (nulls[i])
		{
			Datum inf_min, inf_max;

			nullmap[n / 8] |= (1 << (n % 8));
			zonemap_infinite_range(info->columns[i].typid,
								   info->columns[i].typlen,
								   &inf_min,
								   &inf_max);
			zonemap_store_value(minarr + n * info->columns[i].typlen,
								info->columns[i].typid,
								info->columns[i].typlen,
								inf_min);
			zonemap_store_value(maxarr + n * info->columns[i].typlen,
								info->columns[i].typid,
								info->columns[i].typlen,
								inf_max);
		}
		else
		{
			nullmap[n / 8] &= ~(1 << (n % 8));
			zonemap_store_value(minarr + n * info->columns[i].typlen,
								info->columns[i].typid,
								info->columns[i].typlen,
								minvals[i]);
			zonemap_store_value(maxarr + n * info->columns[i].typlen,
								info->columns[i].typid,
								info->columns[i].typlen,
								maxvals[i]);
		}
	}

	memcpy(payload, tmp, layout.total_size);
	pfree(tmp);

	((ZonemapBatchHeader *) payload)->nentries = n + 1;
	return true;
}

static void
zonemap_batch_init(char *payload)
{
	memset(payload, 0, sizeof(ZonemapBatchHeader));
}

/* ------------------------------------------------------------------------
 * Page I/O
 * ------------------------------------------------------------------------
 */

/*
 * Tuple descriptor for the metapage tuple stored at block 0, offset 1:
 * (magic int4, version int4, ncolumns int4, batch_capacity int4,
 *  total int8, segment_entries int8, row_entries int8).
 */
static TupleDesc
zonemap_metapage_tupledesc(void)
{
	TupleDesc tupdesc = CreateTemplateTupleDesc(7);

	TupleDescInitEntry(tupdesc, 1, "magic", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, 2, "version", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, 3, "ncolumns", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, 4, "batch_capacity", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, 5, "total_entries", INT8OID, -1, 0);
	TupleDescInitEntry(tupdesc, 6, "segment_entries", INT8OID, -1, 0);
	TupleDescInitEntry(tupdesc, 7, "row_entries", INT8OID, -1, 0);
	TupleDescFinalize(tupdesc);

	return tupdesc;
}

/*
 * Read the metapage into a caller-provided struct. Returns false if the index
 * is empty (no metapage yet).
 */
static bool
zonemap_read_metapage(Relation index_rel, ZonemapMetapage *meta)
{
	if (RelationGetNumberOfBlocks(index_rel) == 0)
	{
		return false;
	}

	Buffer buffer = ReadBuffer(index_rel, ZONEMAP_METAPAGE_BLKNO);
	LockBuffer(buffer, BUFFER_LOCK_SHARE);
	Page page = BufferGetPage(buffer);

	if (PageGetMaxOffsetNumber(page) < ZONEMAP_METAPAGE_OFF)
	{
		UnlockReleaseBuffer(buffer);
		return false;
	}

	ItemId itemid = PageGetItemId(page, ZONEMAP_METAPAGE_OFF);
	HeapTupleData tuple;

	tuple.t_data = (HeapTupleHeader) PageGetItem(page, itemid);
	tuple.t_len = ItemIdGetLength(itemid);
	ItemPointerSetInvalid(&tuple.t_self);

	TupleDesc metadesc = zonemap_metapage_tupledesc();
	Datum values[7];
	bool nulls[7];
	heap_deform_tuple(&tuple, metadesc, values, nulls);

	UnlockReleaseBuffer(buffer);

	meta->magic = DatumGetInt32(values[0]);
	meta->version = DatumGetInt32(values[1]);
	meta->ncolumns = DatumGetInt32(values[2]);
	meta->batch_capacity = DatumGetInt32(values[3]);
	meta->total_entries = DatumGetInt64(values[4]);
	meta->segment_entries = DatumGetInt64(values[5]);
	meta->row_entries = DatumGetInt64(values[6]);

	if (meta->magic != ZONEMAP_MAGIC || meta->version != ZONEMAP_VERSION)
	{
		elog(ERROR,
			 "zonemap index \"%s\" has an incompatible format, REINDEX it",
			 RelationGetRelationName(index_rel));
	}

	return true;
}

/*
 * Update the metapage (the metapage tuple is always block 0, offset
 * ZONEMAP_METAPAGE_OFF).
 */
static void
zonemap_write_metapage(Relation index_rel, const ZonemapMetapage *meta)
{
	Buffer buffer = ReadBuffer(index_rel, ZONEMAP_METAPAGE_BLKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);

	Assert(PageGetMaxOffsetNumber(BufferGetPage(buffer)) >= ZONEMAP_METAPAGE_OFF);

	TupleDesc metadesc = zonemap_metapage_tupledesc();
	Datum values[7] = {
		Int32GetDatum(meta->magic),			Int32GetDatum(meta->version),
		Int32GetDatum(meta->ncolumns),		Int32GetDatum((int32) meta->batch_capacity),
		Int64GetDatum(meta->total_entries), Int64GetDatum(meta->segment_entries),
		Int64GetDatum(meta->row_entries),
	};
	bool nulls[7] = { false };
	HeapTuple metatuple = heap_form_tuple(metadesc, values, nulls);
	Size itemsz = MAXALIGN(metatuple->t_len);

	GenericXLogState *gxlog = GenericXLogStart(index_rel);
	Page gxpage = GenericXLogRegisterBuffer(gxlog, buffer, GENERIC_XLOG_FULL_IMAGE);

	/* Overwrite the metapage tuple's data in place (fixed size, so the tuple
	 * never moves) */
	ItemId itemid = PageGetItemId(gxpage, ZONEMAP_METAPAGE_OFF);
	Assert(ItemIdGetLength(itemid) == itemsz);
	memcpy(PageGetItem(gxpage, itemid), metatuple->t_data, itemsz);

	GenericXLogFinish(gxlog);
	UnlockReleaseBuffer(buffer);
}

/*
 * Initialize an empty index: metapage only.
 */
static void
zonemap_init_metapage(Relation index_rel, int ncolumns, uint32 batch_capacity)
{
	Buffer buffer;

	buffer = ReadBuffer(index_rel, P_NEW);
	Assert(BufferGetBlockNumber(buffer) == ZONEMAP_METAPAGE_BLKNO);

	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	Page page = BufferGetPage(buffer);
	PageInit(page, BufferGetPageSize(buffer), 0);

	TupleDesc metadesc = zonemap_metapage_tupledesc();
	Datum values[7] = {
		Int32GetDatum(ZONEMAP_MAGIC),
		Int32GetDatum(ZONEMAP_VERSION),
		Int32GetDatum(ncolumns),
		Int32GetDatum((int32) batch_capacity),
		Int64GetDatum(0),
		Int64GetDatum(0),
		Int64GetDatum(0),
	};
	bool nulls[7] = { false };

	HeapTuple metatuple = heap_form_tuple(metadesc, values, nulls);
	Size itemsz = MAXALIGN(metatuple->t_len);

	GenericXLogState *gxlog = GenericXLogStart(index_rel);
	Page gxpage = GenericXLogRegisterBuffer(gxlog, buffer, GENERIC_XLOG_FULL_IMAGE);

	OffsetNumber off =
		PageAddItem(gxpage, (void *) metatuple->t_data, itemsz, ZONEMAP_METAPAGE_OFF, false, false);
	if (off == InvalidOffsetNumber)
	{
		GenericXLogAbort(gxlog);
		UnlockReleaseBuffer(buffer);
		elog(ERROR, "failed to initialize zonemap metapage");
	}

	GenericXLogFinish(gxlog);
	UnlockReleaseBuffer(buffer);
}

/*
 * Write a batch payload as a single heap tuple to a (new or rewritten) page.
 */
static void
zonemap_write_batch_page(Relation index_rel, BlockNumber blkno, const char *payload,
						 uint32 payload_size)
{
	Buffer buffer;

	if (blkno == InvalidBlockNumber)
	{
		buffer = ReadBuffer(index_rel, P_NEW);
	}
	else
	{
		buffer = ReadBuffer(index_rel, blkno);
	}

	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);

	TupleDesc batchdesc = CreateTemplateTupleDesc(1);
	TupleDescInitEntry(batchdesc, 1, "batch", BYTEAOID, -1, 0);
	TupleDescFinalize(batchdesc);

	/* Build a bytea wrapping the payload */
	bytea *batch = palloc(VARHDRSZ + payload_size);
	SET_VARSIZE(batch, VARHDRSZ + payload_size);
	memcpy(VARDATA(batch), payload, payload_size);

	Datum value = PointerGetDatum(batch);
	bool isnull = false;
	HeapTuple tuple = heap_form_tuple(batchdesc, &value, &isnull);
	Size itemsz = MAXALIGN(tuple->t_len);

	GenericXLogState *gxlog = GenericXLogStart(index_rel);
	Page gxpage = GenericXLogRegisterBuffer(gxlog, buffer, GENERIC_XLOG_FULL_IMAGE);

	/* Regenerate the page from scratch: the batch tuple is its only content */
	PageInit(gxpage, BufferGetPageSize(buffer), 0);

	OffsetNumber off = PageAddItem(gxpage, (void *) tuple->t_data, itemsz, 1, false, false);
	if (off == InvalidOffsetNumber)
	{
		GenericXLogAbort(gxlog);
		UnlockReleaseBuffer(buffer);
		elog(ERROR, "failed to write zonemap batch page");
	}

	GenericXLogFinish(gxlog);
	UnlockReleaseBuffer(buffer);
}

/*
 * Read a batch page's payload into a caller-provided buffer.
 */
static uint32
zonemap_read_batch_page(Relation index_rel, BlockNumber blkno, char *payload)
{
	Buffer buffer = ReadBuffer(index_rel, blkno);
	LockBuffer(buffer, BUFFER_LOCK_SHARE);
	Page page = BufferGetPage(buffer);

	Assert(PageGetMaxOffsetNumber(page) >= 1);
	ItemId itemid = PageGetItemId(page, 1);
	HeapTupleData tuple;

	tuple.t_data = (HeapTupleHeader) PageGetItem(page, itemid);
	tuple.t_len = ItemIdGetLength(itemid);
	ItemPointerSetInvalid(&tuple.t_self);

	/* The batch bytea is the first (only) attribute of a no-nulls tuple */
	Assert(HeapTupleNoNulls(&tuple));
	char *data = (char *) tuple.t_data + tuple.t_data->t_hoff;
	struct varlena *batch = (struct varlena *) data;
	uint32 payload_size = VARSIZE_ANY_EXHDR(batch);

	/*
	 * Small payloads are stored with a short (1-byte) varlena header by
	 * heap_form_tuple(), so use VARDATA_ANY() to find the data.
	 */
	memcpy(payload, VARDATA_ANY(batch), payload_size);

	UnlockReleaseBuffer(buffer);
	return payload_size;
}

/* ------------------------------------------------------------------------
 * ZonemapInfo management
 * ------------------------------------------------------------------------
 */

/*
 * Build the in-memory ZonemapInfo for an index by combining the index
 * definition with the chunk's Hypercore info (segmentby columns and type
 * information).
 */
static ZonemapInfo *
zonemap_info_open(Relation index_rel)
{
	ZonemapInfo *info = palloc0(sizeof(ZonemapInfo));

	info->index_rel = index_rel;
	info->chunk_rel = RelationIdGetRelation(index_rel->rd_index->indrelid);
	Assert(info->chunk_rel != NULL);

	/*
	 * When building the parent index on a hypertable, there is nothing to
	 * scan: the hypertable has no storage of its own. The per-chunk indexes
	 * are built separately with the chunk as the heap relation.
	 */
	info->is_hypertable = ts_is_hypertable(RelationGetRelid(info->chunk_rel));

	int ncolumns = index_rel->rd_index->indnatts;
	Assert(ncolumns > 0 && ncolumns <= ZONEMAP_MAX_COLUMNS);

	info->ncolumns = ncolumns;

	/*
	 * Hypercore-specific metadata is only available for Hypercore chunks. For
	 * plain (heap) tables, all rows are treated as rowstore rows.
	 */
	const HypercoreInfo *hcinfo = !info->is_hypertable && REL_IS_HYPERCORE(info->chunk_rel) ?
									  RelationGetHypercoreInfo(info->chunk_rel) :
									  NULL;

	info->count_attno = hcinfo != NULL ? hcinfo->count_cattno : InvalidAttrNumber;

	for (int i = 0; i < ncolumns; i++)
	{
		AttrNumber attno = index_rel->rd_index->indkey.values[i];
		ZonemapColumn *column = &info->columns[i];

		Assert(AttrNumberIsForUserDefinedAttr(attno));

		column->attno = attno;

		Form_pg_attribute attr =
			TupleDescAttr(RelationGetDescr(info->chunk_rel), AttrNumberGetAttrOffset(attno));
		column->typid = attr->atttypid;
		column->typlen = attr->attlen;

		if (attr->attlen < 1 || attr->attlen > ZONEMAP_MAX_KEY_LEN)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("zonemap indexes do not support variable-length type %s",
							format_type_be(attr->atttypid))));
		}

		TypeCacheEntry *tce = lookup_type_cache(column->typid, TYPECACHE_BTREE_OPFAMILY);
		column->btree_opf = tce->btree_opf;
		column->cmp_proc =
			get_opfamily_proc(tce->btree_opf, tce->type_id, tce->type_id, BTORDER_PROC);
		fmgr_info(column->cmp_proc, &column->cmp_finfo);
	}

	info->batch_capacity = zonemap_batch_capacity(info);

	return info;
}

static void
zonemap_info_close(ZonemapInfo *info)
{
	RelationClose(info->chunk_rel);
	pfree(info);
}

/* ------------------------------------------------------------------------
 * IndexAmRoutine callbacks
 * ------------------------------------------------------------------------
 */

/*
 * State for building the index: accumulate entries in an in-memory batch and
 * flush full batches to pages.
 */
typedef struct ZonemapBuildState
{
	ZonemapInfo *info;
	ZonemapMetapage *meta;
	char *batch; /* In-memory batch payload, capacity entries */
} ZonemapBuildState;

static void
zonemap_flush_batch(ZonemapBuildState *state)
{
	ZonemapBatchHeader *header = (ZonemapBatchHeader *) state->batch;

	if (header->nentries == 0)
	{
		return;
	}

	ZonemapBatchLayout layout;
	zonemap_batch_layout(state->info, header->nentries, &layout);

	zonemap_write_batch_page(state->info->index_rel,
							 InvalidBlockNumber,
							 state->batch,
							 layout.total_size);
	zonemap_batch_init(state->batch);
}

static void
zonemap_build_entry(ZonemapBuildState *state, uint16 flags, uint32 count, ItemPointer tid,
					const Datum *minvals, const Datum *maxvals, const bool *nulls)
{
	if (!zonemap_batch_append(state->info,
							  state->batch,
							  state->info->batch_capacity,
							  flags,
							  count,
							  tid,
							  minvals,
							  maxvals,
							  nulls))
	{
		zonemap_flush_batch(state);
		if (!zonemap_batch_append(state->info,
								  state->batch,
								  state->info->batch_capacity,
								  flags,
								  count,
								  tid,
								  minvals,
								  maxvals,
								  nulls))
		{
			elog(ERROR, "failed to append zonemap entry to empty batch");
		}
	}

	state->meta->total_entries++;
	if (flags & ZONEMAP_ENTRY_FLAG_SEGMENT)
	{
		state->meta->segment_entries++;
	}
	else
	{
		state->meta->row_entries++;
	}
}

/*
 * Build one zonemap entry per segment of a compressed batch. The segment's
 * metadata (row count, min/max for orderby columns, value for segmentby
 * columns) is read from the compressed row backing the batch, which the TAM
 * exposes via the arrow slot's compressed child slot.
 */
static void
zonemap_build_segment_entry(ZonemapBuildState *state, TupleTableSlot *slot)
{
	ZonemapInfo *info = state->info;
	TupleTableSlot *cslot = arrow_slot_get_compressed_slot(slot, NULL);

	Assert(cslot != NULL && !TTS_EMPTY(cslot));

	/* Row count from the batch metadata */
	bool count_isnull;
	Datum count_datum = slot_getattr(cslot, info->count_attno, &count_isnull);
	uint32 count = count_isnull ? 0 : DatumGetInt32(count_datum);

	Datum minvals[ZONEMAP_MAX_COLUMNS];
	Datum maxvals[ZONEMAP_MAX_COLUMNS];
	bool nulls[ZONEMAP_MAX_COLUMNS] = { false };

	for (int i = 0; i < info->ncolumns; i++)
	{
		/*
		 * The arrow slot API resolves the column's value range: segmentby
		 * value, min/max metadata, or computed from the batch's values when
		 * no metadata exists.
		 */
		arrow_slot_get_column_minmax(slot,
									 info->columns[i].attno,
									 InvalidOid,
									 &minvals[i],
									 &maxvals[i],
									 &nulls[i]);
	}

	/*
	 * The slot's TID is the encoded compressed TID pointing at the first row
	 * of the batch: the TAM's scan machinery decodes it and unwraps the whole
	 * batch.
	 */
	zonemap_build_entry(state,
						ZONEMAP_ENTRY_FLAG_SEGMENT,
						count,
						&slot->tts_tid,
						minvals,
						maxvals,
						nulls);
}

/*
 * Build one zonemap entry per rowstore row.
 */
static void
zonemap_build_row_entry(ZonemapBuildState *state, TupleTableSlot *slot)
{
	ZonemapInfo *info = state->info;

	Datum minvals[ZONEMAP_MAX_COLUMNS];
	Datum maxvals[ZONEMAP_MAX_COLUMNS];
	bool nulls[ZONEMAP_MAX_COLUMNS] = { false };

	for (int i = 0; i < info->ncolumns; i++)
	{
		const ZonemapColumn *column = &info->columns[i];
		bool isnull;
		Datum value = slot_getattr(slot, column->attno, &isnull);

		minvals[i] = maxvals[i] = value;
		nulls[i] = isnull;
	}

	zonemap_build_entry(state, 0, 1, &slot->tts_tid, minvals, maxvals, nulls);
}

/*
 * Scan the chunk via its table access method and build zonemap entries. The
 * TAM presents the chunk as a single relation covering both compressed
 * batches and rowstore rows: a compressed TID marks a batch (build one
 * segment entry from its first row), anything else is a rowstore row.
 */
static void
zonemap_build_chunk_entries(ZonemapBuildState *state)
{
	Relation chunk_rel = state->info->chunk_rel;
	TupleTableSlot *slot;
	TableScanDesc scan;
	Snapshot snapshot;

	slot = table_slot_create(chunk_rel, NULL);
	snapshot = RegisterSnapshot(GetTransactionSnapshot());
	scan = table_beginscan_compat(chunk_rel, snapshot, 0, NULL, 0);

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		if (is_compressed_tid(&slot->tts_tid))
		{
			/*
			 * Compressed batch: the TAM unwraps it row by row, but the
			 * zonemap needs only one entry per batch, taken from its first
			 * row.
			 */
			if (ItemPointerGetOffsetNumber(&slot->tts_tid) == MinTupleIndex)
			{
				zonemap_build_segment_entry(state, slot);
			}
		}
		else
		{
			zonemap_build_row_entry(state, slot);
		}
	}

	table_endscan(scan);
	UnregisterSnapshot(snapshot);
	ExecDropSingleTupleTableSlot(slot);
}

/*
 * Build the zonemap index from the chunk's current data: one entry per
 * compressed segment (from the compressed chunk's metadata) plus one entry
 * per rowstore row.
 */
static IndexBuildResult *
zonemap_build(Relation heap, Relation index, IndexInfo *indexInfo)
{
	ZonemapInfo *info = zonemap_info_open(index);
	ZonemapMetapage meta;
	IndexBuildResult *result;

	/* Initialize the metapage for the (empty) index */
	zonemap_init_metapage(index, info->ncolumns, info->batch_capacity);
	zonemap_read_metapage(index, &meta);

	if (!info->is_hypertable)
	{
		ZonemapBuildState state = {
			.info = info,
			.meta = &meta,
		};
		ZonemapBatchLayout layout;

		zonemap_batch_layout(info, info->batch_capacity, &layout);
		state.batch = palloc0(layout.total_size);

		/* Build entries from the chunk via its table access method */
		zonemap_build_chunk_entries(&state);

		/* Flush the last partial batch */
		zonemap_flush_batch(&state);
	}

	/* Write the final metapage */
	zonemap_write_metapage(index, &meta);

	result = palloc0(sizeof(IndexBuildResult));
	result->heap_tuples = meta.total_entries;
	result->index_tuples = meta.total_entries;

	zonemap_info_close(info);
	return result;
}

static void
zonemap_buildempty(Relation index)
{
	/* Cannot know the entry layout without index info, so defer to ambuild.
	 * Create an empty metapage with zero columns as a placeholder; the real
	 * initialization happens in ambuild. */
	zonemap_init_metapage(index, 0, 0);
}

/* ------------------------------------------------------------------------
 * Scan
 * ------------------------------------------------------------------------
 */

/*
 * A prepared scankey: everything needed to evaluate one qual against a batch.
 */
typedef struct ZonemapScanKey
{
	int colno;		 /* Index column number (0-based) */
	int strategy;	 /* B-tree strategy of the qual */
	Datum arg;		 /* Qual constant */
	uint16 sk_flags; /* Original scankey flags */

	/*
	 * Vectorized evaluation. For range quals, the pattern decomposes into
	 * vector-const predicates against the min and/or max arrays:
	 *
	 *   col < k:   min < k
	 *   col <= k:  min <= k
	 *   col = k:   min <= k AND max >= k
	 *   col >= k:  max >= k
	 *   col > k:   max > k
	 */
	VectorPredicate *pred_min; /* Predicate against the min array (or NULL) */
	VectorPredicate *pred_max; /* Predicate against the max array (or NULL) */
} ZonemapScanKey;

typedef struct ZonemapScanState
{
	ZonemapInfo *info;
	ZonemapScanKey *keys;
	int nkeys;
	bool all_vector; /* All scankeys have vector predicates */

	/* Pruning statistics for EXPLAIN ANALYZE */
	uint64 entries_evaluated; /* Entries tested against the quals */
	uint64 entries_matched;	  /* Entries whose ranges overlap the quals */

	/* Current batch (page) being consumed */
	BlockNumber cur_blk;
	char *batch;	 /* Copy of the current page's payload */
	uint32 nentries; /* Entries in the current batch */
	uint64 *result;	 /* Qual result bitmap over the current batch */
	uint32 nwords;	 /* ceil(batch_capacity / 64) */
	uint32 cur_idx;	 /* Next entry index to check in the result bitmap */
	bool have_batch;
} ZonemapScanState;

/*
 * Resolve the vector-const predicate for a (type, strategy) pair. Returns
 * NULL if no vectorized implementation exists.
 */
static VectorPredicate *
zonemap_resolve_predicate(const ZonemapColumn *column, int strategy)
{
	Oid opr = get_opfamily_member(column->btree_opf, column->typid, column->typid, strategy);

	if (!OidIsValid(opr))
	{
		return NULL;
	}

	Oid func = get_opcode(opr);

	if (!OidIsValid(func))
	{
		return NULL;
	}

	return get_vector_const_predicate(func);
}

/*
 * Prepare a scankey for batch evaluation.
 */
static void
zonemap_prepare_scankey(ZonemapInfo *info, ZonemapScanKey *zmkey, const ScanKey key)
{
	int colno = key->sk_attno - 1;

	zmkey->colno = colno;
	zmkey->strategy = key->sk_strategy;
	zmkey->arg = key->sk_argument;
	zmkey->sk_flags = key->sk_flags;
	zmkey->pred_min = NULL;
	zmkey->pred_max = NULL;

	if (colno < 0 || colno >= info->ncolumns)
	{
		return;
	}

	/* Null tests and array quals take the scalar path */
	if (key->sk_flags & (SK_SEARCHNULL | SK_SEARCHNOTNULL | SK_SEARCHARRAY))
	{
		return;
	}

	const ZonemapColumn *column = &info->columns[colno];

	switch (key->sk_strategy)
	{
		case BTLessStrategyNumber:
			zmkey->pred_min = zonemap_resolve_predicate(column, BTLessStrategyNumber);
			break;
		case BTLessEqualStrategyNumber:
			zmkey->pred_min = zonemap_resolve_predicate(column, BTLessEqualStrategyNumber);
			break;
		case BTEqualStrategyNumber:
			zmkey->pred_min = zonemap_resolve_predicate(column, BTLessEqualStrategyNumber);
			zmkey->pred_max = zonemap_resolve_predicate(column, BTGreaterEqualStrategyNumber);
			break;
		case BTGreaterEqualStrategyNumber:
			zmkey->pred_max = zonemap_resolve_predicate(column, BTGreaterEqualStrategyNumber);
			break;
		case BTGreaterStrategyNumber:
			zmkey->pred_max = zonemap_resolve_predicate(column, BTGreaterStrategyNumber);
			break;
		default:
			break;
	}
}

/*
 * Evaluate a range qual against one entry (scalar path).
 *
 * Returns true if the segment might contain matching rows (keep it), false if
 * it definitely cannot (skip it).
 */
static bool
zonemap_qualify_range_scalar(const ZonemapColumn *column, const ZonemapScanKey *key, Datum minval,
							 Datum maxval, bool isnull)
{
	if (key->sk_flags & SK_SEARCHNULL)
	{
		/*
		 * An IS NULL qual matches any segment that contains at least one NULL,
		 * which min/max cannot disprove (a partially-NULL column has non-NULL
		 * min/max), so always keep.
		 */
		return true;
	}

	if (key->sk_flags & SK_SEARCHNOTNULL)
	{
		/* IS NOT NULL cannot match an all-NULL column */
		return !isnull;
	}

	Datum cmp;
	bool keep = true;

	switch (key->strategy)
	{
		case BTLessStrategyNumber:
		case BTLessEqualStrategyNumber:
			/* col < c / col <= c: keep if min <= c (some row could be smaller) */
			cmp = FunctionCall2Coll((FmgrInfo *) &column->cmp_finfo, InvalidOid, minval, key->arg);
			keep = DatumGetInt32(cmp) <= 0;
			break;

		case BTEqualStrategyNumber:
			/* col = c: keep if min <= c <= max */
			cmp = FunctionCall2Coll((FmgrInfo *) &column->cmp_finfo, InvalidOid, minval, key->arg);
			if (DatumGetInt32(cmp) > 0)
			{
				keep = false;
				break;
			}
			cmp = FunctionCall2Coll((FmgrInfo *) &column->cmp_finfo, InvalidOid, maxval, key->arg);
			keep = DatumGetInt32(cmp) >= 0;
			break;

		case BTGreaterEqualStrategyNumber:
		case BTGreaterStrategyNumber:
			/* col >= c / col > c: keep if max >= c */
			cmp = FunctionCall2Coll((FmgrInfo *) &column->cmp_finfo, InvalidOid, maxval, key->arg);
			keep = DatumGetInt32(cmp) >= 0;
			break;

		default:
			/* Unknown strategy: be conservative and keep the segment */
			keep = true;
			break;
	}

	return keep;
}

/*
 * Evaluate all scankeys against a batch, producing a bitmap of matching
 * entries (bit i set = entry i may contain matching rows).
 */
static void
zonemap_filter_batch(ZonemapScanState *zmstate)
{
	ZonemapInfo *info = zmstate->info;
	const uint32 n = zmstate->nentries;
	ZonemapBatchLayout layout;

	zonemap_batch_layout(info, n, &layout);

	/* Start with all entries matching */
	for (uint32 w = 0; w < zmstate->nwords; w++)
	{
		zmstate->result[w] = ~0ULL;
	}

	zmstate->entries_evaluated += n;

	/* Clear bits beyond n in the last word */
	if (n % 64)
	{
		zmstate->result[n / 64] = ~0ULL >> (64 - n % 64);
	}

	for (int k = 0; k < zmstate->nkeys; k++)
	{
		ZonemapScanKey *key = &zmstate->keys[k];

		if (key->colno < 0 || key->colno >= info->ncolumns)
		{
			continue;
		}

		const ZonemapColumn *column = &info->columns[key->colno];

		if (key->pred_min != NULL || key->pred_max != NULL)
		{
			/* Vectorized path */
			const uint8 *nullmap = (const uint8 *) (zmstate->batch + layout.null_off[key->colno]);
			const char *minarr = zmstate->batch + layout.min_off[key->colno];
			const char *maxarr = zmstate->batch + layout.max_off[key->colno];

			/*
			 * Columns with NULL values store (-inf, +inf), which passes any
			 * range predicate, so no validity bitmap handling is needed here.
			 */
			(void) nullmap;

			const void *buffers[2] = { NULL, NULL };
			ArrowArray arr = {
				.length = n,
				.null_count = 0,
				.n_buffers = 2,
				.buffers = buffers,
			};

			if (key->pred_min != NULL)
			{
				buffers[1] = (const void *) minarr;
				key->pred_min(&arr, key->arg, zmstate->result);
			}

			if (key->pred_max != NULL)
			{
				buffers[1] = (const void *) maxarr;
				key->pred_max(&arr, key->arg, zmstate->result);
			}
		}
		else
		{
			/* Scalar fallback: evaluate entry by entry */
			const uint8 *nullmap = (const uint8 *) (zmstate->batch + layout.null_off[key->colno]);
			const char *minarr = zmstate->batch + layout.min_off[key->colno];
			const char *maxarr = zmstate->batch + layout.max_off[key->colno];

			for (uint32 i = 0; i < n; i++)
			{
				if ((zmstate->result[i / 64] & (1ULL << (i % 64))) == 0)
				{
					continue;
				}

				bool isnull = (nullmap[i / 8] & (1 << (i % 8))) != 0;
				Datum minval =
					zonemap_load_value(minarr + i * column->typlen, column->typid, column->typlen);
				Datum maxval =
					zonemap_load_value(maxarr + i * column->typlen, column->typid, column->typlen);

				if (!zonemap_qualify_range_scalar(column, key, minval, maxval, isnull))
				{
					zmstate->result[i / 64] &= ~(1ULL << (i % 64));
				}
			}
		}
	}
}

static IndexScanDesc
zonemap_beginscan(Relation rel, int nkeys, int norderbys)
{
	IndexScanDesc scan = (IndexScanDesc) palloc0(sizeof(IndexScanDescData));

	scan->indexRelation = rel;
	scan->heapRelation = NULL;
	scan->xs_snapshot = GetLatestSnapshot();
	scan->numberOfKeys = nkeys;
	scan->numberOfOrderBys = norderbys;

	ZonemapScanState *zmstate = palloc0(sizeof(ZonemapScanState));
	zmstate->info = zonemap_info_open(rel);
	zmstate->nkeys = 0;
	zmstate->keys = NULL;
	zmstate->nwords = (zmstate->info->batch_capacity + 63) / 64;
	zmstate->result = palloc(zmstate->nwords * sizeof(uint64));

	ZonemapBatchLayout layout;
	zonemap_batch_layout(zmstate->info, zmstate->info->batch_capacity, &layout);
	zmstate->batch = palloc(layout.total_size);

	zmstate->cur_blk = ZONEMAP_FIRST_DATA_BLKNO;
	zmstate->have_batch = false;

	scan->opaque = zmstate;
	return scan;
}

static void
zonemap_rescan(IndexScanDesc scan, ScanKey scankey, int nscankeys, ScanKey orderbys, int norderbys)
{
	ZonemapScanState *zmstate = scan->opaque;

	if (nscankeys > 0)
	{
		if (zmstate->keys)
		{
			pfree(zmstate->keys);
		}

		zmstate->keys = palloc(nscankeys * sizeof(ZonemapScanKey));
		zmstate->nkeys = nscankeys;
		zmstate->all_vector = true;

		for (int i = 0; i < nscankeys; i++)
		{
			zonemap_prepare_scankey(zmstate->info, &zmstate->keys[i], &scankey[i]);
			if (zmstate->keys[i].pred_min == NULL && zmstate->keys[i].pred_max == NULL)
			{
				zmstate->all_vector = false;
			}
		}
	}

	/* Restart the scan from the first entry */
	zmstate->cur_blk = ZONEMAP_FIRST_DATA_BLKNO;
	zmstate->have_batch = false;
}

/*
 * Return the next entry whose (min, max) ranges overlap the scan keys. The
 * entry's TID is returned in scan->xs_heaptid: for segments, the encoded
 * compressed TID (tuple index 1) that the Hypercore TAM unwraps into the
 * whole batch; for rowstore rows, the regular row TID.
 *
 * The zonemap only guarantees overlap, so the executor must recheck the qual
 * on every returned row.
 */
static bool
zonemap_gettuple(IndexScanDesc scan, ScanDirection dir)
{
	ZonemapScanState *zmstate = scan->opaque;
	Relation index_rel = scan->indexRelation;
	BlockNumber nblocks = RelationGetNumberOfBlocks(index_rel);

	for (;;)
	{
		if (!zmstate->have_batch)
		{
			if (zmstate->cur_blk >= nblocks)
			{
				return false;
			}

			zonemap_read_batch_page(index_rel, zmstate->cur_blk, zmstate->batch);
			zmstate->nentries = ((ZonemapBatchHeader *) zmstate->batch)->nentries;

			if (zmstate->nentries > 0)
			{
				zonemap_filter_batch(zmstate);
			}

			zmstate->cur_idx = 0;
			zmstate->have_batch = true;
		}

		/* Find the next matching entry in the result bitmap */
		while (zmstate->cur_idx < zmstate->nentries)
		{
			uint32 word_idx = zmstate->cur_idx / 64;
			uint64 word = zmstate->result[word_idx] & (~0ULL << (zmstate->cur_idx % 64));

			if (word != 0)
			{
				uint32 idx = word_idx * 64 + pg_rightmost_one_pos64(word);
				ZonemapBatchLayout layout;

				zonemap_batch_layout(zmstate->info, zmstate->nentries, &layout);

				ItemPointerData *tids = (ItemPointerData *) (zmstate->batch + layout.tid_off);

				scan->xs_heaptid = tids[idx];
				scan->xs_recheck = true;
				zmstate->cur_idx = idx + 1;
				zmstate->entries_matched++;
				return true;
			}

			zmstate->cur_idx = (word_idx + 1) * 64;
		}

		/* Move to the next page */
		zmstate->cur_blk++;
		zmstate->have_batch = false;
	}
}

static void
zonemap_endscan(IndexScanDesc scan)
{
	ZonemapScanState *zmstate = scan->opaque;

	if (zmstate->keys)
	{
		pfree(zmstate->keys);
	}
	pfree(zmstate->result);
	pfree(zmstate->batch);
	zonemap_info_close(zmstate->info);
	pfree(zmstate);
}

/* ------------------------------------------------------------------------
 * Insert
 * ------------------------------------------------------------------------
 */

/*
 * Called when a row is inserted into the chunk's rowstore. Append a row
 * entry to the zonemap.
 */
static bool
zonemap_insert(Relation rel, Datum *values, bool *isnull, ItemPointer ht_ctid, Relation heapRel,
			   IndexUniqueCheck checkUnique, bool indexUnchanged, IndexInfo *indexInfo)
{
	/*
	 * A row of a segment that direct compression added (see
	 * direct_compress.c). The segment's entry goes in with its first row,
	 * which has the TID that segment entries have, and the other rows need
	 * no entries.
	 */
	if (is_compressed_tid(ht_ctid))
	{
		ItemPointerData ctid;

		if (hypercore_tid_decode(&ctid, ht_ctid) != MinTupleIndex)
		{
			return false;
		}
	}

	ZonemapInfo *info = zonemap_info_open(rel);
	ZonemapMetapage meta;

	if (!zonemap_read_metapage(rel, &meta))
	{
		zonemap_init_metapage(rel, info->ncolumns, info->batch_capacity);
	}

	ZonemapBatchLayout layout;
	zonemap_batch_layout(info, info->batch_capacity, &layout);
	char *batch = palloc0(layout.total_size);

	BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
	BlockNumber target_blk = nblocks > ZONEMAP_FIRST_DATA_BLKNO ? nblocks - 1 : InvalidBlockNumber;

	Datum minvals[ZONEMAP_MAX_COLUMNS];
	Datum maxvals[ZONEMAP_MAX_COLUMNS];
	bool nulls[ZONEMAP_MAX_COLUMNS] = { false };
	uint16 flags = 0;
	uint32 count = 1;
	TupleTableSlot *segslot = NULL;

	if (is_compressed_tid(ht_ctid))
	{
		/* The first row of a directly compressed segment */
		segslot = table_slot_create(heapRel, NULL);

		if (!table_tuple_fetch_row_version(heapRel, ht_ctid, SnapshotAny, segslot))
		{
			elog(ERROR, "compressed segment for zonemap entry not found");
		}

		TupleTableSlot *cslot = arrow_slot_get_compressed_slot(segslot, NULL);
		bool count_isnull;
		Datum count_datum = slot_getattr(cslot, info->count_attno, &count_isnull);

		count = count_isnull ? 0 : DatumGetInt32(count_datum);
		flags = ZONEMAP_ENTRY_FLAG_SEGMENT;

		for (int i = 0; i < info->ncolumns; i++)
		{
			arrow_slot_get_column_minmax(segslot,
										 info->columns[i].attno,
										 InvalidOid,
										 &minvals[i],
										 &maxvals[i],
										 &nulls[i]);
		}
	}
	else
	{
		for (int i = 0; i < info->ncolumns; i++)
		{
			minvals[i] = maxvals[i] = values[i];
			nulls[i] = isnull[i];
		}
	}

	if (target_blk != InvalidBlockNumber)
	{
		zonemap_read_batch_page(rel, target_blk, batch);
	}
	else
	{
		zonemap_batch_init(batch);
	}

	if (!zonemap_batch_append(info,
							  batch,
							  info->batch_capacity,
							  flags,
							  count,
							  ht_ctid,
							  minvals,
							  maxvals,
							  nulls))
	{
		/* Last batch full: start a new page */
		zonemap_batch_init(batch);
		if (!zonemap_batch_append(info,
								  batch,
								  info->batch_capacity,
								  flags,
								  count,
								  ht_ctid,
								  minvals,
								  maxvals,
								  nulls))
		{
			elog(ERROR, "failed to append zonemap entry to empty batch");
		}
		target_blk = InvalidBlockNumber;
	}

	uint32 n = ((ZonemapBatchHeader *) batch)->nentries;

	zonemap_batch_layout(info, n, &layout);
	zonemap_write_batch_page(rel, target_blk, batch, layout.total_size);

	meta.total_entries++;
	if (flags & ZONEMAP_ENTRY_FLAG_SEGMENT)
	{
		meta.segment_entries++;
	}
	else
	{
		meta.row_entries++;
	}
	zonemap_write_metapage(rel, &meta);

	if (segslot != NULL)
	{
		ExecDropSingleTupleTableSlot(segslot);
	}

	pfree(batch);
	zonemap_info_close(info);
	return true;
}

/* ------------------------------------------------------------------------
 * Vacuum
 * ------------------------------------------------------------------------
 */

/*
 * Vacuum: mark entries whose TIDs are dead. For v1 we do a full rebuild via
 * REINDEX when entries die (segment entries are recreated from the current
 * data), so here we just report current stats.
 */
static IndexBulkDeleteResult *
zonemap_bulkdelete(IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
				   IndexBulkDeleteCallback callback, void *callback_state)
{
	if (stats == NULL)
	{
		stats = palloc0(sizeof(IndexBulkDeleteResult));
	}

	ZonemapMetapage meta;
	if (zonemap_read_metapage(info->index, &meta))
	{
		stats->num_pages = RelationGetNumberOfBlocks(info->index);
		stats->num_index_tuples = meta.total_entries;
		stats->estimated_count = false;
	}

	return stats;
}

/*
 * Compact the index after vacuuming: rebuild via ambuild (full rebuild is
 * cheap for zonemap). The caller triggers REINDEX when needed.
 */
static IndexBulkDeleteResult *
zonemap_vacuumcleanup(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{
	if (stats == NULL)
	{
		stats = palloc0(sizeof(IndexBulkDeleteResult));
	}

	ZonemapMetapage meta;
	if (zonemap_read_metapage(info->index, &meta))
	{
		stats->num_pages = RelationGetNumberOfBlocks(info->index);
		stats->num_index_tuples = meta.total_entries;
		stats->estimated_count = false;
	}

	return stats;
}

/* ------------------------------------------------------------------------
 * Cost estimate
 * ------------------------------------------------------------------------
 */

static void
zonemap_costestimate(struct PlannerInfo *root, struct IndexPath *path, double loop_count,
					 Cost *indexStartupCost, Cost *indexTotalCost, Selectivity *indexSelectivity,
					 double *indexCorrelation, double *indexPages)
{
	ZonemapMetapage meta;
	Relation index_rel = RelationIdGetRelation(path->indexinfo->indexoid);

	*indexStartupCost = 0;
	*indexCorrelation = 0;

	if (index_rel != NULL && zonemap_read_metapage(index_rel, &meta))
	{
		/*
		 * The index is scanned sequentially: one page read per data page
		 * plus a cheap per-entry evaluation.
		 */
		*indexPages = RelationGetNumberOfBlocks(index_rel);
		*indexTotalCost = (Cost) *indexPages * 1.0 + (Cost) meta.total_entries * cpu_operator_cost;
	}
	else
	{
		*indexPages = 1;
		*indexTotalCost = 100;
	}

	if (index_rel != NULL)
	{
		RelationClose(index_rel);
	}

	/*
	 * Selectivity: the zonemap returns the segments (and rowstore rows)
	 * whose value ranges overlap the quals. The regular clause selectivity
	 * is a reasonable approximation of the fraction of the table covered by
	 * matching segments; the candidate segments are estimated below.
	 */
	List *rinfos = NIL;
	ListCell *lc;

	foreach (lc, path->indexclauses)
	{
		IndexClause *iclause = lfirst_node(IndexClause, lc);
		rinfos = lappend(rinfos, iclause->rinfo);
	}

	*indexSelectivity =
		clauselist_selectivity(root, rinfos, path->path.parent->relid, JOIN_INNER, NULL);

	/*
	 * The scan returns all rows of the candidate segments one at a time
	 * through the TAM's index fetch, which rechecks the quals on them.
	 */
	double num_entries;
	double batch_rows;

	sbtree_estimate_entries(root, path->path.parent, &num_entries, &batch_rows);

	double num_segments = Max(num_entries * *indexSelectivity, 1.0);

	if (batch_rows > 1.0)
	{
		RelOptInfo *rel = path->path.parent;
		RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
		Relation heaprel = table_open(rte->relid, NoLock);
		double num_groups = 0;

		num_segments = hypercore_estimate_segments(root,
												   rel,
												   heaprel,
												   num_entries,
												   batch_rows,
												   &num_groups,
												   rinfos);
		table_close(heaprel, NoLock);
	}

	*indexTotalCost += num_segments * (SBTREE_SEGMENT_COST + batch_rows * SBTREE_ROW_COST);
}

/* ------------------------------------------------------------------------
 * Options and validation
 * ------------------------------------------------------------------------
 */

static bytea *
zonemap_options(Datum reloptions, bool validate)
{
	return NULL;
}

static bool
zonemap_validate(Oid opclassoid)
{
	return true;
}

/* ------------------------------------------------------------------------
 * Handler and registration
 * ------------------------------------------------------------------------
 */

/*
 * Note that, since PG18, the planner calls this handler during planning of
 * ordinary queries whenever it looks up an operator that is part of one of
 * this access method's opfamilies, so it should stay cheap. See the NOTE
 * about the planning cost of the operator classes in
 * sql/pre_install/tam.sql.
 */
Datum
ts_zonemap_handler(PG_FUNCTION_ARGS)
{
	IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

	amroutine->amstrategies = 5;
	amroutine->amsupport = 0;
	amroutine->amoptsprocnum = 0;
	amroutine->amcanorder = false;
	amroutine->amcanorderbyop = false;
	amroutine->amcanbackward = false;
	amroutine->amcanunique = false;
	amroutine->amcanmulticol = true;
	amroutine->amoptionalkey = true;
	amroutine->amsearcharray = false;
	amroutine->amsearchnulls = true;
	amroutine->amstorage = true;
	amroutine->ampredlocks = false;
	amroutine->amcanparallel = false;
	amroutine->amcaninclude = false;
	amroutine->amusemaintenanceworkmem = false;
	amroutine->amparallelvacuumoptions = 0;
	amroutine->amkeytype = InvalidOid;

	amroutine->ambuild = zonemap_build;
	amroutine->ambuildempty = zonemap_buildempty;
	amroutine->ambuildphasename = NULL;
	amroutine->aminsert = zonemap_insert;
	amroutine->ambulkdelete = zonemap_bulkdelete;
	amroutine->amvacuumcleanup = zonemap_vacuumcleanup;
	amroutine->amcanreturn = NULL;
	amroutine->amcostestimate = zonemap_costestimate;
	amroutine->amoptions = zonemap_options;
	amroutine->amproperty = NULL;
	amroutine->amvalidate = zonemap_validate;
	amroutine->amadjustmembers = NULL;
	amroutine->ambeginscan = zonemap_beginscan;
	amroutine->amrescan = zonemap_rescan;
	amroutine->amgettuple = zonemap_gettuple;
	amroutine->amgetbitmap = NULL;
	amroutine->amendscan = zonemap_endscan;
	amroutine->ammarkpos = NULL;
	amroutine->amrestrpos = NULL;
	amroutine->amestimateparallelscan = NULL;
	amroutine->aminitparallelscan = NULL;
	amroutine->amparallelrescan = NULL;

	PG_RETURN_POINTER(amroutine);
}

/*
 * Check whether an AM oid is the zonemap index access method. The oid is
 * looked up once and cached.
 */
/*
 * Estimate the cost of scanning a zonemap index's entries: one page read per
 * data page plus a cheap per-entry evaluation. Used by ArrowIndexScan for
 * path costing.
 */
Cost
ts_zonemap_estimate_scan_cost(Oid indexoid)
{
	ZonemapMetapage meta;
	Relation index_rel = RelationIdGetRelation(indexoid);
	Cost cost = 100;

	if (index_rel == NULL)
	{
		return cost;
	}

	if (zonemap_read_metapage(index_rel, &meta))
	{
		cost = (Cost) RelationGetNumberOfBlocks(index_rel) * 1.0 +
			   (Cost) meta.total_entries * cpu_operator_cost;
	}

	RelationClose(index_rel);
	return cost;
}

/*
 * Fetch pruning statistics for a scan: entries evaluated and entries matched
 * (returned as candidates). The number of pruned entries is the difference.
 */
void
ts_zonemap_scan_prune_stats(IndexScanDesc scan, uint64 *evaluated, uint64 *matched)
{
	ZonemapScanState *zmstate = scan->opaque;

	if (zmstate == NULL)
	{
		*evaluated = *matched = 0;
		return;
	}

	*evaluated = zmstate->entries_evaluated;
	*matched = zmstate->entries_matched;
}

bool
ts_is_zonemap_am(Oid amoid)
{
	static Oid zonemap_amoid = InvalidOid;

	if (!OidIsValid(zonemap_amoid))
	{
		zonemap_amoid = get_index_am_oid("zonemap", true);
	}

	if (!OidIsValid(amoid) || !OidIsValid(zonemap_amoid))
	{
		return false;
	}

	return amoid == zonemap_amoid;
}

void
_zonemap_init(void)
{
}
