/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/attnum.h>
#include <access/htup_details.h>
#include <access/sdir.h>
#include <access/tupdesc.h>
#include <catalog/index.h>
#include <catalog/pg_attribute.h>
#include <executor/tuptable.h>
#include <nodes/bitmapset.h>
#include <storage/block.h>
#include <storage/itemptr.h>
#include <storage/off.h>
#include <utils/builtins.h>
#include <utils/hsearch.h>
#include <utils/memutils.h>
#include <utils/palloc.h>

#include "arrow_cache.h"
#include "compression/arrow_c_data_interface.h"
#include "debug_assert.h"
#include "nodes/columnar_scan/compressed_batch.h"

#include <limits.h>

/*
 * An Arrow tuple slot is a meta-slot representing a relation that stores
 * rows both non-compressed and in compressed segments of columnar data.
 *
 * The Arrow tuple slot gives an abstraction for vectorized data in arrow
 * format (in case of compressed reads), where value-by-value reads of a
 * compressed segment read from the same segment until it is completely
 * consumed. Thus, a column of a segment is decompressed on the first read,
 * while subsequent reads of values in the same segment just increment the
 * index into the decompressed arrow array.
 *
 * Since an Arrow slot contains a reference to the whole decompressed arrow
 * array, it is possible to consume all the Arrow slot's values (rows) in one
 * vectorized read.
 *
 * The slot itself does not know where a segment is stored. A storage backend
 * (ArrowSlotStorageOps) provides the segment's compressed columns, segmentby
 * values, metadata and transaction information, while the slot holds the
 * decompressed arrays and steps through the rows. Non-compressed rows are
 * stored as heap tuples in the slot's non-compressed child slot, whatever
 * the backend.
 */

typedef struct ArrowTupleTableSlot ArrowTupleTableSlot;

/*
 * Storage backend of an arrow slot: where the compressed segment that the
 * slot holds comes from. The callbacks are called at most once per segment
 * and column, not per row.
 */
typedef struct ArrowSlotStorageOps
{
	/* Set up and free the backend's state in the slot */
	void (*init)(ArrowTupleTableSlot *aslot);
	void (*release)(ArrowTupleTableSlot *aslot);

	/* Forget the segment that the slot holds */
	void (*clear)(ArrowTupleTableSlot *aslot);

	/* Value of a segmentby column, which is the same for all rows */
	Datum (*segmentby_value)(ArrowTupleTableSlot *aslot, int16 attoff, bool *isnull);

	/*
	 * Compressed data of a non-segmentby column, as a plain (not external)
	 * varlena, or NULL if the column has no data in the segment. A copy that
	 * the backend makes is allocated in mcxt and "copied" is set; temporary
	 * allocations go in tmpcxt.
	 */
	Datum (*compressed_value)(ArrowTupleTableSlot *aslot, int16 attoff, MemoryContext mcxt,
							  MemoryContext tmpcxt, bool *isnull, bool *copied);

	/*
	 * Read a byte range of the compressed data of a non-segmentby column
	 * without reading the rest. Optional. The size is that of the plain
	 * varlena that compressed_value() returns, or zero if the backend cannot
	 * read ranges of the value, and offsets are counted from its varlena
	 * header.
	 */
	uint32 (*compressed_value_size)(ArrowTupleTableSlot *aslot, int16 attoff);
	bool (*compressed_value_read)(ArrowTupleTableSlot *aslot, int16 attoff, uint32 offset,
								  uint32 len, char *dst);

	/*
	 * Min and max of a column from the segment's metadata, with the column's
	 * collation. Return false if the column has no such metadata.
	 */
	bool (*column_minmax)(ArrowTupleTableSlot *aslot, AttrNumber attno, Datum *minval,
						  Datum *maxval, bool *isnull);

	/* Bloom filter of a column, or false if the segment has none */
	bool (*column_bloom)(ArrowTupleTableSlot *aslot, AttrNumber attno, Datum *bloom);

	/* Transaction information of the segment */
	Datum (*getsysattr)(ArrowTupleTableSlot *aslot, int attnum, bool *isnull);
	bool (*is_current_xact_tuple)(ArrowTupleTableSlot *aslot);
	void (*copy_visibility)(ArrowTupleTableSlot *aslot, HeapTuple tuple);

	/* Make the segment independent of buffers and other storage */
	void (*materialize)(ArrowTupleTableSlot *aslot);

	/* Make dst hold the segment that src holds */
	void (*copy_segment)(ArrowTupleTableSlot *dst, ArrowTupleTableSlot *src);

	/*
	 * Bitmap of the rows of the segment that are visible, one bit per row
	 * as in an Arrow validity bitmap, or NULL if all rows are. The bitmap
	 * must stay valid while the slot holds the segment.
	 *
	 * The slot starts the segment's qual result from the bitmap, so
	 * vectorized filters and aggregation leave hidden rows out. A scan that
	 * steps through the rows one at a time must skip them itself.
	 */
	const uint64 *(*visible_rows)(ArrowTupleTableSlot *aslot);
} ArrowSlotStorageOps;
/*
 * Reader of a column of the slot's compressed tuple. A reader of a
 * fixed-width by-value column reads the value and validity buffers of the
 * column's array in the slot's pinned cache entry, and a reader of a
 * segmentby column returns the column's value for every row. The reader can
 * read the first "nrows" rows, which for an array are the rows that were
 * decoded when it was set up. Zero rows means that it is not set up.
 */
typedef struct ArrowAttrReader
{
	const uint64 *validity;
	const char *values;
	Datum constvalue;
	uint32 nrows;
	int16 typlen; /* Zero for a segmentby column */
	bool constisnull;
} ArrowAttrReader;

typedef struct ArrowTupleTableSlot
{
	VirtualTupleTableSlot base;
	/* non-compressed slot: holds the slot's non-compressed tuple */
	TupleTableSlot *noncompressed_slot;
	uint32 tuple_index; /* Index of this particular tuple in the compressed
						 * segment. Note that the first value has index
						 * 1. If the index is 0 the slot holds a
						 * non-compressed tuple. */
	uint32 total_row_count;

	/* Storage backend of compressed segments, and its state */
	const ArrowSlotStorageOps *storage_ops;
	void *storage;

	/*
	 * The compressed segment that the slot holds: a key that identifies it
	 * in the arrow cache, and the layout of the TIDs of its rows. Row i
	 * (0-based) has the TID (tid_block + (i >> tid_row_bits), (i & mask) + 1)
	 * with a mask of the low tid_row_bits bits.
	 */
	uint64 segment_key;
	BlockNumber tid_block;
	uint8 tid_row_bits;
	bool segment_stored; /* The backend holds a segment for the slot */

	ArrowColumnCache arrow_cache;			  /* The slot's own cache */
	ArrowColumnCache *acache;				  /* The cache in use: own or shared */
	ArrowColumnCacheEntry *arrow_cache_entry; /* Pinned entry of the current tuple */
	bool *referenced_attrs;
	int16 *referenced_attoffs; /* Offsets of referenced attributes, ascending */
	int16 num_referenced_attoffs;
	bool *segmentby_attrs;	/* Set by the storage backend */
	bool *valid_attrs;		/* Per-column validity up to "tts_nvalid" */
	bool valid_attrs_set;	/* Some entry of valid_attrs is set */
	Bitmapset *index_attrs; /* Columns in index during index scan */
	bool index_is_segment;	/* Index entries reference whole segments (e.g., zonemap) */

	/* Per-segment data. The following data is allocated on the per-segment
	 * memory context which is reset for every new segment stored and
	 * processed in the slot. */
	MemoryContext per_segment_mcxt;

	/*
	 * Bitmap with the result of qual filtering over the segment's rows, or
	 * NULL if no row is filtered. Rows that are not visible (visible_rows)
	 * never pass, so the result starts as the visibility bitmap.
	 */
	const uint64 *arrow_qual_result;
	const uint64 *visible_rows; /* From the storage backend, or NULL */

	/*
	 * Per-column values for vector aggs, allocated lazily on first use and
	 * freed when the slot is freed. One CompressedColumnValues per column,
	 * so multiple columns can be read without overwriting each other.
	 */
	struct CompressedColumnValues *ccvalues;

	/*
	 * Cached HypercoreInfo for the relation being scanned, resolved lazily
	 * from tts_tableOid. The pointer is stable for the duration of a scan
	 * (the scan holds the relcache entry open and no DDL can happen).
	 */
	struct HypercoreInfo *hcinfo;

	/*
	 * Per-column readers of the pinned cache entry, set up on the first read
	 * of a column in a segment and reset when the slot releases the
	 * entry. They let a scan read rows of a segment without looking up the
	 * cache for every row.
	 */
	ArrowAttrReader *readers;
	bool readers_set; /* Some reader is set up */

	/*
	 * A slot that reads the segments of a relation in a single pass, such as
	 * the slot of a sequential scan, never comes back to a segment that it
	 * has left, so it decompresses into a segment of its own instead of the
	 * cache, and frees the arrays when it moves on to the next segment.
	 */
	bool single_pass;
	struct ArrowColumnCacheEntry *segment; /* Arrays of the current segment */

	/* Rows read one at a time from the segment with this key, see
	 * arrow_slot_point_read() */
	uint64 point_read_key;
	int point_read_count;
} ArrowTupleTableSlot;

struct HypercoreInfo;
struct ColumnCompressionSettings;

extern const TupleTableSlotOps TTSOpsArrowTuple;

/* Storage backend of the Hypercore TAM: a heap and a compressed heap */
extern const ArrowSlotStorageOps ArrowSlotHeapPairStorage;

extern void arrow_column_minmax(const ArrowArray *arr, Oid typid, Oid collation, Datum *minval,
								Datum *maxval, bool *allnull);
extern void arrow_slot_get_column_minmax(TupleTableSlot *slot, AttrNumber attno, Oid collation,
										 Datum *minval, Datum *maxval, bool *isnull);
extern bool arrow_slot_get_column_bloom(TupleTableSlot *slot, AttrNumber attno, Datum *bloom);
extern bool arrow_slot_column_has_nulls(TupleTableSlot *slot, AttrNumber attno);
extern void arrow_slot_store_segment_summary(TupleTableSlot *slot, bool max);
extern const struct ColumnCompressionSettings *arrow_slot_get_column_settings(TupleTableSlot *slot,
																			  AttrNumber attno);

/* Interface of storage backends */
extern void arrow_slot_set_storage(TupleTableSlot *slot, const ArrowSlotStorageOps *ops);
extern TupleTableSlot *arrow_slot_store_noncompressed(TupleTableSlot *slot);
extern TupleTableSlot *arrow_slot_store_segment(TupleTableSlot *slot, uint64 segment_key,
												BlockNumber tid_block, uint8 tid_row_bits,
												uint32 nrows, uint32 tuple_index);

/* Interface of the heap-pair storage backend */
extern TupleTableSlot *ExecStoreArrowTuple(TupleTableSlot *slot, uint32 tuple_index);
extern void arrow_slot_set_arrow_cache(TupleTableSlot *slot, ArrowColumnCache *acache);
extern bool arrow_slot_exec_segmentby_qual(TupleTableSlot *slot, ExprState *qual,
										   ExprContext *econtext);
extern void arrow_slot_set_single_pass(TupleTableSlot *slot, bool single_pass);

#define TTS_IS_ARROWTUPLE(slot) ((slot)->tts_ops == &TTSOpsArrowTuple)

/*
 * The encoded Hypercore TID can address a specific value in a compressed tuple by
 * adding an extra "tuple index" to the TID, which is the index into the array of values
 * in the compressed tuple. The new encoding consists of the block number (CBLOCK) and offset
 * number (COFFSET) of the TID for the compressed row as block number and the
 * tuple_index (TINDEX) as offset number. In addition, we have a compressed
 * flag (F) that is set for compressed TIDs.
 *
 *          32                 6        10      bits
 * +----------------------+ +---------+---------+
 * |       CBLOCK         | | PADDING | COFFSET |   TID for compressed row
 * +---+--------+---------+ +---------+---------+
 * | F | CBLOCK | COFFSET | | PADDING | TINDEX  |   Encoded TID
 * +---+--------+---------+ +---------+---------+
 *   1     21       10         6        10      bits
 *
 * As a consequence, we only have 21 bits for storing the block number in the
 * compressed relation, which means that we have to ensure that we do not
 * exceed this limit when adding new blocks to it.
 */

#define InvalidTupleIndex 0
#define MinTupleIndex 1
#define MaxTupleIndex PG_UINT32_MAX

#define BLOCKID_BITS (CHAR_BIT * sizeof(BlockIdData))
#define COMPRESSED_FLAG (1UL << (BLOCKID_BITS - 1))
#define MaxCompressedBlockNumber ((BlockNumber) (COMPRESSED_FLAG - 1))
#define OFFSET_BITS (10U)
#define OFFSET_LIMIT ((uint64) 1UL << OFFSET_BITS)
#define OFFSET_MASK (OFFSET_LIMIT - 1)

/*
 * Inline replacement for ItemPointerEquals(), which is a function call, for
 * comparisons on the per-row fetch path.
 */
static inline bool
tid_equals(const ItemPointerData *a, const ItemPointerData *b)
{
	return a->ip_posid == b->ip_posid && a->ip_blkid.bi_lo == b->ip_blkid.bi_lo &&
		   a->ip_blkid.bi_hi == b->ip_blkid.bi_hi;
}

static inline void
hypercore_tid_encode(ItemPointerData *out_tid, const ItemPointerData *in_tid, uint16 tuple_index)
{
	const BlockNumber block = ItemPointerGetBlockNumber(in_tid);
	const OffsetNumber offset = ItemPointerGetOffsetNumber(in_tid);
	const uint64 encoded_tid = ((uint64) block << OFFSET_BITS) | (uint16) offset;

	Assert(offset < OFFSET_LIMIT);
	Assert(tuple_index != InvalidTupleIndex);

	/* Ensure that we are not using the compressed flag in the encoded tid and
	 * that the most significant bits of the block number was not truncated
	 * from the shifting. If that happens, we have a block number that is too
	 * large for the encoding. */
	Ensure((COMPRESSED_FLAG | encoded_tid) != encoded_tid && (encoded_tid >> OFFSET_BITS) == block,
		   "block number too large");

	ItemPointerSet(out_tid, COMPRESSED_FLAG | encoded_tid, tuple_index);
}

static inline uint16
hypercore_tid_decode(ItemPointerData *out_tid, const ItemPointerData *in_tid)
{
	const uint64 encoded_tid = ~COMPRESSED_FLAG & ItemPointerGetBlockNumber(in_tid);
	const uint16 tuple_index = ItemPointerGetOffsetNumber(in_tid);

	BlockNumber block = (BlockNumber) (encoded_tid >> OFFSET_BITS);
	OffsetNumber offset = (OffsetNumber) (encoded_tid & OFFSET_MASK);

	ItemPointerSet(out_tid, block, offset);

	Assert(tuple_index != InvalidTupleIndex);
	return tuple_index;
}

static inline void
hypercore_tid_set_tuple_index(ItemPointerData *tid, uint32 tuple_index)
{
	/* Assert that we do not overflow the increment: we only have 10 bits for the tuple index */
	Assert(tuple_index < 1024);
	ItemPointerSetOffsetNumber(tid, tuple_index);
}

static inline void
hypercore_tid_increment(ItemPointerData *tid, uint16 increment)
{
	/* Assert that we do not overflow the increment: we only have 10 bits for the tuple index */
	hypercore_tid_set_tuple_index(tid, ItemPointerGetOffsetNumber(tid) + increment);
}

static inline bool
is_compressed_tid(const ItemPointerData *itemptr)
{
	return (ItemPointerGetBlockNumber(itemptr) & COMPRESSED_FLAG) != 0;
}

extern TupleTableSlot *arrow_slot_get_compressed_slot(TupleTableSlot *slot,
													  const TupleDesc tupdesc);

static inline TupleTableSlot *
arrow_slot_get_noncompressed_slot(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	Assert(aslot->noncompressed_slot);

	return aslot->noncompressed_slot;
}

static inline uint32
arrow_slot_total_row_count(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	Assert(aslot->total_row_count > 0);

	return aslot->total_row_count;
}

static inline bool
arrow_slot_is_compressed(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;
	Assert(TTS_IS_ARROWTUPLE(slot));
	return aslot->tuple_index != InvalidTupleIndex;
}

/*
 * Get the row index into the compressed tuple.
 *
 * The index is 1-based (starts at 1).
 * InvalidTupleindex means this is not a compressed tuple.
 */
static inline uint32
arrow_slot_row_index(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;
	Assert(TTS_IS_ARROWTUPLE(slot));
	return aslot->tuple_index;
}

/*
 * Get the current offset into the arrow array.
 *
 * The offset is 0-based. Returns 0 also for a non-compressed tuple.
 */
static inline uint32
arrow_slot_arrow_offset(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;
	Assert(TTS_IS_ARROWTUPLE(slot));
	return aslot->tuple_index == InvalidTupleIndex ? 0 : aslot->tuple_index - 1;
}

static inline void
arrow_slot_mark_consumed(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	aslot->tuple_index = aslot->total_row_count + 1;
}

static inline bool
arrow_slot_is_consumed(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));

	return TTS_EMPTY(slot) || aslot->tuple_index > aslot->total_row_count;
}

static inline bool
arrow_slot_is_first(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));

	return aslot->tuple_index == InvalidTupleIndex || aslot->tuple_index == 1;
}

static inline bool
arrow_slot_is_last(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));

	return aslot->tuple_index == InvalidTupleIndex || aslot->tuple_index == aslot->total_row_count;
}

/*
 * Set the result of qual filtering over the slot's segment. The result must
 * not pass rows that are not visible: start from arrow_slot_get_qual_result()
 * or AND arrow_slot_visible_rows() into it. Setting NULL resets the result to
 * the visible rows.
 */
static inline void
arrow_slot_set_qual_result(TupleTableSlot *slot, const uint64 *qual_result)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	aslot->arrow_qual_result = qual_result != NULL ? qual_result : aslot->visible_rows;
}

/*
 * Bitmap of the visible rows of the slot's segment, or NULL if all rows are
 * visible.
 */
static inline const uint64 *
arrow_slot_visible_rows(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	return aslot->visible_rows;
}

static inline const uint64 *
arrow_slot_get_qual_result(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	return aslot->arrow_qual_result;
}

/*
 * Get the TID of row "row" (0-based) of a segment with the given TID layout
 * (see ArrowTupleTableSlot).
 */
static pg_attribute_always_inline void
arrow_segment_row_tid(BlockNumber tid_block, uint8 tid_row_bits, uint32 row, ItemPointer tid)
{
	const uint32 mask = (UINT32_C(1) << tid_row_bits) - 1;

	Assert(tid_row_bits > 0 && tid_row_bits <= 16);

	ItemPointerSet(tid, tid_block + (row >> tid_row_bits), (OffsetNumber) ((row & mask) + 1));
}

/*
 * Set the slot's TID to the TID of its current row in the compressed
 * segment, from the segment's TID layout.
 */
static pg_attribute_always_inline void
arrow_slot_set_row_tid(ArrowTupleTableSlot *aslot)
{
	Assert(aslot->tuple_index != InvalidTupleIndex);

	arrow_segment_row_tid(aslot->tid_block,
						  aslot->tid_row_bits,
						  aslot->tuple_index - 1,
						  &aslot->base.base.tts_tid);
}

/*
 * Get the TID of row "row" (0-based) of the segment that the slot holds.
 */
static inline void
arrow_slot_segment_row_tid(const TupleTableSlot *slot, uint32 row, ItemPointer tid)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot) && aslot->segment_stored);
	arrow_segment_row_tid(aslot->tid_block, aslot->tid_row_bits, row, tid);
}

/*
 * Get the key that identifies the segment that the slot holds among the
 * segments of its relation. A segment that replaces a removed one can get
 * its key, but not with the same xmin.
 */
static inline uint64
arrow_slot_segment_key(const TupleTableSlot *slot)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot) && aslot->segment_stored);
	return aslot->segment_key;
}

/*
 * Read the value of a row through a reader. Return false if the reader
 * cannot read the row.
 */
static pg_attribute_always_inline bool
arrow_attr_reader_read(const ArrowAttrReader *reader, uint32 index, Datum *value, bool *isnull)
{
	if (index >= reader->nrows)
	{
		return false;
	}

	switch (reader->typlen)
	{
		case 0:
			*value = reader->constvalue;
			*isnull = reader->constisnull;
			return true;
		case 1:
			*value = CharGetDatum(((const char *) reader->values)[index]);
			break;
		case 2:
			*value = Int16GetDatum(((const int16 *) reader->values)[index]);
			break;
		case 4:
			*value = Int32GetDatum(((const int32 *) reader->values)[index]);
			break;
		default:
			Assert(reader->typlen == 8);
			*value = Int64GetDatum(((const int64 *) reader->values)[index]);
			break;
	}

	*isnull = !arrow_row_is_valid(reader->validity, index);
	return true;
}

/*
 * Set the referenced attributes of the slot's current compressed row
 * through the slot's readers, in attribute order, until an attribute has no
 * reader that can read the row. The attributes that are set become valid, so
 * a following slot_getsomeattrs() for them is only a check of "tts_nvalid",
 * and the rest are set the regular way by getsomeattrs.
 *
 * Unreferenced attributes count as valid, like in getsomeattrs.
 */
static pg_attribute_always_inline void
arrow_slot_set_attrs_from_readers(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	const uint32 index = aslot->tuple_index - 1;
	const int natts = slot->tts_tupleDescriptor->natts;
	int nvalid = natts;

	if (aslot->readers_set && aslot->referenced_attoffs != NULL)
	{
		for (int i = 0; i < aslot->num_referenced_attoffs; i++)
		{
			const int16 attoff = aslot->referenced_attoffs[i];

			if (!arrow_attr_reader_read(&aslot->readers[attoff],
										index,
										&slot->tts_values[attoff],
										&slot->tts_isnull[attoff]))
			{
				nvalid = attoff;
				break;
			}
		}
	}
	else
	{
		nvalid = 0;
	}

	slot->tts_nvalid = nvalid;

	/*
	 * The validity of the attributes after "tts_nvalid" is tracked per
	 * attribute, so reset it unless all attributes are valid.
	 */
	if (nvalid < natts && aslot->valid_attrs_set)
	{
		memset(aslot->valid_attrs, 0, sizeof(bool) * natts);
		aslot->valid_attrs_set = false;
	}
}

/*
 * Increment or decrement an arrow slot to point to a subsequent row.
 *
 * If the slot points to a non-compressed tuple, the change will
 * simply clear the slot.
 *
 * If the slot points to a compressed tuple, an increment or decrement will
 * clear the slot if it reaches the end of the segment or beginning of it,
 * respectively.
 */
static inline TupleTableSlot *
ExecIncrOrDecrArrowTuple(TupleTableSlot *slot, int64 amount)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	Assert(slot != NULL && slot->tts_tupleDescriptor != NULL);

	if (unlikely(!TTS_IS_ARROWTUPLE(slot)))
	{
		elog(ERROR, "trying to store an on-disk arrow tuple into wrong type of slot");
	}

	if (aslot->tuple_index == InvalidTupleIndex)
	{
		ExecClearTuple(slot);
		return slot;
	}

	const int64 tuple_index = (int64) aslot->tuple_index + amount;

	if (tuple_index > aslot->total_row_count || tuple_index < 1)
	{
		ExecClearTuple(slot);
		return slot;
	}

	Assert(tuple_index > 0 && tuple_index <= aslot->total_row_count);
	aslot->tuple_index = (uint32) tuple_index;
	arrow_slot_set_row_tid(aslot);
	slot->tts_flags &= ~TTS_FLAG_EMPTY;
	arrow_slot_set_attrs_from_readers(slot);

	return slot;
}

/*
 * Move a slot that holds a compressed row forward to the next row of its
 * segment, and read the attributes at the given offsets of that row through
 * the slot's readers into the given arrays, without setting them in the
 * slot. This is a projection of the next row that skips materializing it in
 * the slot.
 *
 * Return false, without moving the slot or writing any values, if the slot
 * holds no compressed row, is at the last row of its segment, or a reader of
 * the attributes is not set up or cannot read the next row. The caller then
 * moves to the next row the regular way.
 */
static pg_attribute_always_inline bool
arrow_slot_project_next(TupleTableSlot *slot, const int16 *attoffs, int nattrs, Datum *values,
						bool *isnull)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	/* The 0-based index of the next row is the 1-based index of the current */
	const uint32 index = aslot->tuple_index;

	Assert(TTS_IS_ARROWTUPLE(slot));

	if (!aslot->readers_set || TTS_EMPTY(slot) || aslot->tuple_index == InvalidTupleIndex ||
		aslot->tuple_index >= aslot->total_row_count)
	{
		return false;
	}

	for (int i = 0; i < nattrs; i++)
	{
		if (index >= aslot->readers[attoffs[i]].nrows)
		{
			return false;
		}
	}

	for (int i = 0; i < nattrs; i++)
	{
		PG_USED_FOR_ASSERTS_ONLY bool read =
			arrow_attr_reader_read(&aslot->readers[attoffs[i]], index, &values[i], &isnull[i]);

		Assert(read);
	}

	aslot->tuple_index++;
	arrow_slot_set_row_tid(aslot);
	slot->tts_nvalid = 0;

	if (aslot->valid_attrs_set)
	{
		memset(aslot->valid_attrs, 0, sizeof(bool) * slot->tts_tupleDescriptor->natts);
		aslot->valid_attrs_set = false;
	}

	return true;
}

static inline TupleTableSlot *
ExecIncrArrowTuple(TupleTableSlot *slot, uint32 increment)
{
	return ExecIncrOrDecrArrowTuple(slot, increment);
}

static inline TupleTableSlot *
ExecDecrArrowTuple(TupleTableSlot *slot, uint32 decrement)
{
	return ExecIncrOrDecrArrowTuple(slot, -(int64) decrement);
}

#define ExecStoreNextArrowTuple(slot) ExecIncrArrowTuple(slot, 1)
#define ExecStorePreviousArrowTuple(slot) ExecDecrArrowTuple(slot, 1)

/*
 * Try populating the slot with the next "row" from its stored arrow arrays.
 *
 * Returns false if the slot is empty, does not hold compressed data, or it
 * has reached the last set of values.
 */
static inline bool
arrow_slot_try_getnext(TupleTableSlot *slot, ScanDirection direction)
{
	const ArrowTupleTableSlot *aslot = (const ArrowTupleTableSlot *) slot;

	Assert(TTS_IS_ARROWTUPLE(slot));
	Assert(direction == ForwardScanDirection || direction == BackwardScanDirection);

	/* If empty or not containing a compressed tuple, there is nothing to do */
	if (unlikely(TTS_EMPTY(slot)) || aslot->tuple_index == InvalidTupleIndex ||
		arrow_slot_is_consumed(slot))
	{
		return false;
	}

	if (likely(direction == ForwardScanDirection))
	{
		if (!arrow_slot_is_last(slot))
		{
			ExecStoreNextArrowTuple(slot);
			return true;
		}
	}
	else if (!arrow_slot_is_first(slot))
	{
		Assert(direction == BackwardScanDirection);
		ExecStorePreviousArrowTuple(slot);
		return true;
	}

	return false;
}

static inline MemoryContext
arrow_slot_per_segment_memory_context(TupleTableSlot *slot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;
	Assert(TTS_IS_ARROWTUPLE(slot));

	if (aslot->per_segment_mcxt == NULL)
	{
		aslot->per_segment_mcxt = GenerationContextCreate(slot->tts_mcxt,
														  "Per-segment memory context",
														  0,
														  64 * 1024,
														  64 * 1024);
	}

	return aslot->per_segment_mcxt;
}

extern const ArrowArray *arrow_slot_get_array(TupleTableSlot *slot, AttrNumber attno);

extern bool is_compressed_col(const TupleDesc tupdesc, AttrNumber attno);
extern void arrow_slot_set_referenced_attrs(TupleTableSlot *slot, Bitmapset *attrs);
extern void arrow_slot_set_index_attrs(TupleTableSlot *slot, Bitmapset *attrs);
extern void arrow_slot_set_index_is_segment(TupleTableSlot *slot, bool is_segment);

extern Datum tsl_is_compressed_tid(PG_FUNCTION_ARGS);
