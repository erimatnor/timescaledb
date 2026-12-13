/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include "guc.h"
#include <access/attnum.h>
#include <access/detoast.h>
#include <access/tupdesc.h>
#include <catalog/pg_attribute.h>
#include <nodes/bitmapset.h>
#include <stdint.h>
#include <storage/itemptr.h>
#include <utils/guc.h>
#include <utils/hsearch.h>
#include <utils/memutils.h>
#include <utils/palloc.h>
#include <utils/rel.h>
#include <utils/syscache.h>

#include "arrow_array.h"
#include "arrow_cache.h"
#include "arrow_cache_explain.h"
#include "arrow_tts.h"
#include "compression/compression.h"

#define ARROW_DECOMPRESSION_CACHE_LRU_ENTRIES 100

typedef struct ArrowColumnKey
{
	ItemPointerData ctid; /* Compressed TID for the compressed tuple. */
} ArrowColumnKey;

/*
 * A column of an entry that is being decoded a chunk of rows at a time.
 */
typedef struct ArrowColumnDecoding
{
	ArrowChunkedDecoder *decoder;
	void *compressed; /* Copy of the compressed data that the decoder reads */
} ArrowColumnDecoding;

/*
 * Cache entry for an arrow tuple.
 *
 * We just cache the column data right now. We could potentially cache more
 * data such as the segmentby column and similar, but this does not pose a big
 * problem right now.
 */
typedef struct ArrowColumnCacheEntry
{
	ArrowColumnKey key;
	dlist_node node; /* List link in LRU list. */
	ArrowArray **arrow_arrays;
	int16 *decoded_attoffs; /* Offsets of the arrays that are set */
	int16 num_arrays;		/* Number of entries in arrow_arrays */
	int16 num_decoded;		/* Number of entries in decoded_attoffs */
	int32 pins;				/* Number of users that prevent eviction */

	/*
	 * Memory of the arrays. An entry with a context of its own frees the
	 * arrays by resetting the context.
	 */
	MemoryContext mcxt;
	bool owns_mcxt;

	/*
	 * Columns that are decoded in chunks, allocated on first use. An array
	 * with a decoder has valid values only for the decoded rows.
	 */
	ArrowColumnDecoding *decodings;
} ArrowColumnCacheEntry;

void
arrow_column_cache_init(ArrowColumnCache *acache, MemoryContext mcxt)
{
	/*
	 * Not sure if we need a dedicated memory context for this data since it
	 * will have the same lifetime as tts_mcxt.
	 *
	 * Consider adding an identifier using MemoryContextSetIdentifier for
	 * debug purposes.
	 */
	/*
	 * The decompression context and the hash table are created on first use:
	 * many slots, such as those of uniqueness checks, read at most one
	 * segment, and creating them is a large part of the cost of a slot.
	 */
	acache->mcxt = AllocSetContextCreate(mcxt, "Arrow data", ALLOCSET_START_SMALL_SIZES);
	acache->decompression_mcxt = NULL;
	acache->maxsize_limit = ts_guc_hypercore_arrow_cache_max_entries;
	acache->maxsize = Min(acache->maxsize_limit, ARROW_CACHE_INITIAL_ENTRIES);
	memset(acache->ghosts, 0, sizeof(acache->ghosts));
	acache->htab = NULL;
	acache->arrow_column_cache_lru_count = 0;
	dlist_init(&acache->arrow_column_cache_lru);
	memset(acache->front, 0, sizeof(acache->front));
	acache->refcount = 0;
}

/*
 * Create a cache that slots can share.
 *
 * The cache is allocated in the top transaction context, since its users
 * can have different lifetimes: it lives until the last user detaches, or
 * until the end of the transaction if a user does not detach because of an
 * error.
 */
ArrowColumnCache *
arrow_column_cache_create_shared(void)
{
	ArrowColumnCache *acache =
		MemoryContextAllocZero(TopTransactionContext, sizeof(ArrowColumnCache));

	arrow_column_cache_init(acache, TopTransactionContext);
	acache->refcount = 1;

	return acache;
}

void
arrow_column_cache_ref(ArrowColumnCache *acache)
{
	Assert(acache->refcount > 0);
	acache->refcount++;
}

void
arrow_column_cache_unref(ArrowColumnCache *acache)
{
	Assert(acache->refcount > 0);

	if (--acache->refcount == 0)
	{
#ifdef USE_ASSERT_CHECKING
		dlist_iter iter;

		dlist_foreach(iter, &acache->arrow_column_cache_lru)
		{
			Assert(dlist_container(ArrowColumnCacheEntry, node, iter.cur)->pins == 0);
		}
#endif
		arrow_column_cache_release(acache);
		pfree(acache);
	}
}

void
arrow_column_cache_pin_entry(ArrowColumnCacheEntry *entry)
{
	entry->pins++;
}

void
arrow_column_cache_unpin_entry(ArrowColumnCacheEntry *entry)
{
	Assert(entry->pins > 0);
	entry->pins--;
}

static inline uint32
arrow_cache_front_index(const ItemPointerData *tid)
{
	const uint32 h = (ItemPointerGetBlockNumberNoCheck(tid) * 0x9E3779B1u) ^
					 ItemPointerGetOffsetNumberNoCheck(tid);

	return (h ^ (h >> 16)) % ARROW_CACHE_FRONT_SIZE;
}

static inline uint32
arrow_cache_ghost_index(const ItemPointerData *tid)
{
	return arrow_cache_front_index(tid) % ARROW_CACHE_GHOST_SIZE;
}

void
arrow_column_cache_release(ArrowColumnCache *acache)
{
	/* The hash table and the decompression context are in mcxt */
	MemoryContextDelete(acache->mcxt);
	acache->htab = NULL;
	acache->decompression_mcxt = NULL;
}

static HTAB *
arrow_cache_htab(ArrowColumnCache *acache)
{
	if (acache->htab == NULL)
	{
		HASHCTL ctl = { 0 };

		ctl.keysize = sizeof(ArrowColumnKey);
		ctl.entrysize = sizeof(ArrowColumnCacheEntry);
		ctl.hcxt = acache->mcxt;
		acache->htab =
			hash_create("Arrow column data cache", 32, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	return acache->htab;
}

static MemoryContext
arrow_cache_decompression_mcxt(ArrowColumnCache *acache)
{
	if (acache->decompression_mcxt == NULL)
	{
		acache->decompression_mcxt = AllocSetContextCreate(acache->mcxt,
														   "bulk decompression",
														   /* minContextSize = */ 0,
														   /* initBlockSize = */ 64 * 1024,
														   /* maxBlockSize = */ 64 * 1024);
	}

	return acache->decompression_mcxt;
}

static void
release_decoding(ArrowColumnDecoding *decoding)
{
	if (decoding->decoder != NULL)
	{
		decoding->decoder->release(decoding->decoder);
		pfree(decoding->compressed);
		decoding->decoder = NULL;
		decoding->compressed = NULL;
	}
}

/*
 * Decompress the attribute, at least its first nrows rows.
 *
 * A request for some rows starts a chunked decoder, if the compression
 * algorithm has one, so that a reader of a few rows, such as an index scan,
 * does not decompress the whole segment. Later requests continue decoding
 * from where it stopped. A request for all rows (nrows = UINT32_MAX)
 * decompresses in bulk, or finishes the chunked decoding.
 */
static void
decompress_one_attr(ArrowTupleTableSlot *aslot, ArrowColumnCacheEntry *entry, AttrNumber attno,
					AttrNumber cattno, uint32 nrows)
{
	ArrowColumnCache *acache = aslot->acache;
	const TupleDesc tupdesc = aslot->base.base.tts_tupleDescriptor;
	const TupleDesc PG_USED_FOR_ASSERTS_ONLY compressed_tupdesc =
		aslot->compressed_slot->tts_tupleDescriptor;
	const int16 attoff = AttrNumberGetAttrOffset(attno);

	Assert(!TupleDescAttr(tupdesc, attoff)->attisdropped &&
		   (aslot->referenced_attrs == NULL || aslot->referenced_attrs[attoff]));

	/* Should never try to decompress a dropped attribute */
	Ensure(!TupleDescAttr(tupdesc, attoff)->attisdropped,
		   "cannot decompress dropped column %s",
		   NameStr(TupleDescAttr(compressed_tupdesc, AttrNumberGetAttrOffset(cattno))->attname));

	Assert(namestrcmp(&TupleDescAttr(tupdesc, attoff)->attname,
					  NameStr(TupleDescAttr(compressed_tupdesc, AttrNumberGetAttrOffset(cattno))
								  ->attname)) == 0);

	/* Should not try to decompress something that is not compressed */
	Assert(is_compressed_col(compressed_tupdesc, cattno));

	TS_DEBUG_LOG("name: %s, attno: %d, cattno: %d, referenced: %s",
				 NameStr(TupleDescAttr(tupdesc, attoff)->attname),
				 attno,
				 cattno,
				 (!aslot->referenced_attrs || aslot->referenced_attrs[attoff]) ? "yes" : "no");

	DECOMPRESS_CACHE_STATS_INCREMENT(decompress_calls);

	/*
	 * Only decompress columns that are actually needed, but only if the
	 * node is marked for decompression.
	 *
	 * There are other cases (in particular in ATRewriteTable) where the
	 * decompression columns are not set up at all and in these cases we
	 * should read all columns up to the attribute number.
	 */
	if (entry->arrow_arrays[attoff] == NULL)
	{
		bool isnull;
		Datum value = slot_getattr(aslot->child_slot, cattno, &isnull);

		/* Can this ever be NULL? */
		if (!isnull)
		{
			const Form_pg_attribute attr = TupleDescAttr(tupdesc, attoff);
			ArrowChunkedDecoder *decoder = NULL;
			void *compressed = NULL;

			/*
			 * Compressed data is almost always stored out of line. Fetch it
			 * with the slot's detoaster, which keeps the TOAST index scan
			 * open between segments, instead of starting a new index scan
			 * for every value. The decompression functions reset their
			 * temporary context, so the copy is in the entry's context and
			 * freed once the value is decompressed, or with the context.
			 */
			struct varlena *detoasted = NULL;

			if (VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(value)))
			{
				struct varatt_external toast_pointer;

				/* The slot might have moved on to another relation */
				VARATT_EXTERNAL_GET_POINTER(toast_pointer, DatumGetPointer(value));

				if (aslot->detoaster.toastrel != NULL &&
					RelationGetRelid(aslot->detoaster.toastrel) != toast_pointer.va_toastrelid)
				{
					detoaster_close(&aslot->detoaster);
				}

				/*
				 * The index scan of the TOAST table allocates and frees in
				 * the current context, which can be a bump context.
				 */
				MemoryContext oldmcxt =
					MemoryContextSwitchTo(arrow_cache_decompression_mcxt(acache));
				detoasted = detoaster_detoast_attr_copy((struct varlena *) DatumGetPointer(value),
														&aslot->detoaster,
														entry->mcxt);
				MemoryContextSwitchTo(oldmcxt);
				value = PointerGetDatum(detoasted);
			}

			if (nrows != UINT32_MAX)
			{
				decoder = arrow_chunked_decoder_begin(value,
													  attr->atttypid,
													  attr->attbyval,
													  entry->mcxt,
													  arrow_cache_decompression_mcxt(acache),
													  &compressed);
			}

			if (decoder != NULL)
			{
				if (entry->decodings == NULL)
				{
					entry->decodings =
						MemoryContextAllocZero(entry->mcxt,
											   sizeof(ArrowColumnDecoding) * entry->num_arrays);
				}

				entry->decodings[attoff].decoder = decoder;
				entry->decodings[attoff].compressed = compressed;
				entry->arrow_arrays[attoff] = decoder->array;
			}
			else
			{
				entry->arrow_arrays[attoff] =
					arrow_from_compressed(value,
										  attr->atttypid,
										  attr->attbyval,
										  entry->mcxt,
										  arrow_cache_decompression_mcxt(acache));
			}

			if (entry->arrow_arrays[attoff] != NULL)
			{
				entry->decoded_attoffs[entry->num_decoded++] = attoff;
			}

			/* The chunked decoder reads a copy of its own */
			if (detoasted != NULL && !entry->owns_mcxt)
			{
				pfree(detoasted);
			}

			DECOMPRESS_CACHE_STATS_INCREMENT(decompressions);
		}
	}

	if (entry->decodings != NULL && entry->decodings[attoff].decoder != NULL)
	{
		ArrowColumnDecoding *decoding = &entry->decodings[attoff];

		arrow_chunked_decoder_decode(decoding->decoder, nrows);

		if (arrow_chunked_decoder_done(decoding->decoder))
		{
			release_decoding(decoding);
		}
	}
}

/*
 * Set up a new entry with no arrays.
 */
static void
arrow_cache_init_entry(ArrowColumnCache *acache, ArrowColumnCacheEntry *restrict entry,
					   const TupleDesc tupdesc)
{
	const int natts = tupdesc->natts;

	entry->num_arrays = natts;
	entry->num_decoded = 0;
	entry->pins = 0;
	entry->decodings = NULL;
	entry->mcxt = acache->mcxt;
	entry->owns_mcxt = false;
	entry->arrow_arrays =
		MemoryContextAllocZero(acache->mcxt, (sizeof(ArrowArray *) + sizeof(int16)) * natts);
	entry->decoded_attoffs = (int16 *) &entry->arrow_arrays[natts];
}

/*
 * Free the arrays of an entry, so that the entry can hold the arrays of
 * another segment. Only the arrays that are set are visited, since a query
 * usually reads a few of the columns.
 */
static void
arrow_cache_release_arrays(ArrowColumnCacheEntry *restrict entry)
{
	if (entry->owns_mcxt)
	{
		for (int i = 0; i < entry->num_decoded; ++i)
		{
			entry->arrow_arrays[entry->decoded_attoffs[i]] = NULL;
		}

		entry->num_decoded = 0;
		entry->decodings = NULL;
		MemoryContextReset(entry->mcxt);
		return;
	}

	for (int i = 0; i < entry->num_decoded; ++i)
	{
		const int16 attoff = entry->decoded_attoffs[i];
		ArrowArray *array = entry->arrow_arrays[attoff];

		if (entry->decodings != NULL)
		{
			release_decoding(&entry->decodings[attoff]);
		}

		if (array->release)
		{
			array->release(array);
			array->release = NULL;
		}
		pfree(array);
		entry->arrow_arrays[attoff] = NULL;
	}

	entry->num_decoded = 0;

	if (entry->decodings != NULL)
	{
		pfree(entry->decodings);
		entry->decodings = NULL;
	}
}

static void
arrow_cache_clear_entry(ArrowColumnCacheEntry *restrict entry)
{
	arrow_cache_release_arrays(entry);
	pfree((void *) entry->arrow_arrays);
	entry->arrow_arrays = NULL;
	entry->decoded_attoffs = NULL;
}

/*
 * Lookup the Arrow cache entry for the tuple.
 *
 * If the entry does not exist, a new entry is created via LRU eviction.
 */
static ArrowColumnCacheEntry *
arrow_cache_get_entry_resolve(ArrowColumnCache *acache, const TupleDesc tupdesc,
							  const ItemPointer compressed_tid)
{
	const ArrowColumnKey key = { .ctid = *compressed_tid };
	const uint32 front_index = arrow_cache_front_index(compressed_tid);
	bool found;

	/* Check the front table before the hash table */
	ArrowColumnCacheEntry *restrict entry = acache->front[front_index];

	if (entry != NULL && tid_equals(&entry->key.ctid, compressed_tid))
	{
		DECOMPRESS_CACHE_STATS_INCREMENT(hits);
		dlist_move_tail(&acache->arrow_column_cache_lru, &entry->node);
		return entry;
	}

	entry = hash_search(arrow_cache_htab(acache), &key, HASH_FIND, &found);

	/* If entry was not found, we might have to prune the LRU list before
	 * allocating a new entry */
	if (!found)
	{
		DECOMPRESS_CACHE_STATS_INCREMENT(misses);

		entry = NULL;

		/*
		 * A miss on a segment that the cache evicted recently means that
		 * the reader comes back to segments, so the cache grows to keep the
		 * segments that the reader moves between.
		 */
		if (acache->maxsize < acache->maxsize_limit &&
			tid_equals(&acache->ghosts[arrow_cache_ghost_index(compressed_tid)], compressed_tid))
		{
			acache->maxsize = Min(acache->maxsize * 2, acache->maxsize_limit);
		}

		if (acache->arrow_column_cache_lru_count >= acache->maxsize)
		{
			/* If we don't have room in the cache for the new entry, pick the
			 * least recently used entry that is not pinned and remove it. If
			 * all entries are pinned, the cache grows beyond its size. */
			dlist_iter iter;

			dlist_foreach(iter, &acache->arrow_column_cache_lru)
			{
				ArrowColumnCacheEntry *candidate =
					dlist_container(ArrowColumnCacheEntry, node, iter.cur);

				if (candidate->pins == 0)
				{
					entry = candidate;
					break;
				}
			}
		}

		if (entry != NULL)
		{
			dlist_delete(&entry->node);

			/* The entry's memory is recycled, so remove it from the front table */
			const uint32 evicted_index = arrow_cache_front_index(&entry->key.ctid);

			if (acache->front[evicted_index] == entry)
			{
				acache->front[evicted_index] = NULL;
			}

			acache->ghosts[arrow_cache_ghost_index(&entry->key.ctid)] = entry->key.ctid;
			if (!hash_search(arrow_cache_htab(acache), &entry->key, HASH_REMOVE, NULL))
			{
				elog(ERROR, "LRU cache for compressed rows corrupt");
			}
			--acache->arrow_column_cache_lru_count;

			/*
			 * Free allocated memory in the entry.
			 *
			 * The entry itself is managed by the hash table and might be
			 * recycled so should not be freed here.
			 */
			arrow_cache_clear_entry(entry);

			DECOMPRESS_CACHE_STATS_INCREMENT(evictions);
		}

		/* Allocate a new entry in the hash table. */
		entry = hash_search(arrow_cache_htab(acache), &key, HASH_ENTER, &found);
		dlist_push_tail(&acache->arrow_column_cache_lru, &entry->node);
		++acache->arrow_column_cache_lru_count;
		Assert(!found);
	}
	else
	{
		DECOMPRESS_CACHE_STATS_INCREMENT(hits);
		dlist_move_tail(&acache->arrow_column_cache_lru, &entry->node);
	}

	Assert(entry);

	/*
	 * Entry might be new so fill in default values.
	 *
	 * We allocate space for (pointers to) *all* columns in the tuple
	 * descriptor but we might not use all.
	 */
	if (!found)
	{
		arrow_cache_init_entry(acache, entry, tupdesc);
	}
	else
	{
		/* Move the entry found to the front of the LRU list */
		dlist_move_tail(&acache->arrow_column_cache_lru, &entry->node);
	}

	acache->front[front_index] = entry;
	return entry;
}

/*
 * Get the arrays of the current segment of a slot that reads segments in a
 * single pass. The slot keeps the arrays of one segment and frees them when
 * it moves on to another segment, without involving the cache.
 */
static ArrowColumnCacheEntry *
arrow_slot_get_segment(ArrowTupleTableSlot *aslot)
{
	const ItemPointer compressed_tid = &aslot->compressed_slot->tts_tid;
	ArrowColumnCacheEntry *restrict segment = aslot->segment;

	Assert(aslot->acache == &aslot->arrow_cache);

	if (segment == NULL)
	{
		segment = MemoryContextAlloc(aslot->arrow_cache.mcxt, sizeof(ArrowColumnCacheEntry));
		arrow_cache_init_entry(&aslot->arrow_cache, segment, aslot->base.base.tts_tupleDescriptor);
		/*
		 * The context keeps its first block when it is reset, so make the
		 * block large enough for the arrays of the few columns that a
		 * segment usually decompresses.
		 */
		segment->mcxt = AllocSetContextCreate(aslot->arrow_cache.mcxt,
											  "Arrow segment",
											  /* minContextSize = */ 64 * 1024,
											  /* initBlockSize = */ 64 * 1024,
											  ALLOCSET_DEFAULT_MAXSIZE);
		segment->owns_mcxt = true;
		aslot->segment = segment;
	}
	else if (tid_equals(&segment->key.ctid, compressed_tid))
	{
		return segment;
	}
	else
	{
		Assert(segment->pins == 0);
		arrow_cache_release_arrays(segment);
	}

	segment->key.ctid = *compressed_tid;

	return segment;
}

/*
 * Free the segment of a slot.
 */
void
arrow_column_cache_free_segment(ArrowColumnCacheEntry *segment)
{
	Assert(segment->pins == 0);
	arrow_cache_clear_entry(segment);
	MemoryContextDelete(segment->mcxt);
	pfree(segment);
}

/*
 * Get the cache entry of the segment of the slot's current tuple. The entry
 * stays pinned until the slot stores another tuple or is cleared.
 */
static pg_attribute_always_inline ArrowColumnCacheEntry *
arrow_cache_get_entry(ArrowTupleTableSlot *aslot)
{
	if (aslot->arrow_cache_entry == NULL)
	{
		ArrowColumnCacheEntry *entry =
			aslot->single_pass ? arrow_slot_get_segment(aslot) :
								 arrow_cache_get_entry_resolve(aslot->acache,
															   aslot->base.base.tts_tupleDescriptor,
															   &aslot->compressed_slot->tts_tid);
		entry->pins++;
		aslot->arrow_cache_entry = entry;
	}

	return aslot->arrow_cache_entry;
}

ArrowColumnCacheEntry *
arrow_column_cache_get_entry(ArrowTupleTableSlot *aslot)
{
	return arrow_cache_get_entry(aslot);
}

/*
 * Fetch and decompress data into an arrow array for the given
 * attribute. Arrays for other attributes are returned too, and these may be
 * valid if decompressed via a previous call.
 *
 * Note that only "referenced attributes" are decompressed (i.e., those that
 * are actually referenced in a query), so some returned arrays may be NULL
 * for this reason.
 */
static pg_attribute_always_inline ArrowArray **
arrow_column_cache_read(ArrowTupleTableSlot *aslot, AttrNumber attno, uint32 nrows)
{
	const int16 *attrs_offset_map = arrow_slot_get_attribute_offset_map(&aslot->base.base);
	const AttrNumber cattno =
		AttrOffsetGetAttrNumber(attrs_offset_map[AttrNumberGetAttrOffset(attno)]);
	const TupleDesc compressed_tupdesc = aslot->compressed_slot->tts_tupleDescriptor;
	ArrowColumnCacheEntry *restrict entry = arrow_cache_get_entry(aslot);
	const int16 attoff = AttrNumberGetAttrOffset(attno);

	/* Fast path: the requested rows are already decoded */
	if (entry->arrow_arrays[attoff] != NULL &&
		(entry->decodings == NULL || entry->decodings[attoff].decoder == NULL ||
		 entry->decodings[attoff].decoder->n_decoded >= nrows))
	{
		DECOMPRESS_CACHE_STATS_INCREMENT(decompress_calls);
		return entry->arrow_arrays;
	}

	if (is_compressed_col(compressed_tupdesc, cattno))
	{
		decompress_one_attr(aslot, entry, attno, cattno, nrows);
	}

	return entry->arrow_arrays;
}

/*
 * Continue decoding an attribute of a pinned entry until at least its first
 * nrows rows are decoded, and return the number of decoded rows. The
 * attribute must have been read through a slot before. Unlike
 * arrow_column_cache_read_rows(), this needs no slot, so the holder of a pin
 * can decode more rows after the slot has moved on to another segment.
 */
uint32
arrow_column_cache_entry_decode(ArrowColumnCacheEntry *entry, AttrNumber attno, uint32 nrows)
{
	const int16 attoff = AttrNumberGetAttrOffset(attno);

	Assert(entry->pins > 0);
	Assert(entry->arrow_arrays[attoff] != NULL);

	if (entry->decodings == NULL || entry->decodings[attoff].decoder == NULL)
	{
		return entry->arrow_arrays[attoff]->length;
	}

	ArrowColumnDecoding *decoding = &entry->decodings[attoff];

	arrow_chunked_decoder_decode(decoding->decoder, nrows);

	const uint32 ndecoded = decoding->decoder->n_decoded;

	if (arrow_chunked_decoder_done(decoding->decoder))
	{
		release_decoding(decoding);
	}

	return ndecoded;
}

/*
 * Return the number of rows of an attribute of an entry that are decoded,
 * or zero if the attribute has no array.
 */
uint32
arrow_column_cache_entry_decoded_rows(const ArrowColumnCacheEntry *entry, AttrNumber attno)
{
	const int16 attoff = AttrNumberGetAttrOffset(attno);
	const ArrowArray *array = entry->arrow_arrays[attoff];

	if (array == NULL)
	{
		return 0;
	}

	if (entry->decodings == NULL || entry->decodings[attoff].decoder == NULL)
	{
		return array->length;
	}

	return entry->decodings[attoff].decoder->n_decoded;
}

ArrowArray **
arrow_column_cache_read_one(ArrowTupleTableSlot *aslot, AttrNumber attno)
{
	return arrow_column_cache_read(aslot, attno, UINT32_MAX);
}

/*
 * Like arrow_column_cache_read_one(), but the array of the attribute is only
 * guaranteed to be decoded for its first nrows rows. The arrays of other
 * attributes may be partially decoded.
 */
ArrowArray **
arrow_column_cache_read_rows(ArrowTupleTableSlot *aslot, AttrNumber attno, uint32 nrows)
{
	return arrow_column_cache_read(aslot, attno, nrows);
}
