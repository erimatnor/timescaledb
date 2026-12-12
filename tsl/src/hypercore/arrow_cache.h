/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
/**
 * @module
 *
 * The arrow tuple is a decompressed compressed tuple (!).
 *
 * It is stored in the structure below and all the data is allocated in the
 * ArrowTupleCacheMemoryContext memory context.
 *
 * Since not all columns might be fetched, only memory for the fetched columns
 * are available. The existing tuple can safely be extended as necessary since
 * it does not change existing Arrow arrays. Also note that we only store
 * arrays for compressed columns and uncompressed columns have to be fetched
 * from the compressed tuple table slot.
 *
 *                     nvalid      nattr
 *                       |           |
 *                       v           v
 *     +---+---+---+---+---+---+---+
 *     | * | * | - | * | - | - | - |   Arrow tuple
 *     +-|-+-|-+---+-|-+---+---+---+
 *       v   v       v
 *      +-+ +-+     +-+
 *      | | | |     | |
 *      +-+ +-+     +-+
 *      | | | |     | |    Arrow arrays
 *      +-+ +-+     +-+
 *      | | | |     | |
 *      +-+ +-+     +-+
 */

#pragma once

#include <postgres.h>

#include <access/tupdesc.h>
#include <catalog/pg_attribute.h>
#include <lib/ilist.h>
#include <nodes/bitmapset.h>
#include <storage/itemptr.h>
#include <utils/hsearch.h>

#include "compression/arrow_c_data_interface.h"

/*
 * Number of slots in the front table of the arrow cache. The front table maps
 * a compressed TID directly to its cache entry, which avoids a hash table
 * lookup when a scan switches between a few segments, as an ordered index
 * scan over overlapping segments does.
 */
#define ARROW_CACHE_FRONT_SIZE 512

/*
 * Size of the cache of a slot that reads the segments of a relation in a
 * single pass, such as a sequential scan, which never comes back to a
 * segment it has left. A small cache recycles the memory of the decompressed
 * data instead of filling a large one with segments that are never read
 * again, which costs page faults on fresh memory for every segment.
 */
#define ARROW_CACHE_SINGLE_PASS_ENTRIES 8

/*
 * Initial size of a cache that can grow. The cache doubles in size, up to
 * the limit set by timescaledb.hypercore_arrow_cache_max_entries, when it
 * misses a segment that it recently evicted: the reader comes back to
 * segments, as an index scan in the order of a column that is not sorted in
 * the segments does, and the cache is too small for the segments that it
 * moves between. A reader that does not come back to segments keeps a small
 * cache, which recycles its memory.
 */
#define ARROW_CACHE_INITIAL_ENTRIES 8

/* Number of recently evicted segments that the cache remembers */
#define ARROW_CACHE_GHOST_SIZE 256

/*
 * A cache of decompressed segments, keyed by compressed TID.
 *
 * Every arrow slot has a cache of its own. Slots that read the same relation
 * in the same scan can share a cache instead, so that a segment that one of
 * them decompressed is available to the others. For example, a sparse btree
 * scan decompresses the indexed column of a segment to order its rows, and
 * the table fetch of the rows reads the same column. A shared cache is
 * reference counted and freed when its last user detaches.
 *
 * An entry is pinned while a slot holds a row of the segment, or while
 * another user holds the entry with arrow_column_cache_pin_entry(), and a
 * pinned entry is never evicted. The cache can exceed its size limit when
 * all entries are pinned.
 *
 * The cache starts small and grows when it evicts segments that its reader
 * comes back to (see ARROW_CACHE_INITIAL_ENTRIES). Every cached segment
 * takes memory, and filling a large cache with segments that are never read
 * again costs more in page faults on fresh memory than decompressing a
 * segment again.
 */
typedef struct ArrowColumnCache
{
	MemoryContext mcxt;
	MemoryContext decompression_mcxt;	 /* Temporary data during decompression */
	size_t arrow_column_cache_lru_count; /* Arrow column cache LRU list count */
	dlist_head arrow_column_cache_lru;	 /* Arrow column cache LRU list */
	HTAB *htab;							 /* Arrow column cache */
	size_t maxsize;						 /* Current size limit */
	size_t maxsize_limit;				 /* Limit that the size can grow to */
	struct ArrowColumnCacheEntry *front[ARROW_CACHE_FRONT_SIZE]; /* Entries by TID hash */
	ItemPointerData ghosts[ARROW_CACHE_GHOST_SIZE];				 /* Evicted segments by TID hash */
	int refcount; /* Number of users of a shared cache, zero if not shared */
} ArrowColumnCache;

typedef struct ArrowColumnCacheEntry ArrowColumnCacheEntry;

typedef struct ArrowTupleTableSlot ArrowTupleTableSlot;

extern void arrow_column_cache_init(ArrowColumnCache *acache, MemoryContext mcxt);
extern void arrow_column_cache_release(ArrowColumnCache *acache);
extern ArrowArray **arrow_column_cache_read_one(ArrowTupleTableSlot *aslot, AttrNumber attno);
extern ArrowArray **arrow_column_cache_read_rows(ArrowTupleTableSlot *aslot, AttrNumber attno,
												 uint32 nrows);
extern ArrowColumnCache *arrow_column_cache_create_shared(void);
extern void arrow_column_cache_ref(ArrowColumnCache *acache);
extern void arrow_column_cache_unref(ArrowColumnCache *acache);
extern ArrowColumnCacheEntry *arrow_column_cache_get_entry(ArrowTupleTableSlot *aslot);
extern void arrow_column_cache_pin_entry(ArrowColumnCacheEntry *entry);
extern void arrow_column_cache_unpin_entry(ArrowColumnCacheEntry *entry);
extern uint32 arrow_column_cache_entry_decoded_rows(const ArrowColumnCacheEntry *entry,
													AttrNumber attno);
extern uint32 arrow_column_cache_entry_decode(ArrowColumnCacheEntry *entry, AttrNumber attno,
											  uint32 nrows);
