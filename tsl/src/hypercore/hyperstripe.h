/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

/*
 * Hyperstripe: a table access method that keeps a relation's compressed
 * segments in columnar pages of the relation itself, next to ordinary heap
 * pages that hold non-compressed rows.
 *
 * Page kinds of the main fork:
 *
 * - The metapage (block 0) holds the format version, the row id allocator,
 *   the compression settings and the map of the directory pages.
 * - Directory pages hold one entry per stripe, in row id order.
 * - Columnar pages hold the bytes of the stripes.
 * - Row pages are unmodified heap pages, written and read by heapam's page
 *   code.
 *
 * The metapage, directory pages and columnar pages keep their data in the
 * special area. Their pd_lower covers one unused line pointer and pd_upper
 * equals pd_special, so heap code reads them as full pages without tuples,
 * and the free space map never offers them for an insert. A trailer at the
 * end of the special area tells the page kinds apart.
 *
 * A stripe is written by one transaction. Its bytes form one stream over the
 * payloads of its pages: the column chunks of all segments, column by
 * column, then the footer. The pages are written as few runs of contiguous
 * blocks as possible, usually one, and are also chained: each page has the
 * next block of the stripe and the number of pages left in its run, so that
 * readers can prefetch.
 *
 * Stripes describe themselves. The footer has the stripe's kind, the
 * settings it was written with, its runs, its compressed schema, its
 * segments, the boundaries of its segmentby groups, where each column chunk
 * is, a metadata tuple per segment with its segmentby values and min/max and
 * bloom metadata, and a metadata tuple with the min/max of the whole stripe.
 * The directory entry adds a summary of the leading orderby column for
 * skipping stripes without reading their footers.
 *
 * Changes to the metapage and the directory pages are made by functions
 * that only use their arguments and touch few pages, so that they can serve
 * as the redo of their own WAL records.
 *
 * Compressed rows have virtual TIDs. Every row has a row id, and every
 * segment starts on a row id that is a multiple of 256, so a virtual block
 * holds the rows of one segment:
 *
 *   block = HS_VIRTUAL_BLOCK_BASE + (row id >> 8), offset = (row id & 255) + 1
 *
 * Physical TIDs, of rows on row pages, have block numbers below
 * HS_VIRTUAL_BLOCK_BASE.
 */
#include <postgres.h>
#include <access/htup.h>
#include <access/tupdesc.h>
#include <executor/tuptable.h>
#include <storage/block.h>
#include <storage/bufpage.h>
#include <storage/itemptr.h>
#include <utils/rel.h>
#include <utils/snapshot.h>

#include "compat/compat.h"

#define HS_FORMAT_VERSION 1

#define HS_MAGIC_META 0x48534D50	  /* "HSMP" */
#define HS_MAGIC_DIRECTORY 0x48534450 /* "HSDP" */
#define HS_MAGIC_DATA 0x48535350	  /* "HSSP" */
#define HS_MAGIC_FOOTER 0x4853464F	  /* "HSFO" */

#define HS_METAPAGE_BLKNO 0

/* Size of the special area of a non-heap page */
#define HS_SPECIAL_SIZE (BLCKSZ - MAXALIGN(SizeOfPageHeaderData + sizeof(ItemIdData)))

typedef struct HyperstripePageTrailer
{
	uint32 magic;	  /* Page kind */
	uint32 stripe_id; /* Stripe of a columnar page, otherwise 0 */
	uint32 seqno;	  /* Page number within the stripe */
	uint32 used;	  /* Payload bytes used */
	BlockNumber next; /* Next page of the stripe, or InvalidBlockNumber */
	uint32 run_left;  /* Pages after this one in its run of contiguous blocks */
} HyperstripePageTrailer;

#define HS_PAYLOAD_SIZE (HS_SPECIAL_SIZE - sizeof(HyperstripePageTrailer))

/* Virtual TIDs */
#define HS_VIRTUAL_BLOCK_BASE ((BlockNumber) 0x80000000)
#define HS_ROWS_PER_BLOCK_BITS 8
#define HS_ROWS_PER_BLOCK (1 << HS_ROWS_PER_BLOCK_BITS)
/* The first row id, so that no segment key is 0 */
#define HS_FIRST_ROWID ((uint64) HS_ROWS_PER_BLOCK)
/* The largest row id that has a valid virtual block */
#define HS_MAX_ROWID                                                                               \
	((((uint64) (MaxBlockNumber - HS_VIRTUAL_BLOCK_BASE)) << HS_ROWS_PER_BLOCK_BITS) - 1)

/* The largest segment that the format allows, as decoders do */
#define HS_MAX_SEGMENT_ROWS PG_INT16_MAX

static inline bool
hs_tid_is_virtual(const ItemPointerData *tid)
{
	return ItemPointerGetBlockNumberNoCheck(tid) >= HS_VIRTUAL_BLOCK_BASE;
}

static inline uint64
hs_tid_get_rowid(const ItemPointerData *tid)
{
	Assert(hs_tid_is_virtual(tid));
	return ((uint64) (ItemPointerGetBlockNumberNoCheck(tid) - HS_VIRTUAL_BLOCK_BASE)
			<< HS_ROWS_PER_BLOCK_BITS) +
		   (ItemPointerGetOffsetNumberNoCheck(tid) - 1);
}

static inline void
hs_tid_set_rowid(ItemPointerData *tid, uint64 rowid)
{
	Assert(rowid <= HS_MAX_ROWID);
	ItemPointerSet(tid,
				   HS_VIRTUAL_BLOCK_BASE + (BlockNumber) (rowid >> HS_ROWS_PER_BLOCK_BITS),
				   (OffsetNumber) ((rowid & (HS_ROWS_PER_BLOCK - 1)) + 1));
}

/*
 * Metapage contents.
 */
/*
 * Feature flags of a relation, for format changes that do not need a new
 * version. A reader refuses a relation with an incompatible feature it does
 * not know, and ignores compatible features it does not know.
 */
#define HS_FEATURES_INCOMPAT_KNOWN 0
#define HS_FEATURES_COMPAT_KNOWN 0

typedef struct HyperstripeMeta
{
	uint32 version;
	uint32 features_incompat;
	uint32 features_compat;
	uint32 nstripes;	   /* Stripes in the directory */
	uint32 next_stripe_id; /* Id of the next stripe */
	uint32 ndirpages;	   /* Directory pages in the map */
	uint64 next_rowid;	   /* Row id of the next segment */
	/* Totals over the stripes in the directory, for planning */
	uint64 nsegments;
	uint64 nrows;
	BlockNumber stripe_pages; /* Stripe and directory pages */
} HyperstripeMeta;

/*
 * Compression settings of the relation, kept in the metapage after
 * HyperstripeMeta so that the relation needs no catalog entries. Columns are
 * identified by attribute number, which survives renames.
 *
 * Followed by int16 segmentby[nsegmentby], int16 orderby[norderby] and
 * uint8 orderby_flags[norderby].
 */
#define HS_SETTINGS_VERSION 1
#define HS_ORDERBY_DESC 0x01
#define HS_ORDERBY_NULLSFIRST 0x02

typedef struct HyperstripeSettingsHeader
{
	uint16 version; /* 0 if the relation has no settings */
	uint16 nsegmentby;
	uint16 norderby;
	uint16 pad;
} HyperstripeSettingsHeader;

#define HS_SETTINGS_OFFSET MAXALIGN(sizeof(HyperstripeMeta))
#define HS_SETTINGS_MAX_SIZE 1024

/*
 * The map of the directory pages, after the settings: the block of each
 * directory page and the row id of its first entry, in row id order. A
 * lookup by row id reads the metapage and one directory page.
 *
 * The map caps the directory: with 8 kB pages it has room for 441 directory
 * pages of 84 entries each, so a relation has at most 37044 stripes, and
 * adding one more fails until the relation is rewritten. A full directory
 * takes about 3.4 MiB in memory. One conversion writes one stripe, so the
 * cap only matters once stripes are added incrementally, and merging small
 * stripes is needed before that.
 */
typedef struct HyperstripeDirMapEntry
{
	BlockNumber blkno;
	uint32 pad;
	uint64 first_rowid;
} HyperstripeDirMapEntry;

#define HS_DIRMAP_OFFSET (HS_SETTINGS_OFFSET + HS_SETTINGS_MAX_SIZE)
#define HS_DIRMAP_MAX ((HS_PAYLOAD_SIZE - HS_DIRMAP_OFFSET) / sizeof(HyperstripeDirMapEntry))

/* Settings in memory */
typedef struct HyperstripeSettings
{
	int nsegmentby;
	int norderby;
	AttrNumber *segmentby;
	AttrNumber *orderby;
	bool *orderby_desc;
	bool *orderby_nullsfirst;
} HyperstripeSettings;

/* Totals of the stripes of a relation */
typedef struct HyperstripeTotals
{
	uint64 nstripes;
	uint64 nsegments;
	uint64 nrows;
	BlockNumber stripe_pages; /* Pages that are not row pages, metapage included */
} HyperstripeTotals;

/* Stripe kinds */
#define HS_STRIPE_COLUMNAR 1

/* Flags of a directory entry */
#define HS_DIRENT_SUMMARY 0x01 /* summary_min and summary_max are set */
#define HS_DIRENT_DEAD 0x02	   /* Written by a transaction that aborted */

/* A run of contiguous blocks of a stripe */
typedef struct HyperstripeRun
{
	BlockNumber start;
	uint32 npages;
} HyperstripeRun;

/*
 * Directory entry of a stripe. The stripe's rows have the row ids
 * [first_rowid, end_rowid), with gaps where segments are aligned.
 *
 * The summary is the min and max of the leading orderby column over the
 * stripe, as int64, for integer, date and timestamp columns.
 */
typedef struct HyperstripeDirEntry
{
	uint32 stripe_id;
	uint8 kind;				  /* HS_STRIPE_COLUMNAR */
	uint8 flags;			  /* HS_DIRENT_* */
	int16 summary_attno;	  /* Column of the summary, or 0 */
	TransactionId xmin;		  /* The transaction that wrote the stripe */
	TransactionId xmax;		  /* The transaction that removed it, or invalid */
	uint32 nsegments;		  /* Segments of the stripe */
	uint64 first_rowid;		  /* Row id of the first segment */
	uint64 end_rowid;		  /* Row id after the last segment */
	uint64 nrows;			  /* Rows in all segments */
	HyperstripeRun first_run; /* The first run of the stripe's pages */
	uint32 npages;			  /* Pages of the stripe */
	uint32 nruns;			  /* Runs of the stripe's pages */
	BlockNumber footer_block; /* Page where the footer starts */
	uint32 footer_offset;	  /* Stream offset of the footer */
	uint32 footer_len;
	int64 summary_min;
	int64 summary_max;
} HyperstripeDirEntry;

typedef struct HyperstripeDirPage
{
	uint32 nentries;
	uint32 pad;
	HyperstripeDirEntry entries[FLEXIBLE_ARRAY_MEMBER];
} HyperstripeDirPage;

#define HS_DIR_ENTRIES_PER_PAGE                                                                    \
	((HS_PAYLOAD_SIZE - offsetof(HyperstripeDirPage, entries)) / sizeof(HyperstripeDirEntry))

/*
 * Role of an attribute of a stripe's compressed schema.
 */
typedef enum HyperstripeAttrRole
{
	HS_ROLE_OTHER = 0, /* Metadata that the reader does not use */
	HS_ROLE_DATA,	   /* Compressed data of a column */
	HS_ROLE_SEGMENTBY, /* Segmentby value of a column */
	HS_ROLE_COUNT,	   /* Row count of the segment */
	HS_ROLE_MIN,	   /* Min of a column in the segment */
	HS_ROLE_MAX,	   /* Max of a column in the segment */
	HS_ROLE_BLOOM,	   /* Bloom filter of a column in the segment */
} HyperstripeAttrRole;

/*
 * Attribute of a stripe's compressed schema, as stored in the footer. The
 * attribute number is that of the table column the attribute describes,
 * which stays the same when columns are renamed.
 */
typedef struct HyperstripeAttr
{
	uint8 role; /* HyperstripeAttrRole */
	uint8 pad;
	int16 attnum; /* Table column, or InvalidAttrNumber */
	Oid typid;
	int32 typmod;
	Oid collation;
} HyperstripeAttr;

typedef struct HyperstripeSegment
{
	uint64 first_rowid;
	uint32 nrows;
	uint32 meta_offset; /* Offset of the metadata tuple in the footer */
} HyperstripeSegment;

typedef struct HyperstripeChunk
{
	uint32 offset; /* Stream offset of the column chunk */
	uint32 len;	   /* Zero if the chunk is NULL */
} HyperstripeChunk;

/*
 * Footer header, followed by, each MAXALIGNed:
 *
 * - natts HyperstripeAttr
 * - nruns HyperstripeRun
 * - the settings the stripe was written with: int16 segmentby[nsegmentby],
 *   int16 orderby[norderby] and uint8 orderby_flags[norderby]
 * - uint32 group_start[ngroups], the first segment of each segmentby group
 * - nsegments HyperstripeSegment
 * - nsegments * ndata HyperstripeChunk
 * - the metadata tuples (MinimalTuple, each MAXALIGNed): one for the whole
 *   stripe, with the min and max over its segments, then one per segment
 */
#define HS_FOOTER_VERSION 1

typedef struct HyperstripeFooterHeader
{
	uint32 magic;
	uint16 version;
	uint16 kind; /* HS_STRIPE_COLUMNAR */
	uint32 nsegments;
	uint16 natts; /* Attributes of the compressed schema */
	uint16 ndata; /* Attributes with HS_ROLE_DATA */
	uint32 nruns;
	uint16 nsegmentby;
	uint16 norderby;
	uint32 ngroups;
	uint32 stats_offset; /* Offset of the stripe's metadata tuple */
	uint32 meta_offset;	 /* Offset of the segments' metadata tuples */
} HyperstripeFooterHeader;

/*
 * A decoded stripe footer.
 *
 * The footer of a stripe never changes once written, so a backend decodes
 * it once and keeps it in a cache, shared by all readers of the stripe. A
 * reader gets its own HyperstripeFooter, which points into the shared data
 * and has the reader's copy of the directory entry: the entry does change,
 * when the stripe is removed or frozen.
 */
typedef struct HyperstripeFooterData HyperstripeFooterData;

typedef struct HyperstripeFooter
{
	HyperstripeDirEntry entry; /* The reader's directory entry */
	MemoryContext mcxt;		   /* This reader's footer only */
	int refcount;			   /* Freed when the last reference is dropped */
	HyperstripeFooterData *data;
	int nsegments;
	int natts;
	int ndata;
	HyperstripeAttr *attrs;
	TupleDesc meta_desc; /* The compressed schema */
	int nruns;
	HyperstripeRun *runs;
	HyperstripeSettings settings; /* Settings the stripe was written with */
	int ngroups;
	uint32 *group_start; /* First segment of each segmentby group */
	MinimalTuple stats;	 /* Min and max over the stripe */
	HyperstripeSegment *segments;
	HyperstripeChunk *chunks; /* [segment * ndata + data index] */
	char *meta;				  /* Metadata tuples */
	/* Per table column (by attribute offset), the attribute offsets in the
	 * compressed schema, or -1 */
	int natts_table;
	int16 *data_index;		 /* Index among the data attributes */
	int16 *segmentby_attoff; /* Segmentby value */
	int16 *min_attoff;
	int16 *max_attoff;
	int16 *bloom_attoff;
	/*
	 * The metadata tuples of the segments deformed into one array per
	 * attribute of the compressed schema, indexed by segment, or NULL until
	 * hs_footer_decode_meta() is called. By-reference values point into the
	 * footer.
	 */
	Datum **meta_values;
	bool **meta_isnull;
} HyperstripeFooter;

/* Stripe directory snapshot */
typedef struct HyperstripeDirectory
{
	int nentries;
	HyperstripeDirEntry *entries; /* In row id order */
} HyperstripeDirectory;

/* Format */
extern bool hs_page_is_hyperstripe(Page page);
extern bool hs_page_get_stripe(Page page, uint32 *stripe_id, uint32 *seqno);
extern bool hs_relation_has_metapage(Relation rel);
extern void hs_ensure_metapage(Relation rel);
extern HyperstripeDirectory *hs_directory_read(Relation rel, MemoryContext mcxt);
extern void hs_read_totals(Relation rel, HyperstripeTotals *totals);
extern bool hs_read_settings(Relation rel, HyperstripeSettings *settings);
extern void hs_write_settings(Relation rel, const HyperstripeSettings *settings);
extern const HyperstripeDirEntry *hs_directory_find(const HyperstripeDirectory *dir, uint64 rowid);
extern bool hs_directory_lookup(Relation rel, uint64 rowid, HyperstripeDirEntry *entry);
extern HyperstripeRun *hs_entry_runs(Relation rel, const HyperstripeDirEntry *entry,
									 MemoryContext mcxt);
extern void hs_freeze_stripes(Relation rel, TransactionId cutoff);
extern HyperstripeFooter *hs_footer_read(Relation rel, const HyperstripeDirEntry *entry,
										 MemoryContext mcxt);
extern void hs_footer_pin(HyperstripeFooter *footer);
extern void hs_footer_unpin(HyperstripeFooter *footer);
extern void hs_footer_decode_meta(HyperstripeFooter *footer);
extern bool hs_footer_meta_is_decoded(HyperstripeFooter *footer);
extern int hs_footer_find_segment(const HyperstripeFooter *footer, uint64 rowid);
/* Most blocks that a column chunk of len bytes can span */
#define HS_CHUNK_MAX_BLOCKS(len) ((len) / HS_PAYLOAD_SIZE + 2)

extern int hs_chunk_blocks(const HyperstripeFooter *footer, int segment, int data_index,
						   BlockNumber *last_block, BlockNumber *blocks);
extern void hs_prefetch_footer(Relation rel, const HyperstripeDirEntry *entry);
extern void hs_read_stream(Relation rel, uint32 stripe_id, const HyperstripeRun *runs, int nruns,
						   uint64 offset, uint32 len, char *dst);
extern struct varlena *hs_read_chunk(Relation rel, const HyperstripeFooter *footer, int segment,
									 int data_index, MemoryContext mcxt);
extern MinimalTuple hs_footer_segment_meta(const HyperstripeFooter *footer, int segment);

/*
 * A value of a segment's metadata tuple, after hs_footer_decode_meta().
 */
static inline Datum
hs_footer_meta_value(const HyperstripeFooter *footer, int segment, int attoff, bool *isnull)
{
	Assert(footer->meta_values != NULL);
	Assert(segment >= 0 && segment < footer->nsegments);
	Assert(attoff >= 0 && attoff < footer->natts);
	*isnull = footer->meta_isnull[attoff][segment];
	return footer->meta_values[attoff][segment];
}
extern bool hs_stripe_is_visible(const HyperstripeDirEntry *entry, Snapshot snapshot);

/* Slot backend */
struct ArrowSlotStorageOps;
extern const struct ArrowSlotStorageOps ArrowSlotStripeStorage;
extern TupleTableSlot *hs_slot_store_segment(TupleTableSlot *slot, Relation rel,
											 HyperstripeFooter *footer, int segment,
											 uint32 tuple_index);
extern const HyperstripeDirEntry *hs_slot_get_stripe(TupleTableSlot *slot);
extern const bool *hs_slot_read_columns(TupleTableSlot *slot);

/* Stripe writer */
typedef struct HyperstripeWriter HyperstripeWriter;

extern HyperstripeWriter *hs_writer_begin(Relation rel, const HyperstripeSettings *settings,
										  TupleDesc compressed_desc, const HyperstripeAttr *attrs);
extern void hs_writer_add_segment(HyperstripeWriter *writer, HeapTuple compressed_tuple);
extern void hs_writer_finish(HyperstripeWriter *writer);
extern uint64 hs_writer_rows(const HyperstripeWriter *writer);
