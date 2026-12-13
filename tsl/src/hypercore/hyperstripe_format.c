/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * On-disk format of the hyperstripe table access method: metapage, stripe
 * directory, columnar pages, stripe writer and readers. See hyperstripe.h
 * for the layout.
 */
#include <postgres.h>
#include <access/detoast.h>
#include <access/generic_xlog.h>
#include <access/heaptoast.h>
#include <access/htup_details.h>
#include <access/transam.h>
#include <access/xact.h>
#include <access/xloginsert.h>
#include <miscadmin.h>
#include <storage/bufmgr.h>
#include <storage/lmgr.h>
#include <storage/procarray.h>
#include <utils/inval.h>
#include <utils/memutils.h>
#include <utils/snapmgr.h>

#include "debug_assert.h"
#include "hyperstripe.h"

#if PG18_GE

/* Caps of a stripe, after which the writer starts a new one */
#define HS_STRIPE_MAX_ROWS (1024 * 1024)
#define HS_STRIPE_MAX_BYTES (64 * 1024 * 1024)

static inline char *
hs_page_payload(Page page)
{
	return PageGetSpecialPointer(page);
}

static inline HyperstripePageTrailer *
hs_page_trailer(Page page)
{
	return (HyperstripePageTrailer *) (PageGetSpecialPointer(page) + HS_PAYLOAD_SIZE);
}

/*
 * Initialize a non-heap page. Heap code reads it as a full page with one
 * unused line pointer and no tuples.
 */
static void
hs_page_init(Page page, uint32 magic, uint32 stripe_id, uint32 seqno)
{
	PageHeader phdr = (PageHeader) page;
	HyperstripePageTrailer *trailer;

	PageInit(page, BLCKSZ, HS_SPECIAL_SIZE);
	phdr->pd_lower += sizeof(ItemIdData);
	ItemIdSetUnused(PageGetItemId(page, FirstOffsetNumber));
	Assert(phdr->pd_lower <= phdr->pd_upper);
	Assert(phdr->pd_upper == phdr->pd_special);

	trailer = hs_page_trailer(page);
	trailer->magic = magic;
	trailer->stripe_id = stripe_id;
	trailer->seqno = seqno;
	trailer->used = 0;
}

bool
hs_page_is_hyperstripe(Page page)
{
	uint32 magic;

	if (PageIsNew(page) || PageGetSpecialSize(page) != HS_SPECIAL_SIZE)
	{
		return false;
	}

	magic = hs_page_trailer(page)->magic;
	return magic == HS_MAGIC_META || magic == HS_MAGIC_DIRECTORY || magic == HS_MAGIC_DATA;
}

/*
 * Get the stripe and the position in the stripe of a stripe page. Returns
 * false if the page is not a stripe page.
 */
bool
hs_page_get_stripe(Page page, uint32 *stripe_id, uint32 *seqno)
{
	const HyperstripePageTrailer *trailer;

	if (PageIsNew(page) || PageGetSpecialSize(page) != HS_SPECIAL_SIZE)
	{
		return false;
	}

	trailer = hs_page_trailer(page);

	if (trailer->magic != HS_MAGIC_DATA)
	{
		return false;
	}

	*stripe_id = trailer->stripe_id;
	*seqno = trailer->seqno;
	return true;
}

static void
hs_check_page(Relation rel, Page page, BlockNumber blkno, uint32 magic, uint32 stripe_id)
{
	const HyperstripePageTrailer *trailer;

	if (PageGetSpecialSize(page) != HS_SPECIAL_SIZE)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("block %u of relation \"%s\" is not a hyperstripe page",
						blkno,
						RelationGetRelationName(rel))));
	}

	trailer = hs_page_trailer(page);

	if (trailer->magic != magic || trailer->stripe_id != stripe_id)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("unexpected page kind in block %u of relation \"%s\"",
						blkno,
						RelationGetRelationName(rel)),
				 errdetail("Expected magic %08X and stripe %u, found %08X and stripe %u.",
						   magic,
						   stripe_id,
						   trailer->magic,
						   trailer->stripe_id)));
	}
}

static inline HyperstripeMeta *
hs_page_meta(Page page)
{
	return (HyperstripeMeta *) hs_page_payload(page);
}

static inline HyperstripeDirPage *
hs_page_dir(Page page)
{
	return (HyperstripeDirPage *) hs_page_payload(page);
}

bool
hs_relation_has_metapage(Relation rel)
{
	return RelationGetNumberOfBlocks(rel) > 0;
}

/*
 * Create the metapage if the relation has no blocks. Every insert path
 * calls this before heapam can put a row page at block 0.
 */
void
hs_ensure_metapage(Relation rel)
{
	if (hs_relation_has_metapage(rel))
	{
		return;
	}

	LockRelationForExtension(rel, ExclusiveLock);

	if (!hs_relation_has_metapage(rel))
	{
		Buffer buf = ExtendBufferedRel(BMR_REL(rel),
									   MAIN_FORKNUM,
									   NULL,
									   EB_LOCK_FIRST | EB_SKIP_EXTENSION_LOCK);
		GenericXLogState *state;
		Page page;
		HyperstripeMeta *meta;

		Ensure(BufferGetBlockNumber(buf) == HS_METAPAGE_BLKNO,
			   "hyperstripe metapage must be block 0");

		state = GenericXLogStart(rel);
		page = GenericXLogRegisterBuffer(state, buf, GENERIC_XLOG_FULL_IMAGE);
		hs_page_init(page, HS_MAGIC_META, 0, 0);
		meta = hs_page_meta(page);
		meta->version = HS_FORMAT_VERSION;
		meta->nstripes = 0;
		meta->next_stripe_id = 1;
		meta->dir_head = InvalidBlockNumber;
		meta->dir_tail = InvalidBlockNumber;
		meta->next_rowid = HS_FIRST_ROWID;
		meta->nsegments = 0;
		meta->nrows = 0;
		meta->stripe_pages = 0;
		hs_page_trailer(page)->used = sizeof(HyperstripeMeta);
		GenericXLogFinish(state);
		UnlockReleaseBuffer(buf);
	}

	UnlockRelationForExtension(rel, ExclusiveLock);
}

static Buffer
hs_read_metapage(Relation rel, int lockmode)
{
	Buffer buf = ReadBuffer(rel, HS_METAPAGE_BLKNO);
	Page page;

	LockBuffer(buf, lockmode);
	page = BufferGetPage(buf);
	hs_check_page(rel, page, HS_METAPAGE_BLKNO, HS_MAGIC_META, 0);

	if (hs_page_meta(page)->version != HS_FORMAT_VERSION)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("unsupported hyperstripe format version %u in relation \"%s\"",
						hs_page_meta(page)->version,
						RelationGetRelationName(rel))));
	}

	return buf;
}

static inline Size
hs_settings_size(int nsegmentby, int norderby)
{
	return sizeof(HyperstripeSettingsHeader) + sizeof(int16) * (nsegmentby + norderby) +
		   sizeof(uint8) * norderby;
}

/*
 * Read the compression settings of the relation. Returns false if the
 * relation has none, like a relation that was created with the access
 * method and has no stripes.
 */
bool
hs_read_settings(Relation rel, HyperstripeSettings *settings)
{
	Buffer buf;
	const HyperstripeSettingsHeader *hdr;
	const int16 *attnums;
	const uint8 *flags;
	bool found = false;

	memset(settings, 0, sizeof(HyperstripeSettings));

	if (!hs_relation_has_metapage(rel))
	{
		return false;
	}

	buf = hs_read_metapage(rel, BUFFER_LOCK_SHARE);
	hdr = (const HyperstripeSettingsHeader *) (hs_page_payload(BufferGetPage(buf)) +
											   HS_SETTINGS_OFFSET);

	if (hdr->version == HS_SETTINGS_VERSION)
	{
		attnums = (const int16 *) (hdr + 1);
		flags = (const uint8 *) (attnums + hdr->nsegmentby + hdr->norderby);
		settings->nsegmentby = hdr->nsegmentby;
		settings->norderby = hdr->norderby;
		settings->segmentby = palloc(sizeof(AttrNumber) * Max(hdr->nsegmentby, 1));
		settings->orderby = palloc(sizeof(AttrNumber) * Max(hdr->norderby, 1));
		settings->orderby_desc = palloc(sizeof(bool) * Max(hdr->norderby, 1));
		settings->orderby_nullsfirst = palloc(sizeof(bool) * Max(hdr->norderby, 1));

		for (int i = 0; i < hdr->nsegmentby; i++)
		{
			settings->segmentby[i] = attnums[i];
		}

		for (int i = 0; i < hdr->norderby; i++)
		{
			settings->orderby[i] = attnums[hdr->nsegmentby + i];
			settings->orderby_desc[i] = (flags[i] & HS_ORDERBY_DESC) != 0;
			settings->orderby_nullsfirst[i] = (flags[i] & HS_ORDERBY_NULLSFIRST) != 0;
		}

		found = true;
	}
	else if (hdr->version != 0)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("unsupported hyperstripe settings version %u in relation \"%s\"",
						hdr->version,
						RelationGetRelationName(rel))));
	}

	UnlockReleaseBuffer(buf);

	return found;
}

/*
 * Store the settings in the metapage. Only uses its arguments, so that it
 * can serve as the redo of the change.
 */
static void
hs_meta_apply_settings(Page page, const HyperstripeSettings *settings)
{
	HyperstripeSettingsHeader *hdr =
		(HyperstripeSettingsHeader *) (hs_page_payload(page) + HS_SETTINGS_OFFSET);
	int16 *attnums = (int16 *) (hdr + 1);
	uint8 *flags = (uint8 *) (attnums + settings->nsegmentby + settings->norderby);

	hdr->version = HS_SETTINGS_VERSION;
	hdr->nsegmentby = settings->nsegmentby;
	hdr->norderby = settings->norderby;
	hdr->pad = 0;

	for (int i = 0; i < settings->nsegmentby; i++)
	{
		attnums[i] = settings->segmentby[i];
	}

	for (int i = 0; i < settings->norderby; i++)
	{
		attnums[settings->nsegmentby + i] = settings->orderby[i];
		flags[i] = (settings->orderby_desc[i] ? HS_ORDERBY_DESC : 0) |
				   (settings->orderby_nullsfirst[i] ? HS_ORDERBY_NULLSFIRST : 0);
	}

	hs_page_trailer(page)->used =
		HS_SETTINGS_OFFSET + hs_settings_size(settings->nsegmentby, settings->norderby);
}

void
hs_write_settings(Relation rel, const HyperstripeSettings *settings)
{
	const Size size = hs_settings_size(settings->nsegmentby, settings->norderby);
	GenericXLogState *state;
	Buffer buf;

	if (HS_SETTINGS_OFFSET + size > HS_PAYLOAD_SIZE)
	{
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("too many segmentby and orderby columns for relation \"%s\"",
						RelationGetRelationName(rel))));
	}

	hs_ensure_metapage(rel);
	buf = hs_read_metapage(rel, BUFFER_LOCK_EXCLUSIVE);
	state = GenericXLogStart(rel);
	hs_meta_apply_settings(GenericXLogRegisterBuffer(state, buf, 0), settings);
	GenericXLogFinish(state);
	UnlockReleaseBuffer(buf);
}

/*
 * Read the totals of the relation's stripes from the metapage.
 */
void
hs_read_totals(Relation rel, HyperstripeTotals *totals)
{
	Buffer buf;
	const HyperstripeMeta *meta;

	memset(totals, 0, sizeof(*totals));

	if (!hs_relation_has_metapage(rel))
	{
		return;
	}

	buf = hs_read_metapage(rel, BUFFER_LOCK_SHARE);
	meta = hs_page_meta(BufferGetPage(buf));
	totals->nstripes = meta->nstripes;
	totals->nsegments = meta->nsegments;
	totals->nrows = meta->nrows;
	totals->stripe_pages = meta->stripe_pages + 1;
	UnlockReleaseBuffer(buf);
}

/*
 * Read the stripe directory.
 */
HyperstripeDirectory *
hs_directory_read(Relation rel, MemoryContext mcxt)
{
	HyperstripeDirectory *dir = MemoryContextAllocZero(mcxt, sizeof(HyperstripeDirectory));
	BlockNumber blkno;
	uint32 nstripes;
	Buffer buf;
	int n = 0;

	if (!hs_relation_has_metapage(rel))
	{
		return dir;
	}

	buf = hs_read_metapage(rel, BUFFER_LOCK_SHARE);
	nstripes = hs_page_meta(BufferGetPage(buf))->nstripes;
	blkno = hs_page_meta(BufferGetPage(buf))->dir_head;
	UnlockReleaseBuffer(buf);

	dir->entries = MemoryContextAlloc(mcxt, sizeof(HyperstripeDirEntry) * Max(nstripes, 1));

	while (BlockNumberIsValid(blkno))
	{
		Page page;
		HyperstripeDirPage *dirpage;

		buf = ReadBuffer(rel, blkno);
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		page = BufferGetPage(buf);
		hs_check_page(rel, page, blkno, HS_MAGIC_DIRECTORY, 0);
		dirpage = hs_page_dir(page);

		/* A stripe can be added after the metapage was read */
		if (n + dirpage->nentries > nstripes)
		{
			nstripes = n + dirpage->nentries;
			dir->entries = repalloc(dir->entries, sizeof(HyperstripeDirEntry) * Max(nstripes, 1));
		}

		memcpy(&dir->entries[n], dirpage->entries, sizeof(HyperstripeDirEntry) * dirpage->nentries);
		n += dirpage->nentries;
		blkno = dirpage->next;
		UnlockReleaseBuffer(buf);
	}

	dir->nentries = n;
	return dir;
}

/*
 * Find the stripe that holds a row id, by binary search. Stripes are in row
 * id order since row ids are allocated in increasing order.
 */
const HyperstripeDirEntry *
hs_directory_find(const HyperstripeDirectory *dir, uint64 rowid)
{
	int lo = 0;
	int hi = dir->nentries - 1;

	while (lo <= hi)
	{
		int mid = lo + (hi - lo) / 2;
		const HyperstripeDirEntry *entry = &dir->entries[mid];

		if (rowid < entry->first_rowid)
		{
			hi = mid - 1;
		}
		else if (rowid >= entry->end_rowid)
		{
			lo = mid + 1;
		}
		else
		{
			return entry;
		}
	}

	return NULL;
}

/*
 * Add a stripe's entry to the directory.
 */
static void
hs_directory_append(Relation rel, const HyperstripeDirEntry *entry)
{
	Buffer metabuf = hs_read_metapage(rel, BUFFER_LOCK_EXCLUSIVE);
	BlockNumber tail = hs_page_meta(BufferGetPage(metabuf))->dir_tail;
	Buffer tailbuf = InvalidBuffer;
	Buffer newbuf = InvalidBuffer;
	GenericXLogState *state;
	HyperstripeMeta *meta;
	HyperstripeDirPage *dirpage = NULL;

	if (BlockNumberIsValid(tail))
	{
		tailbuf = ReadBuffer(rel, tail);
		LockBuffer(tailbuf, BUFFER_LOCK_EXCLUSIVE);
		hs_check_page(rel, BufferGetPage(tailbuf), tail, HS_MAGIC_DIRECTORY, 0);

		if (hs_page_dir(BufferGetPage(tailbuf))->nentries >= HS_DIR_ENTRIES_PER_PAGE)
		{
			newbuf = ExtendBufferedRel(BMR_REL(rel), MAIN_FORKNUM, NULL, EB_LOCK_FIRST);
		}
	}
	else
	{
		newbuf = ExtendBufferedRel(BMR_REL(rel), MAIN_FORKNUM, NULL, EB_LOCK_FIRST);
	}

	state = GenericXLogStart(rel);
	meta = hs_page_meta(GenericXLogRegisterBuffer(state, metabuf, 0));

	if (BufferIsValid(newbuf))
	{
		Page newpage = GenericXLogRegisterBuffer(state, newbuf, GENERIC_XLOG_FULL_IMAGE);
		BlockNumber newblk = BufferGetBlockNumber(newbuf);

		hs_page_init(newpage, HS_MAGIC_DIRECTORY, 0, 0);
		dirpage = hs_page_dir(newpage);
		dirpage->next = InvalidBlockNumber;
		dirpage->nentries = 0;

		if (BufferIsValid(tailbuf))
		{
			Page tailpage = GenericXLogRegisterBuffer(state, tailbuf, 0);
			hs_page_dir(tailpage)->next = newblk;
		}
		else
		{
			meta->dir_head = newblk;
		}

		meta->dir_tail = newblk;
		meta->stripe_pages++;
	}
	else
	{
		dirpage = hs_page_dir(GenericXLogRegisterBuffer(state, tailbuf, 0));
	}

	dirpage->entries[dirpage->nentries++] = *entry;
	meta->nstripes++;
	meta->nsegments += entry->nsegments;
	meta->nrows += entry->nrows;
	meta->stripe_pages += entry->npages;
	GenericXLogFinish(state);

	if (BufferIsValid(newbuf))
	{
		UnlockReleaseBuffer(newbuf);
	}

	if (BufferIsValid(tailbuf))
	{
		UnlockReleaseBuffer(tailbuf);
	}

	UnlockReleaseBuffer(metabuf);
}

/*
 * Reserve a stripe id and row ids for a stripe.
 */
static void
hs_reserve_rowids(Relation rel, uint64 nrowids, uint32 *stripe_id, uint64 *first_rowid)
{
	Buffer metabuf = hs_read_metapage(rel, BUFFER_LOCK_EXCLUSIVE);
	GenericXLogState *state = GenericXLogStart(rel);
	HyperstripeMeta *meta = hs_page_meta(GenericXLogRegisterBuffer(state, metabuf, 0));

	if (meta->next_rowid + nrowids > HS_MAX_ROWID)
	{
		GenericXLogAbort(state);
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("out of row ids in relation \"%s\"", RelationGetRelationName(rel)),
				 errhint("Rewrite the relation, for example with VACUUM FULL.")));
	}

	*stripe_id = meta->next_stripe_id++;
	*first_rowid = meta->next_rowid;
	meta->next_rowid += nrowids;
	GenericXLogFinish(state);
	UnlockReleaseBuffer(metabuf);
}

/*
 * Copy bytes of a stripe's stream into dst.
 */
static void
hs_read_stream(Relation rel, const HyperstripeDirEntry *entry, uint64 offset, uint32 len, char *dst)
{
	while (len > 0)
	{
		const uint32 seqno = offset / HS_PAYLOAD_SIZE;
		const uint32 inpage = offset % HS_PAYLOAD_SIZE;
		const uint32 n = Min(len, HS_PAYLOAD_SIZE - inpage);
		const BlockNumber blkno = entry->first_block + seqno;
		Buffer buf;
		Page page;

		if (seqno >= entry->npages)
		{
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("read past the end of stripe %u in relation \"%s\"",
							entry->stripe_id,
							RelationGetRelationName(rel))));
		}

		buf = ReadBuffer(rel, blkno);
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		page = BufferGetPage(buf);
		hs_check_page(rel, page, blkno, HS_MAGIC_DATA, entry->stripe_id);
		memcpy(dst, hs_page_payload(page) + inpage, n);
		UnlockReleaseBuffer(buf);

		dst += n;
		offset += n;
		len -= n;
	}
}

static int16 *
hs_alloc_attoffs(int n)
{
	int16 *attoffs = palloc(sizeof(int16) * Max(n, 1));

	for (int i = 0; i < n; i++)
	{
		attoffs[i] = -1;
	}

	return attoffs;
}

/*
 * Read and decode the footer of a stripe. The footer starts with one
 * reference, and is freed when the last reference is dropped.
 */
HyperstripeFooter *
hs_footer_read(Relation rel, const HyperstripeDirEntry *entry, MemoryContext parent)
{
	MemoryContext mcxt = AllocSetContextCreate(parent, "Hyperstripe footer", ALLOCSET_SMALL_SIZES);
	MemoryContext oldmcxt = MemoryContextSwitchTo(mcxt);
	HyperstripeFooter *footer = palloc0(sizeof(HyperstripeFooter));
	char *buf = palloc(entry->footer_len);
	const HyperstripeFooterHeader *hdr = (const HyperstripeFooterHeader *) buf;
	const int natts_table = RelationGetDescr(rel)->natts;
	Oid compressed_typid = InvalidOid;
	char *p;
	int ndata = 0;

	hs_read_stream(rel, entry, entry->footer_offset, entry->footer_len, buf);

	if (hdr->magic != HS_MAGIC_FOOTER || hdr->nsegments != entry->nsegments)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("invalid footer of stripe %u in relation \"%s\"",
						entry->stripe_id,
						RelationGetRelationName(rel))));
	}

	footer->entry = *entry;
	footer->mcxt = mcxt;
	footer->refcount = 1;
	footer->nsegments = hdr->nsegments;
	footer->natts = hdr->natts;
	footer->ndata = hdr->ndata;
	p = buf + MAXALIGN(sizeof(HyperstripeFooterHeader));
	footer->attrs = (HyperstripeAttr *) p;
	p += MAXALIGN(sizeof(HyperstripeAttr) * footer->natts);
	footer->segments = (HyperstripeSegment *) p;
	p += MAXALIGN(sizeof(HyperstripeSegment) * footer->nsegments);
	footer->chunks = (HyperstripeChunk *) p;
	footer->meta = buf + hdr->meta_offset;

	footer->meta_desc = CreateTemplateTupleDesc(footer->natts);
	footer->natts_table = natts_table;
	footer->data_index = hs_alloc_attoffs(natts_table);
	footer->segmentby_attoff = hs_alloc_attoffs(natts_table);
	footer->min_attoff = hs_alloc_attoffs(natts_table);
	footer->max_attoff = hs_alloc_attoffs(natts_table);
	footer->bloom_attoff = hs_alloc_attoffs(natts_table);

	for (int i = 0; i < footer->natts; i++)
	{
		const HyperstripeAttr *attr = &footer->attrs[i];
		const bool has_column = attr->attnum > 0 && attr->attnum <= natts_table;
		const int attoff = has_column ? AttrNumberGetAttrOffset(attr->attnum) : -1;

		TupleDescInitEntry(footer->meta_desc,
						   AttrOffsetGetAttrNumber(i),
						   NULL,
						   attr->typid,
						   attr->typmod,
						   0);
		TupleDescInitEntryCollation(footer->meta_desc, AttrOffsetGetAttrNumber(i), attr->collation);

		switch ((HyperstripeAttrRole) attr->role)
		{
			case HS_ROLE_DATA:
				compressed_typid = attr->typid;
				if (has_column)
				{
					footer->data_index[attoff] = ndata;
				}
				ndata++;
				break;
			case HS_ROLE_SEGMENTBY:
				if (has_column)
				{
					footer->segmentby_attoff[attoff] = i;
				}
				break;
			case HS_ROLE_MIN:
				if (has_column)
				{
					footer->min_attoff[attoff] = i;
				}
				break;
			case HS_ROLE_MAX:
				if (has_column)
				{
					footer->max_attoff[attoff] = i;
				}
				break;
			case HS_ROLE_BLOOM:
				if (has_column)
				{
					footer->bloom_attoff[attoff] = i;
				}
				break;
			case HS_ROLE_COUNT:
			case HS_ROLE_OTHER:
				break;
		}
	}

	TupleDescFinalize(footer->meta_desc);
	Ensure(ndata == footer->ndata, "invalid number of data columns in stripe footer");
	(void) compressed_typid;
	MemoryContextSwitchTo(oldmcxt);

	return footer;
}

void
hs_footer_pin(HyperstripeFooter *footer)
{
	Assert(footer->refcount > 0);
	footer->refcount++;
}

void
hs_footer_unpin(HyperstripeFooter *footer)
{
	Assert(footer->refcount > 0);

	if (--footer->refcount == 0)
	{
		MemoryContextDelete(footer->mcxt);
	}
}

/*
 * Find the segment that holds a row id, or -1 if the row id is in the gap
 * after a segment.
 */
int
hs_footer_find_segment(const HyperstripeFooter *footer, uint64 rowid)
{
	int lo = 0;
	int hi = footer->nsegments - 1;

	while (lo <= hi)
	{
		int mid = lo + (hi - lo) / 2;
		const HyperstripeSegment *seg = &footer->segments[mid];

		if (rowid < seg->first_rowid)
		{
			hi = mid - 1;
		}
		else if (rowid >= seg->first_rowid + seg->nrows)
		{
			lo = mid + 1;
		}
		else
		{
			return mid;
		}
	}

	return -1;
}

MinimalTuple
hs_footer_segment_meta(const HyperstripeFooter *footer, int segment)
{
	Assert(segment >= 0 && segment < footer->nsegments);
	return (MinimalTuple) (footer->meta + footer->segments[segment].meta_offset);
}

/*
 * Read a column chunk into memory. Returns NULL if the chunk is NULL.
 */
struct varlena *
hs_read_chunk(Relation rel, const HyperstripeFooter *footer, int segment, int data_index,
			  MemoryContext mcxt)
{
	const HyperstripeChunk *chunk;
	char *data;

	Assert(segment >= 0 && segment < footer->nsegments);
	Assert(data_index >= 0 && data_index < footer->ndata);

	chunk = &footer->chunks[segment * footer->ndata + data_index];

	if (chunk->len == 0)
	{
		return NULL;
	}

	data = MemoryContextAlloc(mcxt, chunk->len);
	hs_read_stream(rel, &footer->entry, chunk->offset, chunk->len, data);
	Assert(VARSIZE_ANY(data) == chunk->len);

	return (struct varlena *) data;
}

/*
 * Check if a stripe is visible to a snapshot.
 *
 * A stripe has one xmin for all its rows.
 */
bool
hs_stripe_is_visible(const HyperstripeDirEntry *entry, Snapshot snapshot)
{
	const TransactionId xmin = entry->xmin;

	if (TransactionIdIsValid(entry->xmax))
	{
		/* Stripes are not removed yet */
		elog(ERROR, "removed stripes are not supported");
	}

	if (xmin == FrozenTransactionId || snapshot->snapshot_type == SNAPSHOT_ANY)
	{
		return true;
	}

	if (TransactionIdIsCurrentTransactionId(xmin))
	{
		return true;
	}

	switch (snapshot->snapshot_type)
	{
		case SNAPSHOT_MVCC:
			if (XidInMVCCSnapshot(xmin, snapshot))
			{
				return false;
			}
			return TransactionIdDidCommit(xmin);
		case SNAPSHOT_DIRTY:
			/*
			 * Rows of a transaction in progress are visible, and the caller
			 * learns of the transaction through the snapshot, as from
			 * heapam, to wait for it.
			 */
			snapshot->xmin = snapshot->xmax = InvalidTransactionId;
			if (TransactionIdIsInProgress(xmin))
			{
				snapshot->xmin = xmin;
				return true;
			}
			return TransactionIdDidCommit(xmin);
		case SNAPSHOT_NON_VACUUMABLE:
			/* An inserting transaction in progress is visible */
			if (TransactionIdIsInProgress(xmin))
			{
				return true;
			}
			return TransactionIdDidCommit(xmin);
		default:
			return !TransactionIdIsInProgress(xmin) && TransactionIdDidCommit(xmin);
	}
}

/* ------------------------------------------------------------------------
 * Stripe writer
 * ------------------------------------------------------------------------
 */

typedef struct HyperstripePendingSegment
{
	uint32 nrows;
	struct varlena **chunks; /* ndata column chunks, NULL if the chunk is NULL */
	MinimalTuple meta;
} HyperstripePendingSegment;

struct HyperstripeWriter
{
	Relation rel;
	MemoryContext mcxt;		   /* Writer state */
	MemoryContext stripe_mcxt; /* Pending segments, reset per stripe */
	TupleDesc compressed_desc;
	int natts;
	int ndata;
	HyperstripeAttr *attrs;
	int16 *data_attoffs; /* Attribute offsets of the data attributes */
	int count_attoff;
	Datum *values;
	bool *nulls;
	HyperstripePendingSegment *segments;
	int nsegments;
	int capacity;
	Size bytes;
	uint64 stripe_rows;
	uint64 total_rows;
};

HyperstripeWriter *
hs_writer_begin(Relation rel, TupleDesc compressed_desc, const HyperstripeAttr *attrs)
{
	MemoryContext mcxt =
		AllocSetContextCreate(CurrentMemoryContext, "Hyperstripe writer", ALLOCSET_DEFAULT_SIZES);
	HyperstripeWriter *writer = MemoryContextAllocZero(mcxt, sizeof(HyperstripeWriter));
	MemoryContext oldmcxt = MemoryContextSwitchTo(mcxt);

	writer->rel = rel;
	writer->mcxt = mcxt;
	writer->stripe_mcxt =
		AllocSetContextCreate(mcxt, "Hyperstripe pending segments", ALLOCSET_DEFAULT_SIZES);
	writer->compressed_desc = CreateTupleDescCopy(compressed_desc);
	writer->natts = compressed_desc->natts;
	writer->attrs = palloc(sizeof(HyperstripeAttr) * writer->natts);
	memcpy(writer->attrs, attrs, sizeof(HyperstripeAttr) * writer->natts);
	writer->data_attoffs = palloc(sizeof(int16) * writer->natts);
	writer->count_attoff = -1;

	for (int i = 0; i < writer->natts; i++)
	{
		if (attrs[i].role == HS_ROLE_DATA)
		{
			writer->data_attoffs[writer->ndata++] = i;
		}
		else if (attrs[i].role == HS_ROLE_COUNT)
		{
			writer->count_attoff = i;
		}
	}

	Ensure(writer->count_attoff >= 0, "no count attribute in compressed schema");

	writer->values = palloc(sizeof(Datum) * writer->natts);
	writer->nulls = palloc(sizeof(bool) * writer->natts);
	writer->capacity = 64;
	writer->segments = palloc(sizeof(HyperstripePendingSegment) * writer->capacity);
	MemoryContextSwitchTo(oldmcxt);

	hs_ensure_metapage(rel);

	return writer;
}

uint64
hs_writer_rows(const HyperstripeWriter *writer)
{
	return writer->total_rows;
}

/*
 * Allocate the pages of a stripe. Pages are extended one at a time and
 * returned locked, so that heapam never takes one of them for rows.
 */
static Buffer *
hs_allocate_pages(Relation rel, uint32 npages)
{
	Buffer *buffers = palloc(sizeof(Buffer) * npages);

	for (uint32 i = 0; i < npages; i++)
	{
		buffers[i] = ExtendBufferedRel(BMR_REL(rel), MAIN_FORKNUM, NULL, EB_LOCK_FIRST);

		if (i > 0 && BufferGetBlockNumber(buffers[i]) != BufferGetBlockNumber(buffers[i - 1]) + 1)
		{
			/* Concurrent extensions are not possible during conversion */
			elog(ERROR,
				 "stripe pages of relation \"%s\" are not contiguous",
				 RelationGetRelationName(rel));
		}
	}

	return buffers;
}

static void
hs_writer_flush_stripe(HyperstripeWriter *writer)
{
	Relation rel = writer->rel;
	MemoryContext oldmcxt;
	HyperstripeDirEntry entry = { 0 };
	HyperstripeFooterHeader *hdr;
	HyperstripeAttr *fattrs;
	HyperstripeSegment *fsegs;
	HyperstripeChunk *fchunks;
	Size data_len = 0;
	Size footer_len;
	Size meta_len = 0;
	Size stream_len;
	char *stream;
	char *p;
	uint64 rowids = 0;
	uint64 rowid;
	uint32 npages;
	Buffer *buffers;

	if (writer->nsegments == 0)
	{
		return;
	}

	oldmcxt = MemoryContextSwitchTo(writer->stripe_mcxt);

	/* Row ids used by the stripe, with each segment 256-aligned */
	for (int s = 0; s < writer->nsegments; s++)
	{
		rowids += TYPEALIGN(HS_ROWS_PER_BLOCK, writer->segments[s].nrows);
	}

	for (int s = 0; s < writer->nsegments; s++)
	{
		const HyperstripePendingSegment *seg = &writer->segments[s];

		for (int d = 0; d < writer->ndata; d++)
		{
			if (seg->chunks[d] != NULL)
			{
				data_len += VARSIZE_ANY(seg->chunks[d]);
			}
		}

		meta_len += MAXALIGN(seg->meta->t_len);
	}

	footer_len = MAXALIGN(sizeof(HyperstripeFooterHeader)) +
				 MAXALIGN(sizeof(HyperstripeAttr) * writer->natts) +
				 MAXALIGN(sizeof(HyperstripeSegment) * writer->nsegments) +
				 MAXALIGN(sizeof(HyperstripeChunk) * writer->nsegments * writer->ndata) + meta_len;
	stream_len = data_len + footer_len;

	if (stream_len > PG_UINT32_MAX)
	{
		elog(ERROR, "stripe too large");
	}

	npages = (stream_len + HS_PAYLOAD_SIZE - 1) / HS_PAYLOAD_SIZE;
	hs_reserve_rowids(rel, rowids, &entry.stripe_id, &entry.first_rowid);

	/* Lay out the stream: column chunks, column by column, then the footer */
	stream = palloc(stream_len);
	p = stream + data_len;
	hdr = (HyperstripeFooterHeader *) p;
	hdr->magic = HS_MAGIC_FOOTER;
	hdr->nsegments = writer->nsegments;
	hdr->natts = writer->natts;
	hdr->ndata = writer->ndata;
	p += MAXALIGN(sizeof(HyperstripeFooterHeader));
	fattrs = (HyperstripeAttr *) p;
	memcpy(fattrs, writer->attrs, sizeof(HyperstripeAttr) * writer->natts);
	p += MAXALIGN(sizeof(HyperstripeAttr) * writer->natts);
	fsegs = (HyperstripeSegment *) p;
	p += MAXALIGN(sizeof(HyperstripeSegment) * writer->nsegments);
	fchunks = (HyperstripeChunk *) p;
	p += MAXALIGN(sizeof(HyperstripeChunk) * writer->nsegments * writer->ndata);
	hdr->meta_offset = p - (stream + data_len);

	{
		Size offset = 0;

		for (int d = 0; d < writer->ndata; d++)
		{
			for (int s = 0; s < writer->nsegments; s++)
			{
				const struct varlena *chunk = writer->segments[s].chunks[d];
				HyperstripeChunk *fchunk = &fchunks[s * writer->ndata + d];

				if (chunk == NULL)
				{
					fchunk->offset = 0;
					fchunk->len = 0;
					continue;
				}

				fchunk->offset = offset;
				fchunk->len = VARSIZE_ANY(chunk);
				memcpy(stream + offset, chunk, fchunk->len);
				offset += fchunk->len;
			}
		}

		Assert(offset == data_len);
	}

	rowid = entry.first_rowid;

	for (int s = 0; s < writer->nsegments; s++)
	{
		const HyperstripePendingSegment *seg = &writer->segments[s];

		fsegs[s].first_rowid = rowid;
		fsegs[s].nrows = seg->nrows;
		fsegs[s].meta_offset = p - (stream + data_len) - hdr->meta_offset;
		memcpy(p, seg->meta, seg->meta->t_len);
		p += MAXALIGN(seg->meta->t_len);
		rowid += TYPEALIGN(HS_ROWS_PER_BLOCK, seg->nrows);
	}

	Assert(p == stream + stream_len);

	/* Write the pages */
	buffers = hs_allocate_pages(rel, npages);
	entry.first_block = BufferGetBlockNumber(buffers[0]);

	for (uint32 i = 0; i < npages; i++)
	{
		Page page = BufferGetPage(buffers[i]);
		const Size offset = (Size) i * HS_PAYLOAD_SIZE;
		const Size n = Min(stream_len - offset, HS_PAYLOAD_SIZE);

		START_CRIT_SECTION();
		hs_page_init(page, HS_MAGIC_DATA, entry.stripe_id, i);
		memcpy(hs_page_payload(page), stream + offset, n);
		hs_page_trailer(page)->used = n;
		MarkBufferDirty(buffers[i]);

		if (RelationNeedsWAL(rel))
		{
			log_newpage_buffer(buffers[i], true);
		}

		END_CRIT_SECTION();
		UnlockReleaseBuffer(buffers[i]);
	}

	entry.nsegments = writer->nsegments;
	entry.xmin = GetCurrentTransactionId();
	entry.xmax = InvalidTransactionId;
	entry.end_rowid = entry.first_rowid + rowids;
	entry.nrows = writer->stripe_rows;
	entry.npages = npages;
	entry.footer_offset = data_len;
	entry.footer_len = footer_len;
	hs_directory_append(rel, &entry);
	CacheInvalidateRelcache(rel);

	MemoryContextSwitchTo(oldmcxt);
	MemoryContextReset(writer->stripe_mcxt);
	writer->nsegments = 0;
	writer->bytes = 0;
	writer->stripe_rows = 0;
}

/*
 * Add a segment, as a tuple of the compressed schema.
 */
void
hs_writer_add_segment(HyperstripeWriter *writer, HeapTuple compressed_tuple)
{
	MemoryContext oldmcxt = MemoryContextSwitchTo(writer->stripe_mcxt);
	HyperstripePendingSegment *seg;
	int32 nrows;

	heap_deform_tuple(compressed_tuple, writer->compressed_desc, writer->values, writer->nulls);
	Assert(!writer->nulls[writer->count_attoff]);
	nrows = DatumGetInt32(writer->values[writer->count_attoff]);
	Ensure(nrows > 0 && nrows <= HS_MAX_SEGMENT_ROWS, "invalid segment row count %d", nrows);

	if (writer->nsegments == writer->capacity)
	{
		writer->capacity *= 2;
		writer->segments =
			repalloc(writer->segments, sizeof(HyperstripePendingSegment) * writer->capacity);
	}

	seg = &writer->segments[writer->nsegments++];
	seg->nrows = nrows;
	seg->chunks = palloc0(sizeof(struct varlena *) * Max(writer->ndata, 1));

	for (int d = 0; d < writer->ndata; d++)
	{
		const int attoff = writer->data_attoffs[d];

		if (!writer->nulls[attoff])
		{
			seg->chunks[d] = PG_DETOAST_DATUM_COPY(writer->values[attoff]);
			writer->bytes += VARSIZE_ANY(seg->chunks[d]);
		}

		/* The metadata tuple has everything but the data */
		writer->nulls[attoff] = true;
	}

	seg->meta = heap_form_minimal_tuple(writer->compressed_desc, writer->values, writer->nulls, 0);
	writer->bytes += seg->meta->t_len;
	writer->stripe_rows += nrows;
	writer->total_rows += nrows;
	MemoryContextSwitchTo(oldmcxt);

	if (writer->stripe_rows >= HS_STRIPE_MAX_ROWS || writer->bytes >= HS_STRIPE_MAX_BYTES)
	{
		hs_writer_flush_stripe(writer);
	}
}

void
hs_writer_finish(HyperstripeWriter *writer)
{
	hs_writer_flush_stripe(writer);
	MemoryContextDelete(writer->mcxt);
}

#endif /* PG18_GE */
