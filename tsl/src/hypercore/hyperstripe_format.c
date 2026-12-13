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
#include <catalog/pg_type.h>
#include <lib/ilist.h>
#include <miscadmin.h>
#include <storage/bufmgr.h>
#include <storage/lmgr.h>
#include <storage/procarray.h>
#include <utils/datum.h>
#include <utils/hsearch.h>
#include <utils/inval.h>
#include <utils/memutils.h>
#include <utils/snapmgr.h>
#include <utils/typcache.h>

#include "debug_assert.h"
#include "guc.h"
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
	trailer->next = InvalidBlockNumber;
	trailer->run_left = 0;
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

static inline HyperstripeDirMapEntry *
hs_page_dirmap(Page page)
{
	return (HyperstripeDirMapEntry *) (hs_page_payload(page) + HS_DIRMAP_OFFSET);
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
		meta->features_incompat = 0;
		meta->features_compat = 0;
		meta->nstripes = 0;
		meta->next_stripe_id = 1;
		meta->ndirpages = 0;
		meta->next_rowid = HS_FIRST_ROWID;
		meta->nsegments = 0;
		meta->nrows = 0;
		meta->stripe_pages = 0;
		/* The metapage has fixed areas for the settings and the map */
		hs_page_trailer(page)->used = HS_PAYLOAD_SIZE;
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

	if ((hs_page_meta(page)->features_incompat & ~HS_FEATURES_INCOMPAT_KNOWN) != 0)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("relation \"%s\" uses unsupported hyperstripe features",
						RelationGetRelationName(rel)),
				 errdetail("Incompatible feature flags: %08X.",
						   hs_page_meta(page)->features_incompat & ~HS_FEATURES_INCOMPAT_KNOWN)));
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
}

void
hs_write_settings(Relation rel, const HyperstripeSettings *settings)
{
	const Size size = hs_settings_size(settings->nsegmentby, settings->norderby);
	GenericXLogState *state;
	Buffer buf;

	if (size > HS_SETTINGS_MAX_SIZE)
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
 * Read the map of the directory pages from the metapage.
 */
static HyperstripeDirMapEntry *
hs_dirmap_read(Relation rel, uint32 *ndirpages, uint32 *nstripes)
{
	Buffer buf = hs_read_metapage(rel, BUFFER_LOCK_SHARE);
	Page page = BufferGetPage(buf);
	const HyperstripeMeta *meta = hs_page_meta(page);
	HyperstripeDirMapEntry *map = palloc(sizeof(HyperstripeDirMapEntry) * Max(meta->ndirpages, 1));

	memcpy(map, hs_page_dirmap(page), sizeof(HyperstripeDirMapEntry) * meta->ndirpages);
	*ndirpages = meta->ndirpages;

	if (nstripes != NULL)
	{
		*nstripes = meta->nstripes;
	}

	UnlockReleaseBuffer(buf);

	return map;
}

/*
 * Read the stripe directory.
 *
 * An entry added after the metapage is read is missed, which is fine: the
 * transaction that adds it is not visible to the caller's snapshot.
 *
 * This copies the whole directory, which is bounded by HS_DIRMAP_MAX at
 * about 3.4 MiB. Every scan does it when it begins, and so does a TID
 * lookup whose stripe is not in its copy, however few stripes they touch.
 * That is cheap while relations have few stripes.
 *
 * TODO: With many stripes, look up single TIDs with hs_directory_lookup(),
 * which reads two pages, and let scans walk the directory pages one at a
 * time instead of copying them.
 */
HyperstripeDirectory *
hs_directory_read(Relation rel, MemoryContext mcxt)
{
	HyperstripeDirectory *dir = MemoryContextAllocZero(mcxt, sizeof(HyperstripeDirectory));
	HyperstripeDirMapEntry *map;
	uint32 ndirpages;
	uint32 nstripes;
	int n = 0;

	if (!hs_relation_has_metapage(rel))
	{
		return dir;
	}

	map = hs_dirmap_read(rel, &ndirpages, &nstripes);
	dir->entries = MemoryContextAlloc(mcxt, sizeof(HyperstripeDirEntry) * Max(nstripes, 1));

	for (uint32 i = 0; i < ndirpages; i++)
	{
		Buffer buf = ReadBuffer(rel, map[i].blkno);
		const HyperstripeDirPage *dirpage;

		LockBuffer(buf, BUFFER_LOCK_SHARE);
		hs_check_page(rel, BufferGetPage(buf), map[i].blkno, HS_MAGIC_DIRECTORY, 0);
		dirpage = hs_page_dir(BufferGetPage(buf));

		if (n + dirpage->nentries > nstripes)
		{
			nstripes = n + dirpage->nentries;
			dir->entries = repalloc(dir->entries, sizeof(HyperstripeDirEntry) * nstripes);
		}

		memcpy(&dir->entries[n], dirpage->entries, sizeof(HyperstripeDirEntry) * dirpage->nentries);
		n += dirpage->nentries;
		UnlockReleaseBuffer(buf);
	}

	pfree(map);
	dir->nentries = n;

	return dir;
}

/*
 * Look up the stripe that holds a row id, reading the metapage and one
 * directory page.
 */
bool
hs_directory_lookup(Relation rel, uint64 rowid, HyperstripeDirEntry *entry)
{
	HyperstripeDirMapEntry *map;
	uint32 ndirpages;
	int lo = 0;
	int hi;
	int page = -1;
	bool found = false;

	if (!hs_relation_has_metapage(rel))
	{
		return false;
	}

	map = hs_dirmap_read(rel, &ndirpages, NULL);
	hi = (int) ndirpages - 1;

	/* The last directory page that starts at or before the row id */
	while (lo <= hi)
	{
		int mid = lo + (hi - lo) / 2;

		if (map[mid].first_rowid <= rowid)
		{
			page = mid;
			lo = mid + 1;
		}
		else
		{
			hi = mid - 1;
		}
	}

	if (page >= 0)
	{
		Buffer buf = ReadBuffer(rel, map[page].blkno);
		const HyperstripeDirPage *dirpage;

		LockBuffer(buf, BUFFER_LOCK_SHARE);
		hs_check_page(rel, BufferGetPage(buf), map[page].blkno, HS_MAGIC_DIRECTORY, 0);
		dirpage = hs_page_dir(BufferGetPage(buf));
		lo = 0;
		hi = (int) dirpage->nentries - 1;

		while (lo <= hi)
		{
			int mid = lo + (hi - lo) / 2;
			const HyperstripeDirEntry *e = &dirpage->entries[mid];

			if (rowid < e->first_rowid)
			{
				hi = mid - 1;
			}
			else if (rowid >= e->end_rowid)
			{
				lo = mid + 1;
			}
			else
			{
				*entry = *e;
				found = true;
				break;
			}
		}

		UnlockReleaseBuffer(buf);
	}

	pfree(map);

	return found;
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
 * Append an entry to the last directory page, or to a new directory page
 * that is added to the map. Only uses its arguments, so that it can serve as
 * the redo of the change.
 */
static void
hs_dir_apply_append(Page metapage, Page tailpage, Page newpage, BlockNumber newblk,
					const HyperstripeDirEntry *entry)
{
	HyperstripeMeta *meta = hs_page_meta(metapage);
	Page page = tailpage;
	HyperstripeDirPage *dirpage;

	if (newpage != NULL)
	{
		HyperstripeDirMapEntry *map = &hs_page_dirmap(metapage)[meta->ndirpages];

		hs_page_init(newpage, HS_MAGIC_DIRECTORY, 0, 0);
		hs_page_dir(newpage)->nentries = 0;
		map->blkno = newblk;
		map->pad = 0;
		map->first_rowid = entry->first_rowid;
		meta->ndirpages++;
		meta->stripe_pages++;
		page = newpage;
	}

	dirpage = hs_page_dir(page);
	dirpage->entries[dirpage->nentries++] = *entry;
	hs_page_trailer(page)->used =
		offsetof(HyperstripeDirPage, entries) + sizeof(HyperstripeDirEntry) * dirpage->nentries;
	meta->nstripes++;
	meta->nsegments += entry->nsegments;
	meta->nrows += entry->nrows;
	meta->stripe_pages += entry->npages;
}

/*
 * Add a stripe's entry to the directory. Entries are in row id order, since
 * row ids are allocated in increasing order under the metapage lock.
 */
static void
hs_directory_append(Relation rel, const HyperstripeDirEntry *entry)
{
	Buffer metabuf = hs_read_metapage(rel, BUFFER_LOCK_EXCLUSIVE);
	const HyperstripeMeta *meta = hs_page_meta(BufferGetPage(metabuf));
	Buffer tailbuf = InvalidBuffer;
	Buffer newbuf = InvalidBuffer;
	GenericXLogState *state;
	Page metapage;
	Page tailpage = NULL;
	Page newpage = NULL;

	if (meta->ndirpages > 0)
	{
		const BlockNumber tail = hs_page_dirmap(BufferGetPage(metabuf))[meta->ndirpages - 1].blkno;

		tailbuf = ReadBuffer(rel, tail);
		LockBuffer(tailbuf, BUFFER_LOCK_EXCLUSIVE);
		hs_check_page(rel, BufferGetPage(tailbuf), tail, HS_MAGIC_DIRECTORY, 0);

		if (hs_page_dir(BufferGetPage(tailbuf))->nentries >= HS_DIR_ENTRIES_PER_PAGE)
		{
			UnlockReleaseBuffer(tailbuf);
			tailbuf = InvalidBuffer;
		}
	}

	if (!BufferIsValid(tailbuf))
	{
		if (meta->ndirpages >= HS_DIRMAP_MAX)
		{
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("too many stripes in relation \"%s\"", RelationGetRelationName(rel)),
					 errhint("Rewrite the relation to merge its stripes.")));
		}

		newbuf = ExtendBufferedRel(BMR_REL(rel), MAIN_FORKNUM, NULL, EB_LOCK_FIRST);
	}

	state = GenericXLogStart(rel);
	metapage = GenericXLogRegisterBuffer(state, metabuf, 0);

	if (BufferIsValid(tailbuf))
	{
		tailpage = GenericXLogRegisterBuffer(state, tailbuf, 0);
	}

	if (BufferIsValid(newbuf))
	{
		newpage = GenericXLogRegisterBuffer(state, newbuf, GENERIC_XLOG_FULL_IMAGE);
	}

	hs_dir_apply_append(metapage,
						tailpage,
						newpage,
						BufferIsValid(newbuf) ? BufferGetBlockNumber(newbuf) : InvalidBlockNumber,
						entry);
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
 * Set the xmin and flags of entries of a directory page. Only uses its
 * arguments, so that it can serve as the redo of the change.
 */
static void
hs_dir_apply_set_states(Page page, int n, const uint16 *indexes, const TransactionId *xmins,
						const uint8 *flags)
{
	HyperstripeDirPage *dirpage = hs_page_dir(page);

	for (int i = 0; i < n; i++)
	{
		Assert(indexes[i] < dirpage->nentries);
		dirpage->entries[indexes[i]].xmin = xmins[i];
		dirpage->entries[indexes[i]].flags = flags[i];
	}
}

/*
 * Freeze the stripes written by committed transactions that precede the
 * cutoff, and mark those written by aborted ones dead, so that the status of
 * their transactions is never needed again. VACUUM does this before the
 * relation's frozen transaction id can pass the stripes' transactions.
 */
void
hs_freeze_stripes(Relation rel, TransactionId cutoff)
{
	HyperstripeDirMapEntry *map;
	uint32 ndirpages;

	if (!hs_relation_has_metapage(rel))
	{
		return;
	}

	map = hs_dirmap_read(rel, &ndirpages, NULL);

	for (uint32 i = 0; i < ndirpages; i++)
	{
		uint16 indexes[HS_DIR_ENTRIES_PER_PAGE];
		TransactionId xmins[HS_DIR_ENTRIES_PER_PAGE];
		uint8 flags[HS_DIR_ENTRIES_PER_PAGE];
		Buffer buf = ReadBuffer(rel, map[i].blkno);
		const HyperstripeDirPage *dirpage;
		int n = 0;

		LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
		hs_check_page(rel, BufferGetPage(buf), map[i].blkno, HS_MAGIC_DIRECTORY, 0);
		dirpage = hs_page_dir(BufferGetPage(buf));

		for (uint32 e = 0; e < dirpage->nentries; e++)
		{
			const HyperstripeDirEntry *entry = &dirpage->entries[e];

			if ((entry->flags & HS_DIRENT_DEAD) != 0 || !TransactionIdIsNormal(entry->xmin) ||
				!TransactionIdPrecedes(entry->xmin, cutoff))
			{
				continue;
			}

			indexes[n] = e;

			if (TransactionIdDidCommit(entry->xmin))
			{
				xmins[n] = FrozenTransactionId;
				flags[n] = entry->flags;
			}
			else
			{
				/* Aborted, or in progress when the server crashed */
				xmins[n] = entry->xmin;
				flags[n] = entry->flags | HS_DIRENT_DEAD;
			}

			n++;
		}

		if (n > 0)
		{
			GenericXLogState *state = GenericXLogStart(rel);

			hs_dir_apply_set_states(GenericXLogRegisterBuffer(state, buf, 0),
									n,
									indexes,
									xmins,
									flags);
			GenericXLogFinish(state);
		}

		UnlockReleaseBuffer(buf);
	}

	pfree(map);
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
 * The block of a page of a stripe, by its position in the stripe.
 */
static BlockNumber
hs_run_block(const HyperstripeRun *runs, int nruns, uint32 seqno)
{
	for (int i = 0; i < nruns; i++)
	{
		if (seqno < runs[i].npages)
		{
			return runs[i].start + seqno;
		}

		seqno -= runs[i].npages;
	}

	return InvalidBlockNumber;
}

/*
 * Add the blocks of a segment's column chunk to blocks, which has room for
 * HS_CHUNK_MAX_BLOCKS(len) of them, except a first block equal to
 * last_block, which the chunk before it in the stream ends on. Returns the
 * number of blocks added, and sets last_block to the last.
 */
int
hs_chunk_blocks(const HyperstripeFooter *footer, int segment, int data_index,
				BlockNumber *last_block, BlockNumber *blocks)
{
	const HyperstripeChunk *chunk = &footer->chunks[segment * footer->ndata + data_index];
	int n = 0;

	if (chunk->len == 0)
	{
		return 0;
	}

	for (uint32 seqno = chunk->offset / HS_PAYLOAD_SIZE;
		 seqno <= (chunk->offset + chunk->len - 1) / HS_PAYLOAD_SIZE;
		 seqno++)
	{
		const BlockNumber blkno = hs_run_block(footer->runs, footer->nruns, seqno);

		if (!BlockNumberIsValid(blkno))
		{
			break;
		}

		if (blkno != *last_block)
		{
			blocks[n++] = blkno;
			*last_block = blkno;
		}
	}

	return n;
}

/*
 * Prefetch the pages of a stripe's footer. The directory entry gives only
 * the first page, and the rest follow it if it is in the first run, which
 * it is unless the stripe has more than one run.
 */
void
hs_prefetch_footer(Relation rel, const HyperstripeDirEntry *entry)
{
#ifdef USE_PREFETCH
	const uint32 inpage = entry->footer_offset % HS_PAYLOAD_SIZE;
	const BlockNumber run_end = entry->first_run.start + entry->first_run.npages;
	uint32 npages = 1;

	if (entry->footer_block >= entry->first_run.start && entry->footer_block < run_end)
	{
		npages = Min((inpage + entry->footer_len + HS_PAYLOAD_SIZE - 1) / HS_PAYLOAD_SIZE,
					 run_end - entry->footer_block);
	}

	for (uint32 i = 0; i < npages; i++)
	{
		(void) PrefetchBuffer(rel, MAIN_FORKNUM, entry->footer_block + i);
	}
#endif
}

/*
 * Copy bytes of a stripe's stream into dst.
 */
static void
hs_read_stream(Relation rel, uint32 stripe_id, const HyperstripeRun *runs, int nruns, uint64 offset,
			   uint32 len, char *dst)
{
	while (len > 0)
	{
		const uint32 seqno = offset / HS_PAYLOAD_SIZE;
		const uint32 inpage = offset % HS_PAYLOAD_SIZE;
		const uint32 n = Min(len, HS_PAYLOAD_SIZE - inpage);
		const BlockNumber blkno = hs_run_block(runs, nruns, seqno);
		Buffer buf;
		Page page;

		if (!BlockNumberIsValid(blkno))
		{
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("read past the end of stripe %u in relation \"%s\"",
							stripe_id,
							RelationGetRelationName(rel))));
		}

		buf = ReadBuffer(rel, blkno);
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		page = BufferGetPage(buf);
		hs_check_page(rel, page, blkno, HS_MAGIC_DATA, stripe_id);
		memcpy(dst, hs_page_payload(page) + inpage, n);
		UnlockReleaseBuffer(buf);

		dst += n;
		offset += n;
		len -= n;
	}
}

/*
 * Copy the bytes of a stripe's footer, which starts at the page that the
 * directory entry gives and continues along the chain of the stripe's pages.
 * This needs no map of the stripe's pages, which is in the footer.
 */
static void
hs_read_footer_bytes(Relation rel, const HyperstripeDirEntry *entry, char *dst)
{
	BlockNumber blkno = entry->footer_block;
	uint32 inpage = entry->footer_offset % HS_PAYLOAD_SIZE;
	uint32 len = entry->footer_len;

	while (len > 0)
	{
		const uint32 n = Min(len, HS_PAYLOAD_SIZE - inpage);
		Buffer buf;
		Page page;

		if (!BlockNumberIsValid(blkno))
		{
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("footer of stripe %u in relation \"%s\" is cut short",
							entry->stripe_id,
							RelationGetRelationName(rel))));
		}

		buf = ReadBuffer(rel, blkno);
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		page = BufferGetPage(buf);
		hs_check_page(rel, page, blkno, HS_MAGIC_DATA, entry->stripe_id);
		memcpy(dst, hs_page_payload(page) + inpage, n);
		blkno = hs_page_trailer(page)->next;
		UnlockReleaseBuffer(buf);

		dst += n;
		len -= n;
		inpage = 0;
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

/* ------------------------------------------------------------------------
 * Footer cache
 *
 * Decoding a footer, and deforming the metadata tuples of its segments,
 * costs every scan of a stripe as much as filtering its segments does, so a
 * backend keeps decoded footers in a cache, up to a size set by
 * timescaledb.hyperstripe_footer_cache_size.
 *
 * The bytes of a stripe never change once written, so cached footers need no
 * invalidation. The key is the relation's file and the stripe id: a rewrite
 * or TRUNCATE gives the relation a new file, and stripe ids are not reused
 * within one. Should a dropped relation's file number be reused, its stale
 * footers do not match the new directory entries, which a hit checks.
 *
 * Readers do not use the cached footer directly. Each gets a
 * HyperstripeFooter of its own, in a memory context whose reset callback
 * drops the reader's reference on the shared data, so that an error that
 * frees the reader's memory frees the reference too.
 * ------------------------------------------------------------------------
 */

typedef struct HyperstripeFooterCacheKey
{
	RelFileLocator locator;
	uint32 stripe_id;
} HyperstripeFooterCacheKey;

struct HyperstripeFooterData
{
	HyperstripeFooterCacheKey key;
	MemoryContext mcxt; /* Holds this struct and everything it points to */
	int refcount;		/* Readers, plus one while in the cache */
	bool cached;
	Size size; /* Memory accounted to the cache */
	dlist_node lru;
	HyperstripeFooter footer; /* What readers' footers start from */
};

typedef struct HyperstripeFooterCacheEntry
{
	HyperstripeFooterCacheKey key;
	HyperstripeFooterData *data;
} HyperstripeFooterCacheEntry;

static HTAB *footer_cache = NULL;
static MemoryContext footer_cache_mcxt = NULL;
static dlist_head footer_cache_lru = DLIST_STATIC_INIT(footer_cache_lru);
static Size footer_cache_size = 0;

static void
hs_footer_data_release(HyperstripeFooterData *data)
{
	Assert(data->refcount > 0);

	if (--data->refcount == 0)
	{
		Assert(!data->cached);
		MemoryContextDelete(data->mcxt);
	}
}

static void
hs_footer_cache_remove(HyperstripeFooterData *data)
{
	Assert(data->cached);
	hash_search(footer_cache, &data->key, HASH_REMOVE, NULL);
	dlist_delete(&data->lru);
	footer_cache_size -= data->size;
	data->cached = false;
	hs_footer_data_release(data);
}

static Size
hs_footer_cache_limit(void)
{
	return (Size) ts_guc_hyperstripe_footer_cache_size * 1024;
}

/*
 * Evict the least recently used footers while the cache is over its limit.
 * Footers that readers hold stay alive until they let go.
 */
static void
hs_footer_cache_evict(void)
{
	while (footer_cache_size > hs_footer_cache_limit() && !dlist_is_empty(&footer_cache_lru))
	{
		hs_footer_cache_remove(dlist_tail_element(HyperstripeFooterData, lru, &footer_cache_lru));
	}
}

static void
hs_footer_cache_account(HyperstripeFooterData *data)
{
	const Size size = MemoryContextMemAllocated(data->mcxt, true);

	if (data->cached)
	{
		footer_cache_size += size - data->size;
	}

	data->size = size;
}

/*
 * Check that a cached footer is the one of the directory entry, and was
 * decoded for the relation's current columns.
 */
static bool
hs_footer_data_matches(const HyperstripeFooterData *data, Relation rel,
					   const HyperstripeDirEntry *entry)
{
	const HyperstripeDirEntry *cached = &data->footer.entry;

	return data->footer.natts_table == RelationGetDescr(rel)->natts &&
		   cached->first_rowid == entry->first_rowid && cached->end_rowid == entry->end_rowid &&
		   cached->nsegments == entry->nsegments && cached->nruns == entry->nruns &&
		   cached->footer_block == entry->footer_block &&
		   cached->footer_offset == entry->footer_offset && cached->footer_len == entry->footer_len;
}

/*
 * Read and decode the footer of a stripe into new shared data, with one
 * reference for the caller. The data is created in the current memory
 * context, so that an error frees it.
 */
static HyperstripeFooterData *
hs_footer_load(Relation rel, const HyperstripeDirEntry *entry)
{
	MemoryContext mcxt =
		AllocSetContextCreate(CurrentMemoryContext, "Hyperstripe footer", ALLOCSET_SMALL_SIZES);
	MemoryContext oldmcxt = MemoryContextSwitchTo(mcxt);
	HyperstripeFooterData *data = palloc0(sizeof(HyperstripeFooterData));
	HyperstripeFooter *footer = &data->footer;
	char *buf = palloc(entry->footer_len);
	const HyperstripeFooterHeader *hdr = (const HyperstripeFooterHeader *) buf;
	const int natts_table = RelationGetDescr(rel)->natts;
	const int16 *attnums;
	const uint8 *orderby_flags;
	HyperstripeSettings *settings = &footer->settings;
	char *p;
	int ndata = 0;

	hs_read_footer_bytes(rel, entry, buf);

	if (hdr->magic != HS_MAGIC_FOOTER || hdr->nsegments != entry->nsegments ||
		hdr->nruns != entry->nruns)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("invalid footer of stripe %u in relation \"%s\"",
						entry->stripe_id,
						RelationGetRelationName(rel))));
	}

	if (hdr->version != HS_FOOTER_VERSION || hdr->kind != HS_STRIPE_COLUMNAR)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("unsupported footer version %u or kind %u of stripe %u in relation \"%s\"",
						hdr->version,
						hdr->kind,
						entry->stripe_id,
						RelationGetRelationName(rel))));
	}

	data->mcxt = mcxt;
	data->refcount = 1;
	footer->entry = *entry;
	footer->data = data;
	footer->nsegments = hdr->nsegments;
	footer->natts = hdr->natts;
	footer->ndata = hdr->ndata;
	footer->nruns = hdr->nruns;
	footer->ngroups = hdr->ngroups;
	p = buf + MAXALIGN(sizeof(HyperstripeFooterHeader));
	footer->attrs = (HyperstripeAttr *) p;
	p += MAXALIGN(sizeof(HyperstripeAttr) * footer->natts);
	footer->runs = (HyperstripeRun *) p;
	p += MAXALIGN(sizeof(HyperstripeRun) * footer->nruns);
	attnums = (const int16 *) p;
	orderby_flags = (const uint8 *) (attnums + hdr->nsegmentby + hdr->norderby);
	p += MAXALIGN(sizeof(int16) * (hdr->nsegmentby + hdr->norderby) + hdr->norderby);
	footer->group_start = (uint32 *) p;
	p += MAXALIGN(sizeof(uint32) * footer->ngroups);
	footer->segments = (HyperstripeSegment *) p;
	p += MAXALIGN(sizeof(HyperstripeSegment) * footer->nsegments);
	footer->chunks = (HyperstripeChunk *) p;
	footer->stats = (MinimalTuple) (buf + hdr->stats_offset);
	footer->meta = buf + hdr->meta_offset;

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
		settings->orderby_desc[i] = (orderby_flags[i] & HS_ORDERBY_DESC) != 0;
		settings->orderby_nullsfirst[i] = (orderby_flags[i] & HS_ORDERBY_NULLSFIRST) != 0;
	}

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
	MemoryContextSwitchTo(oldmcxt);
	hs_footer_cache_account(data);

	return data;
}

/*
 * Get the shared data of a stripe's footer from the cache, or read it and
 * add it to the cache. The caller gets a reference.
 */
static HyperstripeFooterData *
hs_footer_cache_get(Relation rel, const HyperstripeDirEntry *entry)
{
	HyperstripeFooterCacheKey key;
	HyperstripeFooterCacheEntry *centry;
	HyperstripeFooterData *data;
	bool found;

	if (footer_cache == NULL)
	{
		HASHCTL ctl = {
			.keysize = sizeof(HyperstripeFooterCacheKey),
			.entrysize = sizeof(HyperstripeFooterCacheEntry),
		};

		footer_cache_mcxt = AllocSetContextCreate(CacheMemoryContext,
												  "Hyperstripe footer cache",
												  ALLOCSET_DEFAULT_SIZES);
		ctl.hcxt = footer_cache_mcxt;
		footer_cache = hash_create("Hyperstripe footer cache",
								   64,
								   &ctl,
								   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	/* The size limit can have been lowered */
	hs_footer_cache_evict();

	memset(&key, 0, sizeof(key));
	key.locator = rel->rd_locator;
	key.stripe_id = entry->stripe_id;
	centry = hash_search(footer_cache, &key, HASH_FIND, NULL);

	if (centry != NULL)
	{
		data = centry->data;

		if (hs_footer_data_matches(data, rel, entry))
		{
			dlist_move_head(&footer_cache_lru, &data->lru);
			data->refcount++;
			return data;
		}

		hs_footer_cache_remove(data);
	}

	data = hs_footer_load(rel, entry);
	MemoryContextSetParent(data->mcxt, footer_cache_mcxt);

	if (hs_footer_cache_limit() > 0)
	{
		centry = hash_search(footer_cache, &key, HASH_ENTER, &found);
		Assert(!found);
		centry->data = data;
		data->key = key;
		data->cached = true;
		data->refcount++;
		dlist_push_head(&footer_cache_lru, &data->lru);
		footer_cache_size += data->size;
		hs_footer_cache_evict();
	}

	return data;
}

static void
hs_footer_reset_callback(void *arg)
{
	hs_footer_data_release((HyperstripeFooterData *) arg);
}

/*
 * Get the decoded footer of a stripe. The footer starts with one reference,
 * and is freed when the last reference is dropped or the parent memory
 * context is freed.
 */
HyperstripeFooter *
hs_footer_read(Relation rel, const HyperstripeDirEntry *entry, MemoryContext parent)
{
	MemoryContext mcxt = AllocSetContextCreate(parent, "Hyperstripe footer", ALLOCSET_SMALL_SIZES);
	HyperstripeFooter *footer = MemoryContextAlloc(mcxt, sizeof(HyperstripeFooter));
	MemoryContextCallback *callback = MemoryContextAlloc(mcxt, sizeof(MemoryContextCallback));

	/* Allocate first, so that nothing can fail between taking the reference
	 * and registering the callback that drops it */
	HyperstripeFooterData *data = hs_footer_cache_get(rel, entry);

	*footer = data->footer;
	footer->entry = *entry;
	footer->mcxt = mcxt;
	footer->refcount = 1;
	callback->func = hs_footer_reset_callback;
	callback->arg = data;
	MemoryContextRegisterResetCallback(mcxt, callback);

	return footer;
}

/*
 * Deform the metadata tuples of all segments of the footer, unless that has
 * been done, so that hs_footer_meta_value() can return their values.
 */
void
hs_footer_decode_meta(HyperstripeFooter *footer)
{
	HyperstripeFooterData *data = footer->data;
	HyperstripeFooter *shared = &data->footer;

	if (shared->meta_values == NULL)
	{
		MemoryContext oldmcxt = MemoryContextSwitchTo(data->mcxt);
		const int natts = shared->natts;
		const int nsegments = shared->nsegments;
		Datum **values = palloc(sizeof(Datum *) * Max(natts, 1));
		bool **isnull = palloc(sizeof(bool *) * Max(natts, 1));
		Datum *row_values = palloc(sizeof(Datum) * Max(natts, 1));
		bool *row_isnull = palloc(sizeof(bool) * Max(natts, 1));

		for (int i = 0; i < natts; i++)
		{
			values[i] = palloc(sizeof(Datum) * Max(nsegments, 1));
			isnull[i] = palloc(sizeof(bool) * Max(nsegments, 1));
		}

		for (int segment = 0; segment < nsegments; segment++)
		{
			MinimalTuple mtup = hs_footer_segment_meta(shared, segment);
			HeapTupleData tuple;

			tuple.t_len = mtup->t_len + MINIMAL_TUPLE_OFFSET;
			tuple.t_data = (HeapTupleHeader) ((char *) mtup - MINIMAL_TUPLE_OFFSET);
			ItemPointerSetInvalid(&tuple.t_self);
			tuple.t_tableOid = InvalidOid;
			heap_deform_tuple(&tuple, shared->meta_desc, row_values, row_isnull);

			for (int i = 0; i < natts; i++)
			{
				values[i][segment] = row_values[i];
				isnull[i][segment] = row_isnull[i];
			}
		}

		pfree(row_values);
		pfree(row_isnull);
		MemoryContextSwitchTo(oldmcxt);
		shared->meta_isnull = isnull;
		shared->meta_values = values;
		hs_footer_cache_account(data);
		hs_footer_cache_evict();
	}

	footer->meta_values = shared->meta_values;
	footer->meta_isnull = shared->meta_isnull;
}

/*
 * Check if the metadata of the footer is deformed, so that
 * hs_footer_meta_value() can be used without deforming it now.
 */
bool
hs_footer_meta_is_decoded(HyperstripeFooter *footer)
{
	if (footer->meta_values == NULL && footer->data->footer.meta_values != NULL)
	{
		footer->meta_values = footer->data->footer.meta_values;
		footer->meta_isnull = footer->data->footer.meta_isnull;
	}

	return footer->meta_values != NULL;
}

/*
 * The runs of the pages of a stripe. A stripe with one run is described by
 * its directory entry, others by their footers.
 */
HyperstripeRun *
hs_entry_runs(Relation rel, const HyperstripeDirEntry *entry, MemoryContext mcxt)
{
	HyperstripeRun *runs = MemoryContextAlloc(mcxt, sizeof(HyperstripeRun) * Max(entry->nruns, 1));

	if (entry->nruns == 1)
	{
		runs[0] = entry->first_run;
	}
	else
	{
		HyperstripeFooter *footer = hs_footer_read(rel, entry, CurrentMemoryContext);

		memcpy(runs, footer->runs, sizeof(HyperstripeRun) * footer->nruns);
		hs_footer_unpin(footer);
	}

	return runs;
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
	hs_read_stream(rel,
				   footer->entry.stripe_id,
				   footer->runs,
				   footer->nruns,
				   chunk->offset,
				   chunk->len,
				   data);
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

	/* Written by a transaction that aborted, whose status may be gone */
	if ((entry->flags & HS_DIRENT_DEAD) != 0)
	{
		return false;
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

/* Types of orderby columns that get a summary in the directory entry */
static bool
hs_summary_type(Oid typid)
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
	HyperstripeSettings settings;
	TupleDesc compressed_desc;
	int natts;
	int ndata;
	HyperstripeAttr *attrs;
	FmgrInfo *cmp;			/* Comparison of min and max attributes, fn_oid 0 if none */
	int summary_min_attoff; /* Min and max of the leading orderby column, */
	int summary_max_attoff; /* or -1 if it has no summary */
	int16 *data_attoffs;	/* Attribute offsets of the data attributes */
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
hs_writer_begin(Relation rel, const HyperstripeSettings *settings, TupleDesc compressed_desc,
				const HyperstripeAttr *attrs)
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
	writer->summary_min_attoff = -1;
	writer->summary_max_attoff = -1;
	writer->cmp = palloc0(sizeof(FmgrInfo) * writer->natts);

	writer->settings.nsegmentby = settings->nsegmentby;
	writer->settings.norderby = settings->norderby;
	writer->settings.segmentby = palloc(sizeof(AttrNumber) * Max(settings->nsegmentby, 1));
	writer->settings.orderby = palloc(sizeof(AttrNumber) * Max(settings->norderby, 1));
	writer->settings.orderby_desc = palloc(sizeof(bool) * Max(settings->norderby, 1));
	writer->settings.orderby_nullsfirst = palloc(sizeof(bool) * Max(settings->norderby, 1));
	memcpy(writer->settings.segmentby,
		   settings->segmentby,
		   sizeof(AttrNumber) * settings->nsegmentby);
	memcpy(writer->settings.orderby, settings->orderby, sizeof(AttrNumber) * settings->norderby);
	memcpy(writer->settings.orderby_desc,
		   settings->orderby_desc,
		   sizeof(bool) * settings->norderby);
	memcpy(writer->settings.orderby_nullsfirst,
		   settings->orderby_nullsfirst,
		   sizeof(bool) * settings->norderby);

	for (int i = 0; i < writer->natts; i++)
	{
		if (attrs[i].role == HS_ROLE_MIN || attrs[i].role == HS_ROLE_MAX)
		{
			TypeCacheEntry *tce = lookup_type_cache(attrs[i].typid, TYPECACHE_CMP_PROC_FINFO);

			if (OidIsValid(tce->cmp_proc_finfo.fn_oid))
			{
				fmgr_info_copy(&writer->cmp[i], &tce->cmp_proc_finfo, mcxt);
			}

			if (settings->norderby > 0 && attrs[i].attnum == settings->orderby[0] &&
				hs_summary_type(attrs[i].typid))
			{
				if (attrs[i].role == HS_ROLE_MIN)
				{
					writer->summary_min_attoff = i;
				}
				else
				{
					writer->summary_max_attoff = i;
				}
			}
		}
	}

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
 * Allocate the pages of a stripe, adding runs to the given ones.
 *
 * The relation is extended in batches. An extension can give fewer pages
 * than asked for, and others can extend the relation between batches, so
 * each batch is a run of its own unless it follows the previous one. The
 * pages are left zeroed and unpinned, to be written by the caller.
 *
 * TODO: before stripes can be written while others insert rows, the pages
 * must be kept from VACUUM, which offers new pages to inserts.
 */
#define HS_EXTEND_BATCH 64

static void
hs_allocate_pages(Relation rel, uint32 npages, HyperstripeRun **runs, int *nruns, int *capacity)
{
	while (npages > 0)
	{
		Buffer buffers[HS_EXTEND_BATCH];
		uint32 extended_by = 0;
		BlockNumber first = ExtendBufferedRelBy(BMR_REL(rel),
												MAIN_FORKNUM,
												NULL,
												0,
												Min(npages, HS_EXTEND_BATCH),
												buffers,
												&extended_by);

		Ensure(extended_by > 0, "could not extend relation \"%s\"", RelationGetRelationName(rel));

		for (uint32 i = 0; i < extended_by; i++)
		{
			ReleaseBuffer(buffers[i]);
		}

		if (*nruns > 0 && (*runs)[*nruns - 1].start + (*runs)[*nruns - 1].npages == first)
		{
			(*runs)[*nruns - 1].npages += extended_by;
		}
		else
		{
			if (*nruns == *capacity)
			{
				*capacity *= 2;
				*runs = repalloc(*runs, sizeof(HyperstripeRun) * *capacity);
			}

			(*runs)[*nruns].start = first;
			(*runs)[*nruns].npages = extended_by;
			(*nruns)++;
		}

		npages -= extended_by;
	}
}

static inline Size
hs_footer_size(const HyperstripeWriter *writer, int nruns, int ngroups, Size stats_len,
			   Size meta_len)
{
	return MAXALIGN(sizeof(HyperstripeFooterHeader)) +
		   MAXALIGN(sizeof(HyperstripeAttr) * writer->natts) +
		   MAXALIGN(sizeof(HyperstripeRun) * nruns) +
		   MAXALIGN(sizeof(int16) * (writer->settings.nsegmentby + writer->settings.norderby) +
					writer->settings.norderby) +
		   MAXALIGN(sizeof(uint32) * ngroups) +
		   MAXALIGN(sizeof(HyperstripeSegment) * writer->nsegments) +
		   MAXALIGN(sizeof(HyperstripeChunk) * writer->nsegments * writer->ndata) +
		   MAXALIGN(stats_len) + meta_len;
}

static void
hs_deform_minimal(TupleDesc desc, MinimalTuple mtup, Datum *values, bool *nulls)
{
	HeapTupleData tuple;

	tuple.t_len = mtup->t_len + MINIMAL_TUPLE_OFFSET;
	tuple.t_data = (HeapTupleHeader) ((char *) mtup - MINIMAL_TUPLE_OFFSET);
	ItemPointerSetInvalid(&tuple.t_self);
	tuple.t_tableOid = InvalidOid;
	heap_deform_tuple(&tuple, desc, values, nulls);
}

static int64
hs_summary_value(Oid typid, Datum value)
{
	switch (typid)
	{
		case INT2OID:
			return DatumGetInt16(value);
		case INT4OID:
		case DATEOID:
			return DatumGetInt32(value);
		default:
			return DatumGetInt64(value);
	}
}

/*
 * Find the segmentby groups of the pending segments, and the stripe's
 * metadata: the min and max over the segments, the total row count, and the
 * segmentby values if they are the same in all segments.
 */
static MinimalTuple
hs_writer_stripe_meta(HyperstripeWriter *writer, uint32 *group_start, int *ngroups)
{
	const int natts = writer->natts;
	Datum *values = palloc(sizeof(Datum) * natts);
	bool *nulls = palloc(sizeof(bool) * natts);
	Datum *prev = palloc(sizeof(Datum) * natts);
	bool *prevnulls = palloc(sizeof(bool) * natts);
	Datum *stats = palloc(sizeof(Datum) * natts);
	bool *statsnulls = palloc(sizeof(bool) * natts);
	int64 count = 0;

	*ngroups = 0;

	for (int s = 0; s < writer->nsegments; s++)
	{
		bool new_group = (s == 0);

		hs_deform_minimal(writer->compressed_desc, writer->segments[s].meta, values, nulls);
		count += writer->segments[s].nrows;

		for (int i = 0; i < natts; i++)
		{
			const HyperstripeAttr *attr = &writer->attrs[i];
			const Form_pg_attribute fattr = TupleDescAttr(writer->compressed_desc, i);

			if (s == 0)
			{
				stats[i] = values[i];
				statsnulls[i] =
					nulls[i] || (attr->role != HS_ROLE_MIN && attr->role != HS_ROLE_MAX &&
								 attr->role != HS_ROLE_SEGMENTBY);
				continue;
			}

			switch ((HyperstripeAttrRole) attr->role)
			{
				case HS_ROLE_SEGMENTBY:
					if (nulls[i] != prevnulls[i] ||
						(!nulls[i] &&
						 !datumIsEqual(values[i], prev[i], fattr->attbyval, fattr->attlen)))
					{
						new_group = true;
						/* Not the same in all segments */
						statsnulls[i] = true;
					}
					break;
				case HS_ROLE_MIN:
				case HS_ROLE_MAX:
					if (nulls[i] || !OidIsValid(writer->cmp[i].fn_oid))
					{
						break;
					}

					if (statsnulls[i])
					{
						stats[i] = values[i];
						statsnulls[i] = false;
					}
					else
					{
						int32 cmp = DatumGetInt32(FunctionCall2Coll(&writer->cmp[i],
																	attr->collation,
																	values[i],
																	stats[i]));

						if ((attr->role == HS_ROLE_MIN && cmp < 0) ||
							(attr->role == HS_ROLE_MAX && cmp > 0))
						{
							stats[i] = values[i];
						}
					}
					break;
				default:
					break;
			}
		}

		if (new_group)
		{
			group_start[(*ngroups)++] = s;
		}

		memcpy(prev, values, sizeof(Datum) * natts);
		memcpy(prevnulls, nulls, sizeof(bool) * natts);
	}

	/* A min or max without a comparison is not known for the stripe */
	for (int i = 0; i < natts; i++)
	{
		const HyperstripeAttr *attr = &writer->attrs[i];

		if ((attr->role == HS_ROLE_MIN || attr->role == HS_ROLE_MAX) &&
			!OidIsValid(writer->cmp[i].fn_oid))
		{
			statsnulls[i] = true;
		}
		else if (attr->role == HS_ROLE_COUNT)
		{
			stats[i] = Int32GetDatum((int32) Min(count, PG_INT32_MAX));
			statsnulls[i] = false;
		}
	}

	return heap_form_minimal_tuple(writer->compressed_desc, stats, statsnulls, 0);
}

static void
hs_writer_flush_stripe(HyperstripeWriter *writer)
{
	Relation rel = writer->rel;
	MemoryContext oldmcxt;
	HyperstripeDirEntry entry = { 0 };
	HyperstripeFooterHeader *hdr;
	HyperstripeSegment *fsegs;
	HyperstripeChunk *fchunks;
	MinimalTuple stats;
	uint32 *group_start;
	int ngroups;
	int16 *attnums;
	uint8 *orderby_flags;
	HyperstripeRun *runs;
	int nruns = 0;
	int runs_capacity = 4;
	Size data_len = 0;
	Size footer_len;
	Size meta_len = 0;
	Size stream_len;
	char *stream;
	char *footer;
	char *p;
	uint64 rowids = 0;
	uint64 rowid;
	uint32 npages = 0;
	uint32 seqno;

	if (writer->nsegments == 0)
	{
		return;
	}

	oldmcxt = MemoryContextSwitchTo(writer->stripe_mcxt);

	/* Row ids used by the stripe, with each segment 256-aligned */
	for (int s = 0; s < writer->nsegments; s++)
	{
		const HyperstripePendingSegment *seg = &writer->segments[s];

		rowids += TYPEALIGN(HS_ROWS_PER_BLOCK, seg->nrows);

		for (int d = 0; d < writer->ndata; d++)
		{
			if (seg->chunks[d] != NULL)
			{
				data_len += VARSIZE_ANY(seg->chunks[d]);
			}
		}

		meta_len += MAXALIGN(seg->meta->t_len);
	}

	group_start = palloc(sizeof(uint32) * writer->nsegments);
	stats = hs_writer_stripe_meta(writer, group_start, &ngroups);

	/*
	 * Allocate the pages. The footer lists the runs of the pages, so more
	 * runs can need more pages, which can add runs.
	 */
	runs = palloc(sizeof(HyperstripeRun) * runs_capacity);

	for (;;)
	{
		uint32 needed;

		footer_len = hs_footer_size(writer, Max(nruns, 1), ngroups, stats->t_len, meta_len);
		stream_len = data_len + footer_len;

		if (stream_len > PG_UINT32_MAX)
		{
			elog(ERROR, "stripe too large");
		}

		needed = (stream_len + HS_PAYLOAD_SIZE - 1) / HS_PAYLOAD_SIZE;

		if (needed <= npages)
		{
			break;
		}

		hs_allocate_pages(rel, needed - npages, &runs, &nruns, &runs_capacity);
		npages = needed;
	}

	hs_reserve_rowids(rel, rowids, &entry.stripe_id, &entry.first_rowid);

	/* Lay out the stream: column chunks, column by column, then the footer */
	stream = palloc0((Size) npages * HS_PAYLOAD_SIZE);
	footer = stream + data_len;
	hdr = (HyperstripeFooterHeader *) footer;
	hdr->magic = HS_MAGIC_FOOTER;
	hdr->version = HS_FOOTER_VERSION;
	hdr->kind = HS_STRIPE_COLUMNAR;
	hdr->nsegments = writer->nsegments;
	hdr->natts = writer->natts;
	hdr->ndata = writer->ndata;
	hdr->nruns = nruns;
	hdr->nsegmentby = writer->settings.nsegmentby;
	hdr->norderby = writer->settings.norderby;
	hdr->ngroups = ngroups;
	p = footer + MAXALIGN(sizeof(HyperstripeFooterHeader));
	memcpy(p, writer->attrs, sizeof(HyperstripeAttr) * writer->natts);
	p += MAXALIGN(sizeof(HyperstripeAttr) * writer->natts);
	memcpy(p, runs, sizeof(HyperstripeRun) * nruns);
	p += MAXALIGN(sizeof(HyperstripeRun) * nruns);
	attnums = (int16 *) p;
	orderby_flags = (uint8 *) (attnums + writer->settings.nsegmentby + writer->settings.norderby);

	for (int i = 0; i < writer->settings.nsegmentby; i++)
	{
		attnums[i] = writer->settings.segmentby[i];
	}

	for (int i = 0; i < writer->settings.norderby; i++)
	{
		attnums[writer->settings.nsegmentby + i] = writer->settings.orderby[i];
		orderby_flags[i] = (writer->settings.orderby_desc[i] ? HS_ORDERBY_DESC : 0) |
						   (writer->settings.orderby_nullsfirst[i] ? HS_ORDERBY_NULLSFIRST : 0);
	}

	p += MAXALIGN(sizeof(int16) * (writer->settings.nsegmentby + writer->settings.norderby) +
				  writer->settings.norderby);
	memcpy(p, group_start, sizeof(uint32) * ngroups);
	p += MAXALIGN(sizeof(uint32) * ngroups);
	fsegs = (HyperstripeSegment *) p;
	p += MAXALIGN(sizeof(HyperstripeSegment) * writer->nsegments);
	fchunks = (HyperstripeChunk *) p;
	p += MAXALIGN(sizeof(HyperstripeChunk) * writer->nsegments * writer->ndata);
	hdr->stats_offset = p - footer;
	memcpy(p, stats, stats->t_len);
	p += MAXALIGN(stats->t_len);
	hdr->meta_offset = p - footer;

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
		fsegs[s].meta_offset = p - footer - hdr->meta_offset;
		memcpy(p, seg->meta, seg->meta->t_len);
		p += MAXALIGN(seg->meta->t_len);
		rowid += TYPEALIGN(HS_ROWS_PER_BLOCK, seg->nrows);
	}

	Assert(p == stream + stream_len);

	/*
	 * Write the pages, chained, each with the number of pages left in its
	 * run for readers to prefetch.
	 */
	seqno = 0;

	for (int r = 0; r < nruns; r++)
	{
		for (uint32 i = 0; i < runs[r].npages; i++, seqno++)
		{
			const BlockNumber blkno = runs[r].start + i;
			const Size offset = (Size) seqno * HS_PAYLOAD_SIZE;
			const Size n = offset < stream_len ? Min(stream_len - offset, HS_PAYLOAD_SIZE) : 0;
			Buffer buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_ZERO_AND_LOCK, NULL);
			Page page = BufferGetPage(buf);
			HyperstripePageTrailer *trailer;

			if (offset <= data_len && data_len < offset + HS_PAYLOAD_SIZE)
			{
				entry.footer_block = blkno;
			}

			START_CRIT_SECTION();
			hs_page_init(page, HS_MAGIC_DATA, entry.stripe_id, seqno);
			memcpy(hs_page_payload(page), stream + offset, n);
			trailer = hs_page_trailer(page);
			trailer->used = n;
			trailer->run_left = runs[r].npages - i - 1;

			if (i + 1 < runs[r].npages)
			{
				trailer->next = blkno + 1;
			}
			else if (r + 1 < nruns)
			{
				trailer->next = runs[r + 1].start;
			}

			MarkBufferDirty(buf);

			if (RelationNeedsWAL(rel))
			{
				log_newpage_buffer(buf, true);
			}

			END_CRIT_SECTION();
			UnlockReleaseBuffer(buf);
		}
	}

	entry.kind = HS_STRIPE_COLUMNAR;
	entry.nsegments = writer->nsegments;
	entry.xmin = GetCurrentTransactionId();
	entry.xmax = InvalidTransactionId;
	entry.end_rowid = entry.first_rowid + rowids;
	entry.nrows = writer->stripe_rows;
	entry.first_run = runs[0];
	entry.npages = npages;
	entry.nruns = nruns;
	entry.footer_offset = data_len;
	entry.footer_len = footer_len;

	if (writer->summary_min_attoff >= 0 && writer->summary_max_attoff >= 0)
	{
		Datum *values = palloc(sizeof(Datum) * writer->natts);
		bool *nulls = palloc(sizeof(bool) * writer->natts);
		const int minoff = writer->summary_min_attoff;
		const int maxoff = writer->summary_max_attoff;

		hs_deform_minimal(writer->compressed_desc, stats, values, nulls);

		if (!nulls[minoff] && !nulls[maxoff])
		{
			entry.flags |= HS_DIRENT_SUMMARY;
			entry.summary_attno = writer->attrs[minoff].attnum;
			entry.summary_min = hs_summary_value(writer->attrs[minoff].typid, values[minoff]);
			entry.summary_max = hs_summary_value(writer->attrs[maxoff].typid, values[maxoff]);
		}
	}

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
