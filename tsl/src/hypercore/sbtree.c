/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Sparse btree index access method for Hypercore tables.
 *
 * A sparse btree is a regular btree whose entries point at *segments*
 * (compressed batches) rather than individual rows, plus one entry per
 * rowstore row. Conceptually a rowstore row is a segment of one value, so
 * both kinds of entries live in the same ordered structure over the single
 * table abstraction the Hypercore TAM provides.
 *
 * Entry shape: key = the segment's (or row's) MAX value, include column =
 * the MIN value. Keying on MAX makes the dominant time-series patterns
 * ("col >= c", "col > c") exact suffix scans ("max >= c"), while
 * equality ("col = c") becomes a forward scan on "max >= c" filtered by
 * "min <= c" from the include column, stopping when "min > c". Range
 * queries below ("col <= c") are answered by a backward scan on "max <= c"
 * (everything below) plus the spanning candidates from the equality
 * machinery.
 *
 * The AM is a thin wrapper over PostgreSQL's btree AM: the handler uses the
 * btree callbacks and overrides only the build, insert, and scan callbacks.
 * The build and insert wrappers exist only to make the btree code accept
 * the index (see sbtree_present_as_btree()). Storage, splits, WAL, vacuum,
 * and deduplication are all stock nbtree.
 *
 * See sbtree.README.md for the intended design and how it compares with
 * indexes on the internal compressed relation.
 */

#include <postgres.h>

#include <access/amapi.h>
#include <access/genam.h>
#include <access/generic_xlog.h>
#include <access/itup.h>
#include <access/nbtree.h>
#include <access/relscan.h>
#include <access/tableam.h>
#include <access/xlog.h>
#include <catalog/index.h>
#include <catalog/pg_am.h>
#include <catalog/pg_constraint.h>
#include <catalog/pg_type_d.h>
#include <commands/defrem.h>
#include <commands/tablecmds.h>
#include <commands/vacuum.h>
#include <common/int.h>
#include <executor/tuptable.h>
#include <fmgr.h>
#include <math.h>
#include <miscadmin.h>
#include <nodes/makefuncs.h>
#include <nodes/parsenodes.h>
#include <nodes/pathnodes.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <parser/parsetree.h>
#include <storage/itemptr.h>
#include <storage/lmgr.h>
#include <utils/acl.h>
#include <utils/builtins.h>
#include <utils/datum.h>
#include <utils/hsearch.h>
#include <utils/index_selfuncs.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/rel.h>
#include <utils/rls.h>
#include <utils/snapmgr.h>
#include <utils/tuplesort.h>
#include <utils/typcache.h>

#include "compat/compat.h"
#include "compression/compression.h"
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/sbtree.h"
#include "hypercore/sbtree_merge.h"
#include "hypercore/sbtree_probe.h"
#include "hypercore/scan_cost.h"

int sbtree_moving_compressed_rows = 0;

/* ------------------------------------------------------------------------
 * Scan state
 * ------------------------------------------------------------------------
 */

typedef enum SBTreeQualKind
{
	SB_NONE,	/* No scankeys (full scan) */
	SB_LESS,	/* col < c / col <= c */
	SB_EQUAL,	/* col = c */
	SB_GREATER, /* col >= c / col > c */
} SBTreeQualKind;

typedef struct SBTreeScanState
{
	IndexScanDesc btree_scan;
	SBTreeQualKind qual_kind;
	Datum arg;		 /* Qual constant for boundary checks */
	Oid arg_subtype; /* Type of the constant if not the column's */
	Datum hi_arg;	 /* Upper-bound constant for range quals (min <= hi) */
	bool have_hi;	 /* Whether an upper bound was provided */
	Oid typid;		 /* Type of the indexed column */
	Oid collation;	 /* Collation of the indexed column */
	Oid cmp_proc;	 /* B-tree comparison function for the type */
	FmgrInfo cmp_finfo;
	Oid ge_proc; /* The >= operator function for translated scankeys */
	Oid gt_proc; /* The > operator function for translated scankeys */
	FmgrInfo ge_finfo;
	bool checked_spanning; /* For SB_LESS: whether the spanning part is done */
	bool less_equal;	   /* For SB_LESS: the qual is col <= c */

	/*
	 * In segment mode, the scan returns one TID per candidate segment (and
	 * rowstore row), in no particular order, and the caller unwraps the
	 * segments. ArrowIndexScan uses this mode. Otherwise, the scan returns
	 * one TID per row in index order (see sbtree_merge.c), which is what a
	 * regular IndexScan expects.
	 */
	bool segment_mode;
	bool segment_mode_initialized; /* The fields above are set up */

	/*
	 * Number of leading (segmentby) prefix columns. In segment mode, an
	 * index with prefix columns returns its entries in the order of the
	 * inner btree, which orders them by the prefix, and applies only the
	 * scan keys on the prefix columns.
	 */
	int nprefix;
	SBTreeMerge *merge;

	/* An equality probe on all key columns, instead of the merge */
	SBTreeProbe *probe;
	bool probing;

	/* Return only rowstore rows, for a scan that skips compressed rows */
	bool skip_compressed;

	/* Return the rows of each prefix group in reverse order of the values */
	bool reverse_values;
} SBTreeScanState;

/* ------------------------------------------------------------------------
 * Helpers
 * ------------------------------------------------------------------------
 */

/*
 * Read the min value (second key column) of the current index tuple.
 */
static Datum
sbtree_read_min(IndexScanDesc scan, bool *isnull)
{
	if (scan->xs_itup == NULL)
	{
		*isnull = true;
		return (Datum) 0;
	}

	return index_getattr(scan->xs_itup, 2, RelationGetDescr(scan->indexRelation), isnull);
}

/*
 * Translate the user scankeys (row semantics) into the btree scankeys (max
 * semantics) and the qual kind.
 */
static void
sbtree_translate_scankeys(SBTreeScanState *state, ScanKey scankey, int nscankeys)
{
	state->qual_kind = SB_NONE;
	state->less_equal = false;
	state->arg = 0;
	state->arg_subtype = InvalidOid;

	state->have_hi = false;

	for (int i = 0; i < nscankeys; i++)
	{
		ScanKey key = &scankey[i];

		/* Only single-column btree strategies are translated */
		if (key->sk_attno != 1 || (key->sk_flags & (SK_SEARCHNULL | SK_SEARCHNOTNULL)))
		{
			continue;
		}

		/*
		 * A "<= c" / "< c" qual is an upper bound on the segment's min value:
		 * a segment can only contain rows below c if its min <= c. Record it
		 * for bounding the scan regardless of the primary qual kind.
		 */
		if (key->sk_strategy == BTLessStrategyNumber ||
			key->sk_strategy == BTLessEqualStrategyNumber)
		{
			state->hi_arg = key->sk_argument;
			state->have_hi = true;
		}

		switch (key->sk_strategy)
		{
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				if (state->qual_kind == SB_NONE)
				{
					state->qual_kind = SB_LESS;
					state->arg = key->sk_argument;
					state->arg_subtype = key->sk_subtype;
					state->less_equal = key->sk_strategy == BTLessEqualStrategyNumber;
				}
				break;
			case BTEqualStrategyNumber:
				if (state->qual_kind == SB_NONE)
				{
					state->qual_kind = SB_EQUAL;
					state->arg = key->sk_argument;
					state->arg_subtype = key->sk_subtype;
				}
				break;
			case BTGreaterEqualStrategyNumber:
			case BTGreaterStrategyNumber:
				if (state->qual_kind == SB_NONE)
				{
					state->qual_kind = SB_GREATER;
					state->arg = key->sk_argument;
					state->arg_subtype = key->sk_subtype;
				}
				break;
			default:
				break;
		}
	}
}

/* ------------------------------------------------------------------------
 * Span bound
 * ------------------------------------------------------------------------
 */

/*
 * The span of an entry is its max minus its min. The span bound W of an
 * index is at least the largest span of its entries, so an entry with a max
 * above c + W cannot contain c. That gives scans for c, which start at the
 * entries with "max >= c", a place to stop. Rowstore entries have span
 * zero, so only segment entries count.
 *
 * W is stored in the btree metapage, after the btree's own metadata. An
 * insert of a segment entry (see sbtree_insert_segment()) raises the stored
 * W before it inserts the entry, so a scan that can see the entry, which
 * reads W after its snapshot was taken, finds a W that covers it. Vacuum
 * only removes entries, and a new build starts a new metapage, so W only
 * grows for the life of a relfilenumber.
 *
 * The btree code initializes the metapage again when it replays some
 * changes of it, which drops the stored W. A scan that finds no W computes
 * it from all entries instead, and caches the result for the relfilenumber
 * and the LSN of the metapage: an insert that raises W changes the LSN. If
 * it can, it also stores the result, so later scans need not compute it.
 *
 * Types without arithmetic, like text, have no span to add. Their bound is
 * zero while every segment entry has min = max, as when there are no
 * segments, and there is none after that. Rowstore rows can then be
 * checked for uniqueness without reading the entries above their value.
 */
typedef enum SBTreeSpanKind
{
	SBTREE_SPAN_NONE,  /* No arithmetic on the type: the only bound is zero */
	SBTREE_SPAN_INT,   /* Integer, date and timestamp types */
	SBTREE_SPAN_FLOAT, /* Floating point types */
} SBTreeSpanKind;

typedef struct SBTreeSpanEntry
{
	Oid indexrelid; /* Hash key */
	RelFileNumber relnumber;
	XLogRecPtr lsn; /* LSN of the metapage when computed */
	bool bounded;	/* Whether the span has a finite bound */
	int64 ispan;
	double fspan;
} SBTreeSpanEntry;

#define SBTREE_META_SPAN_MAGIC 0x53425357 /* "SBSW" */

/* The span bound as stored in the metapage */
typedef struct SBTreeMetaSpan
{
	uint32 magic;
	bool bounded;
	int64 ispan;
	double fspan;
} SBTreeMetaSpan;

static HTAB *span_cache = NULL;

static SBTreeSpanKind
span_kind(Oid typid)
{
	switch (typid)
	{
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case DATEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			return SBTREE_SPAN_INT;
		case FLOAT4OID:
		case FLOAT8OID:
			return SBTREE_SPAN_FLOAT;
		default:
			return SBTREE_SPAN_NONE;
	}
}

static int64
span_int_value(Oid typid, Datum value)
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
 * Make a datum of the type from an integer value. Returns false if the
 * value is above the range of the type.
 */
static bool
span_int_datum(Oid typid, int64 value, Datum *result)
{
	switch (typid)
	{
		case INT2OID:
			if (value > PG_INT16_MAX)
			{
				return false;
			}
			*result = Int16GetDatum((int16) value);
			return true;
		case INT4OID:
		case DATEOID:
			if (value > PG_INT32_MAX)
			{
				return false;
			}
			*result = Int32GetDatum((int32) value);
			return true;
		default:
			*result = Int64GetDatum(value);
			return true;
	}
}

static double
span_float_value(Oid typid, Datum value)
{
	return typid == FLOAT4OID ? DatumGetFloat4(value) : DatumGetFloat8(value);
}

/*
 * The type of the value column, which is the input type of its operator
 * class.
 */
static Oid
sbtree_value_type(Relation index)
{
	return index->rd_opcintype[IndexRelationGetNumberOfKeyAttributes(index) - 2];
}

static void
span_compute(Relation index, Relation heaprel, SBTreeSpanEntry *entry)
{
	const int nkeyatts = IndexRelationGetNumberOfKeyAttributes(index);
	const Oid typid = sbtree_value_type(index);
	const SBTreeSpanKind kind = span_kind(typid);
	const TupleDesc itupdesc = RelationGetDescr(index);
	const Form_pg_attribute maxattr = TupleDescAttr(itupdesc, nkeyatts - 2);

	entry->bounded = true;
	entry->ispan = 0;
	entry->fspan = 0;

	/*
	 * Read all entries, including dead ones, which can only make the bound
	 * larger.
	 */
	IndexScanDesc scan = btbeginscan(index, 0, 0);

	scan->heapRelation = heaprel;
	scan->xs_snapshot = SnapshotAny;
	scan->parallel_scan = NULL;
	scan->xs_heap_continue = false;
	scan->kill_prior_tuple = false;
	scan->xs_want_itup = true;
	scan->ignore_killed_tuples = false;
	btrescan(scan, NULL, 0, NULL, 0);

	while (entry->bounded && btgettuple(scan, ForwardScanDirection))
	{
		bool maxnull;
		bool minnull;

		if (!is_compressed_tid(&scan->xs_heaptid))
		{
			continue;
		}

		const Datum max = index_getattr(scan->xs_itup, nkeyatts - 1, itupdesc, &maxnull);
		const Datum min = index_getattr(scan->xs_itup, nkeyatts, itupdesc, &minnull);

		if (maxnull || minnull)
		{
			continue;
		}

		if (kind == SBTREE_SPAN_NONE)
		{
			entry->bounded = datumIsEqual(max, min, maxattr->attbyval, maxattr->attlen);
		}
		else if (kind == SBTREE_SPAN_INT)
		{
			int64 span;

			if (pg_sub_s64_overflow(span_int_value(typid, max), span_int_value(typid, min), &span))
			{
				entry->bounded = false;
			}
			else
			{
				entry->ispan = Max(entry->ispan, span);
			}
		}
		else
		{
			/* Round up so that the bound covers the exact span */
			const double span =
				nextafter(span_float_value(typid, max) - span_float_value(typid, min), INFINITY);

			if (isnan(span) || isinf(span))
			{
				entry->bounded = false;
			}
			else
			{
				entry->fspan = Max(entry->fspan, span);
			}
		}
	}

	btendscan(scan);
}

static SBTreeMetaSpan *
meta_span(Page page)
{
	return (SBTreeMetaSpan *) ((char *) BTPageGetMeta(page) + MAXALIGN(sizeof(BTMetaPageData)));
}

static uint16
meta_span_end(Page page)
{
	return (char *) meta_span(page) + sizeof(SBTreeMetaSpan) - (char *) page;
}

/*
 * Read the span bound stored in the metapage, if there is one. The metapage
 * must be locked.
 */
static bool
meta_span_read(Page page, SBTreeSpanEntry *entry)
{
	const SBTreeMetaSpan *span = meta_span(page);

	if (((PageHeader) page)->pd_lower < meta_span_end(page) ||
		span->magic != SBTREE_META_SPAN_MAGIC)
	{
		return false;
	}

	entry->bounded = span->bounded;
	entry->ispan = span->ispan;
	entry->fspan = span->fspan;
	return true;
}

/*
 * Store a span bound in the metapage, which must be locked exclusively.
 */
static void
meta_span_write(Relation index, Buffer buf, const SBTreeSpanEntry *entry)
{
	GenericXLogState *xlogstate = GenericXLogStart(index);
	Page page = GenericXLogRegisterBuffer(xlogstate, buf, 0);
	SBTreeMetaSpan *span = meta_span(page);

	span->magic = SBTREE_META_SPAN_MAGIC;
	span->bounded = entry->bounded;
	span->ispan = entry->ispan;
	span->fspan = entry->fspan;
	((PageHeader) page)->pd_lower = Max(((PageHeader) page)->pd_lower, meta_span_end(page));
	GenericXLogFinish(xlogstate);
}

/*
 * Whether span bound a covers span bound b.
 */
static bool
span_covers(const SBTreeSpanEntry *a, const SBTreeSpanEntry *b)
{
	return !a->bounded || (b->bounded && a->ispan >= b->ispan && a->fspan >= b->fspan);
}

static void
span_merge(SBTreeSpanEntry *into, const SBTreeSpanEntry *from)
{
	into->bounded = into->bounded && from->bounded;
	into->ispan = Max(into->ispan, from->ispan);
	into->fspan = Max(into->fspan, from->fspan);
}

/*
 * Get the span bound of an index.
 */
static void
span_get(Relation index, Relation heaprel, SBTreeSpanEntry *result)
{
	bool found;

	if (RelationGetNumberOfBlocks(index) == 0)
	{
		/* No entries yet */
		*result = (SBTreeSpanEntry){ .bounded = true };
		return;
	}

	Buffer buf = ReadBuffer(index, BTREE_METAPAGE);

	LockBuffer(buf, BUFFER_LOCK_SHARE);
	found = meta_span_read(BufferGetPage(buf), result);
	const XLogRecPtr lsn = PageGetLSN(BufferGetPage(buf));
	LockBuffer(buf, BUFFER_LOCK_UNLOCK);

	if (found)
	{
		ReleaseBuffer(buf);
		return;
	}

	if (span_cache == NULL)
	{
		HASHCTL ctl = {
			.keysize = sizeof(Oid),
			.entrysize = sizeof(SBTreeSpanEntry),
			.hcxt = CacheMemoryContext,
		};

		span_cache =
			hash_create("Sparse btree span cache", 32, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	const Oid indexrelid = RelationGetRelid(index);
	SBTreeSpanEntry *entry = hash_search(span_cache, &indexrelid, HASH_ENTER, &found);

	if (!found || entry->relnumber != index->rd_locator.relNumber || entry->lsn != lsn)
	{
		/* Mark the entry invalid while computing, in case of an error */
		entry->relnumber = InvalidRelFileNumber;
		span_compute(index, heaprel, entry);
		entry->relnumber = index->rd_locator.relNumber;
		entry->lsn = lsn;

		/*
		 * Store the bound unless an insert stored one meanwhile. That
		 * insert had to read all entries too, and the entries that this
		 * scan missed came after.
		 */
		if (!RecoveryInProgress())
		{
			SBTreeSpanEntry stored;

			LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);

			if (!meta_span_read(BufferGetPage(buf), &stored))
			{
				meta_span_write(index, buf, entry);
			}

			LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		}
	}

	ReleaseBuffer(buf);
	*result = *entry;
}

/*
 * Make the stored span bound of an index cover a span, before inserting an
 * entry with that span.
 */
static void
span_ensure(Relation index, Relation heaprel, const SBTreeSpanEntry *span)
{
	SBTreeSpanEntry current;
	bool computed = false;

	for (;;)
	{
		Buffer buf = ReadBuffer(index, BTREE_METAPAGE);

		LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);

		if (meta_span_read(BufferGetPage(buf), &current) || computed)
		{
			if (!span_covers(&current, span))
			{
				span_merge(&current, span);
				meta_span_write(index, buf, &current);
			}

			UnlockReleaseBuffer(buf);
			return;
		}

		/*
		 * No stored bound. Compute it from all entries, which reads the
		 * metapage, so not while it is locked.
		 */
		UnlockReleaseBuffer(buf);
		span_compute(index, heaprel, &current);
		computed = true;
	}
}

/*
 * Get the span bound of the index, for adding to values with
 * sbtree_span_add(). Returns false if there is no bound.
 *
 * A scan can read the bound once: the bound is raised before a wider entry
 * is inserted, and an entry inserted after the scan's snapshot was taken
 * points to rows that the scan does not see.
 */
bool
sbtree_span_fetch(Relation index, Relation heaprel, SBTreeSpan *span)
{
	if (heaprel == NULL)
	{
		return false;
	}

	SBTreeSpanEntry spanentry;

	span_get(index, heaprel, &spanentry);

	if (!spanentry.bounded)
	{
		return false;
	}

	span->typid = sbtree_value_type(index);
	span->ispan = spanentry.ispan;
	span->fspan = spanentry.fspan;
	return true;
}

/*
 * Get the upper bound on the max of the entries that can contain a value:
 * the value plus the span bound of the index. Returns false if there is no
 * bound. The value must have the type of the value column.
 */
bool
sbtree_span_upper_bound(Relation index, Relation heaprel, Datum value, Datum *bound)
{
	SBTreeSpan span;

	return sbtree_span_fetch(index, heaprel, &span) && sbtree_span_add(&span, value, bound);
}

/*
 * Add a span bound to a value of the value column, rounding up. Returns
 * false if the result does not fit the type.
 */
bool
sbtree_span_add(const SBTreeSpan *span, Datum value, Datum *bound)
{
	const Oid typid = span->typid;
	const SBTreeSpanKind kind = span_kind(typid);

	if (kind == SBTREE_SPAN_NONE)
	{
		/* All segments have a single value, or there are none */
		*bound = value;
		return true;
	}

	if (kind == SBTREE_SPAN_INT)
	{
		int64 result;

		if (pg_add_s64_overflow(span_int_value(typid, value), span->ispan, &result))
		{
			return false;
		}

		return span_int_datum(typid, result, bound);
	}

	const double result = nextafter(span_float_value(typid, value) + span->fspan, INFINITY);

	if (typid == FLOAT4OID)
	{
		float4 result4 = (float4) result;

		/* Round up when the conversion rounds down */
		if (result4 < result)
		{
			result4 = nextafterf(result4, INFINITY);
		}

		*bound = Float4GetDatum(result4);
	}
	else
	{
		*bound = Float8GetDatum(result);
	}

	return true;
}

/*
 * Add a scan key that stops a scan for a value at the span bound: "max <=
 * value + W". Returns false if there is no bound.
 */
bool
sbtree_span_scankey(Relation index, Relation heaprel, AttrNumber attno, Datum value, Oid valuetype,
					Oid collation, ScanKey key)
{
	const int off = AttrNumberGetAttrOffset(attno);
	Datum bound;

	if ((OidIsValid(valuetype) && valuetype != index->rd_opcintype[off]) ||
		!sbtree_span_upper_bound(index, heaprel, value, &bound))
	{
		return false;
	}

	const Oid le_opno = get_opfamily_member(index->rd_opfamily[off],
											index->rd_opcintype[off],
											index->rd_opcintype[off],
											BTLessEqualStrategyNumber);

	if (!OidIsValid(le_opno))
	{
		return false;
	}

	ScanKeyEntryInitialize(key,
						   0,
						   attno,
						   BTLessEqualStrategyNumber,
						   InvalidOid,
						   collation,
						   get_opcode(le_opno),
						   bound);
	return true;
}

/* ------------------------------------------------------------------------
 * Uniqueness
 * ------------------------------------------------------------------------
 */

/*
 * A unique sparse btree enforces uniqueness on its leading columns and its
 * value column. The value column appears twice in the index, as max and min,
 * but only once in the key.
 *
 * Rowstore rows have entries with min = max = the row's value, so two
 * rowstore rows with the same key have equal entries, and the btree code
 * enforces uniqueness among them when inserting, with its usual locking and
 * waiting. A compressed segment has one entry for many rows, so a row in a
 * segment conflicts with a new row without equal entries. Inserting a row
 * therefore first looks for rows with the same key in the compressed
 * segments, through the index itself, and then inserts the entry with the
 * btree check.
 *
 * Segments are only created when the index is built, which conflicts with
 * inserts, so the set of segments can only shrink while inserting: DML that
 * decompresses a segment deletes it and moves its rows into the rowstore,
 * where the btree check sees them. Checking the segments before inserting
 * the entry also means that the inserting transaction waits for a
 * transaction that decompresses a segment, not the other way around, which
 * avoids deadlocks with the btree check of the decompressed rows.
 */

/*
 * Describe the key of a sparse btree for an error message. This is like
 * BuildIndexValueDescription(), but shows the value column once. Returns
 * NULL if the user may not see the values.
 */
static char *
sbtree_key_description(Relation index, const Datum *values, const bool *isnull)
{
	const Oid indrelid = index->rd_index->indrelid;
	const int nkeys = IndexRelationGetNumberOfKeyAttributes(index) - 1;
	StringInfoData buf;

	if (check_enable_rls(indrelid, InvalidOid, true) == RLS_ENABLED)
	{
		return NULL;
	}

	if (pg_class_aclcheck(indrelid, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
	{
		for (int i = 0; i < nkeys; i++)
		{
			if (pg_attribute_aclcheck(indrelid,
									  index->rd_index->indkey.values[i],
									  GetUserId(),
									  ACL_SELECT) != ACLCHECK_OK)
			{
				return NULL;
			}
		}
	}

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '(');

	for (int i = 0; i < nkeys; i++)
	{
		appendStringInfo(&buf,
						 "%s%s",
						 i > 0 ? ", " : "",
						 quote_identifier(
							 get_attname(indrelid, index->rd_index->indkey.values[i], false)));
	}

	appendStringInfoString(&buf, ")=(");

	for (int i = 0; i < nkeys; i++)
	{
		const char *val = "null";

		if (!isnull[i])
		{
			Oid foutoid;
			bool typisvarlena;

			getTypeOutputInfo(TupleDescAttr(RelationGetDescr(index), i)->atttypid,
							  &foutoid,
							  &typisvarlena);
			val = OidOutputFunctionCall(foutoid, values[i]);
		}

		appendStringInfo(&buf, "%s%s", i > 0 ? ", " : "", val);
	}

	appendStringInfoChar(&buf, ')');
	return buf.data;
}

static void
sbtree_report_unique_violation(Relation index, Relation heaprel, const Datum *values,
							   const bool *isnull)
{
	const char *key_desc = sbtree_key_description(index, values, isnull);

	ereport(ERROR,
			(errcode(ERRCODE_UNIQUE_VIOLATION),
			 errmsg("duplicate key value violates unique constraint \"%s\"",
					RelationGetRelationName(index)),
			 key_desc ? errdetail("Key %s already exists.", key_desc) : 0,
			 errtableconstraint(heaprel, RelationGetRelationName(index))));
}

/*
 * Build equality scan keys on the leading columns and the value column.
 * Returns false if a key value is NULL, which cannot conflict.
 */
static bool
sbtree_unique_scankeys(Relation index, const Datum *values, const bool *isnull, ScanKey keys,
					   FmgrInfo *eqprocs)
{
	const int nkeys = IndexRelationGetNumberOfKeyAttributes(index) - 1;

	for (int i = 0; i < nkeys; i++)
	{
		if (isnull[i])
		{
			return false;
		}

		const Oid eqop = get_opfamily_member(index->rd_opfamily[i],
											 index->rd_opcintype[i],
											 index->rd_opcintype[i],
											 BTEqualStrategyNumber);

		if (!OidIsValid(eqop))
		{
			elog(ERROR,
				 "missing equality operator for column %d of index \"%s\"",
				 i + 1,
				 RelationGetRelationName(index));
		}

		ScanKeyEntryInitialize(&keys[i],
							   0,
							   i + 1,
							   BTEqualStrategyNumber,
							   InvalidOid,
							   index->rd_indcollation[i],
							   get_opcode(eqop),
							   values[i]);

		if (eqprocs != NULL)
		{
			fmgr_info(get_opcode(eqop), &eqprocs[i]);
		}
	}

	return true;
}

/*
 * Check that the row in the slot has the key.
 */
static bool
sbtree_row_has_key(Relation index, TupleTableSlot *slot, const ScanKeyData *keys, FmgrInfo *eqprocs)
{
	const int nkeys = IndexRelationGetNumberOfKeyAttributes(index) - 1;

	for (int i = 0; i < nkeys; i++)
	{
		bool isnull;
		const Datum value = slot_getattr(slot, index->rd_index->indkey.values[i], &isnull);

		if (isnull ||
			!DatumGetBool(
				FunctionCall2Coll(&eqprocs[i], keys[i].sk_collation, value, keys[i].sk_argument)))
		{
			return false;
		}
	}

	return true;
}

/*
 * Check the visibility of the segment of a compressed row to a dirty
 * snapshot, which also gives the transaction to wait for, if any.
 */
static bool
sbtree_segment_is_visible(Relation heaprel, const ItemPointerData *tid, Snapshot dirty)
{
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(heaprel);
	Relation crel = table_open(hcinfo->compressed_relid, AccessShareLock);
	TupleTableSlot *cslot = table_slot_create(crel, NULL);
	ItemPointerData ctid;

	hypercore_tid_decode(&ctid, (ItemPointer) tid);

	const bool visible = table_tuple_fetch_row_version(crel, &ctid, dirty, cslot);

	ExecDropSingleTupleTableSlot(cslot);
	table_close(crel, AccessShareLock);
	return visible;
}

/*
 * Check that no compressed row has the key of a row being inserted.
 *
 * Waits for transactions that insert or delete a conflicting segment, except
 * with UNIQUE_CHECK_PARTIAL, and raises an error on a conflict with
 * UNIQUE_CHECK_YES. Returns false if there is a possible conflict.
 */
/*
 * Wait for the transaction that inserted or deletes a conflicting segment,
 * as the dirty snapshot tells. Returns false if there is none.
 */
static bool
sbtree_wait_for_conflict(Relation heaprel, const ItemPointerData *tid, Snapshot dirty)
{
	const TransactionId xwait = TransactionIdIsValid(dirty->xmin) ? dirty->xmin : dirty->xmax;

	if (!TransactionIdIsValid(xwait))
	{
		return false;
	}

	if (dirty->speculativeToken != 0)
	{
		SpeculativeInsertionWait(dirty->xmin, dirty->speculativeToken);
	}
	else
	{
		XactLockTableWait(xwait, heaprel, (ItemPointer) tid, XLTW_InsertIndex);
	}

	return true;
}

/*
 * Check that no compressed row has the key, with an equality probe. The
 * probe is kept in the index's ii_AmCache for the rest of the statement.
 */
static void
sbtree_check_unique_probe(Relation index, Relation heaprel, const Datum *values, const bool *isnull,
						  IndexInfo *indexInfo)
{
	const int nprefix = IndexRelationGetNumberOfKeyAttributes(index) - 2;
	ScanKeyData keys[INDEX_MAX_KEYS];
	SBTreeProbe *probe = indexInfo != NULL ? indexInfo->ii_AmCache : NULL;

	if (!sbtree_unique_scankeys(index, values, isnull, keys, NULL))
	{
		return;
	}

	if (probe == NULL)
	{
		MemoryContext oldmcxt =
			MemoryContextSwitchTo(indexInfo != NULL ? indexInfo->ii_Context : CurrentMemoryContext);

		probe = sbtree_probe_create(index, heaprel, NULL);
		MemoryContextSwitchTo(oldmcxt);

		if (indexInfo != NULL)
		{
			indexInfo->ii_AmCache = probe;
		}
	}

	for (;;)
	{
		SnapshotData dirty;
		ItemPointerData tid;

		InitDirtySnapshot(dirty);
		sbtree_probe_begin(probe, keys, values[nprefix], &dirty, true);

		const bool conflict = sbtree_probe_next(probe, &tid);

		sbtree_probe_end(probe);

		if (!conflict)
		{
			break;
		}

		if (!sbtree_wait_for_conflict(heaprel, &tid, &dirty))
		{
			sbtree_report_unique_violation(index, heaprel, values, isnull);
		}
	}

	if (indexInfo == NULL)
	{
		sbtree_probe_free(probe);
	}
}

static bool
sbtree_check_unique_compressed(Relation index, Relation heaprel, const Datum *values,
							   const bool *isnull, IndexUniqueCheck checkUnique)
{
	const int nkeys = IndexRelationGetNumberOfKeyAttributes(index) - 1;
	ScanKeyData keys[INDEX_MAX_KEYS];
	FmgrInfo eqprocs[INDEX_MAX_KEYS];

	if (!REL_IS_HYPERCORE(heaprel) || !sbtree_unique_scankeys(index, values, isnull, keys, eqprocs))
	{
		return true;
	}

	for (;;)
	{
		SnapshotData scan_snapshot;
		SnapshotData dirty;
		bool conflict = false;
		ItemPointerData conflict_tid;

		/* Find rows with the key in all segments that are not dead */
		InitDirtySnapshot(scan_snapshot);
		InitDirtySnapshot(dirty);

		IndexScanDesc scan = index_beginscan_compat(heaprel, index, &scan_snapshot, NULL, nkeys, 0);
		TupleTableSlot *slot = table_slot_create(heaprel, NULL);

		index_rescan(scan, keys, nkeys, NULL, 0);

		while (index_getnext_slot(scan, ForwardScanDirection, slot))
		{
			/* Rowstore rows are checked by the btree code */
			if (!is_compressed_tid(&slot->tts_tid))
			{
				continue;
			}

			if (!sbtree_row_has_key(index, slot, keys, eqprocs))
			{
				continue;
			}

			/*
			 * The index fetch can return a segment from a cache without
			 * checking its visibility, so check it here, which also gives
			 * the transaction to wait for.
			 */
			if (sbtree_segment_is_visible(heaprel, &slot->tts_tid, &dirty))
			{
				conflict = true;
				conflict_tid = slot->tts_tid;
				break;
			}
		}

		index_endscan(scan);
		ExecDropSingleTupleTableSlot(slot);

		if (!conflict)
		{
			return true;
		}

		if (checkUnique == UNIQUE_CHECK_PARTIAL)
		{
			return false;
		}

		const TransactionId xwait = TransactionIdIsValid(dirty.xmin) ? dirty.xmin : dirty.xmax;

		if (TransactionIdIsValid(xwait))
		{
			if (dirty.speculativeToken != 0)
			{
				SpeculativeInsertionWait(dirty.xmin, dirty.speculativeToken);
			}
			else
			{
				XactLockTableWait(xwait, heaprel, &conflict_tid, XLTW_InsertIndex);
			}

			/* Check again */
			continue;
		}

		sbtree_report_unique_violation(index, heaprel, values, isnull);
	}
}

/*
 * Check the uniqueness of the rows when building a unique sparse btree.
 *
 * The btree build cannot check it, since a segment has a single entry for
 * many rows, and segments with the same max and min do not need to have
 * rows in common. Instead, sort the keys of all rows and look for
 * duplicates. The rows visible to the build are the committed ones and
 * those of the own transaction, since building the index locks out other
 * writers.
 */
static void
sbtree_check_unique_build(Relation heap, Relation index)
{
	const int nkeyatts = IndexRelationGetNumberOfKeyAttributes(index);
	const int nkeys = nkeyatts - 1;
	Datum values[INDEX_MAX_KEYS];
	bool isnull[INDEX_MAX_KEYS];
	FmgrInfo *cmpprocs[INDEX_MAX_KEYS];
	MemoryContext tmpcxt = AllocSetContextCreate(CurrentMemoryContext,
												 "Sparse btree unique check",
												 ALLOCSET_DEFAULT_SIZES);
	MemoryContext oldcxt = MemoryContextSwitchTo(tmpcxt);
	Tuplesortstate *sort = tuplesort_begin_index_btree(heap,
													   index,
													   false,
													   false,
													   maintenance_work_mem,
													   NULL,
													   TUPLESORT_NONE);
	TableScanDesc scan = table_beginscan_compat(heap, SnapshotSelf, 0, NULL, 0);
	TupleTableSlot *slot = table_slot_create(heap, NULL);

	for (int i = 0; i < nkeys; i++)
	{
		cmpprocs[i] = index_getprocinfo(index, i + 1, BTORDER_PROC);
	}

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		bool anynull = false;

		for (int i = 0; i < nkeyatts; i++)
		{
			values[i] = slot_getattr(slot, index->rd_index->indkey.values[i], &isnull[i]);
			anynull |= isnull[i];
		}

		/* NULLs are distinct, so rows with NULLs cannot conflict */
		if (!anynull)
		{
			tuplesort_putindextuplevalues(sort, index, &slot->tts_tid, values, isnull);
		}

		CHECK_FOR_INTERRUPTS();
	}

	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
	tuplesort_performsort(sort);

	const TupleDesc itupdesc = RelationGetDescr(index);
	IndexTuple prev = NULL;
	IndexTuple itup;

	while ((itup = tuplesort_getindextuple(sort, true)) != NULL)
	{
		if (prev != NULL)
		{
			bool equal = true;

			for (int i = 0; i < nkeys && equal; i++)
			{
				bool null1;
				bool null2;
				const Datum v1 = index_getattr(prev, i + 1, itupdesc, &null1);
				const Datum v2 = index_getattr(itup, i + 1, itupdesc, &null2);

				equal = DatumGetInt32(
							FunctionCall2Coll(cmpprocs[i], index->rd_indcollation[i], v1, v2)) == 0;
			}

			if (equal)
			{
				index_deform_tuple(itup, itupdesc, values, isnull);
				const char *key_desc = sbtree_key_description(index, values, isnull);

				ereport(ERROR,
						(errcode(ERRCODE_UNIQUE_VIOLATION),
						 errmsg("could not create unique index \"%s\"",
								RelationGetRelationName(index)),
						 key_desc ? errdetail("Key %s is duplicated.", key_desc) :
									errdetail("Duplicate keys exist."),
						 errtableconstraint(heap, RelationGetRelationName(index))));
			}

			pfree(prev);
		}

		prev = CopyIndexTuple(itup);
	}

	tuplesort_end(sort);
	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(tmpcxt);
}

/* ------------------------------------------------------------------------
 * IndexAmRoutine callbacks
 * ------------------------------------------------------------------------
 */

/*
 * Begin the inner btree scan of a sparse btree scan, which reads the index
 * entries. It has room for the given number of keys.
 */
IndexScanDesc
sbtree_inner_beginscan(Relation rel, int nkeys)
{
	IndexScanDesc bscan = btbeginscan(rel, nkeys, 0);

	bscan->numberOfKeys = 0;
	bscan->xs_snapshot = InvalidSnapshot;
	/* RelationGetIndexScan uses palloc (not palloc0), so clear the fields
	 * btgettuple/btrescan read that index_beginscan_internal normally sets. */
	bscan->parallel_scan = NULL;
	bscan->xs_heap_continue = false;
	bscan->kill_prior_tuple = false;
	bscan->xs_want_itup = true;
	bscan->ignore_killed_tuples = true;

	return bscan;
}

static IndexScanDesc
sbtree_beginscan(Relation rel, int nkeys, int norderbys)
{
	IndexScanDesc scan = (IndexScanDesc) palloc0(sizeof(IndexScanDescData));
	SBTreeScanState *state = palloc0(sizeof(SBTreeScanState));

	/*
	 * index_beginscan() sets the heap relation and snapshot after this
	 * function returns. They are propagated to the inner btree scan on
	 * rescan.
	 */
	scan->indexRelation = rel;
	scan->heapRelation = NULL;
	scan->xs_snapshot = InvalidSnapshot;
	scan->numberOfKeys = nkeys;
	scan->numberOfOrderBys = norderbys;

	/*
	 * Allocate room for one key more than the outer scan has: the span bound
	 * adds a key that stops equality scans, and the ordered merge rescans
	 * the inner btree with an IS NULL key to find segments with NULL values,
	 * also when the outer scan has no keys.
	 */
	state->btree_scan = sbtree_inner_beginscan(rel, nkeys + 1);
	state->btree_scan->numberOfKeys = nkeys;

	scan->opaque = state;
	return scan;
}

/*
 * Set up the comparison functions that segment mode uses for boundary
 * checks. This is not done when the scan begins, since most scans are not
 * in segment mode and some, like uniqueness checks, are short.
 */
static void
sbtree_init_segment_mode(SBTreeScanState *state, Relation rel)
{
	if (state->segment_mode_initialized)
	{
		return;
	}

	state->segment_mode_initialized = true;
	state->nprefix = Max(IndexRelationGetNumberOfKeyAttributes(rel) - 2, 0);

	/* Resolve the type's comparison function for boundary checks */
	if (rel->rd_index->indnatts > 0)
	{
		Relation heap_rel = RelationIdGetRelation(rel->rd_index->indrelid);
		Form_pg_attribute attr =
			TupleDescAttr(RelationGetDescr(heap_rel),
						  AttrNumberGetAttrOffset(rel->rd_index->indkey.values[state->nprefix]));
		TypeCacheEntry *tce = lookup_type_cache(attr->atttypid, TYPECACHE_BTREE_OPFAMILY);

		state->typid = attr->atttypid;
		state->collation = rel->rd_indcollation[state->nprefix];
		state->cmp_proc =
			get_opfamily_proc(tce->btree_opf, tce->type_id, tce->type_id, BTORDER_PROC);
		fmgr_info(state->cmp_proc, &state->cmp_finfo);
		state->ge_proc = get_opcode(get_opfamily_member(tce->btree_opf,
														tce->type_id,
														tce->type_id,
														BTGreaterEqualStrategyNumber));
		state->gt_proc = get_opcode(get_opfamily_member(tce->btree_opf,
														tce->type_id,
														tce->type_id,
														BTGreaterStrategyNumber));
		RelationClose(heap_rel);
	}
}

/*
 * Check whether the scan keys are equalities on all key columns of the
 * index, which a probe can find, and get the prefix keys and the value.
 * The arbiter scan of ON CONFLICT also has an equality key on the min
 * column, with the same value.
 */
static bool
sbtree_keys_are_probe(IndexScanDesc scan, ScanKey scankey, int nscankeys, ScanKeyData *prefix_keys,
					  Datum *value)
{
	Relation index = scan->indexRelation;
	const int nprefix = IndexRelationGetNumberOfKeyAttributes(index) - 2;
	const AttrNumber val_attno = nprefix + 1;
	const Oid opcintype = index->rd_opcintype[nprefix];
	bool have_value = false;
	bool have_min = false;
	Datum min_value = (Datum) 0;
	int nprefix_keys = 0;

	if (nscankeys < nprefix + 1 || nscankeys > nprefix + 2 || scan->xs_want_itup ||
		scan->numberOfOrderBys > 0 || scan->heapRelation == NULL ||
		!sbtree_probe_supported(index, scan->heapRelation))
	{
		return false;
	}

	for (int i = 0; i < nscankeys; i++)
	{
		const ScanKey key = &scankey[i];

		if (key->sk_strategy != BTEqualStrategyNumber || key->sk_flags != 0)
		{
			return false;
		}

		if (key->sk_attno <= nprefix)
		{
			/* The prefix keys must be in column order, one per column */
			if (key->sk_attno != nprefix_keys + 1)
			{
				return false;
			}

			prefix_keys[nprefix_keys++] = *key;
			continue;
		}

		/* The value must have the type of the index column */
		if (OidIsValid(key->sk_subtype) && key->sk_subtype != opcintype)
		{
			return false;
		}

		if (key->sk_attno == val_attno && !have_value)
		{
			*value = key->sk_argument;
			have_value = true;
		}
		else if (key->sk_attno == val_attno + 1 && !have_min)
		{
			min_value = key->sk_argument;
			have_min = true;
		}
		else
		{
			return false;
		}
	}

	if (nprefix_keys != nprefix || !have_value)
	{
		return false;
	}

	/* The column is integer-like, so equal values have equal datums */
	return !have_min || min_value == *value;
}

static void
sbtree_rescan(IndexScanDesc scan, ScanKey scankey, int nscankeys, ScanKey orderbys, int norderbys)
{
	SBTreeScanState *state = scan->opaque;

	if (!state->segment_mode)
	{
		ScanKeyData prefix_keys[INDEX_MAX_KEYS];
		Datum value;

		if (sbtree_keys_are_probe(scan, scankey, nscankeys, prefix_keys, &value))
		{
			if (state->probe == NULL)
			{
				state->probe =
					sbtree_probe_create(scan->indexRelation, scan->heapRelation, state->btree_scan);
			}

			sbtree_probe_begin(state->probe, prefix_keys, value, scan->xs_snapshot, false);
			sbtree_probe_set_skip_compressed(state->probe, state->skip_compressed);
			state->probing = true;
			return;
		}

		if (state->probe != NULL)
		{
			sbtree_probe_end(state->probe);
		}

		state->probing = false;

		if (state->merge == NULL)
		{
			state->merge = sbtree_merge_begin(state->btree_scan);
			sbtree_merge_set_skip_compressed(state->merge, state->skip_compressed);
			sbtree_merge_set_reverse_values(state->merge, state->reverse_values);
		}

		sbtree_merge_rescan(state->merge, scankey, nscankeys);
		return;
	}

	sbtree_init_segment_mode(state, scan->indexRelation);
	state->checked_spanning = false;

	/*
	 * The inner btree desc needs a valid snapshot for btrescan's
	 * IsMVCCSnapshot check, and the heap relation, which btgettuple asserts
	 * on PG18. index_beginscan() sets both on the outer desc only after
	 * sbtree_beginscan() returns, so propagate them here.
	 */
	state->btree_scan->xs_snapshot = scan->xs_snapshot;
	state->btree_scan->heapRelation = scan->heapRelation;

	if (state->nprefix > 0)
	{
		/*
		 * The prefix columns of the inner btree hold the values of the
		 * segmentby columns, so scan keys on them apply as is. Keys on the
		 * value column are left to the caller, which filters the rows of
		 * the segments.
		 */
		ScanKeyData *keys = palloc(sizeof(ScanKeyData) * Max(nscankeys, 1));
		int nkeys = 0;

		for (int i = 0; i < nscankeys; i++)
		{
			if (scankey[i].sk_attno <= state->nprefix)
			{
				keys[nkeys++] = scankey[i];
			}
		}

		state->qual_kind = SB_NONE;
		state->btree_scan->numberOfKeys = nkeys;
		btrescan(state->btree_scan, nkeys > 0 ? keys : NULL, nkeys, NULL, 0);
		pfree(keys);
		return;
	}

	sbtree_translate_scankeys(state, scankey, nscankeys);

	/*
	 * The sparse btree is a pruning index: it finds a superset of candidate
	 * segments, and the vectorized filter refines rows. Only pass the
	 * scankey that drives the btree's directional scan; other scankeys are
	 * handled by the vectorized filter. Passing multiple scankeys on the
	 * same column (e.g., >= and <= for a between) builds a bounded btree
	 * scan that does not match the sparse entry semantics.
	 */
	if (state->qual_kind == SB_EQUAL && nscankeys > 0)
	{
		/*
		 * Equality (col = c) is a forward scan on "max >= c" with a "min <=
		 * c" filter in sbtree_gettuple.
		 */
		ScanKeyData keys[2];
		int nkeys = 1;

		ScanKeyEntryInitialize(&keys[0],
							   scankey[0].sk_flags,
							   1,
							   BTGreaterEqualStrategyNumber,
							   scankey[0].sk_subtype,
							   scankey[0].sk_collation,
							   state->ge_proc,
							   state->arg);

		/* Stop at the entries that are too far above c to contain it */
		if (sbtree_span_scankey(scan->indexRelation,
								scan->heapRelation,
								1,
								state->arg,
								state->arg_subtype,
								scankey[0].sk_collation,
								&keys[1]))
		{
			nkeys++;
		}

		state->btree_scan->numberOfKeys = nkeys;
		btrescan(state->btree_scan, keys, nkeys, orderbys, norderbys);
	}
	else if (state->qual_kind == SB_GREATER && nscankeys > 0)
	{
		/*
		 * col >= c / col > c: forward scan on "max >= c". Other scankeys
		 * (e.g., the <= of a between) are left to the vectorized filter.
		 */
		for (int i = 0; i < nscankeys; i++)
		{
			if (scankey[i].sk_attno == 1 &&
				(scankey[i].sk_strategy == BTGreaterEqualStrategyNumber ||
				 scankey[i].sk_strategy == BTGreaterStrategyNumber))
			{
				state->btree_scan->numberOfKeys = 1;
				btrescan(state->btree_scan, &scankey[i], 1, orderbys, norderbys);
				return;
			}
		}
		state->btree_scan->numberOfKeys = 0;
		btrescan(state->btree_scan, NULL, 0, orderbys, norderbys);
	}
	else
	{
		state->btree_scan->numberOfKeys = nscankeys;
		btrescan(state->btree_scan, scankey, nscankeys, orderbys, norderbys);
	}
}

static bool
sbtree_gettuple(IndexScanDesc scan, ScanDirection dir)
{
	SBTreeScanState *state = scan->opaque;

	if (state->probing)
	{
		/* A probe applies all scan keys exactly */
		scan->xs_recheck = false;
		return sbtree_probe_next(state->probe, &scan->xs_heaptid);
	}

	if (!state->segment_mode)
	{
		Assert(state->merge != NULL);
		const bool found = sbtree_merge_next(state->merge, scan, dir, &scan->xs_heaptid);

		scan->xs_recheck = sbtree_merge_needs_recheck(state->merge);
		return found;
	}

	if (state->nprefix > 0)
	{
		const TupleDesc itupdesc = RelationGetDescr(scan->indexRelation);

		while (btgettuple(state->btree_scan, dir))
		{
			bool maxnull;
			bool minnull;

			/*
			 * Skip the extra entry of a segment with both NULL and non-NULL
			 * values, as below. Both entries have the segment's prefix, so
			 * the order is the same either way.
			 */
			(void)
				index_getattr(state->btree_scan->xs_itup, state->nprefix + 1, itupdesc, &maxnull);

			if (maxnull)
			{
				(void) index_getattr(state->btree_scan->xs_itup,
									 state->nprefix + 2,
									 itupdesc,
									 &minnull);

				if (!minnull)
				{
					continue;
				}
			}

			scan->xs_heaptid = state->btree_scan->xs_heaptid;
			scan->xs_recheck = true;
			return true;
		}

		return false;
	}

	for (;;)
	{
		bool found = btgettuple(state->btree_scan, dir);
		if (!found)
		{
			/*
			 * For SB_LESS (col <= c / col < c), when the backward "below"
			 * scan is exhausted, also scan the spanning candidates (entries
			 * with max >= c and min <= c).
			 */
			if (state->qual_kind == SB_LESS && !state->checked_spanning)
			{
				state->checked_spanning = true;
				/*
				 * Also scan the spanning candidates: entries above the
				 * backward scan's range with min <= c (segments that
				 * straddle c). The forward scan on "max >= c" for "col < c",
				 * or on "max > c" for "col <= c", with the "min <= c" filter
				 * (SB_EQUAL logic) finds them. For "col <= c", the backward
				 * scan already returned the entries with max = c, so they
				 * must not be returned again.
				 */
				ScanKeyData keys[2];
				int nkeys = 1;

				ScanKeyEntryInitialize(&keys[0],
									   0,
									   1,
									   state->less_equal ? BTGreaterStrategyNumber :
														   BTGreaterEqualStrategyNumber,
									   state->typid,
									   state->collation,
									   state->less_equal ? state->gt_proc : state->ge_proc,
									   state->arg);

				/* Entries with min <= c have max <= c + W */
				if (sbtree_span_scankey(scan->indexRelation,
										scan->heapRelation,
										1,
										state->arg,
										state->arg_subtype,
										state->collation,
										&keys[1]))
				{
					nkeys++;
				}

				state->btree_scan->numberOfKeys = nkeys;
				btrescan(state->btree_scan, keys, nkeys, NULL, 0);
				state->qual_kind = SB_EQUAL; /* Continue with equality logic */
				dir = ForwardScanDirection;
				continue;
			}
			return false;
		}

		/*
		 * Skip the extra entry that a segment with both NULL and non-NULL
		 * values has for its NULL values: it has a NULL max and a non-NULL
		 * min. The segment is returned through its other entry.
		 */
		{
			bool maxnull;
			bool minnull;

			(void) index_getattr(state->btree_scan->xs_itup,
								 1,
								 RelationGetDescr(scan->indexRelation),
								 &maxnull);

			if (maxnull)
			{
				(void) sbtree_read_min(state->btree_scan, &minnull);

				if (!minnull)
				{
					continue;
				}
			}
		}

		/* Boundary logic per qual kind */
		switch (state->qual_kind)
		{
			case SB_EQUAL:
			{
				/*
				 * col = c: the entry is a candidate while its min <= c. The
				 * min is the second key column, so this is a cheap per-entry
				 * filter on the forward "max >= c" scan.
				 */
				bool isnull;
				Datum minval = sbtree_read_min(state->btree_scan, &isnull);

				if (isnull)
				{
					continue; /* NULL min: conservative skip */
				}

				Datum cmp =
					FunctionCall2Coll(&state->cmp_finfo, state->collation, minval, state->arg);

				/*
				 * min > c: this entry is entirely above c. Later entries
				 * (sorted by max) might still have min <= c (segments can
				 * overlap), so skip this entry and keep scanning.
				 */
				if (DatumGetInt32(cmp) > 0)
				{
					continue;
				}

				break;
			}
			case SB_GREATER:
				/*
				 * col >= c / col > c: "max >= c" is the candidate set. For a
				 * range (between), also require min <= hi so segments above
				 * the range are pruned.
				 */
				if (state->have_hi)
				{
					bool isnull;
					Datum minval = sbtree_read_min(state->btree_scan, &isnull);

					if (!isnull)
					{
						Datum cmp = FunctionCall2Coll(&state->cmp_finfo,
													  state->collation,
													  minval,
													  state->hi_arg);

						if (DatumGetInt32(cmp) > 0)
						{
							continue; /* min > hi: segment is above the range */
						}
					}
				}
				break;
			case SB_LESS:
				/* col <= c / col < c on the backward "below" scan: entries
				 * with max <= c are all candidates */
				break;
			default:
				break;
		}

		/* Return this entry */
		scan->xs_heaptid = state->btree_scan->xs_heaptid;
		scan->xs_recheck = true; /* Segments must be rechecked row-wise */
		return true;
	}
}

static void
sbtree_endscan(IndexScanDesc scan)
{
	SBTreeScanState *state = scan->opaque;

	if (state->probe != NULL)
	{
		sbtree_probe_free(state->probe);
	}

	if (state->merge != NULL)
	{
		sbtree_merge_end(state->merge);
	}

	if (state->btree_scan != NULL)
	{
		btendscan(state->btree_scan);
	}
	pfree(state);
}

/*
 * Make a sparse btree index look like a btree index to PostgreSQL's btree
 * code.
 *
 * The build and insert code of nbtree checks that the index's access method
 * is btree: BTGetFillFactor() and BTGetDeduplicateItems() assert it, as does
 * tuplesort_begin_index_btree(), and before PG18,
 * PrepareSortSupportFromIndexRel() raises an error for any other access
 * method. Since the on-disk format of a sparse btree is a plain btree, its
 * reloptions are btree reloptions (amoptions is btoptions), and its
 * opfamilies provide the btree comparison support function, the btree code
 * works unmodified once it sees btree as the access method. Reimplementing
 * the build and insert paths is not an option since they consist of static
 * functions in nbtsort.c and nbtinsert.c.
 *
 * Therefore, temporarily set relam in the index's relcache entry to btree
 * while calling into btree, and restore it afterwards, also on error, since
 * the relcache entry outlives the transaction. The relcache entry is local
 * to the backend, so no other backend sees the change.
 *
 * Code that runs while the index is presented as btree and needs to know
 * whether it deals with a sparse btree, such as the Hypercore TAM's index
 * build scan, must use ts_is_sbtree_index(), which does not look at relam.
 */
static inline Oid
sbtree_present_as_btree(Relation index)
{
	Oid relam = index->rd_rel->relam;

	index->rd_rel->relam = BTREE_AM_OID;
	return relam;
}

static inline void
sbtree_restore_am(Relation index, Oid relam)
{
	index->rd_rel->relam = relam;
}

/*
 * Build the sparse btree: delegate entirely to btree's build. The Hypercore
 * TAM's index build callback produces the sparse entries (one per segment
 * with max as key and min as include, plus one entry per rowstore row).
 */
static IndexBuildResult *
sbtree_build(Relation heap, Relation index, struct IndexInfo *indexInfo)
{
	IndexBuildResult *result;
	IndexInfo btinfo = *indexInfo;

	if (IndexRelationGetNumberOfKeyAttributes(index) < 2)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_OBJECT_DEFINITION),
				 errmsg("sparse btree index \"%s\" needs the max and min of its value column",
						RelationGetRelationName(index))));
	}

	if (indexInfo->ii_Unique && indexInfo->ii_NullsNotDistinct)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("sparse btree indexes do not support NULLS NOT DISTINCT")));
	}

	/*
	 * The btree build would compare entries rather than rows for uniqueness
	 * (see sbtree_check_unique_build()).
	 */
	btinfo.ii_Unique = false;

	Oid relam = sbtree_present_as_btree(index);

	PG_TRY();
	{
		result = btbuild(heap, index, &btinfo);

		if (indexInfo->ii_Unique)
		{
			sbtree_check_unique_build(heap, index);
		}
	}
	PG_FINALLY();
	{
		sbtree_restore_am(index, relam);
	}
	PG_END_TRY();

	return result;
}

/*
 * The span of one entry, as a bound.
 */
static void
span_of_entry(Oid typid, Datum max, Datum min, SBTreeSpanEntry *span)
{
	const SBTreeSpanKind kind = span_kind(typid);

	*span = (SBTreeSpanEntry){ .bounded = true };

	if (kind == SBTREE_SPAN_NONE)
	{
		int16 typlen;
		bool typbyval;

		get_typlenbyval(typid, &typlen, &typbyval);
		span->bounded = datumIsEqual(max, min, typbyval, typlen);
	}
	else if (kind == SBTREE_SPAN_INT)
	{
		if (pg_sub_s64_overflow(span_int_value(typid, max),
								span_int_value(typid, min),
								&span->ispan))
		{
			span->bounded = false;
		}
	}
	else if (kind == SBTREE_SPAN_FLOAT)
	{
		span->fspan =
			nextafter(span_float_value(typid, max) - span_float_value(typid, min), INFINITY);

		if (isnan(span->fspan) || isinf(span->fspan))
		{
			span->bounded = false;
		}
	}
}

static void
sbtree_btinsert_entry(Relation index, Datum *values, bool *isnull, ItemPointer tid,
					  Relation heapRel, IndexInfo *indexInfo)
{
	Oid relam = sbtree_present_as_btree(index);

	PG_TRY();
	{
		btinsert(index, values, isnull, tid, heapRel, UNIQUE_CHECK_NO, false, indexInfo);
	}
	PG_FINALLY();
	{
		sbtree_restore_am(index, relam);
	}
	PG_END_TRY();
}

/*
 * Insert the entries of a segment that direct compression added (see
 * direct_compress.c). The executor inserts each row of the segment, by its
 * compressed TID, and the segment's entries go in with its first row, which
 * has the TID that segment entries have. The other rows need no entries.
 *
 * The prefix values of the first row are the segment's, since the prefix
 * columns are segmentby columns. The max and min come from the segment.
 */
static void
sbtree_insert_segment(Relation index, Datum *values, bool *isnull, ItemPointer tid,
					  Relation heapRel, IndexInfo *indexInfo)
{
	const int nkeyatts = IndexRelationGetNumberOfKeyAttributes(index);
	const int maxcol = nkeyatts - 2;
	const AttrNumber attno = index->rd_index->indkey.values[maxcol];
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(heapRel);
	const ColumnCompressionSettings *column = &hcinfo->columns[AttrNumberGetAttrOffset(attno)];
	const bool notnull =
		TupleDescAttr(RelationGetDescr(heapRel), AttrNumberGetAttrOffset(attno))->attnotnull;
	TupleTableSlot *slot = table_slot_create(heapRel, NULL);
	Datum entry_values[INDEX_MAX_KEYS];
	bool entry_isnull[INDEX_MAX_KEYS];
	Datum min;
	Datum max;
	bool allnull;
	bool somenulls = false;

	if (!table_tuple_fetch_row_version(heapRel, tid, SnapshotAny, slot))
	{
		elog(ERROR, "compressed segment for sparse btree entry not found");
	}

	arrow_slot_get_column_minmax(slot, attno, index->rd_indcollation[maxcol], &min, &max, &allnull);

	if (!allnull && !column->is_segmentby && !notnull)
	{
		bool cisnull;
		TupleTableSlot *cslot = arrow_slot_get_compressed_slot(slot, NULL);
		Datum cdatum = slot_getattr(cslot, column->cattnum, &cisnull);

		somenulls = !cisnull && compressed_data_has_nulls(cdatum);
	}

	memcpy(entry_values, values, sizeof(Datum) * maxcol);
	memcpy(entry_isnull, isnull, sizeof(bool) * maxcol);
	entry_values[maxcol] = max;
	entry_values[maxcol + 1] = min;
	entry_isnull[maxcol] = entry_isnull[maxcol + 1] = allnull;

	if (!allnull)
	{
		SBTreeSpanEntry span;

		span_of_entry(sbtree_value_type(index), max, min, &span);
		span_ensure(index, heapRel, &span);
	}

	sbtree_btinsert_entry(index, entry_values, entry_isnull, tid, heapRel, indexInfo);

	/* A segment with both NULL and non-NULL values also gets an entry with
	 * a NULL max and its min, like in a build. */
	if (somenulls)
	{
		entry_values[maxcol] = (Datum) 0;
		entry_isnull[maxcol] = true;
		sbtree_btinsert_entry(index, entry_values, entry_isnull, tid, heapRel, indexInfo);
	}

	ExecDropSingleTupleTableSlot(slot);
}

static bool
sbtree_insert(Relation index, Datum *values, bool *isnull, ItemPointer ht_ctid, Relation heapRel,
			  IndexUniqueCheck checkUnique, bool indexUnchanged, struct IndexInfo *indexInfo)
{
	bool result = true;
	MemoryContext mcxt = CurrentMemoryContext;

	if (checkUnique == UNIQUE_CHECK_EXISTING)
	{
		/* Only deferrable constraints use this, which need a btree */
		elog(ERROR, "deferred unique checks are not supported by sparse btree indexes");
	}

	if (is_compressed_tid(ht_ctid))
	{
		ItemPointerData ctid;

		Ensure(checkUnique == UNIQUE_CHECK_NO,
			   "unique sparse btree index cannot take directly compressed rows");

		if (hypercore_tid_decode(&ctid, ht_ctid) == 1)
		{
			sbtree_insert_segment(index, values, isnull, ht_ctid, heapRel, indexInfo);
		}

		return false;
	}

	/*
	 * Rows that move out of a compressed tuple need no uniqueness check at
	 * all. They were unique, and a concurrent insert of one of their keys
	 * finds the compressed tuple, which this transaction deletes, and waits
	 * for this transaction to end.
	 */
	if (sbtree_moving_compressed_rows > 0 && checkUnique != UNIQUE_CHECK_NO)
	{
		Oid relam = sbtree_present_as_btree(index);

		PG_TRY();
		{
			result = btinsert(index,
							  values,
							  isnull,
							  ht_ctid,
							  heapRel,
							  UNIQUE_CHECK_NO,
							  indexUnchanged,
							  indexInfo);
		}
		PG_FINALLY();
		{
			sbtree_restore_am(index, relam);
		}
		PG_END_TRY();

		return result;
	}

	/*
	 * Look for the key among the compressed rows, except:
	 *
	 * - For rows that move out of a compressed tuple, which were unique
	 *   already (see sbtree_moving_compressed_rows).
	 *
	 * - With UNIQUE_CHECK_PARTIAL, which only the speculative insertion of
	 *   ON CONFLICT uses, since deferred constraints are not supported. The
	 *   arbiter scan has just looked for the key through this index, and no
	 *   compressed rows can be added to the index meanwhile: segment entries
	 *   are only added by building the index, which locks out inserts.
	 *   Segments that are decompressed meanwhile become rowstore rows, which
	 *   the btree code checks.
	 *
	 * - For an UPDATE that leaves the key unchanged. The old version of the
	 *   row has the same key, so no compressed row can have it, and none can
	 *   be added meanwhile. The executor's hint misses key changes made by
	 *   BEFORE UPDATE row triggers, so it is not trusted when there are any.
	 */
	if (checkUnique == UNIQUE_CHECK_YES && sbtree_moving_compressed_rows == 0 &&
		REL_IS_HYPERCORE(heapRel) &&
		!(indexUnchanged &&
		  (heapRel->trigdesc == NULL || !heapRel->trigdesc->trig_update_before_row)))
	{
		if (sbtree_probe_supported(index, heapRel))
		{
			sbtree_check_unique_probe(index, heapRel, values, isnull, indexInfo);
		}
		else
		{
			result = sbtree_check_unique_compressed(index, heapRel, values, isnull, checkUnique);
		}
	}

	Oid relam = sbtree_present_as_btree(index);

	PG_TRY();
	{
		/* The btree code checks uniqueness among the rowstore rows */
		result = btinsert(index,
						  values,
						  isnull,
						  ht_ctid,
						  heapRel,
						  checkUnique,
						  indexUnchanged,
						  indexInfo) &&
				 result;
	}
	PG_CATCH();
	{
		sbtree_restore_am(index, relam);
		MemoryContextSwitchTo(mcxt);

		ErrorData *edata = CopyErrorData();

		if (edata->sqlerrcode != ERRCODE_UNIQUE_VIOLATION)
		{
			FreeErrorData(edata);
			PG_RE_THROW();
		}

		/* Show the value column once in the key of the error */
		const char *key_desc = sbtree_key_description(index, values, isnull);

		FlushErrorState();
		edata->detail = key_desc ? psprintf("Key %s already exists.", key_desc) : NULL;
		ReThrowError(edata);
	}
	PG_END_TRY();

	sbtree_restore_am(index, relam);
	return result;
}

/*
 * Estimate the number of entries of a sparse index on a relation, one per
 * compressed batch and one per rowstore row, and the average number of rows
 * per entry.
 *
 * The index's reltuples is not the entry count: ANALYZE sets it to the
 * estimated row count of the table, while index builds and vacuum set it to
 * the entry count. Which of them ran last would then change the estimate a
 * thousandfold, so count the batches and rowstore rows of the table instead.
 */
void
sbtree_estimate_entries(PlannerInfo *root, RelOptInfo *rel, double *num_entries, double *batch_rows)
{
	double table_rows = rel->tuples > 0 ? rel->tuples : 1.0;
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	Relation heaprel = table_open(rte->relid, NoLock);
	double compressed_tuples = 0;
	double noncompressed_tuples = 0;
	bool is_hypercore = REL_IS_HYPERCORE(heaprel);

	if (is_hypercore)
	{
		hypercore_estimate_tuple_counts(heaprel, &compressed_tuples, &noncompressed_tuples);
	}

	table_close(heaprel, NoLock);

	if (!is_hypercore)
	{
		/* Every row has its own entry */
		*num_entries = Max(table_rows, 1.0);
		*batch_rows = 1.0;
		return;
	}

	*num_entries = Max(compressed_tuples + noncompressed_tuples, 1.0);

	/* Average rows per entry: a rowstore row counts as one */
	*batch_rows = Max(table_rows / *num_entries, 1.0);
}

static void
sbtree_costestimate(struct PlannerInfo *root, struct IndexPath *path, double loop_count,
					Cost *indexStartupCost, Cost *indexTotalCost, Selectivity *indexSelectivity,
					double *indexCorrelation, double *indexPages)
{
	IndexOptInfo *index = path->indexinfo;
	RelOptInfo *rel = path->path.parent;

	/* Selectivity: the fraction of the rows that match the quals */
	List *rinfos = NIL;
	ListCell *lc;

	foreach (lc, path->indexclauses)
	{
		IndexClause *iclause = lfirst_node(IndexClause, lc);
		rinfos = lappend(rinfos, iclause->rinfo);
	}

	*indexSelectivity = clauselist_selectivity(root, rinfos, rel->relid, JOIN_INNER, NULL);
	*indexCorrelation = 0.5;

	/*
	 * Cost model: the sparse btree is descended like a regular btree, but
	 * has far fewer entries (one per segment instead of one per row), so
	 * descent and leaf scans are cheap. The dominant cost is fetching and
	 * processing the candidate segments: each candidate segment is a
	 * compressed batch that must be fetched and its rows processed (by the
	 * TAM's index fetch or the vectorized filter). Charge the descent (log
	 * of the entry count) plus a per-candidate-segment cost scaled by
	 * selectivity.
	 */
	double num_entries;
	double batch_rows;

	sbtree_estimate_entries(root, rel, &num_entries, &batch_rows);

	const double sel = *indexSelectivity;
	double num_segments = Max(num_entries * sel, 1.0);

	/*
	 * Candidate segments: the entries whose range of values overlaps the
	 * quals, which depends on how the indexed values are spread over the
	 * segments.
	 */
	if (batch_rows > 1.0)
	{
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

	/* Descent + leaf scan cost: log of entry count plus a page per leaf. */
	*indexStartupCost = log(num_entries + 1.0) * cpu_operator_cost * 50.0;
	*indexPages = index->pages > 0 ? index->pages : 1;

	/*
	 * The merge decodes the indexed column of each candidate segment and
	 * compares its values, and returns the rows that pass one at a time
	 * through the TAM's index fetch.
	 */
	const double rows = Min(rel->tuples * sel, num_segments * batch_rows);

	*indexTotalCost = *indexStartupCost +
					  num_segments * (SBTREE_SEGMENT_COST + batch_rows * 0.5 * cpu_operator_cost) +
					  rows * SBTREE_ROW_COST;
}

/* ------------------------------------------------------------------------
 * Handler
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
ts_sbtree_handler(PG_FUNCTION_ARGS)
{
	/*
	 * Construct the sparse btree handler without calling
	 * GetIndexAmRoutine(BTREE_AM_OID): the handler is invoked when pg_am
	 * rows are inserted during extension creation, before the catalog is
	 * fully consistent. The callbacks match PostgreSQL's btree AM (see
	 * nbtree.c), with the sparse-specific ones overridden.
	 */
	IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

	amroutine->amstrategies = 5;
	/* Room for the equalimage function, which enables deduplication */
	amroutine->amsupport = BTNProcs;
	amroutine->amoptsprocnum = 0;
	amroutine->amcanorder = true;
	amroutine->amcanorderbyop = false;
	/* An ordered scan cannot change direction (see sbtree_merge.c) */
	amroutine->amcanbackward = false;
	/* See "Uniqueness" above */
	amroutine->amcanunique = true;
	amroutine->amcanmulticol = true;
	amroutine->amoptionalkey = true;
	amroutine->amsearcharray = true;
	amroutine->amsearchnulls = true;
	amroutine->amstorage = false;

	amroutine->ampredlocks = true;
	amroutine->amcanparallel = false;
	amroutine->amcaninclude = true;
	amroutine->amusemaintenanceworkmem = false;
	amroutine->amparallelvacuumoptions = VACUUM_OPTION_PARALLEL_BULKDEL;
	amroutine->amkeytype = InvalidOid;
	amroutine->ambuild = sbtree_build;
	amroutine->amoptions = btoptions;
	amroutine->ambuildempty = btbuildempty;
	amroutine->ambuildphasename = btbuildphasename;
	amroutine->aminsert = sbtree_insert;
	amroutine->ambulkdelete = btbulkdelete;
	amroutine->amvacuumcleanup = btvacuumcleanup;
	amroutine->amcanreturn = btcanreturn;
	amroutine->amcostestimate = sbtree_costestimate;
	amroutine->amvalidate = btvalidate;
	amroutine->amadjustmembers = btadjustmembers;
	amroutine->ambeginscan = sbtree_beginscan;
	amroutine->amrescan = sbtree_rescan;
	amroutine->amgettuple = sbtree_gettuple;
	amroutine->amgetbitmap = NULL;
	amroutine->amendscan = sbtree_endscan;
	/* The scan state is not a btree scan, so mark and restore do not apply */
	amroutine->ammarkpos = NULL;
	amroutine->amrestrpos = NULL;
	amroutine->amestimateparallelscan = btestimateparallelscan;
	amroutine->aminitparallelscan = btinitparallelscan;
	amroutine->amparallelrescan = btparallelrescan;
#if PG18_GE
	/*
	 * Since PG18, the planner finds an index's "<" operator through
	 * amtranslatecmptype and maps it to a btree opfamily to get the sort
	 * order. Without it, the index is treated as unordered and cannot
	 * provide sorted output.
	 *
	 * Do not set amtranslatestrategy: get_ordering_op_properties() would
	 * then accept the sparse btree opfamilies as sort orderings for
	 * operators such as "<" on int4, and the planner could choose them
	 * over the btree opfamilies. Pathkeys would then no longer match
	 * regular btree indexes, which loses ordered index scans and merge
	 * joins on all tables.
	 */
	amroutine->amtranslatecmptype = bttranslatecmptype;
#endif

	PG_RETURN_POINTER(amroutine);
}

/*
 * Check whether an AM oid is the sparse btree index access method.
 */
bool
ts_is_sbtree_am(Oid amoid)
{
	static Oid sbtree_amoid = InvalidOid;

	if (!OidIsValid(sbtree_amoid))
	{
		sbtree_amoid = get_index_am_oid("sparse_btree", true);
	}

	if (!OidIsValid(amoid) || !OidIsValid(sbtree_amoid))
	{
		return false;
	}

	return amoid == sbtree_amoid;
}

/*
 * Check whether an index relation is a sparse btree.
 *
 * Unlike ts_is_sbtree_am(), this also works while the index is presented as
 * a btree to the btree code (see sbtree_present_as_btree()).
 */
bool
ts_is_sbtree_index(Relation index)
{
	return index->rd_indam != NULL && index->rd_indam->ambuild == sbtree_build;
}

/*
 * Make a sparse btree scan return one TID per candidate segment instead of
 * one TID per row in index order. Must be called before the first rescan.
 */
void
ts_sbtree_scan_set_segment_mode(IndexScanDesc scan)
{
	SBTreeScanState *state = scan->opaque;

	Assert(ts_is_sbtree_index(scan->indexRelation));
	Assert(state->merge == NULL);
	state->segment_mode = true;
}

/*
 * Make an ordered scan return only rowstore rows. Call it before the first
 * rescan.
 */
void
ts_sbtree_scan_set_skip_compressed(IndexScanDesc scan)
{
	SBTreeScanState *state = scan->opaque;

	Assert(ts_is_sbtree_index(scan->indexRelation));
	Assert(state->merge == NULL && state->probe == NULL);
	state->skip_compressed = true;
}

/*
 * Make an ordered scan return the prefix groups in the order of the scan
 * direction, and the rows of each group in the opposite order of the value
 * column. For example, a forward scan of an index on (device, time DESC)
 * then returns rows in "device, time" order. Call it before the first
 * rescan.
 */
void
ts_sbtree_scan_set_reverse_values(IndexScanDesc scan)
{
	SBTreeScanState *state = scan->opaque;

	Assert(ts_is_sbtree_index(scan->indexRelation));
	Assert(state->merge == NULL && state->probe == NULL && !state->segment_mode);
	state->reverse_values = true;
}

/* ------------------------------------------------------------------------
 * CREATE INDEX interception
 * ------------------------------------------------------------------------
 */

/*
 * Intercept CREATE INDEX: a sparse btree stores the max and min of its value
 * column (the last declared column) per segment, but the user declares the
 * column once. Duplicate the last column so that the build emits both the
 * max and the min. Leading columns, which must be segmentby columns, are
 * stored as is.
 *
 * A statement whose last two columns are already the same, such as the
 * definition that pg_dump emits for a sparse btree, is not changed.
 *
 * This is called from the TSL ddl_command_start hook, which runs on a copy
 * of the statement, so the statement can be modified in place. A
 * ProcessUtility hook cannot be used since the loader restores the hook
 * chain after loading the versioned extension, which drops any hook that
 * the TSL module installs while being loaded.
 */
void
sbtree_process_index_stmt(IndexStmt *stmt)
{
	const int nparams = list_length(stmt->indexParams);

	if (stmt->accessMethod == NULL || nparams == 0 ||
		pg_strcasecmp(stmt->accessMethod, "sparse_btree") != 0)
	{
		return;
	}

	Node *last = llast(stmt->indexParams);

	if (nparams >= 2 && equal(list_nth(stmt->indexParams, nparams - 2), last))
	{
		return;
	}

	stmt->indexParams = lappend(stmt->indexParams, copyObject(last));
}

/*
 * Intercept ALTER TABLE ... ADD PRIMARY KEY or UNIQUE on a Hypercore table
 * when the last two key columns are the same.
 *
 * That is how pg_dump shows a constraint whose index is a unique sparse
 * btree, since it lists the key columns of the index, which repeats the
 * value column. PostgreSQL rejects a repeated column in a constraint, and
 * would create a btree index, so create the sparse btree index and add the
 * constraint to it, with the repeated column removed from the constraint's
 * columns. Returns true if the constraint was added.
 */
bool
sbtree_process_add_constraint(AlterTableStmt *alterstmt, Constraint *con)
{
	const int nkeys = list_length(con->keys);

	if ((con->contype != CONSTR_PRIMARY && con->contype != CONSTR_UNIQUE) ||
		con->indexname != NULL || con->conname == NULL || nkeys < 2 || con->including != NIL ||
		con->deferrable || con->nulls_not_distinct ||
		strcmp(strVal(list_nth(con->keys, nkeys - 2)), strVal(llast(con->keys))) != 0)
	{
		return false;
	}

	const Oid relid = AlterTableLookupRelation(alterstmt, ShareLock);
	Relation rel = table_open(relid, NoLock);

	if (!REL_IS_HYPERCORE(rel))
	{
		table_close(rel, NoLock);
		return false;
	}

	IndexStmt *stmt = makeNode(IndexStmt);
	ListCell *lc;

	stmt->idxname = con->conname;
	stmt->relation = alterstmt->relation;
	stmt->accessMethod = "sparse_btree";
	stmt->tableSpace = con->indexspace;
	stmt->options = con->options;
	stmt->unique = true;

	foreach (lc, con->keys)
	{
		IndexElem *elem = makeNode(IndexElem);

		elem->name = strVal(lfirst(lc));
		elem->ordering = SORTBY_DEFAULT;
		elem->nulls_ordering = SORTBY_NULLS_DEFAULT;
		stmt->indexParams = lappend(stmt->indexParams, elem);
	}

	const ObjectAddress addr = DefineIndexCompat(relid,
												 stmt,
												 InvalidOid,
												 InvalidOid,
												 InvalidOid,
												 -1,
												 true,	/* is_alter_table */
												 true,	/* check_rights */
												 false, /* check_not_in_use */
												 false, /* skip_build */
												 false);
	CommandCounterIncrement();

	Relation index = index_open(addr.objectId, AccessShareLock);
	IndexInfo *info = BuildIndexInfo(index);
	const bool isprimary = con->contype == CONSTR_PRIMARY;
	uint16 constr_flags = INDEX_CONSTR_CREATE_REMOVE_OLD_DEPS;

	/* The constraint has the value column once */
	info->ii_NumIndexAttrs--;
	info->ii_NumIndexKeyAttrs--;

	if (isprimary)
	{
		constr_flags |= INDEX_CONSTR_CREATE_MARK_AS_PRIMARY | INDEX_CONSTR_CREATE_UPDATE_INDEX;
	}

	index_constraint_create(rel,
							addr.objectId,
							InvalidOid,
							info,
							con->conname,
							isprimary ? CONSTRAINT_PRIMARY : CONSTRAINT_UNIQUE,
							constr_flags,
							false,
							false);

	index_close(index, NoLock);
	table_close(rel, NoLock);
	return true;
}

void
_sbtree_init(void)
{
}
