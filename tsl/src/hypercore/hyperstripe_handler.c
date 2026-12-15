/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * The hyperstripe table access method.
 *
 * A hyperstripe relation keeps compressed segments in stripes and
 * non-compressed rows in heap pages of the same relation (see
 * hyperstripe.h). The access method is heapam for row pages, so it starts
 * from heapam's routine and replaces the callbacks that have to know about
 * stripes:
 *
 * - Scans return the rows of the stripes, through arrow slots that hold one
 *   segment at a time, and then the rows of the row pages, which heapam
 *   reads with scan limits that skip the stripes' pages.
 *
 * - Compressed rows have virtual TIDs, which index fetches resolve through
 *   the stripe directory.
 *
 * - Changes to compressed rows raise an error.
 *
 * - ALTER TABLE ... SET ACCESS METHOD hyperstripe compresses the rows of the
 *   table into stripes.
 */
#include <postgres.h>
#include <access/amapi.h>
#include <access/heapam.h>
#include <access/hio.h>
#include <access/relscan.h>
#include <access/tableam.h>
#include <access/xact.h>
#include <catalog/index.h>
#include <catalog/pg_am.h>
#include <catalog/pg_class.h>
#include <catalog/pg_statistic.h>
#include <catalog/pg_type.h>
#include <commands/vacuum.h>
#include <executor/executor.h>
#include <executor/tuptable.h>
#include <math.h>
#include <miscadmin.h>
#include <nodes/execnodes.h>
#include <optimizer/plancat.h>
#include <pgstat.h>
#include <storage/bufmgr.h>
#include <storage/procarray.h>
#include <storage/read_stream.h>
#include <utils/builtins.h>
#include <utils/inval.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/rel.h>
#include <utils/snapmgr.h>
#include <utils/spccache.h>
#include <utils/syscache.h>
#include <utils/tuplesort.h>
#include <utils/typcache.h>

#include "compat/compat.h"

#include "arrow_cache.h"
#include "arrow_tts.h"
#include "chunk.h"
#include "compression/compression.h"
#include "compression/create.h"
#include "debug_assert.h"
#include "hypercore_handler.h"
#include "hyperstripe.h"
#include "segment_index.h"
#include "ts_catalog/array_utils.h"
#include "ts_catalog/compression_settings.h"
#include "utils.h"

#if PG18_GE

#define HEAP_OVERHEAD_BYTES_PER_TUPLE (MAXALIGN(SizeofHeapTupleHeader) + sizeof(ItemIdData))
#define HEAP_USABLE_BYTES_PER_PAGE (BLCKSZ - SizeOfPageHeaderData)

static TableAmRoutine hyperstripe_methods;
static bool hyperstripe_methods_initialized = false;

#define heapam GetHeapamTableAmRoutine()

/*
 * Call a heapam callback on the relation with the relation's access method
 * switched to heapam, for heapam code that calls table AM functions on the
 * relation itself.
 */
#define WITH_HEAPAM(rel, call)                                                                     \
	do                                                                                             \
	{                                                                                              \
		const TableAmRoutine *oldtam_ = (rel)->rd_tableam;                                         \
		(rel)->rd_tableam = heapam;                                                                \
		PG_TRY();                                                                                  \
		{                                                                                          \
			call;                                                                                  \
		}                                                                                          \
		PG_FINALLY();                                                                              \
		{                                                                                          \
			(rel)->rd_tableam = oldtam_;                                                           \
		}                                                                                          \
		PG_END_TRY();                                                                              \
	} while (0)

static void
hs_ensure_metapage_cached(Relation rel)
{
	HypercoreInfo *hcinfo = RelationGetHypercoreInfo(rel);

	if (!hcinfo->hs_has_metapage)
	{
		hs_ensure_metapage(rel);
		/* The relcache entry can be rebuilt by the lock above */
		RelationGetHypercoreInfo(rel)->hs_has_metapage = true;
	}
}

static bool
hs_settings_has_column(const AttrNumber *attnos, int n, AttrNumber attnum)
{
	for (int i = 0; i < n; i++)
	{
		if (attnos[i] == attnum)
		{
			return true;
		}
	}

	return false;
}

/*
 * Every segment of a stripe has the min and max of each column that is not
 * a segmentby or orderby column, so that scans can skip segments by any
 * column without the user picking sparse indexes. A stripe records its own
 * schema, so stripes written before a column got its min and max are read
 * as before.
 *
 * Only fixed-width types with a btree ordering get them. The values of
 * variable-width types can be large, and the footer has them for every
 * segment.
 */
static Jsonb *
hs_default_sparse_index(Relation rel, const HyperstripeSettings *hs)
{
	const TupleDesc tupdesc = RelationGetDescr(rel);
	JsonbInState parse_state = { 0 };
	bool has_object = false;

	pushJsonbValueCompat(&parse_state, WJB_BEGIN_ARRAY, NULL);

	for (int i = 0; i < tupdesc->natts; i++)
	{
		const Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->attisdropped || attr->attlen <= 0 ||
			hs_settings_has_column(hs->segmentby, hs->nsegmentby, attr->attnum) ||
			hs_settings_has_column(hs->orderby, hs->norderby, attr->attnum))
		{
			continue;
		}

		const TypeCacheEntry *tce = lookup_type_cache(attr->atttypid, TYPECACHE_LT_OPR);

		if (!OidIsValid(tce->lt_opr))
		{
			continue;
		}

		MinmaxIndexColumnConfig config = {
			.base = {
				.type = _SparseIndexTypeEnumMinmax,
				.source = _SparseIndexSourceEnumDefault,
			},
			.col = NameStr(attr->attname),
		};
		ts_convert_sparse_index_config_to_jsonb(&parse_state, &config.base);
		has_object = true;
	}

	pushJsonbValueCompat(&parse_state, WJB_END_ARRAY, NULL);

	return has_object ? JsonbValueToJsonb(parse_state.result) : NULL;
}

/*
 * Make compression settings for the compressor and the HypercoreInfo from
 * the settings of a hyperstripe relation. They live only in memory: the
 * relation has no catalog entries.
 */
static CompressionSettings *
hs_make_compression_settings(Relation rel, const HyperstripeSettings *hs)
{
	const TupleDesc tupdesc = RelationGetDescr(rel);
	CompressionSettings *settings = palloc0(sizeof(CompressionSettings));

	settings->fd.relid = RelationGetRelid(rel);
	settings->fd.compress_relid = InvalidOid;

	for (int i = 0; i < hs->nsegmentby; i++)
	{
		const Form_pg_attribute attr =
			TupleDescAttr(tupdesc, AttrNumberGetAttrOffset(hs->segmentby[i]));

		settings->fd.segmentby =
			ts_array_add_element_text(settings->fd.segmentby, pstrdup(NameStr(attr->attname)));
	}

	for (int i = 0; i < hs->norderby; i++)
	{
		const Form_pg_attribute attr =
			TupleDescAttr(tupdesc, AttrNumberGetAttrOffset(hs->orderby[i]));

		settings->fd.orderby =
			ts_array_add_element_text(settings->fd.orderby, pstrdup(NameStr(attr->attname)));
		settings->fd.orderby_desc =
			ts_array_add_element_bool(settings->fd.orderby_desc, hs->orderby_desc[i]);
		settings->fd.orderby_nullsfirst =
			ts_array_add_element_bool(settings->fd.orderby_nullsfirst, hs->orderby_nullsfirst[i]);
	}

	settings->fd.index = hs_default_sparse_index(rel, hs);

	/* Min and max of the orderby columns */
	settings->fd.index = ts_add_orderby_sparse_index(settings);

	return settings;
}

/*
 * Build the HypercoreInfo of a hyperstripe relation from the settings in its
 * metapage. A relation without settings, which has no stripes, compresses no
 * columns.
 */
HypercoreInfo *
hyperstripe_build_info(Relation rel)
{
	HyperstripeSettings hs;
	CompressionSettings *settings;
	HypercoreInfo *hcinfo;
	TupleDesc cdesc;

	hs_read_settings(rel, &hs);
	settings = hs_make_compression_settings(rel, &hs);
	cdesc = compression_build_compressed_desc(settings, RelationGetRelid(rel));
	hcinfo = hypercore_info_build(rel, settings, cdesc);
	hcinfo->hs_has_metapage = hs_relation_has_metapage(rel);

	return hcinfo;
}

/* ------------------------------------------------------------------------
 * Inferring settings
 * ------------------------------------------------------------------------
 */

/* Segments are full only if each segmentby value has this many rows */
#define HS_MIN_ROWS_PER_SEGMENTBY_VALUE 1000.0

typedef struct HyperstripeColumnStats
{
	bool valid;
	double ndistinct;	/* Estimated number of distinct values */
	double correlation; /* Of the values with the physical order, 0 if unknown */
} HyperstripeColumnStats;

static bool
hs_get_column_stats(Oid relid, AttrNumber attnum, double reltuples, HyperstripeColumnStats *stats)
{
	HeapTuple tuple = SearchSysCache3(STATRELATTINH,
									  ObjectIdGetDatum(relid),
									  Int16GetDatum(attnum),
									  BoolGetDatum(false));
	AttStatsSlot sslot;

	memset(stats, 0, sizeof(HyperstripeColumnStats));

	if (!HeapTupleIsValid(tuple))
	{
		return false;
	}

	const Form_pg_statistic form = (Form_pg_statistic) GETSTRUCT(tuple);

	stats->valid = true;
	stats->ndistinct = form->stadistinct >= 0 ? form->stadistinct : -form->stadistinct * reltuples;

	if (get_attstatsslot(&sslot,
						 tuple,
						 STATISTIC_KIND_CORRELATION,
						 InvalidOid,
						 ATTSTATSSLOT_NUMBERS))
	{
		if (sslot.nnumbers > 0)
		{
			stats->correlation = sslot.numbers[0];
		}

		free_attstatsslot(&sslot);
	}

	ReleaseSysCache(tuple);
	return true;
}

static bool
hs_is_time_type(Oid typid)
{
	return typid == TIMESTAMPTZOID || typid == TIMESTAMPOID || typid == DATEOID;
}

static bool
hs_is_integer_type(Oid typid)
{
	return typid == INT2OID || typid == INT4OID || typid == INT8OID;
}

/*
 * Types that make good segmentby columns: discrete values that compare
 * cheaply. Floats and times rarely repeat.
 */
static bool
hs_is_segmentby_type(Oid typid)
{
	switch (typid)
	{
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case NAMEOID:
		case CHAROID:
		case UUIDOID:
		case BOOLOID:
		case OIDOID:
			return true;
		default:
			return type_is_enum(typid);
	}
}

/*
 * The row count of the relation, or -1 if it is not known, like after the
 * relation has been rewritten.
 */
static double
hs_get_reltuples(Oid relid)
{
	HeapTuple tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	double reltuples;

	if (!HeapTupleIsValid(tuple))
	{
		elog(ERROR, "cache lookup failed for relation %u", relid);
	}

	reltuples = ((Form_pg_class) GETSTRUCT(tuple))->reltuples;
	ReleaseSysCache(tuple);

	return reltuples;
}

/*
 * Check if the row count of the relation describes its current contents.
 *
 * A rewrite, like a conversion from or to hyperstripe, can leave the row
 * count unknown, and a VACUUM of a hyperstripe relation that reads all its
 * pages counts only the rows on row pages. Both keep the column statistics.
 * A count that is zero for a relation with blocks, or that was taken when
 * the relation had a very different size, is not trusted either.
 */
static bool
hs_reltuples_is_current(Relation rel)
{
	HeapTuple tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(RelationGetRelid(rel)));

	if (!HeapTupleIsValid(tuple))
	{
		elog(ERROR, "cache lookup failed for relation %u", RelationGetRelid(rel));
	}

	const Form_pg_class form = (Form_pg_class) GETSTRUCT(tuple);
	const double reltuples = form->reltuples;
	const double relpages = form->relpages;
	const double nblocks = RelationGetNumberOfBlocks(rel);

	ReleaseSysCache(tuple);

	if (reltuples < 0)
	{
		return false;
	}

	if (nblocks == 0)
	{
		return true;
	}

	return reltuples > 0 && relpages > 0 && relpages <= 2 * nblocks && nblocks <= 2 * relpages;
}

/*
 * Make sure the relation has statistics and a current row count, by
 * analyzing it if not. Without a row count, no column has enough rows per
 * value to be the segmentby column.
 */
static void
hs_ensure_stats(Relation rel)
{
	const TupleDesc tupdesc = RelationGetDescr(rel);
	bool has_stats = hs_reltuples_is_current(rel);

	for (int i = 0; i < tupdesc->natts && has_stats; i++)
	{
		const Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		HyperstripeColumnStats stats;

		if (!attr->attisdropped)
		{
			has_stats = hs_get_column_stats(RelationGetRelid(rel), attr->attnum, 0, &stats);
		}
	}

	if (!has_stats)
	{
		VacuumParams params = { 0 };

		params.options = VACOPT_ANALYZE;
		params.freeze_min_age = -1;
		params.freeze_table_age = -1;
		params.multixact_freeze_min_age = -1;
		params.multixact_freeze_table_age = -1;
#if PG19_GE
		params.log_vacuum_min_duration = -1;
		params.log_analyze_min_duration = -1;
		analyze_rel(RelationGetRelid(rel), NULL, &params, NIL, true, NULL);
#else
		params.log_min_duration = -1;
		analyze_rel(RelationGetRelid(rel), NULL, &params, NIL, true, NULL);
#endif
		CommandCounterIncrement();
	}
}

/*
 * Infer the settings of a relation from its statistics, analyzing it first
 * if it has none or its row count is unknown.
 *
 * The orderby column is a time column, the one that follows the physical
 * order of the rows best, or else an integer column that follows it
 * closely, like a sequence. It is ordered descending, since queries usually
 * want the latest rows first.
 *
 * The segmentby column is the column with the most distinct values that
 * still has enough rows per value to fill segments.
 */
static void
hs_infer_settings(Relation rel, HyperstripeSettings *hs)
{
	const Oid relid = RelationGetRelid(rel);
	const TupleDesc tupdesc = RelationGetDescr(rel);
	AttrNumber orderby = InvalidAttrNumber;
	AttrNumber segmentby = InvalidAttrNumber;
	double best_correlation = -1;
	double best_ndistinct = 0;
	bool orderby_is_time = false;
	double reltuples;

	hs_ensure_stats(rel);
	reltuples = Max(hs_get_reltuples(relid), 0);

	for (int i = 0; i < tupdesc->natts; i++)
	{
		const Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		const bool is_time = hs_is_time_type(attr->atttypid);
		HyperstripeColumnStats stats;
		double correlation;

		if (attr->attisdropped || !(is_time || hs_is_integer_type(attr->atttypid)))
		{
			continue;
		}

		hs_get_column_stats(relid, attr->attnum, reltuples, &stats);
		correlation = fabs(stats.correlation);

		/* An integer column only qualifies if it is ordered like a sequence */
		if (!is_time && (orderby_is_time || correlation < 0.9))
		{
			continue;
		}

		if ((is_time && !orderby_is_time) || correlation > best_correlation)
		{
			orderby = attr->attnum;
			orderby_is_time = is_time;
			best_correlation = correlation;
		}
	}

	if (reltuples >= 2 * HS_MIN_ROWS_PER_SEGMENTBY_VALUE)
	{
		for (int i = 0; i < tupdesc->natts; i++)
		{
			const Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
			HyperstripeColumnStats stats;

			if (attr->attisdropped || attr->attnum == orderby ||
				!hs_is_segmentby_type(attr->atttypid) ||
				!hs_get_column_stats(relid, attr->attnum, reltuples, &stats))
			{
				continue;
			}

			if (stats.ndistinct >= 2 &&
				reltuples / stats.ndistinct >= HS_MIN_ROWS_PER_SEGMENTBY_VALUE &&
				stats.ndistinct > best_ndistinct)
			{
				segmentby = attr->attnum;
				best_ndistinct = stats.ndistinct;
			}
		}
	}

	memset(hs, 0, sizeof(HyperstripeSettings));
	hs->segmentby = palloc(sizeof(AttrNumber));
	hs->orderby = palloc(sizeof(AttrNumber));
	hs->orderby_desc = palloc(sizeof(bool));
	hs->orderby_nullsfirst = palloc(sizeof(bool));

	if (AttributeNumberIsValid(segmentby))
	{
		hs->segmentby[hs->nsegmentby++] = segmentby;
	}

	if (AttributeNumberIsValid(orderby))
	{
		hs->orderby[0] = orderby;
		hs->orderby_desc[0] = true;
		hs->orderby_nullsfirst[0] = true;
		hs->norderby = 1;
	}

	elog(DEBUG1,
		 "hyperstripe settings of \"%s\" from %.0f rows: segmentby %s (%.0f values), orderby %s "
		 "(correlation %.3f)",
		 RelationGetRelationName(rel),
		 reltuples,
		 AttributeNumberIsValid(segmentby) ? get_attname(relid, segmentby, false) : "none",
		 best_ndistinct,
		 AttributeNumberIsValid(orderby) ? get_attname(relid, orderby, false) : "none",
		 best_correlation);
}

/*
 * Roles of the attributes of a compressed schema, which the stripes record
 * so that they can be read whatever the settings are later.
 */
static HyperstripeAttr *
hs_build_attrs(Relation rel, CompressionSettings *settings, TupleDesc cdesc)
{
	HypercoreInfo *hcinfo = hypercore_info_build(rel, settings, cdesc);
	HyperstripeAttr *attrs = palloc0(sizeof(HyperstripeAttr) * cdesc->natts);

	for (int i = 0; i < cdesc->natts; i++)
	{
		const Form_pg_attribute attr = TupleDescAttr(cdesc, i);

		attrs[i].role = HS_ROLE_OTHER;
		attrs[i].attnum = InvalidAttrNumber;
		attrs[i].typid = attr->atttypid;
		attrs[i].typmod = attr->atttypmod;
		attrs[i].collation = attr->attcollation;
	}

	attrs[AttrNumberGetAttrOffset(hcinfo->count_cattno)].role = HS_ROLE_COUNT;

	for (int i = 0; i < hcinfo->num_columns; i++)
	{
		const ColumnCompressionSettings *column = &hcinfo->columns[i];

		if (column->is_dropped)
		{
			continue;
		}

		Ensure(AttributeNumberIsValid(column->cattnum),
			   "column \"%s\" is missing in the compressed schema",
			   NameStr(column->attname));

		HyperstripeAttr *attr = &attrs[AttrNumberGetAttrOffset(column->cattnum)];
		attr->role = column->is_segmentby ? HS_ROLE_SEGMENTBY : HS_ROLE_DATA;
		attr->attnum = column->attnum;

		if (AttributeNumberIsValid(column->cattnum_min))
		{
			attrs[AttrNumberGetAttrOffset(column->cattnum_min)].role = HS_ROLE_MIN;
			attrs[AttrNumberGetAttrOffset(column->cattnum_min)].attnum = column->attnum;
		}

		if (AttributeNumberIsValid(column->cattnum_max))
		{
			attrs[AttrNumberGetAttrOffset(column->cattnum_max)].role = HS_ROLE_MAX;
			attrs[AttrNumberGetAttrOffset(column->cattnum_max)].attnum = column->attnum;
		}

		if (AttributeNumberIsValid(column->cattnum_bloom))
		{
			attrs[AttrNumberGetAttrOffset(column->cattnum_bloom)].role = HS_ROLE_BLOOM;
			attrs[AttrNumberGetAttrOffset(column->cattnum_bloom)].attnum = column->attnum;
		}
	}

	pfree(hcinfo);

	return attrs;
}

static bool
hs_stripe_is_committed(const HyperstripeDirEntry *entry)
{
	if (entry->flags & HS_DIRENT_DEAD)
	{
		return false;
	}

	return entry->xmin == FrozenTransactionId || TransactionIdIsCurrentTransactionId(entry->xmin) ||
		   (!TransactionIdIsInProgress(entry->xmin) && TransactionIdDidCommit(entry->xmin));
}

/* ------------------------------------------------------------------------
 * Scans
 * ------------------------------------------------------------------------
 */

typedef enum HyperstripeScanPhase
{
	HS_SCAN_STRIPES,
	HS_SCAN_ROWS,
	HS_SCAN_DONE,
} HyperstripeScanPhase;

/* Segment filter of a scankey on a column with min/max metadata */
typedef struct HyperstripeKeyRange
{
	bool valid;
	FmgrInfo le; /* min <= value */
	FmgrInfo ge; /* max >= value */
} HyperstripeKeyRange;

typedef struct HyperstripeScanDescData
{
	TableScanDescData rs_base;
	TableScanDesc heapscan;	   /* Rows on row pages */
	MemoryContext mcxt;		   /* Scan state */
	MemoryContext parent_mcxt; /* Footers, which can outlive the scan */
	HyperstripeDirectory *dir;
	HyperstripeScanPhase phase;
	int stripe;
	HyperstripeFooter *footer; /* Pinned footer of the current stripe */
	int segment;
	bool reset;

	/* Parallel scans: ordinal of the next segment */
	uint64 next_ordinal;

	/* Ranges of row pages, claimed one at a time by a parallel scan */
	int nranges;
	int range; /* Current range, or -1 before the first */
	BlockNumber *range_start;
	BlockNumber *range_len;

	/*
	 * Parallel scans: the batch of segment ordinals claimed, [start, end),
	 * and the next batch, which reading ahead can claim early
	 */
	uint64 claim_start;
	uint64 claim_end;
	uint64 next_claim_start;
	uint64 next_claim_end;

	/* Per segment of the stripe: 0 not checked, 1 matches the scankeys, -1 not */
	int8 *segment_match;
	int segment_match_capacity;

	/*
	 * Read stream of the column chunks of the segments ahead, for the
	 * columns that the slot has read so far, which are those that the query
	 * needs. The stream's callback plans the blocks of one segment at a time
	 * into the queue, and the scan holds the buffers of the current segment
	 * while the slot reads them.
	 */
	ReadStream *stream;
	bool stream_ended;		  /* The stream returned all it had */
	const bool *read_columns; /* Of the slot, by table attribute offset */
	int planned_segment;	  /* Last segment of the stripe planned */
	BlockNumber *queue;		  /* Planned blocks of planned_segment */
	int queue_head;
	int queue_len;
	int queue_capacity;
	BlockNumber *last_planned; /* Per data column: last block planned */
	int last_planned_capacity;
	Buffer *held; /* Buffers of the current segment */
	int nheld;
	int held_capacity;
	Buffer pending; /* Buffer of a segment after the current one */
	int pending_segment;

	/* Segment filters */
	bool *is_segmentby; /* Per table column, from the settings */
	HyperstripeKeyRange *key_ranges;

	/* ANALYZE */
	HyperstripeFooter *an_footer;
	bool an_stripe_page; /* The sampled block is a stripe page */
	int an_segment;
	int an_segment_end;
	uint32 an_row;
} HyperstripeScanDescData;

typedef HyperstripeScanDescData *HyperstripeScanDesc;

static BlockNumber hs_scan_stream_next_block(ReadStream *stream, void *callback_private_data,
											 void *per_buffer_data);
static void hs_scan_reset_stream(HyperstripeScanDesc scan);

/*
 * Shared state of a parallel scan. The participants claim segments of
 * stripes one at a time by their ordinal in the order of the directory,
 * which they all see the same, and then ranges of row pages, which each
 * participant reads with a heap scan of its own.
 *
 * The heap part gives the number of blocks to scan, so that all see the
 * same ranges, and is used for a heap scan of the whole relation only by a
 * parallel index build.
 */
typedef struct HyperstripeParallelScanDescData
{
	ParallelBlockTableScanDescData heap; /* Must be first */
	pg_atomic_uint64 next_segment;
	pg_atomic_uint64 next_range;
} HyperstripeParallelScanDescData;

/* Segments are claimed in batches of this many, so that a participant knows
 * the segments it reads ahead */
#define HS_PARALLEL_SEGMENT_BATCH 16

/* Ranges of row pages are split into parts of this many blocks for a
 * parallel scan */
#define HS_PARALLEL_RANGE_BLOCKS 64

typedef HyperstripeParallelScanDescData *HyperstripeParallelScanDesc;

static Size
hyperstripe_parallelscan_estimate(Relation rel)
{
	return sizeof(HyperstripeParallelScanDescData);
}

static Size
hyperstripe_parallelscan_initialize(Relation rel, ParallelTableScanDesc pscan)
{
	HyperstripeParallelScanDesc hpscan = (HyperstripeParallelScanDesc) pscan;

	table_block_parallelscan_initialize(rel, pscan);
	pg_atomic_init_u64(&hpscan->next_segment, 0);
	pg_atomic_init_u64(&hpscan->next_range, 0);

	return sizeof(HyperstripeParallelScanDescData);
}

static void
hyperstripe_parallelscan_reinitialize(Relation rel, ParallelTableScanDesc pscan)
{
	HyperstripeParallelScanDesc hpscan = (HyperstripeParallelScanDesc) pscan;

	table_block_parallelscan_reinitialize(rel, pscan);
	pg_atomic_write_u64(&hpscan->next_segment, 0);
	pg_atomic_write_u64(&hpscan->next_range, 0);
}

/*
 * Check if the next segment in the order of the scan is for this
 * participant of the scan. Every segment of a visible stripe counts, also
 * those that the scankeys exclude, so that all participants count the same.
 * A participant claims a batch of segments when it reaches the end of the
 * batch it has, unless reading ahead claimed the next batch already.
 */
static bool
hs_scan_claim_segment(HyperstripeScanDesc scan)
{
	HyperstripeParallelScanDesc hpscan = (HyperstripeParallelScanDesc) scan->rs_base.rs_parallel;
	const uint64 ordinal = scan->next_ordinal++;

	if (hpscan == NULL)
	{
		return true;
	}

	if (ordinal >= scan->claim_end)
	{
		if (scan->next_claim_end > scan->next_claim_start)
		{
			scan->claim_start = scan->next_claim_start;
			scan->next_claim_start = scan->next_claim_end = 0;
		}
		else
		{
			scan->claim_start =
				pg_atomic_fetch_add_u64(&hpscan->next_segment, HS_PARALLEL_SEGMENT_BATCH);
		}

		scan->claim_end = scan->claim_start + HS_PARALLEL_SEGMENT_BATCH;
		Assert(scan->claim_start >= ordinal);
	}

	return ordinal >= scan->claim_start;
}

static int
hs_run_cmp(const void *a, const void *b)
{
	const HyperstripeRun *ra = a;
	const HyperstripeRun *rb = b;

	return pg_cmp_u32(ra->start, rb->start);
}

/*
 * Compute the block ranges of the row pages: all pages after the metapage
 * that are not stripe pages. Directory pages are included, since heapam
 * finds no tuples on them.
 */
static void
hs_scan_compute_ranges(HyperstripeScanDesc scan)
{
	Relation rel = scan->rs_base.rs_rd;
	ParallelBlockTableScanDesc pbscan = (ParallelBlockTableScanDesc) scan->rs_base.rs_parallel;
	const BlockNumber nblocks =
		pbscan != NULL ? pbscan->phs_nblocks : RelationGetNumberOfBlocks(rel);
	BlockNumber next = HS_METAPAGE_BLKNO + 1;
	HyperstripeRun *runs;
	int nruns = 0;
	int max = 1;

	for (int i = 0; i < scan->dir->nentries; i++)
	{
		max += scan->dir->entries[i].nruns;
	}

	runs = palloc(sizeof(HyperstripeRun) * max);

	/* Stripes can be interleaved with each other and with row pages */
	for (int i = 0; i < scan->dir->nentries; i++)
	{
		const HyperstripeDirEntry *entry = &scan->dir->entries[i];
		HyperstripeRun *eruns = hs_entry_runs(rel, entry, CurrentMemoryContext);

		memcpy(&runs[nruns], eruns, sizeof(HyperstripeRun) * entry->nruns);
		nruns += entry->nruns;
		pfree(eruns);
	}

	qsort(runs, nruns, sizeof(HyperstripeRun), hs_run_cmp);

	scan->range_start = MemoryContextAlloc(scan->mcxt, sizeof(BlockNumber) * max);
	scan->range_len = MemoryContextAlloc(scan->mcxt, sizeof(BlockNumber) * max);
	scan->nranges = 0;

	for (int i = 0; i < nruns; i++)
	{
		Assert(runs[i].start >= next);

		if (runs[i].start > next)
		{
			scan->range_start[scan->nranges] = next;
			scan->range_len[scan->nranges] = runs[i].start - next;
			scan->nranges++;
		}

		next = runs[i].start + runs[i].npages;
	}

	if (nblocks > next)
	{
		scan->range_start[scan->nranges] = next;
		scan->range_len[scan->nranges] = nblocks - next;
		scan->nranges++;
	}

	pfree(runs);

	/* Split the ranges so that the participants of a parallel scan share them */
	if (pbscan != NULL)
	{
		int nparts = 0;
		BlockNumber *start;
		BlockNumber *len;

		for (int i = 0; i < scan->nranges; i++)
		{
			nparts +=
				(scan->range_len[i] + HS_PARALLEL_RANGE_BLOCKS - 1) / HS_PARALLEL_RANGE_BLOCKS;
		}

		start = MemoryContextAlloc(scan->mcxt, sizeof(BlockNumber) * Max(nparts, 1));
		len = MemoryContextAlloc(scan->mcxt, sizeof(BlockNumber) * Max(nparts, 1));
		nparts = 0;

		for (int i = 0; i < scan->nranges; i++)
		{
			for (BlockNumber b = 0; b < scan->range_len[i]; b += HS_PARALLEL_RANGE_BLOCKS)
			{
				start[nparts] = scan->range_start[i] + b;
				len[nparts] = Min(HS_PARALLEL_RANGE_BLOCKS, scan->range_len[i] - b);
				nparts++;
			}
		}

		pfree(scan->range_start);
		pfree(scan->range_len);
		scan->range_start = start;
		scan->range_len = len;
		scan->nranges = nparts;
	}
}

/*
 * Move the heap scan to the next range of row pages: the next one in order,
 * or the next unclaimed one in a parallel scan.
 */
static bool
hs_scan_next_range(HyperstripeScanDesc scan)
{
	HyperstripeParallelScanDesc hpscan = (HyperstripeParallelScanDesc) scan->rs_base.rs_parallel;
	const uint64 next = hpscan != NULL ? pg_atomic_fetch_add_u64(&hpscan->next_range, 1) :
										 (uint64) (scan->range + 1);

	if (next >= (uint64) scan->nranges)
	{
		scan->range = scan->nranges;
		return false;
	}

	scan->range = (int) next;
	heapam->scan_rescan(scan->heapscan, NULL, false, false, false, false);
	heap_setscanlimits(scan->heapscan,
					   scan->range_start[scan->range],
					   scan->range_len[scan->range]);
	return true;
}

static void
hs_scan_init_keys(HyperstripeScanDesc scan)
{
	Relation rel = scan->rs_base.rs_rd;
	const TupleDesc tupdesc = RelationGetDescr(rel);
	const HypercoreInfo *hcinfo = RelationGetHypercoreInfo(rel);
	MemoryContext oldmcxt = MemoryContextSwitchTo(scan->mcxt);

	scan->is_segmentby = palloc0(sizeof(bool) * tupdesc->natts);

	for (int i = 0; i < hcinfo->num_columns; i++)
	{
		scan->is_segmentby[i] = hcinfo->columns[i].is_segmentby;
	}

	scan->key_ranges = palloc0(sizeof(HyperstripeKeyRange) * Max(scan->rs_base.rs_nkeys, 1));

	for (int i = 0; i < scan->rs_base.rs_nkeys; i++)
	{
		const ScanKey key = &scan->rs_base.rs_key[i];

		if (key->sk_strategy == BTEqualStrategyNumber && key->sk_attno > 0)
		{
			const Oid typid =
				TupleDescAttr(tupdesc, AttrNumberGetAttrOffset(key->sk_attno))->atttypid;
			const TypeCacheEntry *tce = lookup_type_cache(typid, TYPECACHE_BTREE_OPFAMILY);
			const Oid subtype = OidIsValid(key->sk_subtype) ? key->sk_subtype : typid;
			Oid le = InvalidOid;
			Oid ge = InvalidOid;

			if (OidIsValid(tce->btree_opf))
			{
				le = get_opfamily_member(tce->btree_opf, typid, subtype, BTLessEqualStrategyNumber);
				ge = get_opfamily_member(tce->btree_opf,
										 typid,
										 subtype,
										 BTGreaterEqualStrategyNumber);
			}

			if (OidIsValid(le) && OidIsValid(ge))
			{
				fmgr_info(get_opcode(le), &scan->key_ranges[i].le);
				fmgr_info(get_opcode(ge), &scan->key_ranges[i].ge);
				scan->key_ranges[i].valid = true;
			}
		}
	}

	MemoryContextSwitchTo(oldmcxt);
}

static inline bool
hs_key_test(const ScanKey key, FmgrInfo *func, Datum value)
{
	return DatumGetBool(FunctionCall2Coll(func, key->sk_collation, value, key->sk_argument));
}

/*
 * Check if a segment can have rows that match the scankeys. A key on a
 * segmentby column is exact, since the scan node leaves the qual to the
 * scan. A key on a column with min/max metadata only excludes segments.
 */
static bool
hs_segment_matches_keys(HyperstripeScanDesc scan, HyperstripeFooter *footer, int segment)
{
	if (scan->rs_base.rs_nkeys == 0)
	{
		return true;
	}

	hs_footer_decode_meta(footer);

	for (int i = 0; i < scan->rs_base.rs_nkeys; i++)
	{
		const ScanKey key = &scan->rs_base.rs_key[i];
		const int attoff = AttrNumberGetAttrOffset(key->sk_attno);

		if (key->sk_flags & SK_ISNULL)
		{
			return false;
		}

		if (attoff < 0 || attoff >= footer->natts_table)
		{
			continue;
		}

		if (footer->segmentby_attoff[attoff] >= 0)
		{
			bool isnull;
			const Datum value =
				hs_footer_meta_value(footer, segment, footer->segmentby_attoff[attoff], &isnull);

			if (isnull || !hs_key_test(key, &key->sk_func, value))
			{
				return false;
			}

			continue;
		}

		if (scan->is_segmentby[attoff])
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("stripe %u of relation \"%s\" does not match the segmentby settings",
							footer->entry.stripe_id,
							RelationGetRelationName(scan->rs_base.rs_rd)),
					 errhint("Convert the relation again to apply the current settings.")));
		}

		const int minoff = footer->min_attoff[attoff];
		const int maxoff = footer->max_attoff[attoff];

		if (minoff < 0 || maxoff < 0)
		{
			continue;
		}

		bool min_isnull;
		bool max_isnull;
		const Datum min = hs_footer_meta_value(footer, segment, minoff, &min_isnull);
		const Datum max = hs_footer_meta_value(footer, segment, maxoff, &max_isnull);

		/* Min and max are NULL if all values are, and no row matches */
		if (min_isnull && max_isnull)
		{
			return false;
		}

		if (min_isnull || max_isnull)
		{
			continue;
		}

		switch (key->sk_strategy)
		{
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				if (!hs_key_test(key, &key->sk_func, min))
				{
					return false;
				}
				break;
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				if (!hs_key_test(key, &key->sk_func, max))
				{
					return false;
				}
				break;
			case BTEqualStrategyNumber:
				if (scan->key_ranges[i].valid && (!hs_key_test(key, &scan->key_ranges[i].le, min) ||
												  !hs_key_test(key, &scan->key_ranges[i].ge, max)))
				{
					return false;
				}
				break;
			default:
				break;
		}
	}

	return true;
}

static TableScanDesc
hyperstripe_beginscan(Relation rel, Snapshot snapshot, int nkeys, ScanKey keys,
					  ParallelTableScanDesc pscan, uint32 flags)
{
	HyperstripeScanDesc scan;
	MemoryContext mcxt;
	MemoryContext oldmcxt;
	const uint32 scan_types = SO_TYPE_SEQSCAN | SO_TYPE_ANALYZE;

	if ((flags & (SO_TYPE_BITMAPSCAN | SO_TYPE_SAMPLESCAN | SO_TYPE_TIDRANGESCAN)) != 0 ||
		((flags & scan_types) == 0 && (flags & SO_TYPE_TIDSCAN) == 0))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("scan type not supported for relation \"%s\"",
						RelationGetRelationName(rel))));
	}

	mcxt = AllocSetContextCreate(CurrentMemoryContext, "Hyperstripe scan", ALLOCSET_SMALL_SIZES);
	oldmcxt = MemoryContextSwitchTo(mcxt);

	scan = palloc0(sizeof(HyperstripeScanDescData));
	scan->rs_base.rs_rd = rel;
	scan->rs_base.rs_snapshot = snapshot;
	scan->rs_base.rs_nkeys = nkeys;
	scan->rs_base.rs_flags = flags;
	scan->rs_base.rs_parallel = pscan;
	scan->mcxt = mcxt;
	scan->parent_mcxt = oldmcxt;

	if (nkeys > 0)
	{
		scan->rs_base.rs_key = palloc(sizeof(ScanKeyData) * nkeys);
		memcpy(scan->rs_base.rs_key, keys, sizeof(ScanKeyData) * nkeys);
	}

	scan->dir = hs_directory_read(rel, mcxt);
	scan->phase = HS_SCAN_STRIPES;
	scan->stripe = -1;
	scan->segment = -1;
	scan->an_segment = scan->an_segment_end = 0;

	scan->range = -1;

	/*
	 * The heap scan reads ranges of row pages, also in a parallel scan, so it
	 * cannot start at a synchronized position. It owns the snapshot of the
	 * scan.
	 */
	scan->heapscan = heapam->scan_begin(rel, snapshot, nkeys, keys, NULL, flags & ~SO_ALLOW_SYNC);

	if ((flags & SO_TYPE_ANALYZE) == 0)
	{
		hs_scan_compute_ranges(scan);
		hs_scan_init_keys(scan);
	}

	scan->pending = InvalidBuffer;

	if ((flags & SO_TYPE_SEQSCAN) != 0 &&
		get_tablespace_io_concurrency(rel->rd_rel->reltablespace) > 0)
	{
		scan->stream = read_stream_begin_relation(READ_STREAM_DEFAULT,
												  NULL,
												  rel,
												  MAIN_FORKNUM,
												  hs_scan_stream_next_block,
												  scan,
												  sizeof(int));
	}

	MemoryContextSwitchTo(oldmcxt);

	if (flags & SO_TYPE_SEQSCAN)
	{
		pgstat_count_heap_scan(rel);
	}

	return &scan->rs_base;
}

static void
hs_scan_release_footers(HyperstripeScanDesc scan)
{
	if (scan->footer != NULL)
	{
		hs_footer_unpin(scan->footer);
		scan->footer = NULL;
	}

	if (scan->an_footer != NULL)
	{
		hs_footer_unpin(scan->an_footer);
		scan->an_footer = NULL;
	}
}

static void
hyperstripe_rescan(TableScanDesc sscan, ScanKey key, bool set_params, bool allow_strat,
				   bool allow_sync, bool allow_pagemode)
{
	HyperstripeScanDesc scan = (HyperstripeScanDesc) sscan;

	if (key != NULL && scan->rs_base.rs_nkeys > 0)
	{
		memcpy(scan->rs_base.rs_key, key, sizeof(ScanKeyData) * scan->rs_base.rs_nkeys);
	}

	hs_scan_release_footers(scan);
	heapam->scan_rescan(scan->heapscan, key, set_params, allow_strat, false, allow_pagemode);
	scan->phase = HS_SCAN_STRIPES;
	scan->stripe = -1;
	scan->segment = -1;
	scan->next_ordinal = 0;
	scan->claim_start = scan->claim_end = 0;
	scan->next_claim_start = scan->next_claim_end = 0;
	scan->range = -1;
	scan->reset = true;
	hs_scan_reset_stream(scan);
}

static void
hyperstripe_endscan(TableScanDesc sscan)
{
	HyperstripeScanDesc scan = (HyperstripeScanDesc) sscan;

	hs_scan_release_footers(scan);

	if (scan->stream != NULL)
	{
		hs_scan_reset_stream(scan);
		read_stream_end(scan->stream);
	}

	if (scan->heapscan != NULL)
	{
		heapam->scan_end(scan->heapscan);
	}

	MemoryContextDelete(scan->mcxt);
}

/*
 * Check if a segment of the current stripe can have rows that match the
 * scankeys, remembering the answer for when the scan reaches a segment that
 * it planned to read ahead.
 */
static bool
hs_scan_segment_matches(HyperstripeScanDesc scan, int segment)
{
	if (scan->segment_match[segment] == 0)
	{
		scan->segment_match[segment] =
			hs_segment_matches_keys(scan, scan->footer, segment) ? 1 : -1;
	}

	return scan->segment_match[segment] > 0;
}

/*
 * Plan the blocks of the next segment ahead that the scan reads, for the
 * read stream. In a parallel scan, these are segments of the batch that the
 * participant has claimed. Returns false if there is none to plan now.
 */
static bool
hs_scan_plan_segment(HyperstripeScanDesc scan)
{
	const HyperstripeFooter *footer = scan->footer;
	const int natts = Min(footer->natts_table, RelationGetDescr(scan->rs_base.rs_rd)->natts);
	const bool parallel = scan->rs_base.rs_parallel != NULL;

	if (footer == NULL || scan->read_columns == NULL)
	{
		return false;
	}

	while (scan->planned_segment + 1 < footer->nsegments)
	{
		const int segment = scan->planned_segment + 1;
		/* The current segment has ordinal next_ordinal - 1 */
		const uint64 ordinal = scan->next_ordinal - 1 + (segment - scan->segment);

		bool owned = true;

		/*
		 * Read ahead into the next batch of a parallel scan, which this
		 * claims early, but not further.
		 */
		if (parallel && ordinal >= scan->claim_end)
		{
			if (scan->next_claim_end == scan->next_claim_start)
			{
				HyperstripeParallelScanDesc hpscan =
					(HyperstripeParallelScanDesc) scan->rs_base.rs_parallel;

				scan->next_claim_start =
					pg_atomic_fetch_add_u64(&hpscan->next_segment, HS_PARALLEL_SEGMENT_BATCH);
				scan->next_claim_end = scan->next_claim_start + HS_PARALLEL_SEGMENT_BATCH;
			}

			if (ordinal >= scan->next_claim_end)
			{
				return false;
			}
		}

		if (parallel)
		{
			owned = (ordinal >= scan->claim_start && ordinal < scan->claim_end) ||
					(ordinal >= scan->next_claim_start && ordinal < scan->next_claim_end);
		}

		scan->planned_segment = segment;

		if (segment <= scan->segment || !owned || !hs_scan_segment_matches(scan, segment))
		{
			continue;
		}

		scan->queue_head = 0;
		scan->queue_len = 0;

		for (int attoff = 0; attoff < natts; attoff++)
		{
			const int data_index = footer->data_index[attoff];
			const HyperstripeChunk *chunk;
			int needed;

			if (!scan->read_columns[attoff] || data_index < 0)
			{
				continue;
			}

			chunk = &footer->chunks[segment * footer->ndata + data_index];
			needed = scan->queue_len + HS_CHUNK_MAX_BLOCKS(chunk->len);

			if (needed > scan->queue_capacity)
			{
				scan->queue_capacity = Max(needed, 2 * scan->queue_capacity);
				scan->queue =
					scan->queue == NULL ?
						MemoryContextAlloc(scan->mcxt, sizeof(BlockNumber) * scan->queue_capacity) :
						repalloc(scan->queue, sizeof(BlockNumber) * scan->queue_capacity);
			}

			scan->queue_len += hs_chunk_blocks(footer,
											   segment,
											   data_index,
											   &scan->last_planned[data_index],
											   &scan->queue[scan->queue_len]);
		}

		if (scan->queue_len > 0)
		{
			return true;
		}
	}

	return false;
}

static BlockNumber
hs_scan_stream_next_block(ReadStream *stream, void *callback_private_data, void *per_buffer_data)
{
	HyperstripeScanDesc scan = callback_private_data;

	while (scan->queue_head >= scan->queue_len)
	{
		if (!hs_scan_plan_segment(scan))
		{
			return InvalidBlockNumber;
		}
	}

	*(int *) per_buffer_data = scan->planned_segment;
	return scan->queue[scan->queue_head++];
}

static void
hs_scan_release_held(HyperstripeScanDesc scan)
{
	for (int i = 0; i < scan->nheld; i++)
	{
		ReleaseBuffer(scan->held[i]);
	}

	scan->nheld = 0;
}

/*
 * Drop the read-ahead state: the buffers held and read ahead, and the
 * blocks planned.
 */
static void
hs_scan_reset_stream(HyperstripeScanDesc scan)
{
	if (scan->stream == NULL)
	{
		return;
	}

	hs_scan_release_held(scan);

	if (BufferIsValid(scan->pending))
	{
		ReleaseBuffer(scan->pending);
		scan->pending = InvalidBuffer;
	}

	read_stream_reset(scan->stream);
	scan->stream_ended = false;
	scan->planned_segment = scan->segment;
	scan->queue_head = scan->queue_len = 0;
}

/*
 * Prepare the per-segment state of a new stripe, and prefetch the footer of
 * the stripe after it.
 */
static void
hs_scan_start_stripe(HyperstripeScanDesc scan)
{
	const HyperstripeFooter *footer = scan->footer;

	if (footer->nsegments > scan->segment_match_capacity)
	{
		if (scan->segment_match != NULL)
		{
			pfree(scan->segment_match);
		}

		scan->segment_match_capacity = footer->nsegments;
		scan->segment_match = MemoryContextAlloc(scan->mcxt, sizeof(int8) * footer->nsegments);
	}

	memset(scan->segment_match, 0, sizeof(int8) * footer->nsegments);

	if (scan->stream == NULL)
	{
		return;
	}

	hs_scan_reset_stream(scan);

	if (footer->ndata > scan->last_planned_capacity)
	{
		if (scan->last_planned != NULL)
		{
			pfree(scan->last_planned);
		}

		scan->last_planned_capacity = footer->ndata;
		scan->last_planned = MemoryContextAlloc(scan->mcxt, sizeof(BlockNumber) * footer->ndata);
	}

	for (int d = 0; d < footer->ndata; d++)
	{
		scan->last_planned[d] = InvalidBlockNumber;
	}

	for (int i = scan->stripe + 1; i < scan->dir->nentries; i++)
	{
		const HyperstripeDirEntry *entry = &scan->dir->entries[i];

		if (hs_stripe_is_visible(entry, scan->rs_base.rs_snapshot))
		{
			hs_prefetch_footer(scan->rs_base.rs_rd, entry);
			break;
		}
	}
}

/*
 * Get the buffers of the current segment from the read stream, which has
 * read them ahead, and hold them while the slot reads the segment.
 */
static void
hs_scan_read_ahead(HyperstripeScanDesc scan, TupleTableSlot *slot)
{
	if (scan->stream == NULL)
	{
		return;
	}

	hs_scan_release_held(scan);

	/*
	 * The slot reads the columns of the first segment of the scan before
	 * the stream knows them, and can read more columns later. Then, or after
	 * a parallel scan claims a new batch, the stream can have more to read.
	 */
	scan->read_columns = hs_slot_read_columns(slot);

	if (scan->stream_ended && scan->read_columns != NULL &&
		scan->planned_segment + 1 < scan->footer->nsegments)
	{
		read_stream_reset(scan->stream);
		scan->stream_ended = false;
	}

	while (!scan->stream_ended)
	{
		void *per_buffer_data;

		if (BufferIsValid(scan->pending))
		{
			if (scan->pending_segment > scan->segment)
			{
				break;
			}

			if (scan->pending_segment == scan->segment)
			{
				if (scan->nheld == scan->held_capacity)
				{
					scan->held_capacity = Max(8, 2 * scan->held_capacity);
					scan->held =
						scan->held == NULL ?
							MemoryContextAlloc(scan->mcxt, sizeof(Buffer) * scan->held_capacity) :
							repalloc(scan->held, sizeof(Buffer) * scan->held_capacity);
				}

				scan->held[scan->nheld++] = scan->pending;
			}
			else
			{
				ReleaseBuffer(scan->pending);
			}

			scan->pending = InvalidBuffer;
		}

		scan->pending = read_stream_next_buffer(scan->stream, &per_buffer_data);

		if (!BufferIsValid(scan->pending))
		{
			scan->stream_ended = true;
			break;
		}

		scan->pending_segment = *(int *) per_buffer_data;
	}
}

/*
 * Read the next segment that can have matching rows into the slot.
 */
static bool
hs_scan_next_segment(HyperstripeScanDesc scan, TupleTableSlot *slot)
{
	Relation rel = scan->rs_base.rs_rd;

	for (;;)
	{
		if (scan->footer == NULL)
		{
			const HyperstripeDirEntry *entry;

			if (++scan->stripe >= scan->dir->nentries)
			{
				return false;
			}

			entry = &scan->dir->entries[scan->stripe];

			if (!hs_stripe_is_visible(entry, scan->rs_base.rs_snapshot))
			{
				continue;
			}

			scan->footer = hs_footer_read(rel, entry, scan->parent_mcxt);
			scan->segment = -1;
			hs_scan_start_stripe(scan);
		}

		if (++scan->segment >= scan->footer->nsegments)
		{
			hs_footer_unpin(scan->footer);
			scan->footer = NULL;
			continue;
		}

		CHECK_FOR_INTERRUPTS();

		if (hs_scan_claim_segment(scan) && hs_scan_segment_matches(scan, scan->segment))
		{
			hs_scan_read_ahead(scan, slot);
			hs_slot_store_segment(slot, rel, scan->footer, scan->segment, 1);
			return true;
		}
	}
}
static bool
hs_scan_next_row(HyperstripeScanDesc scan, TupleTableSlot *slot)
{
	TupleTableSlot *child = arrow_slot_get_noncompressed_slot(slot);
	Relation rel = scan->rs_base.rs_rd;

	for (;;)
	{
		if (scan->range >= 0 && scan->range < scan->nranges &&
			heapam->scan_getnextslot(scan->heapscan, ForwardScanDirection, child))
		{
			slot->tts_tableOid = RelationGetRelid(rel);
			arrow_slot_store_noncompressed(slot);
			return true;
		}

		if (!hs_scan_next_range(scan))
		{
			return false;
		}
	}
}

static bool
hyperstripe_getnextslot(TableScanDesc sscan, ScanDirection direction, TupleTableSlot *slot)
{
	HyperstripeScanDesc scan = (HyperstripeScanDesc) sscan;

	if (direction != ForwardScanDirection)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("backward scans of \"%s\" are not supported",
						RelationGetRelationName(sscan->rs_rd))));
	}

	if (!scan->reset && arrow_slot_try_getnext(slot, direction))
	{
		slot->tts_tableOid = RelationGetRelid(sscan->rs_rd);
		pgstat_count_heap_getnext(sscan->rs_rd);
		return true;
	}

	scan->reset = false;

	if (scan->phase == HS_SCAN_STRIPES)
	{
		if (hs_scan_next_segment(scan, slot))
		{
			pgstat_count_heap_getnext(sscan->rs_rd);
			return true;
		}

		scan->phase = HS_SCAN_ROWS;
	}

	if (scan->phase == HS_SCAN_ROWS)
	{
		if (hs_scan_next_row(scan, slot))
		{
			return true;
		}

		scan->phase = HS_SCAN_DONE;
	}

	ExecClearTuple(slot);
	return false;
}

/* ------------------------------------------------------------------------
 * Fetching rows by TID
 * ------------------------------------------------------------------------
 */

/*
 * Lookup of virtual TIDs, which keeps the directory and the last footer
 * between lookups.
 */
typedef struct HyperstripeTidLookup
{
	MemoryContext mcxt;
	HyperstripeDirectory *dir;
	HyperstripeFooter *footer;
} HyperstripeTidLookup;

static void
hs_tid_lookup_init(HyperstripeTidLookup *lookup)
{
	lookup->mcxt = CurrentMemoryContext;
	lookup->dir = NULL;
	lookup->footer = NULL;
}

static void
hs_tid_lookup_reset(HyperstripeTidLookup *lookup)
{
	if (lookup->footer != NULL)
	{
		hs_footer_unpin(lookup->footer);
		lookup->footer = NULL;
	}

	if (lookup->dir != NULL)
	{
		pfree(lookup->dir->entries);
		pfree(lookup->dir);
		lookup->dir = NULL;
	}
}

/*
 * Store the compressed row with a virtual TID in the slot, if the row exists
 * and is visible to the snapshot.
 */
static bool
hs_tid_lookup_fetch(HyperstripeTidLookup *lookup, Relation rel, ItemPointer tid, Snapshot snapshot,
					TupleTableSlot *slot)
{
	const uint64 rowid = hs_tid_get_rowid(tid);
	const HyperstripeDirEntry *entry = NULL;
	const HyperstripeSegment *seg;
	int segment;

	if (lookup->footer != NULL && rowid >= lookup->footer->entry.first_rowid &&
		rowid < lookup->footer->entry.end_rowid)
	{
		entry = &lookup->footer->entry;
	}
	else
	{
		if (lookup->dir != NULL)
		{
			entry = hs_directory_find(lookup->dir, rowid);
		}

		/* The stripe can be newer than the directory that was read */
		if (entry == NULL)
		{
			MemoryContext oldmcxt = MemoryContextSwitchTo(lookup->mcxt);

			if (lookup->dir != NULL)
			{
				pfree(lookup->dir->entries);
				pfree(lookup->dir);
			}

			lookup->dir = hs_directory_read(rel, lookup->mcxt);
			entry = hs_directory_find(lookup->dir, rowid);
			MemoryContextSwitchTo(oldmcxt);
		}

		if (entry == NULL)
		{
			return false;
		}

		if (lookup->footer != NULL)
		{
			hs_footer_unpin(lookup->footer);
		}

		lookup->footer = hs_footer_read(rel, entry, lookup->mcxt);
		entry = &lookup->footer->entry;
	}

	if (!hs_stripe_is_visible(entry, snapshot))
	{
		return false;
	}

	segment = hs_footer_find_segment(lookup->footer, rowid);

	if (segment < 0)
	{
		return false;
	}

	seg = &lookup->footer->segments[segment];
	hs_slot_store_segment(slot, rel, lookup->footer, segment, rowid - seg->first_rowid + 1);

	return true;
}

typedef struct HyperstripeIndexFetch
{
	IndexFetchTableData base;
	IndexFetchTableData *heapfetch;
	HyperstripeTidLookup lookup;
	ArrowColumnCache *arrow_cache; /* Decompressed segments shared with the index AM */
} HyperstripeIndexFetch;

static IndexFetchTableData *
#if PG19_GE
hyperstripe_index_fetch_begin(Relation rel, uint32 flags)
#else
hyperstripe_index_fetch_begin(Relation rel)
#endif
{
	HyperstripeIndexFetch *fetch = palloc0(sizeof(HyperstripeIndexFetch));

	fetch->base.rel = rel;
#if PG19_GE
	fetch->heapfetch = heapam->index_fetch_begin(rel, flags);
#else
	fetch->heapfetch = heapam->index_fetch_begin(rel);
#endif
	hs_tid_lookup_init(&fetch->lookup);

	return &fetch->base;
}

static void
hyperstripe_index_fetch_reset(IndexFetchTableData *scan)
{
	HyperstripeIndexFetch *fetch = (HyperstripeIndexFetch *) scan;

	heapam->index_fetch_reset(fetch->heapfetch);
}

static void
hyperstripe_index_fetch_end(IndexFetchTableData *scan)
{
	HyperstripeIndexFetch *fetch = (HyperstripeIndexFetch *) scan;

	heapam->index_fetch_end(fetch->heapfetch);
	hs_tid_lookup_reset(&fetch->lookup);

	/* Slots that use the shared cache keep it alive */
	if (fetch->arrow_cache != NULL)
	{
		arrow_column_cache_unref(fetch->arrow_cache);
	}

	pfree(fetch);
}

/*
 * Get a cache of decompressed segments to share with the slots that the
 * index fetch stores rows in. See hypercore_index_fetch_get_arrow_cache().
 */
ArrowColumnCache *
hyperstripe_index_fetch_get_arrow_cache(IndexFetchTableData *scan)
{
	HyperstripeIndexFetch *fetch = (HyperstripeIndexFetch *) scan;

	Assert(REL_IS_HYPERSTRIPE(scan->rel));

	if (fetch->arrow_cache == NULL)
	{
		fetch->arrow_cache = arrow_column_cache_create_shared();
	}

	return fetch->arrow_cache;
}

static bool
hyperstripe_index_fetch_tuple(IndexFetchTableData *scan, ItemPointer tid, Snapshot snapshot,
							  TupleTableSlot *slot, bool *call_again, bool *all_dead)
{
	HyperstripeIndexFetch *fetch = (HyperstripeIndexFetch *) scan;
	Relation rel = scan->rel;

	if (fetch->arrow_cache != NULL)
	{
		arrow_slot_set_arrow_cache(slot, fetch->arrow_cache);
	}

	if (hs_tid_is_virtual(tid))
	{
		*call_again = false;

		if (all_dead != NULL)
		{
			*all_dead = false;
		}

		return hs_tid_lookup_fetch(&fetch->lookup, rel, tid, snapshot, slot);
	}

	TupleTableSlot *child = arrow_slot_get_noncompressed_slot(slot);

	if (heapam->index_fetch_tuple(fetch->heapfetch, tid, snapshot, child, call_again, all_dead))
	{
		slot->tts_tableOid = RelationGetRelid(rel);
		arrow_slot_store_noncompressed(slot);
		return true;
	}

	return false;
}

static bool
hyperstripe_fetch_row_version(Relation rel, ItemPointer tid, Snapshot snapshot,
							  TupleTableSlot *slot)
{
	if (hs_tid_is_virtual(tid))
	{
		HyperstripeTidLookup lookup;
		bool found;

		hs_tid_lookup_init(&lookup);
		found = hs_tid_lookup_fetch(&lookup, rel, tid, snapshot, slot);
		hs_tid_lookup_reset(&lookup);
		return found;
	}

	TupleTableSlot *child = arrow_slot_get_noncompressed_slot(slot);

	if (heapam->tuple_fetch_row_version(rel, tid, snapshot, child))
	{
		slot->tts_tableOid = RelationGetRelid(rel);
		arrow_slot_store_noncompressed(slot);
		return true;
	}

	return false;
}

static bool
hyperstripe_tuple_tid_valid(TableScanDesc sscan, ItemPointer tid)
{
	HyperstripeScanDesc scan = (HyperstripeScanDesc) sscan;

	if (hs_tid_is_virtual(tid))
	{
		return hs_directory_find(scan->dir, hs_tid_get_rowid(tid)) != NULL;
	}

	return heapam->tuple_tid_valid(scan->heapscan, tid);
}

static void
hyperstripe_get_latest_tid(TableScanDesc sscan, ItemPointer tid)
{
	HyperstripeScanDesc scan = (HyperstripeScanDesc) sscan;

	/* Compressed rows are never updated */
	if (!hs_tid_is_virtual(tid))
	{
		heapam->tuple_get_latest_tid(scan->heapscan, tid);
	}
}

static bool
hyperstripe_tuple_satisfies_snapshot(Relation rel, TupleTableSlot *slot, Snapshot snapshot)
{
	ArrowTupleTableSlot *aslot = (ArrowTupleTableSlot *) slot;

	if (aslot->segment_stored)
	{
		return hs_stripe_is_visible(hs_slot_get_stripe(slot), snapshot);
	}

	return heapam->tuple_satisfies_snapshot(rel, aslot->noncompressed_slot, snapshot);
}

/*
 * Index entries of compressed rows are never deleted, since the rows are
 * not.
 */
static TransactionId
hyperstripe_index_delete_tuples(Relation rel, TM_IndexDeleteOp *delstate)
{
	int n = 0;

	for (int i = 0; i < delstate->ndeltids; i++)
	{
		if (!hs_tid_is_virtual(&delstate->deltids[i].tid))
		{
			delstate->deltids[n++] = delstate->deltids[i];
		}
	}

	delstate->ndeltids = n;

	if (n == 0)
	{
		return InvalidTransactionId;
	}

	return heapam->index_delete_tuples(rel, delstate);
}

/* ------------------------------------------------------------------------
 * Changes
 * ------------------------------------------------------------------------
 */

typedef struct HyperstripeConversion
{
	Oid relid;
	HyperstripeSettings hs_settings;
	CompressionSettings *settings;
	TupleDesc cdesc;
	HyperstripeAttr *attrs;
	Tuplesortstate *tuplesort;
	MemoryContext mcxt;
	MemoryContextCallback cb;
} HyperstripeConversion;

static HyperstripeConversion *hs_conversion = NULL;

static void
hs_check_virtual_tid(Relation rel, ItemPointer tid)
{
	if (hs_tid_is_virtual(tid))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot change compressed rows of \"%s\"", RelationGetRelationName(rel)),
				 errhint("Convert the relation to heap to change its compressed rows.")));
	}
}

static void
hyperstripe_tuple_insert(Relation rel, TupleTableSlot *slot, CommandId cid,
						 TsTableInsertOptions options, BulkInsertStateData *bistate)
{
	if (hs_conversion != NULL)
	{
		tuplesort_puttupleslot(hs_conversion->tuplesort, slot);
		return;
	}

	hs_ensure_metapage_cached(rel);
	WITH_HEAPAM(rel, heapam->tuple_insert(rel, slot, cid, options, bistate));
}

static void
hyperstripe_tuple_insert_speculative(Relation rel, TupleTableSlot *slot, CommandId cid,
									 TsTableInsertOptions options, BulkInsertStateData *bistate,
									 uint32 specToken)
{
	hs_ensure_metapage_cached(rel);
	WITH_HEAPAM(rel, heapam->tuple_insert_speculative(rel, slot, cid, options, bistate, specToken));
}

static void
hyperstripe_tuple_complete_speculative(Relation rel, TupleTableSlot *slot, uint32 specToken,
									   bool succeeded)
{
	WITH_HEAPAM(rel, heapam->tuple_complete_speculative(rel, slot, specToken, succeeded));
}

static void
hyperstripe_multi_insert(Relation rel, TupleTableSlot **slots, int ntuples, CommandId cid,
						 TsTableInsertOptions options, BulkInsertStateData *bistate)
{
	if (hs_conversion != NULL)
	{
		for (int i = 0; i < ntuples; i++)
		{
			tuplesort_puttupleslot(hs_conversion->tuplesort, slots[i]);
		}

		return;
	}

	hs_ensure_metapage_cached(rel);
	WITH_HEAPAM(rel, heapam->multi_insert(rel, slots, ntuples, cid, options, bistate));
}

#if PG19_GE
static TM_Result
hyperstripe_tuple_delete(Relation rel, ItemPointer tid, CommandId cid, uint32 options,
						 Snapshot snapshot, Snapshot crosscheck, bool wait, TM_FailureData *tmfd)
{
	TM_Result result;

	hs_check_virtual_tid(rel, tid);
	WITH_HEAPAM(rel,
				result =
					heapam->tuple_delete(rel, tid, cid, options, snapshot, crosscheck, wait, tmfd));
	return result;
}

static TM_Result
hyperstripe_tuple_update(Relation rel, ItemPointer otid, TupleTableSlot *slot, CommandId cid,
						 uint32 options, Snapshot snapshot, Snapshot crosscheck, bool wait,
						 TM_FailureData *tmfd, LockTupleMode *lockmode,
						 TU_UpdateIndexes *update_indexes)
{
	TM_Result result;

	hs_check_virtual_tid(rel, otid);
	WITH_HEAPAM(rel,
				result = heapam->tuple_update(rel,
											  otid,
											  slot,
											  cid,
											  options,
											  snapshot,
											  crosscheck,
											  wait,
											  tmfd,
											  lockmode,
											  update_indexes));
	return result;
}
#else
static TM_Result
hyperstripe_tuple_delete(Relation rel, ItemPointer tid, CommandId cid, Snapshot snapshot,
						 Snapshot crosscheck, bool wait, TM_FailureData *tmfd, bool changingPart)
{
	TM_Result result;

	hs_check_virtual_tid(rel, tid);
	WITH_HEAPAM(rel,
				result = heapam->tuple_delete(rel,
											  tid,
											  cid,
											  snapshot,
											  crosscheck,
											  wait,
											  tmfd,
											  changingPart));
	return result;
}

static TM_Result
hyperstripe_tuple_update(Relation rel, ItemPointer otid, TupleTableSlot *slot, CommandId cid,
						 Snapshot snapshot, Snapshot crosscheck, bool wait, TM_FailureData *tmfd,
						 LockTupleMode *lockmode, TU_UpdateIndexes *update_indexes)
{
	TM_Result result;

	hs_check_virtual_tid(rel, otid);
	WITH_HEAPAM(rel,
				result = heapam->tuple_update(rel,
											  otid,
											  slot,
											  cid,
											  snapshot,
											  crosscheck,
											  wait,
											  tmfd,
											  lockmode,
											  update_indexes));
	return result;
}
#endif

static TM_Result
hyperstripe_tuple_lock(Relation rel, ItemPointer tid, Snapshot snapshot, TupleTableSlot *slot,
					   CommandId cid, LockTupleMode mode, LockWaitPolicy wait_policy, uint8 flags,
					   TM_FailureData *tmfd)
{
	TupleTableSlot *child = arrow_slot_get_noncompressed_slot(slot);
	TM_Result result;

	hs_check_virtual_tid(rel, tid);
	WITH_HEAPAM(rel,
				result = heapam->tuple_lock(rel,
											tid,
											snapshot,
											child,
											cid,
											mode,
											wait_policy,
											flags,
											tmfd));

	/*
	 * Heap stores the tuple also when the result is not TM_Ok, e.g.,
	 * TM_Invisible, where ExecOnConflictLockRow() reads its xmin to report a
	 * row affected twice by ON CONFLICT DO UPDATE.
	 */
	if (!TTS_EMPTY(child))
	{
		slot->tts_tableOid = RelationGetRelid(rel);
		arrow_slot_store_noncompressed(slot);
	}

	return result;
}

/* ------------------------------------------------------------------------
 * Conversion
 * ------------------------------------------------------------------------
 */

static void
hs_conversion_cleanup(void *arg)
{
	HyperstripeConversion *conv = arg;

	if (conv->tuplesort != NULL)
	{
		tuplesort_end(conv->tuplesort);
		conv->tuplesort = NULL;
	}

	if (hs_conversion == conv)
	{
		hs_conversion = NULL;
	}
}

static void
hs_conversion_insert(BulkWriter *writer, HeapTuple tuple)
{
	hs_writer_add_segment((HyperstripeWriter *) writer->insert_arg, tuple);
}

/*
 * Compress the rows that a conversion collected into stripes of the new
 * relation.
 */
static void
hs_conversion_finish(Relation rel)
{
	HyperstripeConversion *conv = hs_conversion;
	RowCompressor compressor;
	BulkWriter writer = { 0 };
	HyperstripeWriter *hswriter;

	tuplesort_performsort(conv->tuplesort);
	hs_write_settings(rel, &conv->hs_settings);
	hswriter = hs_writer_begin(rel, &conv->hs_settings, conv->cdesc, conv->attrs);
	writer.insert_func = hs_conversion_insert;
	writer.insert_arg = hswriter;
	row_compressor_init(&compressor, conv->settings, RelationGetDescr(rel), conv->cdesc);
	row_compressor_append_sorted_rows(&compressor, conv->tuplesort, rel, &writer);
	row_compressor_close(&compressor);
	hs_writer_finish(hswriter);

	/* The HypercoreInfo is built from the settings in the metapage */
	CacheInvalidateRelcache(rel);

	/* Deleting the memory context ends the tuplesort and the conversion */
	MemoryContextDelete(conv->mcxt);
	Assert(hs_conversion == NULL);
}

static void
hyperstripe_finish_bulk_insert(Relation rel, TsTableInsertOptions options)
{
	if (hs_conversion != NULL)
	{
		hs_conversion_finish(rel);
	}
	else
	{
		WITH_HEAPAM(rel, heapam->finish_bulk_insert(rel, options));
	}
}

/*
 * Start converting a chunk to hyperstripe. The rewrite of the table inserts
 * the rows into a tuplesort, and finish_bulk_insert compresses them.
 */
static void
hs_conversion_begin(Oid relid)
{
	Chunk *chunk = ts_chunk_get_by_relid(relid, false);
	Relation rel;
	HyperstripeConversion *conv;
	MemoryContext mcxt;
	MemoryContext oldmcxt;

	/* A partitioned table only gets the access method of new partitions */
	if (get_rel_relkind(relid) != RELKIND_RELATION)
	{
		return;
	}

	if (chunk != NULL && ts_chunk_is_compressed(chunk))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot convert compressed chunk \"%s\" to hyperstripe",
						get_rel_name(relid)),
				 errhint("Decompress the chunk first.")));
	}

	rel = table_open(relid, AccessShareLock);

	/*
	 * The conversion state is in PortalContext, which outlives the rewrite.
	 * The tuplesort is created before the state's memory context: children
	 * are deleted newest first, so the context's callback can end the
	 * tuplesort before its memory is freed on error.
	 */
	oldmcxt = MemoryContextSwitchTo(PortalContext);
	HyperstripeSettings hs_settings;
	hs_infer_settings(rel, &hs_settings);
	CompressionSettings *settings = hs_make_compression_settings(rel, &hs_settings);
	TupleDesc cdesc = compression_build_compressed_desc(settings, relid);
	HyperstripeAttr *attrs = hs_build_attrs(rel, settings, cdesc);
	Tuplesortstate *tuplesort = compression_create_tuplesort_state(settings, rel, false);

	mcxt = AllocSetContextCreate(PortalContext, "Hyperstripe conversion", ALLOCSET_DEFAULT_SIZES);
	conv = MemoryContextAllocZero(mcxt, sizeof(HyperstripeConversion));
	conv->mcxt = mcxt;
	conv->relid = relid;
	conv->hs_settings = hs_settings;
	conv->settings = settings;
	conv->cdesc = cdesc;
	conv->attrs = attrs;
	conv->tuplesort = tuplesort;

	conv->cb.func = hs_conversion_cleanup;
	conv->cb.arg = conv;
	MemoryContextRegisterResetCallback(mcxt, &conv->cb);
	hs_conversion = conv;
	MemoryContextSwitchTo(oldmcxt);

	table_close(rel, NoLock);
}

/*
 * Start converting a chunk to or from hyperstripe. The chunk indexes that
 * have another type on the target access method (sparse btree indexes on
 * hyperstripe, btree indexes on heap) are dropped before the rewrite and
 * created after it, instead of being rebuilt as they are.
 */
void
hyperstripe_alter_access_method_begin(Oid relid, bool to_other_am)
{
	if (to_other_am)
	{
		columnar_drop_replaced_chunk_indexes(relid, false, NULL);
		return;
	}

	hs_conversion_begin(relid);

	/* The inferred settings decide which indexes become sparse btrees */
	if (hs_conversion != NULL)
	{
		columnar_drop_replaced_chunk_indexes(relid, true, hs_conversion->settings);
	}
}

void
hyperstripe_alter_access_method_finish(Oid relid, bool to_other_am)
{
	/* The settings are in the relation's pages, so only indexes are left */
	hypercore_create_missing_chunk_indexes(relid);
}

/*
 * Get the compression settings of a hyperstripe relation, or NULL if it has
 * none yet.
 */
CompressionSettings *
hyperstripe_compression_settings(Relation rel)
{
	HyperstripeSettings hs;

	if (!hs_read_settings(rel, &hs))
	{
		return NULL;
	}

	return hs_make_compression_settings(rel, &hs);
}

/* ------------------------------------------------------------------------
 * DDL
 * ------------------------------------------------------------------------
 */

static void
#if PG19_GE
hyperstripe_relation_copy_for_cluster(Relation OldTable, Relation NewTable, Relation OldIndex,
									  bool use_sort, TransactionId OldestXmin, Snapshot snapshot,
									  TransactionId *xid_cutoff, MultiXactId *multi_cutoff,
									  double *num_tuples, double *tups_vacuumed,
									  double *tups_recently_dead)
#else
hyperstripe_relation_copy_for_cluster(Relation OldTable, Relation NewTable, Relation OldIndex,
									  bool use_sort, TransactionId OldestXmin,
									  TransactionId *xid_cutoff, MultiXactId *multi_cutoff,
									  double *num_tuples, double *tups_vacuumed,
									  double *tups_recently_dead)
#endif
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("cannot rewrite hyperstripe relation \"%s\"",
					RelationGetRelationName(OldTable))));
}

/*
 * VACUUM of the row pages. The stripe pages look empty to heapam, so it
 * must not truncate the relation.
 */
static void
#if PG19_GE
hyperstripe_vacuum_rel(Relation rel, const VacuumParams *params, BufferAccessStrategy bstrategy)
#else
hyperstripe_vacuum_rel(Relation rel, VacuumParams *params, BufferAccessStrategy bstrategy)
#endif
{
	VacuumParams hparams;

	memcpy(&hparams, params, sizeof(hparams));
	hparams.truncate = VACOPTVALUE_DISABLED;
	WITH_HEAPAM(rel, heapam->relation_vacuum(rel, &hparams, bstrategy));

	/*
	 * Freeze the stripes that all see, and mark aborted stripes dead, so that
	 * their xmins need not be looked up after the commit log is truncated.
	 * The heap vacuum set relfrozenxid from the row pages only, at most its
	 * own horizon, which is not newer than the one here.
	 *
	 * TODO: a crash between the two, or a horizon that moves backwards, can
	 * leave a stripe xmin older than relfrozenxid. Cap relfrozenxid by the
	 * oldest unfrozen stripe xmin instead.
	 */
	hs_freeze_stripes(rel, GetOldestNonRemovableTransactionId(rel));
}

/*
 * Values too large for a row page are toasted in a heap relation. Stripes
 * do not need TOAST: a column chunk larger than a page continues on the
 * next page of the stripe.
 */
static Oid
hyperstripe_relation_toast_am(Relation rel)
{
	return HEAP_TABLE_AM_OID;
}

/*
 * ANALYZE samples the rows of the row pages through heapam, and for a
 * sampled stripe page, the rows of the segments that the page stands for:
 * the segments of a stripe are spread evenly over its pages, so the
 * density of rows per page is about that of the stripe.
 */
static bool
hyperstripe_scan_analyze_next_block(TableScanDesc sscan, ReadStream *stream)
{
	HyperstripeScanDesc scan = (HyperstripeScanDesc) sscan;
	HeapScanDesc hscan;
	uint32 stripe_id;
	uint32 seqno;

	scan->an_segment = scan->an_segment_end = 0;
	scan->an_stripe_page = false;

	if (!heapam->scan_analyze_next_block(scan->heapscan, stream))
	{
		return false;
	}

	hscan = (HeapScanDesc) scan->heapscan;

	if (hs_page_get_stripe(BufferGetPage(hscan->rs_cbuf), &stripe_id, &seqno))
	{
		const HyperstripeDirEntry *entry = NULL;

		/* The page has no heap tuples, and reading the stripe locks it */
		UnlockReleaseBuffer(hscan->rs_cbuf);
		hscan->rs_cbuf = InvalidBuffer;
		scan->an_stripe_page = true;

		for (int i = 0; i < scan->dir->nentries; i++)
		{
			if (scan->dir->entries[i].stripe_id == stripe_id)
			{
				entry = &scan->dir->entries[i];
				break;
			}
		}

		if (entry == NULL || !hs_stripe_is_committed(entry))
		{
			return true;
		}

		if (scan->an_footer == NULL || scan->an_footer->entry.stripe_id != stripe_id)
		{
			if (scan->an_footer != NULL)
			{
				hs_footer_unpin(scan->an_footer);
			}

			scan->an_footer = hs_footer_read(sscan->rs_rd, entry, scan->parent_mcxt);
		}

		scan->an_segment = (uint64) seqno * entry->nsegments / entry->npages;
		scan->an_segment_end = (uint64) (seqno + 1) * entry->nsegments / entry->npages;
		scan->an_row = 1;
	}

	return true;
}

static bool
#if PG19_GE
hyperstripe_scan_analyze_next_tuple(TableScanDesc sscan, double *liverows, double *deadrows,
									TupleTableSlot *slot)
#else
hyperstripe_scan_analyze_next_tuple(TableScanDesc sscan, TransactionId OldestXmin, double *liverows,
									double *deadrows, TupleTableSlot *slot)
#endif
{
	HyperstripeScanDesc scan = (HyperstripeScanDesc) sscan;
	TupleTableSlot *child;
	bool found;

	while (scan->an_segment < scan->an_segment_end)
	{
		const HyperstripeSegment *seg = &scan->an_footer->segments[scan->an_segment];

		if (scan->an_row > seg->nrows)
		{
			scan->an_segment++;
			scan->an_row = 1;
			continue;
		}

		hs_slot_store_segment(slot, sscan->rs_rd, scan->an_footer, scan->an_segment, scan->an_row);
		scan->an_row++;
		*liverows += 1;
		return true;
	}

	if (scan->an_stripe_page)
	{
		scan->an_stripe_page = false;
		ExecClearTuple(slot);
		return false;
	}

	child = arrow_slot_get_noncompressed_slot(slot);
#if PG19_GE
	found = heapam->scan_analyze_next_tuple(scan->heapscan, liverows, deadrows, child);
#else
	found = heapam->scan_analyze_next_tuple(scan->heapscan, OldestXmin, liverows, deadrows, child);
#endif

	if (found)
	{
		slot->tts_tableOid = RelationGetRelid(sscan->rs_rd);
		arrow_slot_store_noncompressed(slot);
	}

	return found;
}

/*
 * Index the rows of the row pages through heapam, and the rows of the
 * stripes from arrow slots.
 */
/* Index the rows of the row pages */
static double
hs_heap_index_build(Relation rel, Relation index, IndexInfo *indexInfo, bool allow_sync,
					bool anyvisible, bool progress, IndexBuildCallback callback,
					void *callback_state, TableScanDesc heapscan)
{
	double ntuples = 0;

	WITH_HEAPAM(rel,
				ntuples = heapam->index_build_range_scan(rel,
														 index,
														 indexInfo,
														 allow_sync,
														 anyvisible,
														 progress,
														 0,
														 InvalidBlockNumber,
														 callback,
														 callback_state,
														 heapscan));

	return ntuples;
}

static double
hyperstripe_index_build_range_scan(Relation rel, Relation index, IndexInfo *indexInfo,
								   bool allow_sync, bool anyvisible, bool progress,
								   BlockNumber start_blockno, BlockNumber numblocks,
								   IndexBuildCallback callback, void *callback_state,
								   TableScanDesc scan)
{
	HyperstripeScanDesc hscan = (HyperstripeScanDesc) scan;
	TableScanDesc heapscan = NULL;
	double ntuples = 0;

	if (index->rd_rel->relam == BRIN_AM_OID || start_blockno != 0 ||
		numblocks != InvalidBlockNumber)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("index type not supported on hyperstripe relation \"%s\"",
						RelationGetRelationName(rel))));
	}

	/*
	 * A parallel build passes a parallel scan, through which the segments
	 * of the stripes are claimed. Heapam's build gets a parallel heap scan
	 * of the whole relation of its own, which it ends. It does not own the
	 * snapshot, which the scan passed in does.
	 */
	if (hscan != NULL)
	{
		Assert(hscan->rs_base.rs_parallel != NULL);
		heapscan = heapam->scan_begin(rel,
									  hscan->rs_base.rs_snapshot,
									  0,
									  NULL,
									  hscan->rs_base.rs_parallel,
									  hscan->rs_base.rs_flags & ~SO_TEMP_SNAPSHOT);
	}

	ntuples = hs_heap_index_build(rel,
								  index,
								  indexInfo,
								  hscan != NULL ? allow_sync : false,
								  anyvisible,
								  progress,
								  callback,
								  callback_state,
								  heapscan);

	HyperstripeDirectory *dir =
		hscan != NULL ? hscan->dir : hs_directory_read(rel, CurrentMemoryContext);
	EState *estate = CreateExecutorState();
	ExprContext *econtext = GetPerTupleExprContext(estate);
	TupleTableSlot *slot = MakeSingleTupleTableSlot(RelationGetDescr(rel), &TTSOpsArrowTuple);
	ExprState *predicate = ExecPrepareQual(indexInfo->ii_Predicate, estate);
	Datum values[INDEX_MAX_KEYS];
	bool isnull[INDEX_MAX_KEYS];
	SegmentIndex segidx;

	/*
	 * Indexes on segmentby columns only are indexed per row: an index fetch
	 * of a stripe row returns that row only (see segment_index.c).
	 */
	const bool per_segment = segment_index_kind(index, rel) == SEGMENT_INDEX_SPARSE;

	if (per_segment)
	{
		segment_index_init(&segidx, index, rel);
	}

	econtext->ecxt_scantuple = slot;

	for (int i = 0; i < dir->nentries; i++)
	{
		const HyperstripeDirEntry *entry = &dir->entries[i];
		HyperstripeFooter *footer;

		if (!hs_stripe_is_committed(entry))
		{
			continue;
		}

		footer = hs_footer_read(rel, entry, CurrentMemoryContext);

		for (int s = 0; s < footer->nsegments; s++)
		{
			if (hscan != NULL && !hs_scan_claim_segment(hscan))
			{
				continue;
			}

			hs_slot_store_segment(slot, rel, footer, s, 1);

			if (per_segment)
			{
				CHECK_FOR_INTERRUPTS();
				MemoryContextReset(econtext->ecxt_per_tuple_memory);
				ntuples += footer->segments[s].nrows;

				/*
				 * The predicate references only segmentby columns, so the
				 * first row evaluates it for the segment.
				 */
				if (predicate == NULL || ExecQual(predicate, econtext))
				{
					SegmentIndexEntries entries;

					segment_index_form_from_slot(&segidx, slot, &entries);

					for (int e = 0; e < entries.nentries; e++)
					{
						callback(index,
								 &slot->tts_tid,
								 entries.values[e],
								 entries.isnull[e],
								 true,
								 callback_state);
					}
				}

				continue;
			}

			do
			{
				CHECK_FOR_INTERRUPTS();
				MemoryContextReset(econtext->ecxt_per_tuple_memory);

				if (predicate != NULL && !ExecQual(predicate, econtext))
				{
					continue;
				}

				FormIndexDatum(indexInfo, slot, estate, values, isnull);
				callback(index, &slot->tts_tid, values, isnull, true, callback_state);
				ntuples += 1;
			} while (!TTS_EMPTY(ExecStoreNextArrowTuple(slot)));
		}

		ExecClearTuple(slot);
		hs_footer_unpin(footer);
	}

	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);

	/* The caller of a parallel build leaves the scan to end here */
	if (hscan != NULL)
	{
		hyperstripe_endscan(scan);
	}

	return ntuples;
}

static void
hyperstripe_index_validate_scan(Relation rel, Relation index, IndexInfo *indexInfo,
								Snapshot snapshot, ValidateIndexState *state)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("concurrent index creation on hyperstripe relation \"%s\" is not supported",
					RelationGetRelationName(rel))));
}

/*
 * TABLESAMPLE is not supported: beginscan refuses sample scans.
 */
static bool
hyperstripe_scan_sample_next_block(TableScanDesc scan, SampleScanState *scanstate)
{
	pg_unreachable();
}

static bool
hyperstripe_scan_sample_next_tuple(TableScanDesc scan, SampleScanState *scanstate,
								   TupleTableSlot *slot)
{
	pg_unreachable();
}

static const TupleTableSlotOps *
hyperstripe_slot_callbacks(Relation rel)
{
	return &TTSOpsArrowTuple;
}

/*
 * Number of segments and an estimate of the rows on row pages, for
 * costing scans.
 */
void
hyperstripe_estimate_tuple_counts(Relation rel, double *compressed_tuples,
								  double *noncompressed_tuples)
{
	HyperstripeTotals totals;
	const BlockNumber nblocks = RelationGetNumberOfBlocks(rel);

	hs_read_totals(rel, &totals);
	*compressed_tuples = totals.nsegments;
	*noncompressed_tuples = 0;

	if (nblocks > totals.stripe_pages)
	{
		int32 width = get_relation_data_width(RelationGetRelid(rel), NULL);
		double density =
			(double) HEAP_USABLE_BYTES_PER_PAGE / (MAXALIGN(width) + HEAP_OVERHEAD_BYTES_PER_TUPLE);

		*noncompressed_tuples = rint((nblocks - totals.stripe_pages) * density);
	}
}

static void
hyperstripe_relation_estimate_size(Relation rel, int32 *attr_widths, BlockNumber *pages,
								   double *tuples, double *allvisfrac)
{
	double compressed_tuples;
	double noncompressed_tuples;
	HyperstripeTotals totals;

	hs_read_totals(rel, &totals);
	hyperstripe_estimate_tuple_counts(rel, &compressed_tuples, &noncompressed_tuples);
	*pages = RelationGetNumberOfBlocks(rel);
	*tuples = totals.nrows + noncompressed_tuples;
	/* Compressed rows are never in the visibility map */
	*allvisfrac = 0;
}

const TableAmRoutine *
hyperstripe_routine(void)
{
	if (!hyperstripe_methods_initialized)
	{
		TableAmRoutine *methods = &hyperstripe_methods;

		*methods = *GetHeapamTableAmRoutine();
		methods->slot_callbacks = hyperstripe_slot_callbacks;
		methods->scan_begin = hyperstripe_beginscan;
		methods->scan_end = hyperstripe_endscan;
		methods->scan_rescan = hyperstripe_rescan;
		methods->scan_getnextslot = hyperstripe_getnextslot;
		methods->scan_set_tidrange = NULL;
		methods->scan_getnextslot_tidrange = NULL;
		methods->index_fetch_begin = hyperstripe_index_fetch_begin;
		methods->index_fetch_reset = hyperstripe_index_fetch_reset;
		methods->index_fetch_end = hyperstripe_index_fetch_end;
		methods->index_fetch_tuple = hyperstripe_index_fetch_tuple;
		methods->tuple_fetch_row_version = hyperstripe_fetch_row_version;
		methods->tuple_tid_valid = hyperstripe_tuple_tid_valid;
		methods->tuple_get_latest_tid = hyperstripe_get_latest_tid;
		methods->tuple_satisfies_snapshot = hyperstripe_tuple_satisfies_snapshot;
		methods->index_delete_tuples = hyperstripe_index_delete_tuples;
		methods->tuple_insert = hyperstripe_tuple_insert;
		methods->tuple_insert_speculative = hyperstripe_tuple_insert_speculative;
		methods->tuple_complete_speculative = hyperstripe_tuple_complete_speculative;
		methods->multi_insert = hyperstripe_multi_insert;
		methods->tuple_delete = hyperstripe_tuple_delete;
		methods->tuple_update = hyperstripe_tuple_update;
		methods->tuple_lock = hyperstripe_tuple_lock;
		methods->finish_bulk_insert = hyperstripe_finish_bulk_insert;
		methods->relation_copy_for_cluster = hyperstripe_relation_copy_for_cluster;
		methods->relation_vacuum = hyperstripe_vacuum_rel;
		methods->relation_toast_am = hyperstripe_relation_toast_am;
		methods->scan_analyze_next_block = hyperstripe_scan_analyze_next_block;
		methods->scan_analyze_next_tuple = hyperstripe_scan_analyze_next_tuple;
		methods->index_build_range_scan = hyperstripe_index_build_range_scan;
		methods->index_validate_scan = hyperstripe_index_validate_scan;
		methods->relation_estimate_size = hyperstripe_relation_estimate_size;
		methods->parallelscan_estimate = hyperstripe_parallelscan_estimate;
		methods->parallelscan_initialize = hyperstripe_parallelscan_initialize;
		methods->parallelscan_reinitialize = hyperstripe_parallelscan_reinitialize;
		methods->scan_bitmap_next_tuple = NULL;
		methods->scan_sample_next_block = hyperstripe_scan_sample_next_block;
		methods->scan_sample_next_tuple = hyperstripe_scan_sample_next_tuple;
		hyperstripe_methods_initialized = true;
	}

	return &hyperstripe_methods;
}

Datum
hyperstripe_handler(PG_FUNCTION_ARGS)
{
	PG_RETURN_POINTER(hyperstripe_routine());
}

#else /* PG18_GE */

static const TableAmRoutine hyperstripe_unsupported = { .type = T_TableAmRoutine };

const TableAmRoutine *
hyperstripe_routine(void)
{
	return &hyperstripe_unsupported;
}

Datum
hyperstripe_handler(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("the hyperstripe access method requires PostgreSQL 18 or later")));
	pg_unreachable();
}

void
hyperstripe_alter_access_method_begin(Oid relid, bool to_other_am)
{
}

ArrowColumnCache *
hyperstripe_index_fetch_get_arrow_cache(IndexFetchTableData *scan)
{
	pg_unreachable();
}

void
hyperstripe_alter_access_method_finish(Oid relid, bool to_other_am)
{
}

CompressionSettings *
hyperstripe_compression_settings(Relation rel)
{
	return NULL;
}

void
hyperstripe_estimate_tuple_counts(Relation rel, double *compressed_tuples,
								  double *noncompressed_tuples)
{
	*compressed_tuples = 0;
	*noncompressed_tuples = 0;
}

#endif /* PG18_GE */
