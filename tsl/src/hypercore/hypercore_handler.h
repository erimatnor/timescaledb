/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/attnum.h>
#include <access/tableam.h>
#include <access/xact.h>
#include <fmgr.h>
#include <nodes/pathnodes.h>

#include "hypertable.h"

typedef enum HypercoreScanOptions
{
	/* Normal scan options stretch to 9th bit. Start at bit 15 out of 32 to be
	 * safe. */
	SO_HYPERCORE_SKIP_COMPRESSED = 1 << 15,
} HypercoreScanOptions;

extern void hypercore_set_analyze_relid(Oid relid);
extern const TableAmRoutine *hypercore_routine(void);
extern void hypercore_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Hypertable *ht);
extern void hypercore_alter_access_method_begin(Oid relid, bool to_other_am);
extern void hypercore_alter_access_method_finish(Oid relid, bool to_other_am);
extern Datum hypercore_handler(PG_FUNCTION_ARGS);
extern void hypercore_xact_event(XactEvent event, void *arg);
extern void hypercore_subxact_event(SubXactEvent event, SubTransactionId mySubid,
									SubTransactionId parentSubid, void *arg);
extern bool hypercore_set_truncate_compressed(bool onoff);
extern void hypercore_scan_set_skip_compressed(TableScanDesc scan, bool skip);
extern void hypercore_skip_compressed_data_for_relation(Oid relid);
extern void hypercore_skip_compressed_in_scans(PlanState *planstate, List *scans);
extern void hypercore_estimate_tuple_counts(Relation rel, double *compressed_tuples,
											double *noncompressed_tuples);
extern int hypercore_decompress_update_segment(Relation relation, const ItemPointer ctid,
											   TupleTableSlot *slot, Snapshot snapshot,
											   ItemPointer new_ctid);

typedef struct ColumnCompressionSettings
{
	/* Attribute name in the non-compressed relation */
	NameData attname;
	/* Attribute number in non-compressed relation */
	AttrNumber attnum;
	/* Attribute number in the compressed relation */
	AttrNumber cattnum;
	/* For orderby columns, these are the attribute numbers of the the min/max
	 * metadata columns. */
	AttrNumber cattnum_min;
	AttrNumber cattnum_max;
	/* Attribute number of the bloom filter metadata column, if any */
	AttrNumber cattnum_bloom;
	/* Attribute type */
	Oid typid;
	bool is_orderby;
	/* Position of an orderby column in the orderby list, starting from 1 */
	int16 orderby_pos;
	/* An orderby column is sorted in descending order */
	bool orderby_desc;
	bool is_segmentby;
	bool is_dropped;
} ColumnCompressionSettings;

/*
 * Compression info cache struct for access method.
 *
 * This struct is cached in a relcache entry's rd_amcache pointer and needs to
 * have a structure that can be palloc'ed in a single memory chunk.
 */
typedef struct HypercoreInfo
{
	Oid compressed_relid; /* Relid of compressed relation */
	int num_columns;
	AttrNumber count_cattno; /* Attribute number of count column in
							  * compressed rel */
	bool hs_has_metapage;	 /* A hyperstripe relation has its metapage */
	/* Per-column information follows. */
	ColumnCompressionSettings columns[FLEXIBLE_ARRAY_MEMBER];
} HypercoreInfo;

extern const TableAmRoutine *hyperstripe_routine(void);

#define REL_IS_HYPERCORE(rel) ((rel)->rd_tableam == hypercore_routine())
#define REL_IS_HYPERSTRIPE(rel) ((rel)->rd_tableam == hyperstripe_routine())
/* A relation that stores compressed segments read through arrow slots */
#define REL_IS_COLUMNAR_TAM(rel) (REL_IS_HYPERCORE(rel) || REL_IS_HYPERSTRIPE(rel))

struct CompressionSettings;

extern HypercoreInfo *RelationGetHypercoreInfo(Relation rel);
extern HypercoreInfo *hypercore_info_build(Relation rel, const struct CompressionSettings *settings,
										   TupleDesc compressed_desc);
extern HypercoreInfo *hyperstripe_build_info(Relation rel);
extern Datum hyperstripe_handler(PG_FUNCTION_ARGS);
extern void hyperstripe_alter_access_method_begin(Oid relid, bool to_other_am);
extern void hyperstripe_alter_access_method_finish(Oid relid, bool to_other_am);
extern struct CompressionSettings *hyperstripe_compression_settings(Relation rel);
extern void hyperstripe_estimate_tuple_counts(Relation rel, double *compressed_tuples,
											  double *noncompressed_tuples);

struct ArrowColumnCache;
extern struct ArrowColumnCache *hypercore_index_fetch_get_arrow_cache(IndexFetchTableData *scan);
extern struct ArrowColumnCache *hyperstripe_index_fetch_get_arrow_cache(IndexFetchTableData *scan);

static inline bool
hypercore_column_has_minmax(const ColumnCompressionSettings *column)
{
	if (AttributeNumberIsValid(column->cattnum_min))
	{
		/* Both min and max should always be set together */
		Assert(AttributeNumberIsValid(column->cattnum_max));
		return true;
	}

	return false;
}

static inline bool
hypercore_column_has_bloom(const ColumnCompressionSettings *column)
{
	return AttributeNumberIsValid(column->cattnum_bloom);
}
