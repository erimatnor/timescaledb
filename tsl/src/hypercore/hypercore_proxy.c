/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/amapi.h>
#include <access/genam.h>
#include <access/generic_xlog.h>
#include <access/multixact.h>
#include <access/relation.h>
#include <access/reloptions.h>
#include <catalog/pg_class.h>
#include <commands/vacuum.h>
#include <math.h>
#include <nodes/makefuncs.h>
#include <postgres_ext.h>
#include <storage/buf.h>
#include <storage/bufmgr.h>
#include <storage/itemptr.h>
#include <storage/lockdefs.h>
#include <utils/regproc.h>

#include <compat/compat.h>
#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_proxy.h"
#include "ts_catalog/compression_settings.h"
#include <chunk.h>

/**
 * Hypercore proxy index AM (hypercore_proxy).
 *
 * The hypercore_proxy index AM doesn't provide any indexing functionality itself. It
 * is only used to "proxy" vacuum calls between a hypercore's internal
 * compressed relation (holding compressed data) and the indexes defined on
 * the user-visible hypercore relation (holding non-compressed data).
 *
 * A hypercore consists of two relations internally: the user-visible
 * "hypercore" relation and the internal compressed relation and indexes on a
 * hypercore encompass data from both these relations. This creates a
 * complication when vacuuming a relation because only he indexes defined on
 * the relation are vacuumed. Therefore, a vacuum on a hypercore's
 * non-compressed relation will vacuum pointers to non-compressed tuples from
 * the indexes, but not pointers to compressed tuples. A vacuum on the
 * compressed relation, on the other hand, will not vacuum anything from the
 * hypercore indexes because they are defined on the non-compressed relation
 * and only indexes defined directly on the internal compressed relation will
 * be vacuumed.
 *
 * The hypercore_proxy index fixes this issue by relaying vacuum (bulkdelete calls)
 * from the compressed relation to all indexes defined on the non-compressed
 * relation. There needs to be only one hypercore_proxy index defined on a compressed
 * relation to vacuum all indexes.
 *
 * The hypercore_proxy index needs to be defined on at least one column on the
 * compressed relation (it does not really matter which one). By default it
 * uses the "count" column of the compressed relation and when a set of
 * compressed tuples are vacuumed, its bulkdelete callback is called with
 * those tuples. The callback relays that call to the hypercore indexes and
 * also decodes TIDs from the indexes to match the TIDs in the compressed
 * relation.
 */

/*
 * Given the internal compressed relid, lookup the corresponding hypercore
 * relid.
 *
 * The mapping is kept in the compression settings, so there is no need to
 * consult the chunk metadata.
 */
static Oid
get_hypercore_relid(Oid compress_relid)
{
	return ts_relation_get_uncompressed_relid(compress_relid);
}

static IndexBuildResult *
hypercore_proxy_build(Relation rel, Relation index, struct IndexInfo *indexInfo)
{
	IndexBuildResult *result = palloc0(sizeof(IndexBuildResult));
	result->heap_tuples = 0;
	result->index_tuples = 0;
	return result;
}

/*
 * HSProxy doesn't store any data, so buildempty() is a dummy.
 */
static void
hypercore_proxy_buildempty(Relation index)
{
}

typedef struct HSProxyCallbackState
{
	void *orig_state;
	IndexBulkDeleteCallback orig_callback;
	ItemPointerData last_decoded_tid;
	bool last_delete_result;
} HSProxyCallbackState;

/*
 * IndexBulkDeleteCallback for determining if a hypercore index entry (TID)
 * can be deleted.
 *
 * The state pointer contains to original callback and state.
 */
static bool
hypercore_proxy_can_delete_tid(ItemPointer tid, void *state)
{
	HSProxyCallbackState *delstate = state;
	ItemPointerData decoded_tid;

	/* If this TID is not pointing to the compressed relation, there is
	 * nothing to do */
	if (!is_compressed_tid(tid))
	{
		return false;
	}

	/* Decode the TID into the original compressed relation TID */
	hypercore_tid_decode(&decoded_tid, tid);

	/* Check if this is the same TID as in the last call. This is a simple
	 * optimization for when we are just traversing "compressed" TIDs that all
	 * point into the same compressed tuple. */
	if (ItemPointerIsValid(&delstate->last_decoded_tid) &&
		ItemPointerEquals(&delstate->last_decoded_tid, &decoded_tid))
	{
		return delstate->last_delete_result;
	}

	/* Ask the original callback whether the (decoded) TID can be deleted */
	ItemPointerCopy(&decoded_tid, &delstate->last_decoded_tid);
	delstate->last_delete_result = delstate->orig_callback(&decoded_tid, delstate->orig_state);

	return delstate->last_delete_result;
}

static IndexBulkDeleteResult *
bulkdelete_one_index(Relation hsrel, Relation indexrel, IndexBulkDeleteResult *istat,
					 BufferAccessStrategy strategy, HSProxyCallbackState *delstate)
{
	IndexVacuumInfo ivinfo;

	ItemPointerSetInvalid(&delstate->last_decoded_tid);

	ivinfo.index = indexrel;
#if PG16_GE
	ivinfo.heaprel = hsrel;
#endif
	ivinfo.analyze_only = false;
	ivinfo.report_progress = false;
	ivinfo.estimated_count = true;
	ivinfo.message_level = DEBUG2;
	ivinfo.num_heap_tuples = hsrel->rd_rel->reltuples;
	ivinfo.strategy = strategy;

	IndexBulkDeleteResult *result =
		index_bulk_delete(&ivinfo, istat, hypercore_proxy_can_delete_tid, delstate);

	return result;
}

typedef struct HSProxyVacuumState
{
	IndexBulkDeleteResult stats; /* Must be first. Aggregate stats */
	int nindexes;
	/* Stats for each (sub-)index */
	IndexBulkDeleteResult indstats[FLEXIBLE_ARRAY_MEMBER];
} HSProxyVacuumState;

#define HSPROXY_VACUUM_STATE_SIZE(nindexes)                                                        \
	(sizeof(HSProxyVacuumState) + (sizeof(IndexBulkDeleteResult) * (nindexes)))

/*
 * Bulkdelete. Called by vacuum on the compressed relation.
 *
 * An index AM typically goes through the whole index in this function,
 * calling the IndexBulkDeleteCallback function for every TID in the index to
 * ask whether it should be removed or not.
 *
 * In the hypercore_proxy case, this call is simply relayed to all indexes on the
 * user-visible hypercore relation, calling our own callback instead.
 */
static IndexBulkDeleteResult *
hypercore_proxy_bulkdelete(IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
						   IndexBulkDeleteCallback callback, void *callback_state)
{
	Oid hypercore_relid = get_hypercore_relid(info->index->rd_index->indrelid);
	Relation hsrel = table_open(hypercore_relid, ShareUpdateExclusiveLock);
	HSProxyCallbackState delstate = {
		.orig_callback = callback,
		.orig_state = callback_state,
	};
	Relation *indrels;
	int nindexes = 0;
	HSProxyVacuumState *vacstate = (HSProxyVacuumState *) stats;

	vac_open_indexes(hsrel, RowExclusiveLock, &nindexes, &indrels);

	/*
	 * If first time called, allocate state. Note that we overload the stats
	 * pointer to keep individual IndexBulkDeleteResults for each proxied
	 * index. This same state later gets passed to the vacuum_cleanup callback
	 * where stats for each index can be reported individually. The PG vacuum
	 * code takes care of freeing the allocated memory later.
	 */
	if (vacstate == NULL)
	{
		vacstate = palloc0(HSPROXY_VACUUM_STATE_SIZE(nindexes));
		vacstate->nindexes = nindexes;
	}

	for (int i = 0; i < nindexes; i++)
	{
		/* There should never be any hypercore_proxy indexes that we proxy */
		Assert(indrels[i]->rd_indam->ambuildempty != hypercore_proxy_buildempty);
		bulkdelete_one_index(hsrel, indrels[i], &vacstate->indstats[i], info->strategy, &delstate);
	}

	vac_close_indexes(nindexes, indrels, NoLock);
	table_close(hsrel, NoLock);

	return &vacstate->stats;
}

static IndexBulkDeleteResult *
vacuumcleanup_one_index(Relation hsrel, Relation indexrel, IndexBulkDeleteResult *istat,
						bool analyze_only, BufferAccessStrategy strategy)
{
	IndexVacuumInfo ivinfo;

	ivinfo.index = indexrel;
#if PG16_GE
	ivinfo.heaprel = hsrel;
#endif
	ivinfo.analyze_only = analyze_only;
	ivinfo.report_progress = false;
	ivinfo.estimated_count = true;
	ivinfo.message_level = DEBUG2;
	ivinfo.num_heap_tuples = hsrel->rd_rel->reltuples;
	ivinfo.strategy = strategy;

	IndexBulkDeleteResult *result = index_vacuum_cleanup(&ivinfo, istat);

	if (result != NULL && !result->estimated_count)
	{
		/*
		 * Update vacuum stats for the index. This includes only stats for the
		 * compressed relation, so not sure how useful that stats would be.
		 */
		vac_update_relstats(indexrel,
							result->num_pages,
							result->num_index_tuples,
							0,
#if PG18_GE
							0,
#endif
							false,
							InvalidTransactionId,
							InvalidMultiXactId,
							NULL,
							NULL,
							false);
	}

	return result;
}

/*
 * post-VACUUM cleanup
 *
 * This function is sometimes called without bulkdelete having been called
 * first. Therefore, we cannot always assume that vacstate has been created.
 */
static IndexBulkDeleteResult *
hypercore_proxy_vacuumcleanup(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{
	Oid hypercore_relid = get_hypercore_relid(info->index->rd_index->indrelid);
	Relation hsrel = table_open(hypercore_relid, ShareUpdateExclusiveLock);
	HSProxyVacuumState *vacstate = (HSProxyVacuumState *) stats;
	Relation *indrels;
	int nindexes = 0;

	vac_open_indexes(hsrel, RowExclusiveLock, &nindexes, &indrels);

	/*
	 * In some cases, bulkdelete hasn't run, so need to allocate vacuum
	 * state. (See bulkdelete above for more information.)
	 */
	if (vacstate == NULL)
	{
		vacstate = palloc0(HSPROXY_VACUUM_STATE_SIZE(nindexes));
		vacstate->nindexes = nindexes;
	}

	for (int i = 0; i < nindexes; i++)
	{
		/* There should never be any hypercore_proxy indexes that we proxy */
		Assert(indrels[i]->rd_indam->ambuildempty != hypercore_proxy_buildempty);
		IndexBulkDeleteResult *result = vacuumcleanup_one_index(hsrel,
																indrels[i],
																&vacstate->indstats[i],
																info->analyze_only,
																info->strategy);

		/* Accumulate total stats for all indexes combined and return as the
		 * resulting stats. */
		vacstate->stats.pages_deleted += result->pages_deleted;
		vacstate->stats.tuples_removed += result->tuples_removed;
		vacstate->stats.pages_newly_deleted += result->pages_newly_deleted;
	}

	vac_close_indexes(nindexes, indrels, NoLock);
	table_close(hsrel, NoLock);

	return stats;
}

/*
 * Estimate cost of an indexscan.
 *
 * The proxy index should never be used for any queries, so it is important to
 * make the cost so high that the index is effectively never used in a query.
 */
static void
hypercore_proxy_costestimate(struct PlannerInfo *root, struct IndexPath *path, double loop_count,
							 Cost *indexStartupCost, Cost *indexTotalCost,
							 Selectivity *indexSelectivity, double *indexCorrelation,
							 double *indexPages)
{
	*indexTotalCost = *indexStartupCost = *indexCorrelation = INFINITY;
	*indexSelectivity = 1;
	*indexPages = UINT32_MAX;
}

/* parse index reloptions */
static bytea *
hypercore_proxy_options(Datum reloptions, bool validate)
{
	return NULL;
}

static bool
hypercore_proxy_validate(Oid opclassoid)
{
	/* Not really using opclass, so simply return true */
	return true;
}

/*
 * Index insert.
 *
 * Currently needed as a dummy. Could be used to insert into all indexes on
 * the hypercore rel when inserting data into the compressed rel during,
 * e.g., recompression.
 */
static bool
hypercore_proxy_insert(Relation indexRelation, Datum *values, bool *isnull, ItemPointer heap_tid,
					   Relation heapRelation, IndexUniqueCheck checkUnique, bool indexUnchanged,
					   struct IndexInfo *indexInfo)
{
	return true;
}

/*
 * The proxy index has no data, so it cannot be scanned. PostgreSQL 19 requires
 * the scan callbacks to be present, so provide stubs. The planner never picks
 * the index for a scan since it has neither amgettuple nor amgetbitmap.
 */
static IndexScanDesc
hypercore_proxy_beginscan(Relation indexRelation, int nkeys, int norderbys)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("cannot scan index \"%s\"", RelationGetRelationName(indexRelation)),
			 errdetail("Indexes using the hypercore_proxy access method cannot be scanned.")));
	pg_unreachable();
}

static void
hypercore_proxy_rescan(IndexScanDesc scan, ScanKey keys, int nkeys, ScanKey orderbys, int norderbys)
{
}

static void
hypercore_proxy_endscan(IndexScanDesc scan)
{
}

Datum
hypercore_proxy_handler(PG_FUNCTION_ARGS)
{
	IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

	amroutine->amstrategies = 0;
	amroutine->amsupport = 1;
	amroutine->amoptsprocnum = 0;
	amroutine->amcanorder = false;
	amroutine->amcanorderbyop = false;
	amroutine->amcanbackward = false;
	amroutine->amcanunique = false;
	amroutine->amcanmulticol = false;
	amroutine->amoptionalkey = false;
	amroutine->amsearcharray = false;
	amroutine->amsearchnulls = false;
	amroutine->amstorage = false;
	amroutine->amclusterable = false;
	amroutine->ampredlocks = false;
	amroutine->amcanparallel = false;
	amroutine->amcaninclude = false;
	amroutine->amusemaintenanceworkmem = false;
#if PG16_GE
	amroutine->amsummarizing = false;
#endif
	amroutine->amparallelvacuumoptions = 0;
	amroutine->amkeytype = InvalidOid;

	/* Callbacks */
	amroutine->ambuild = hypercore_proxy_build;
	amroutine->ambuildempty = hypercore_proxy_buildempty;
	amroutine->ambulkdelete = hypercore_proxy_bulkdelete;
	amroutine->amvacuumcleanup = hypercore_proxy_vacuumcleanup;
	amroutine->amcostestimate = hypercore_proxy_costestimate;
	amroutine->amoptions = hypercore_proxy_options;

	/* Optional callbacks */
	amroutine->aminsert = hypercore_proxy_insert;
	amroutine->amcanreturn = NULL;
	amroutine->amproperty = NULL;
	amroutine->ambuildphasename = NULL;
	amroutine->amvalidate = hypercore_proxy_validate;
	amroutine->amadjustmembers = NULL;
	amroutine->ambeginscan = hypercore_proxy_beginscan;
	amroutine->amrescan = hypercore_proxy_rescan;
	amroutine->amgettuple = NULL;
	amroutine->amgetbitmap = NULL;
	amroutine->amendscan = hypercore_proxy_endscan;
	amroutine->ammarkpos = NULL;
	amroutine->amrestrpos = NULL;
	amroutine->amestimateparallelscan = NULL;
	amroutine->aminitparallelscan = NULL;
	amroutine->amparallelrescan = NULL;

	PG_RETURN_POINTER(amroutine);
}
