/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#include <postgres.h>
#include <access/amapi.h>
#include <fmgr.h>
#include <utils/lsyscache.h>
#include <utils/timestamp.h>

#include "bgw/job.h"
#include "cross_module_fn.h"
#include "export.h"
#include "guc.h"
#include "license_guc.h"
#include <catalog/pg_am.h>

#define CROSSMODULE_WRAPPER(func)                                                                  \
	TS_FUNCTION_INFO_V1(ts_##func);                                                                \
	Datum ts_##func(PG_FUNCTION_ARGS) { PG_RETURN_DATUM(ts_cm_functions->func(fcinfo)); }

/* bgw policy functions */
CROSSMODULE_WRAPPER(policy_compression_add);
CROSSMODULE_WRAPPER(policy_compression_remove);
CROSSMODULE_WRAPPER(policy_recompression_proc);
CROSSMODULE_WRAPPER(policy_compression_check);
CROSSMODULE_WRAPPER(policy_refresh_cagg_add);
CROSSMODULE_WRAPPER(policy_refresh_cagg_proc);
CROSSMODULE_WRAPPER(policy_refresh_cagg_check);
CROSSMODULE_WRAPPER(policy_refresh_cagg_remove);
CROSSMODULE_WRAPPER(policy_reorder_add);
CROSSMODULE_WRAPPER(policy_reorder_proc);
CROSSMODULE_WRAPPER(policy_reorder_check);
CROSSMODULE_WRAPPER(policy_reorder_remove);
CROSSMODULE_WRAPPER(policy_compaction_add);
CROSSMODULE_WRAPPER(policy_compaction_check);
CROSSMODULE_WRAPPER(policy_compaction_remove);
CROSSMODULE_WRAPPER(policy_retention_add);
CROSSMODULE_WRAPPER(policy_retention_proc);
CROSSMODULE_WRAPPER(policy_retention_check);
CROSSMODULE_WRAPPER(policy_retention_remove);

CROSSMODULE_WRAPPER(job_add);
CROSSMODULE_WRAPPER(job_delete);
CROSSMODULE_WRAPPER(job_run);
CROSSMODULE_WRAPPER(job_alter);
CROSSMODULE_WRAPPER(job_alter_set_hypertable_id);

CROSSMODULE_WRAPPER(reorder_chunk);
CROSSMODULE_WRAPPER(move_chunk);

CROSSMODULE_WRAPPER(policies_add);
CROSSMODULE_WRAPPER(policies_remove);
CROSSMODULE_WRAPPER(policies_remove_all);
CROSSMODULE_WRAPPER(policies_alter);
CROSSMODULE_WRAPPER(policies_show);

/* compression functions */
CROSSMODULE_WRAPPER(compressed_data_decompress_forward);
CROSSMODULE_WRAPPER(compressed_data_decompress_reverse);
CROSSMODULE_WRAPPER(compressed_data_column_size);
CROSSMODULE_WRAPPER(compressed_data_to_array);
CROSSMODULE_WRAPPER(decompress_batch);
CROSSMODULE_WRAPPER(compressed_data_send);
CROSSMODULE_WRAPPER(compressed_data_recv);
CROSSMODULE_WRAPPER(compressed_data_in);
CROSSMODULE_WRAPPER(compressed_data_out);
CROSSMODULE_WRAPPER(compressed_data_info);
CROSSMODULE_WRAPPER(compressed_data_has_nulls);
CROSSMODULE_WRAPPER(deltadelta_compressor_append);
CROSSMODULE_WRAPPER(deltadelta_compressor_finish);
CROSSMODULE_WRAPPER(aic_compressor_append);
CROSSMODULE_WRAPPER(aic_compressor_finish);
CROSSMODULE_WRAPPER(gorilla_compressor_append);
CROSSMODULE_WRAPPER(gorilla_compressor_finish);
CROSSMODULE_WRAPPER(dictionary_compressor_append);
CROSSMODULE_WRAPPER(dictionary_compressor_finish);
CROSSMODULE_WRAPPER(array_compressor_append);
CROSSMODULE_WRAPPER(array_compressor_finish);
CROSSMODULE_WRAPPER(bool_compressor_append);
CROSSMODULE_WRAPPER(bool_compressor_finish);
CROSSMODULE_WRAPPER(uuid_compressor_append);
CROSSMODULE_WRAPPER(uuid_compressor_finish);
CROSSMODULE_WRAPPER(create_compressed_chunk);
CROSSMODULE_WRAPPER(compress_chunk);
CROSSMODULE_WRAPPER(decompress_chunk);
CROSSMODULE_WRAPPER(rebuild_columnstore);
CROSSMODULE_WRAPPER(rebuild_sparse_index);
CROSSMODULE_WRAPPER(move_to_columnstore);
CROSSMODULE_WRAPPER(bloom1_contains_any);
CROSSMODULE_WRAPPER(bloom1_contains_any_hashes);
CROSSMODULE_WRAPPER(bloom1_hash);

/* continuous aggregate */
CROSSMODULE_WRAPPER(continuous_agg_refresh);
CROSSMODULE_WRAPPER(continuous_agg_validate_query);
CROSSMODULE_WRAPPER(continuous_agg_get_bucket_function);
CROSSMODULE_WRAPPER(continuous_agg_get_bucket_function_info);
CROSSMODULE_WRAPPER(continuous_agg_get_grouping_columns);

CROSSMODULE_WRAPPER(chunk_freeze_chunk);
CROSSMODULE_WRAPPER(chunk_unfreeze_chunk);

CROSSMODULE_WRAPPER(recompress_chunk_segmentwise);
CROSSMODULE_WRAPPER(compact_chunk);
CROSSMODULE_WRAPPER(get_compressed_chunk_index_for_recompression);
CROSSMODULE_WRAPPER(hypercore_handler);
CROSSMODULE_WRAPPER(hyperstripe_handler);
CROSSMODULE_WRAPPER(hypercore_proxy_handler);
CROSSMODULE_WRAPPER(zonemap_handler);
CROSSMODULE_WRAPPER(sbtree_handler);
CROSSMODULE_WRAPPER(is_compressed_tid);
CROSSMODULE_WRAPPER(merge_chunks);
CROSSMODULE_WRAPPER(compress_hypercore_chunk);
CROSSMODULE_WRAPPER(split_chunk);

CROSSMODULE_WRAPPER(detach_chunk);
CROSSMODULE_WRAPPER(attach_chunk);

CROSSMODULE_WRAPPER(estimate_compressed_batch_size);

CROSSMODULE_WRAPPER(hypertable_get_tenant_tracking_info);
CROSSMODULE_WRAPPER(tenant_tracking_map);

/*
 * casting a function pointer to a pointer of another type is undefined
 * behavior, so we need one of these for every function type we have
 */

static void
error_no_default_fn_community(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("functionality not supported under the current \"%s\" license. Learn more at "
					"https://tsdb.co/pdbir1r3",
					ts_guc_license),
			 errhint("To access all features and the best time-series experience, try out "
					 "Timescale Cloud.")));
}

static bool
error_no_default_fn_bool_void_community(void)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static bool
job_execute_default_fn(BgwJob *job)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
tsl_postprocess_plan_stub(PlannedStmt *stmt)
{
}

static bool
process_compress_table_default(Hypertable *ht, WithClauseResult *with_clause_options)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
process_granular_refresh_options_default(Hypertable *ht, WithClauseResult *with_clause_options)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
columnstore_setup_default(Hypertable *ht, WithClauseResult *with_clause_options)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static Datum
error_no_default_fn_pg_community(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("function \"%s\" is not supported under the current \"%s\" license",
					fcinfo->flinfo ? get_func_name(fcinfo->flinfo->fn_oid) : "unknown",
					ts_guc_license),
			 errhint("Upgrade your license to 'timescale' to use this free community feature.")));

	pg_unreachable();
}

static void
error_no_default_fn_chunk_insert_state_community(ChunkInsertState *cis, TupleTableSlot *slot)
{
	error_no_default_fn_community();
	pg_unreachable();
}

/*
 * TSL library is not loaded by the replication worker for some reason,
 * so a call to `compressed_data_in` and `compressed_data_out` functions would
 * produce a misleading error saying that your license is "timescale" and you
 * should upgrade to "timescale" license, even if you have already upgraded.
 *
 * As a workaround, we try to load the TSL module it in this function.
 * It will still error out in the "apache" version
 */

static Datum
process_compressed_data_in(PG_FUNCTION_ARGS)
{
	ts_license_enable_module_loading();

	if (ts_cm_functions->compressed_data_in != process_compressed_data_in)
	{
		return ts_cm_functions->compressed_data_in(fcinfo);
	}

	error_no_default_fn_pg_community(fcinfo);
	pg_unreachable();
}

static Datum
process_compressed_data_out(PG_FUNCTION_ARGS)
{
	ts_license_enable_module_loading();

	if (ts_cm_functions->compressed_data_out != process_compressed_data_out)
	{
		return ts_cm_functions->compressed_data_out(fcinfo);
	}

	error_no_default_fn_pg_community(fcinfo);
	pg_unreachable();
}

static bytea *
error_hypercore_proxy_index_options(Datum reloptions, bool validate)
{
	error_no_default_fn_community();
	return NULL;
}

/*
 * Stub index AM callbacks for the community fallback handlers below. They
 * error out if the index AM is ever used. PostgreSQL 19 asserts that the
 * required callbacks are present when the handler is called.
 */
static IndexBuildResult *
stub_index_ambuild(Relation heapRelation, Relation indexRelation, struct IndexInfo *indexInfo)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
stub_index_ambuildempty(Relation indexRelation)
{
	error_no_default_fn_community();
}

static bool
stub_index_aminsert(Relation indexRelation, Datum *values, bool *isnull, ItemPointer heap_tid,
					Relation heapRelation, IndexUniqueCheck checkUnique, bool indexUnchanged,
					struct IndexInfo *indexInfo)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static IndexBulkDeleteResult *
stub_index_ambulkdelete(IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
						IndexBulkDeleteCallback callback, void *callback_state)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static IndexBulkDeleteResult *
stub_index_amvacuumcleanup(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
stub_index_amcostestimate(struct PlannerInfo *root, struct IndexPath *path, double loop_count,
						  Cost *indexStartupCost, Cost *indexTotalCost,
						  Selectivity *indexSelectivity, double *indexCorrelation,
						  double *indexPages)
{
	error_no_default_fn_community();
}

static bool
stub_index_amvalidate(Oid opclassoid)
{
	return true;
}

static IndexScanDesc
stub_index_ambeginscan(Relation indexRelation, int nkeys, int norderbys)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
stub_index_amrescan(IndexScanDesc scan, ScanKey keys, int nkeys, ScanKey orderbys, int norderbys)
{
	error_no_default_fn_community();
}

static void
stub_index_amendscan(IndexScanDesc scan)
{
}

static IndexAmRoutine *
make_stub_index_am_routine(void)
{
	IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

	amroutine->amstrategies = 0;
	amroutine->amsupport = 1;
	amroutine->amoptsprocnum = 0;
	amroutine->amkeytype = InvalidOid;
	amroutine->ambuild = stub_index_ambuild;
	amroutine->ambuildempty = stub_index_ambuildempty;
	amroutine->aminsert = stub_index_aminsert;
	amroutine->ambulkdelete = stub_index_ambulkdelete;
	amroutine->amvacuumcleanup = stub_index_amvacuumcleanup;
	amroutine->amcostestimate = stub_index_amcostestimate;
	amroutine->amoptions = error_hypercore_proxy_index_options;
	amroutine->amvalidate = stub_index_amvalidate;
	amroutine->ambeginscan = stub_index_ambeginscan;
	amroutine->amrescan = stub_index_amrescan;
	amroutine->amendscan = stub_index_amendscan;

	return amroutine;
}

/*
 * An index AM always needs to return a IndexAmRoutine because the handler
 * function is invoked when the default opclass for a type is defined in
 * pg_opclass, so we cannot simply error out. Instead, we return a stub
 * IndexAmRoutine and error out later when trying to use the AM, e.g., when
 * parsing index options instead.
 */
static Datum
process_hypercore_proxy_handler(PG_FUNCTION_ARGS)
{
	/*
	 * The handler can be called in contexts where the TSL module cannot be
	 * loaded, e.g., by get_op_index_interpretation() in a parallel worker,
	 * where the license GUC cannot be set. With the Apache license, the TSL
	 * module is never loaded, so return the stub directly.
	 */
	if (!ts_license_is_apache())
	{
		ts_license_enable_module_loading();
	}

	if (ts_cm_functions->hypercore_proxy_handler != process_hypercore_proxy_handler)
	{
		return ts_cm_functions->hypercore_proxy_handler(fcinfo);
	}

	PG_RETURN_POINTER(make_stub_index_am_routine());
}

/*
 * Ensure that the TSL library is loaded before trying to use the handler.
 *
 * As for the functions above, the TSL library might not be loaded when this
 * function is called, so we try to load this function, but fall back on the
 * Apache error message if not possible.
 */
static Datum
process_hyperstripe_handler(PG_FUNCTION_ARGS)
{
	/* See process_hypercore_proxy_handler() */
	if (!ts_license_is_apache())
	{
		ts_license_enable_module_loading();
	}

	if (ts_cm_functions->hyperstripe_handler != process_hyperstripe_handler)
	{
		return ts_cm_functions->hyperstripe_handler(fcinfo);
	}

	error_no_default_fn_pg_community(fcinfo);
	pg_unreachable();
}

static Datum
process_hypercore_handler(PG_FUNCTION_ARGS)
{
	/* See process_hypercore_proxy_handler() */
	if (!ts_license_is_apache())
	{
		ts_license_enable_module_loading();
	}

	if (ts_cm_functions->hypercore_handler != process_hypercore_handler)
	{
		return ts_cm_functions->hypercore_handler(fcinfo);
	}

	error_no_default_fn_pg_community(fcinfo);
	pg_unreachable();
}

static Datum
process_sbtree_handler(PG_FUNCTION_ARGS)
{
	/* See process_hypercore_proxy_handler() */
	if (!ts_license_is_apache())
	{
		ts_license_enable_module_loading();
	}

	if (ts_cm_functions->sbtree_handler != process_sbtree_handler)
	{
		return ts_cm_functions->sbtree_handler(fcinfo);
	}

	/*
	 * The community fallback: a minimal sparse-btree handler. Cannot call
	 * GetIndexAmRoutine(BTREE_AM_OID) here, because the handler is invoked
	 * when pg_am rows are inserted during extension creation, before the
	 * catalog is fully consistent.
	 */
	IndexAmRoutine *amroutine = make_stub_index_am_routine();

	amroutine->amcanorder = true;
	amroutine->amcanmulticol = true;
	amroutine->amoptionalkey = true;
	amroutine->amsearcharray = true;
	amroutine->amsearchnulls = true;
	amroutine->amstorage = true;
	amroutine->ampredlocks = true;
	amroutine->amgetbitmap = NULL;
	amroutine->amproperty = NULL;

	PG_RETURN_POINTER(amroutine);
}

static Datum
process_zonemap_handler(PG_FUNCTION_ARGS)
{
	/* See process_hypercore_proxy_handler() */
	if (!ts_license_is_apache())
	{
		ts_license_enable_module_loading();
	}

	if (ts_cm_functions->zonemap_handler != process_zonemap_handler)
	{
		return ts_cm_functions->zonemap_handler(fcinfo);
	}

	PG_RETURN_POINTER(make_stub_index_am_routine());
}

static DDLResult
process_cagg_viewstmt_default(Node *stmt, const char *query_string, void *pstmt,
							  WithClauseResult *with_clause_options)
{
	return error_no_default_fn_bool_void_community();
}

static void
continuous_agg_update_options_default(ContinuousAgg *cagg, WithClauseResult *with_clause_options)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
continuous_agg_add_column_default(ContinuousAgg *cagg, AlterTableStmt *stmt)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
continuous_agg_invalidate_raw_ht_all_default(const Hypertable *raw_ht, int64 start, int64 end)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
continuous_agg_invalidate_mat_ht_all_default(const Hypertable *raw_ht, const Hypertable *mat_ht,
											 int64 start, int64 end)
{
	error_no_default_fn_community();
	pg_unreachable();
}

static void
continuous_agg_dml_invalidate_default(int32 hypertable_id, Relation chunk_rel,
									  HeapTuple chunk_tuple, HeapTuple chunk_newtuple, bool update)
{
	error_no_default_fn_community();
	pg_unreachable();
}

TS_FUNCTION_INFO_V1(ts_tsl_loaded);

PGDLLEXPORT Datum
ts_tsl_loaded(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(ts_cm_functions != &ts_cm_functions_default);
}

static void
preprocess_query_tsl_default_fn_community(Query *parse, int *cursor_opts)
{
	/* No op in community licensed code */
}

static void
tenant_tracker_cache_invalidate_default(Oid relid)
{
	/* No op in community licensed code */
}

static void
tenant_tracker_remove_at_commit_default(int32 hypertable_id, Oid main_table_relid)
{
	/* No op in community licensed code: nothing is tracked without TSL. */
}

static PGFunction
bloom1_get_hash_function_default(Oid type, FmgrInfo **finfo)
{
	error_no_default_fn_community();
	pg_unreachable();
}

/*
 * Define cross-module functions' default values:
 * If the submodule isn't activated, using one of the cm functions will throw an
 * exception.
 */
TSDLLEXPORT CrossModuleFunctions ts_cm_functions_default = {
	.create_upper_paths_hook = NULL,
	.set_rel_pathlist_dml = NULL,
	.set_rel_pathlist_query = NULL,
	.process_explain_def = NULL,
	.ddl_command_start = NULL,
	.ddl_command_end = NULL,
	.attr_capture_planstate = NULL,
	.hypercore_skip_compressed_in_scans = NULL,
	.hyperstripe_compression_settings = NULL,
	.index_is_per_segment = NULL,
	.tid_segment_row = NULL,
	.segment_index_insert = NULL,
	.process_altertable_cmd = NULL,
	.process_rename_cmd = NULL,

	/* gapfill */
	.gapfill_marker = error_no_default_fn_pg_community,
	.gapfill_int16_time_bucket = error_no_default_fn_pg_community,
	.gapfill_int32_time_bucket = error_no_default_fn_pg_community,
	.gapfill_int64_time_bucket = error_no_default_fn_pg_community,
	.gapfill_date_time_bucket = error_no_default_fn_pg_community,
	.gapfill_timestamp_time_bucket = error_no_default_fn_pg_community,
	.gapfill_timestamptz_time_bucket = error_no_default_fn_pg_community,
	.gapfill_timestamptz_timezone_time_bucket = error_no_default_fn_pg_community,

	/* bgw policies */
	.policy_compression_add = error_no_default_fn_pg_community,
	.policy_compression_remove = error_no_default_fn_pg_community,
	.policy_recompression_proc = error_no_default_fn_pg_community,
	.policy_compression_check = error_no_default_fn_pg_community,
	.policy_refresh_cagg_add = error_no_default_fn_pg_community,
	.policy_refresh_cagg_proc = error_no_default_fn_pg_community,
	.policy_refresh_cagg_check = error_no_default_fn_pg_community,
	.policy_refresh_cagg_remove = error_no_default_fn_pg_community,
	.policy_reorder_add = error_no_default_fn_pg_community,
	.policy_reorder_proc = error_no_default_fn_pg_community,
	.policy_reorder_check = error_no_default_fn_pg_community,
	.policy_reorder_remove = error_no_default_fn_pg_community,
	.policy_compaction_add = error_no_default_fn_pg_community,
	.policy_compaction_check = error_no_default_fn_pg_community,
	.policy_compaction_remove = error_no_default_fn_pg_community,
	.policy_retention_add = error_no_default_fn_pg_community,
	.policy_retention_proc = error_no_default_fn_pg_community,
	.policy_retention_check = error_no_default_fn_pg_community,
	.policy_retention_remove = error_no_default_fn_pg_community,

	.job_add = error_no_default_fn_pg_community,
	.job_alter = error_no_default_fn_pg_community,
	.job_alter_set_hypertable_id = error_no_default_fn_pg_community,
	.job_delete = error_no_default_fn_pg_community,
	.job_run = error_no_default_fn_pg_community,
	.job_execute = job_execute_default_fn,

	.reorder_chunk = error_no_default_fn_pg_community,
	.move_chunk = error_no_default_fn_pg_community,

	.policies_add = error_no_default_fn_pg_community,
	.policies_remove = error_no_default_fn_pg_community,
	.policies_remove_all = error_no_default_fn_pg_community,
	.policies_alter = error_no_default_fn_pg_community,
	.policies_show = error_no_default_fn_pg_community,

	.tsl_postprocess_plan = tsl_postprocess_plan_stub,

	.process_cagg_viewstmt = process_cagg_viewstmt_default,
	.continuous_agg_refresh = error_no_default_fn_pg_community,
	.continuous_agg_invalidate_raw_ht = continuous_agg_invalidate_raw_ht_all_default,
	.continuous_agg_invalidate_mat_ht = continuous_agg_invalidate_mat_ht_all_default,
	.continuous_agg_dml_invalidate = continuous_agg_dml_invalidate_default,
	.tenant_tracker_cache_invalidate = tenant_tracker_cache_invalidate_default,
	.tenant_tracker_remove_at_commit = tenant_tracker_remove_at_commit_default,
	.continuous_agg_update_options = continuous_agg_update_options_default,
	.continuous_agg_add_column = continuous_agg_add_column_default,
	.continuous_agg_apply_rewrites_tsl = NULL,
	.continuous_agg_validate_query = error_no_default_fn_pg_community,
	.continuous_agg_get_bucket_function = error_no_default_fn_pg_community,
	.continuous_agg_get_bucket_function_info = error_no_default_fn_pg_community,
	.continuous_agg_get_grouping_columns = error_no_default_fn_pg_community,

	/* compression */
	.compressed_data_send = error_no_default_fn_pg_community,
	.compressed_data_recv = error_no_default_fn_pg_community,
	.compressed_data_in = process_compressed_data_in,
	.compressed_data_out = process_compressed_data_out,
	.process_compress_table = process_compress_table_default,
	.process_granular_refresh_options = process_granular_refresh_options_default,
	.create_compressed_chunk = error_no_default_fn_pg_community,
	.compress_chunk = error_no_default_fn_pg_community,
	.decompress_chunk = error_no_default_fn_pg_community,
	.rebuild_columnstore = error_no_default_fn_pg_community,
	.rebuild_sparse_index = error_no_default_fn_pg_community,
	.move_to_columnstore = error_no_default_fn_pg_community,
	.compressed_data_decompress_forward = error_no_default_fn_pg_community,
	.compressed_data_decompress_reverse = error_no_default_fn_pg_community,
	.compressed_data_column_size = error_no_default_fn_pg_community,
	.compressed_data_to_array = error_no_default_fn_pg_community,
	.compressed_data_info = error_no_default_fn_pg_community,
	.compressed_data_has_nulls = error_no_default_fn_pg_community,
	.decompress_batch = error_no_default_fn_pg_community,
	.deltadelta_compressor_append = error_no_default_fn_pg_community,
	.deltadelta_compressor_finish = error_no_default_fn_pg_community,
	.aic_compressor_append = error_no_default_fn_pg_community,
	.aic_compressor_finish = error_no_default_fn_pg_community,
	.gorilla_compressor_append = error_no_default_fn_pg_community,
	.gorilla_compressor_finish = error_no_default_fn_pg_community,
	.dictionary_compressor_append = error_no_default_fn_pg_community,
	.dictionary_compressor_finish = error_no_default_fn_pg_community,
	.array_compressor_append = error_no_default_fn_pg_community,
	.array_compressor_finish = error_no_default_fn_pg_community,
	.bool_compressor_append = error_no_default_fn_pg_community,
	.bool_compressor_finish = error_no_default_fn_pg_community,
	.uuid_compressor_append = error_no_default_fn_pg_community,
	.uuid_compressor_finish = error_no_default_fn_pg_community,
	.bloom1_contains_any = error_no_default_fn_pg_community,
	.bloom1_contains_any_hashes = error_no_default_fn_pg_community,
	.bloom1_hash = error_no_default_fn_pg_community,
	.bloom1_get_hash_function = bloom1_get_hash_function_default,

	.decompress_batches_for_insert = error_no_default_fn_chunk_insert_state_community,
	.init_decompress_state_for_insert = error_no_default_fn_chunk_insert_state_community,

	.columnstore_setup = columnstore_setup_default,

	.show_chunk = error_no_default_fn_pg_community,
	.create_chunk = error_no_default_fn_pg_community,
	.chunk_freeze_chunk = error_no_default_fn_pg_community,
	.chunk_unfreeze_chunk = error_no_default_fn_pg_community,
	.recompress_chunk_segmentwise = error_no_default_fn_pg_community,
	.compact_chunk = error_no_default_fn_pg_community,
	.get_compressed_chunk_index_for_recompression = error_no_default_fn_pg_community,

	.hypercore_handler = process_hypercore_handler,
	.hyperstripe_handler = process_hyperstripe_handler,
	.hypercore_proxy_handler = process_hypercore_proxy_handler,
	.zonemap_handler = process_zonemap_handler,
	.sbtree_handler = process_sbtree_handler,
	.is_compressed_tid = error_no_default_fn_pg_community,
	.hypercore_decompress_update_segment = NULL,

	.preprocess_query_tsl = preprocess_query_tsl_default_fn_community,
	.merge_chunks = error_no_default_fn_pg_community,
	.compress_hypercore_chunk = error_no_default_fn_pg_community,
	.split_chunk = error_no_default_fn_pg_community,

	.detach_chunk = error_no_default_fn_pg_community,
	.attach_chunk = error_no_default_fn_pg_community,

	.estimate_compressed_batch_size = error_no_default_fn_pg_community,

	.hypertable_get_tenant_tracking_info = error_no_default_fn_pg_community,
	.tenant_tracking_map = error_no_default_fn_pg_community,
};

TSDLLEXPORT CrossModuleFunctions *ts_cm_functions = &ts_cm_functions_default;
