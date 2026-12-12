/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/heapam.h>
#include <access/multixact.h>
#include <access/rewriteheap.h>
#include <access/tupconvert.h>
#include <access/xact.h>
#include <catalog/catalog.h>
#include <catalog/dependency.h>
#include <catalog/heap.h>
#include <catalog/objectaddress.h>
#include <catalog/pg_am.h>
#include <catalog/pg_constraint.h>
#include <catalog/pg_trigger_d.h>
#include <commands/tablecmds.h>
#include <commands/trigger.h>
#include <executor/spi.h>
#include <nodes/makefuncs.h>
#include <nodes/parsenodes.h>
#include <port.h>
#include <storage/block.h>
#include <storage/bufmgr.h>
#include <storage/itemptr.h>
#include <storage/lmgr.h>
#include <storage/lock.h>
#include <storage/lockdefs.h>
#include <storage/proc.h>
#include <utils/acl.h>
#include <utils/elog.h>
#include <utils/guc.h>
#include <utils/memutils.h>
#include <utils/palloc.h>
#include <utils/rel.h>
#include <utils/relcache.h>
#include <utils/snapmgr.h>
#include <utils/syscache.h>

#include "compat/compat.h"
#include "chunk.h"
#include "chunk_index.h"
#include "compression/api.h"
#include "debug_point.h"
#include "hypercore/hypercore_catchup.h"
#include "hypercore/hypercore_rewrite.h"
#include "hypercube.h"
#include "hypertable_cache.h"
#include "import/commands/cluster.h"
#include "ts_catalog/array_utils.h"
#include "ts_catalog/catalog.h"
#include "ts_catalog/chunk_rewrite.h"
#include "ts_catalog/compression_chunk_size.h"
#include "ts_catalog/compression_settings.h"
#include "utils.h"

typedef struct RelationMergeInfo
{
	Oid relid;
	struct VacuumCutoffs cutoffs;
	FormData_compression_chunk_size ccs;
	Chunk *chunk;
	Relation rel;
	char relpersistence;
	bool isresult;
	bool iscompressed_rel;
	bool isunordered;
	bool rebuild_compressed;
	bool rowstore_empty; /* Hypercore rewrite left no rows in the rowstore */
	ItemPointerData chunk_rewrite_tid;
	List *ind_oids_old;
	List *ind_oids_new;
} RelationMergeInfo;

typedef struct RelationMergeStats
{
	Oid relid;
	int32 chunk_id;
	FormData_compression_chunk_size ccs;
	BlockNumber num_pages;
	double reltuples;
} RelationMergeStats;

static void
update_stats_after_merge(const RelationMergeStats *stats)
{
	/* Update table stats */
	Relation relRelation = table_open(RelationRelationId, RowExclusiveLock);
	update_relstats(relRelation, stats->relid, stats->num_pages, stats->reltuples);
	table_close(relRelation, RowExclusiveLock);

	/*
	 * Update compression chunk size stats, but only if this is a
	 * non-compressed chunk and at least one of the merged chunks was
	 * compressed. In that case the merged metadata should be non-zero.
	 */
	if (stats->ccs.compressed_heap_size > 0)
	{
		/*
		 * The result relation should always be compressed because we pick the
		 * first compressed one, if one exists.
		 */
		FormData_compression_chunk_size form;
		memcpy(&form, &stats->ccs, sizeof(form));
		ts_compression_chunk_size_update(stats->chunk_id, &form);
	}
}

void
compute_rel_vacuum_cutoffs(Relation rel, struct VacuumCutoffs *cutoffs)
{
	VacuumParams params;

	memset(&params, 0, sizeof(VacuumParams));
	vacuum_get_cutoffs(rel, &params, cutoffs);

	/* Frozen Id should not go backwards */
	TransactionId relfrozenxid = rel->rd_rel->relfrozenxid;

	if (TransactionIdIsValid(relfrozenxid) &&
		TransactionIdPrecedes(cutoffs->FreezeLimit, relfrozenxid))
	{
		cutoffs->FreezeLimit = relfrozenxid;
	}

	MultiXactId relminmxid = rel->rd_rel->relminmxid;

	if (MultiXactIdIsValid(relminmxid) && MultiXactIdPrecedes(cutoffs->MultiXactCutoff, relminmxid))
	{
		cutoffs->MultiXactCutoff = relminmxid;
	}
}

static void
merge_chunks_finish(Oid new_relid, RelationMergeInfo *relinfos, int nrelids,
					const RelationMergeStats *stats, bool hypercore_rewrite)
{
	RelationMergeInfo *result_minfo = NULL;

	for (int i = 0; i < nrelids; i++)
	{
		if (relinfos[i].isresult)
		{
			result_minfo = &relinfos[i];
			break;
		}
	}

	Ensure(result_minfo != NULL, "no chunk to merge into found");
	struct VacuumCutoffs *cutoffs = &result_minfo->cutoffs;
	bool reindex = result_minfo->ind_oids_new == NIL;

	if (!reindex)
	{
		ListCell *lc, *lc2;

		forboth (lc, result_minfo->ind_oids_old, lc2, result_minfo->ind_oids_new)
		{
			Oid ind_old = lfirst_oid(lc);
			Oid ind_new = lfirst_oid(lc2);
			Oid mapped_tables[4];

			LockRelationOid(ind_old, AccessExclusiveLock);
			LockRelationOid(ind_new, AccessExclusiveLock);

			/* Zero out possible results from swapped_relation_files */
			memset(mapped_tables, 0, sizeof(mapped_tables));

			ts_swap_relation_files(ind_old,
								   ind_new,
								   false,
								   false,
								   true,
								   InvalidTransactionId,
								   InvalidMultiXactId,
								   mapped_tables);
		}

		/* The new indexes must be visible for deletion. */
		CommandCounterIncrement();
	}

	ts_finish_heap_swap(result_minfo->relid,
						new_relid,
						false, /* system catalog */
						false /* swap toast by content */,
						false, /* check constraints */
						true,  /* internal? */
						reindex,
						cutoffs->FreezeLimit,
						cutoffs->MultiXactCutoff,
						result_minfo->relpersistence);

	update_stats_after_merge(stats);

	/* Clear the chunk merge mapping for the result relation. The mappings for
	 * non-result relations are deleted when the corresponding chunk is
	 * dropped. Only done in concurrent mode as indicated by a valid TID. */
	if (ItemPointerIsValid(&result_minfo->chunk_rewrite_tid))
	{
		ts_chunk_rewrite_delete_by_tid(&result_minfo->chunk_rewrite_tid);
	}

	/* Batches from merged chunks may overlap, set result as UNORDERED */
	if (result_minfo->isunordered)
	{
		ts_chunk_set_unordered(result_minfo->chunk);
	}

	/* Don't need to drop objects for internal compressed relations, they are
	 * dropped when the main chunk is dropped. */
	if (result_minfo->iscompressed_rel)
	{
		return;
	}

	if (hypercore_rewrite)
	{
		/* The rewrite compressed everything that all snapshots see. The
		 * chunk is partial only if some rows had to stay in the rowstore. */
		if (result_minfo->rowstore_empty)
		{
			ts_chunk_clear_status(result_minfo->chunk, CHUNK_STATUS_COMPRESSED_PARTIAL);
		}
		else
		{
			ts_chunk_set_partial(result_minfo->chunk);
		}

		if (!result_minfo->isunordered && ts_chunk_is_unordered(result_minfo->chunk))
		{
			ts_chunk_clear_status(result_minfo->chunk, CHUNK_STATUS_COMPRESSED_UNORDERED);
		}
	}
	else if (ts_chunk_is_compressed(result_minfo->chunk))
	{
		ts_chunk_set_partial(result_minfo->chunk);
	}

	Assert(stats->relid == result_minfo->relid);

	/*
	 * Delete all the merged relations except the result one, since we are
	 * keeping it for the heap swap.
	 */
	ObjectAddresses *objects = new_object_addresses();

	DEBUG_WAITPOINT("merge_chunks_before_drop");

	for (int i = 0; i < nrelids; i++)
	{
		RelationMergeInfo *relinfo = &relinfos[i];
		Oid relid = relinfo->relid;
		ObjectAddress object = {
			.classId = RelationRelationId,
			.objectId = relid,
		};

		if (!OidIsValid(relid))
		{
			continue;
		}

		if (!relinfo->isresult)
		{
			/* Cannot drop if relation is still open */
			Assert(relinfo->rel == NULL);

			if (relinfo->chunk)
			{
				const Oid namespaceid = get_rel_namespace(relid);
				const char *schemaname = get_namespace_name(namespaceid);
				const char *tablename = get_rel_name(relid);

				ts_chunk_delete_by_name(schemaname, tablename, DROP_RESTRICT);
			}

			add_exact_object_address(&object, objects);
		}
	}

	performMultipleDeletions(objects, DROP_RESTRICT, PERFORM_DELETION_INTERNAL);
	free_object_addresses(objects);
}

static int
cmp_relations(const void *left, const void *right)
{
	const RelationMergeInfo *linfo = ((RelationMergeInfo *) left);
	const RelationMergeInfo *rinfo = ((RelationMergeInfo *) right);

	if (linfo->chunk && rinfo->chunk)
	{
		const Hypercube *lcube = linfo->chunk->cube;
		const Hypercube *rcube = rinfo->chunk->cube;

		Assert(lcube->num_slices == rcube->num_slices);

		for (int i = 0; i < lcube->num_slices; i++)
		{
			const DimensionSlice *lslice = lcube->slices[i];
			const DimensionSlice *rslice = rcube->slices[i];

			Assert(lslice->fd.dimension_id == rslice->fd.dimension_id);

			/* Compare start of range for the dimension */
			if (lslice->fd.range_start < rslice->fd.range_start)
			{
				return -1;
			}

			if (lslice->fd.range_start > rslice->fd.range_start)
			{
				return 1;
			}

			/* If start of range is equal, compare by end of range */
			if (lslice->fd.range_end < rslice->fd.range_end)
			{
				return -1;
			}

			if (lslice->fd.range_end > rslice->fd.range_end)
			{
				return 1;
			}
		}

		/* Should only reach here if partitioning is equal across all
		 * dimensions. Fall back to comparing relids. */
	}

	return pg_cmp_u32(linfo->relid, rinfo->relid);
}

/*
 * Check that the partition boundaries of two chunks align so that a new valid
 * hypercube can be formed if the chunks are merged. This check assumes that
 * the hypercubes are sorted so that cube2 "follows" cube1.
 *
 * The algorithm is simple and only allows merging along a single dimension in
 * the same merge. For example, these two cases are mergeable:
 *
 * ' ____
 * ' |__|
 * ' |__|
 *
 * ' _______
 * ' |__|__|
 *
 * while these cases are not mergeable:
 * '    ____
 * '  __|__|
 * ' |__|
 *
 * ' ______
 * ' |____|
 * ' |__|
 *
 *
 * The validation can handle merges of many chunks at once if they are
 * "naively" aligned and this function is called on chunk hypercubes in
 * "partition order":
 *
 * ' _____________
 * ' |__|__|__|__|
 *
 * However, the validation currently won't accept merges of multiple
 * dimensions at once:
 *
 * ' _____________
 * ' |__|__|__|__|
 * ' |__|__|__|__|
 *
 * It also cannot handle complicated merges of multi-dimensional partitioning
 * schemes like the one below.
 *
 * ' _________
 * ' |__a____|
 * ' |_b_|_c_|
 *
 * Merging a,b,c, should be possible but the validation currently cannot
 * handle such cases. Instead, it is necessary to first merge b,c. Then merge
 * a with the result (b,c) in a separate merge. Note that it is not possible
 * to merge only a,b or a,c.
 *
 * A future, more advanced, validation needs to handle corner-cases like the
 * one below that has gaps:
 *
 * ' _____________
 * ' |__|__|__|__|
 * ' |____|  |___|
 * '
 */
static void
validate_merge_possible(const Hypercube *cube1, const Hypercube *cube2)
{
	int follow_edges = 0;
	int equal_edges = 0;

	Assert(cube1->num_slices == cube2->num_slices);

	for (int i = 0; i < cube1->num_slices; i++)
	{
		const DimensionSlice *slice1 = cube1->slices[i];
		const DimensionSlice *slice2 = cube2->slices[i];

		if (ts_dimension_slices_equal(slice1, slice2))
		{
			equal_edges++;
		}

		if (slice1->fd.range_end == slice2->fd.range_start)
		{
			follow_edges++;
		}
	}

	if (follow_edges != 1 || (cube1->num_slices - equal_edges) != 1)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot create new chunk partition boundaries"),
				 errhint("Try merging chunks that have adjacent partitions.")));
	}
}

void
chunk_update_constraints(const Chunk *chunk, const Hypercube *new_cube)
{
	Cache *hcache;
	const Hypertable *ht =
		ts_hypertable_cache_get_cache_and_entry(chunk->hypertable_relid, CACHE_FLAG_NONE, &hcache);
	List *new_constraints = NIL;

	for (int i = 0; i < new_cube->num_slices; i++)
	{
		const DimensionSlice *old_slice = chunk->cube->slices[i];
		DimensionSlice *new_slice = new_cube->slices[i];

		/* If nothing changed in this dimension, move on to the next */
		if (ts_dimension_slices_equal(old_slice, new_slice))
		{
			continue;
		}

		/* Each chunk owns its own slice rows; replace the kept chunk's slice
		 * for this dimension with a fresh row carrying the merged range. */
		int32 old_slice_id = old_slice->fd.id;
		ts_dimension_slice_delete_by_id(old_slice_id);

		new_slice->fd.id = 0;
		new_slice->fd.chunk_id = chunk->fd.id;
		ts_dimension_slice_insert(new_slice);
		Assert(new_slice->fd.id > 0);

		/* Reflect the new slice in the in-memory hypercube so any later read of
		 * chunk->cube sees the fresh id and range. */
		((Hypercube *) chunk->cube)->slices[i] = new_slice;

		/* Drop the old CHECK on the chunk table and build a replacement for
		 * the merged range. CHECK names follow the constraint_<slice_id>
		 * pattern. */
		char old_check_name[NAMEDATALEN];
		snprintf(old_check_name, NAMEDATALEN, "constraint_%d", old_slice_id);
		Oid old_check_oid = get_relation_constraint_oid(chunk->fd.relid, old_check_name, true);
		if (OidIsValid(old_check_oid))
		{
			ObjectAddress constrobj = {
				.classId = ConstraintRelationId,
				.objectId = old_check_oid,
			};
			performDeletion(&constrobj, DROP_RESTRICT, PERFORM_DELETION_INTERNAL);
		}

		char new_check_name[NAMEDATALEN];
		snprintf(new_check_name, NAMEDATALEN, "constraint_%d", new_slice->fd.id);
		const Dimension *dim =
			ts_hyperspace_get_dimension_by_id(ht->space, old_slice->fd.dimension_id);
		Constraint *constr =
			ts_chunk_constraint_dimensional_create(chunk->fd.relid, dim, new_slice, new_check_name);
		if (constr != NULL)
		{
			new_constraints = lappend(new_constraints, constr);
		}
	}

	/* Add new check constraints, if any */
	if (new_constraints != NIL)
	{
		/* Adding a constraint should require AccessExclusivelock. It should
		 * already be taken at this point, but specify it to be sure. */
		Relation rel = table_open(chunk->fd.relid, AccessExclusiveLock);
		AddRelationNewConstraints(rel,
								  NIL /* List *newColDefaults */,
								  new_constraints,
								  false /* allow_merge */,
								  true /* is_local */,
								  false /* is_internal */,
								  NULL /* query string */);
		table_close(rel, NoLock);
	}

	ts_cache_release(&hcache);
}

static void
merge_cubes(Hypercube *merged_cube, const Hypercube *cube)
{
	/* Merge dimension slices */
	for (int i = 0; i < cube->num_slices; i++)
	{
		const DimensionSlice *slice = cube->slices[i];
		DimensionSlice *merged_slice = merged_cube->slices[i];

		Assert(slice->fd.dimension_id == merged_slice->fd.dimension_id);

		if (slice->fd.range_start < merged_slice->fd.range_start)
		{
			merged_slice->fd.range_start = slice->fd.range_start;
		}

		if (slice->fd.range_end > merged_slice->fd.range_end)
		{
			merged_slice->fd.range_end = slice->fd.range_end;
		}
	}
}

/*
 * Use anonymous settings value to disable multidim merges due to a bug in the
 * routing cache with non-aligned partitions/chunks.
 */
static bool
merge_chunks_multidim_allowed(void)
{
	const char *multidim_merge_enabled =
		GetConfigOption(MAKE_EXTOPTION("enable_merge_multidim_chunks"), true, false);

	if (multidim_merge_enabled == NULL)
	{
		return false;
	}

	return (pg_strcasecmp("on", multidim_merge_enabled) == 0 ||
			pg_strcasecmp("1", multidim_merge_enabled) == 0 ||
			pg_strcasecmp("true", multidim_merge_enabled) == 0);
}

/* Update table stats */

void
update_relstats(Relation catrel, Oid relid, BlockNumber num_pages, double ntuples)
{
	HeapTuple reltup = SearchSysCacheCopy1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(reltup))
	{
		elog(ERROR, "cache lookup failed for relation %u", relid);
	}
	Form_pg_class relform = (Form_pg_class) GETSTRUCT(reltup);
	relform->relpages = num_pages;
	relform->reltuples = ntuples;

	CatalogTupleUpdate(catrel, &reltup->t_self, reltup);
	heap_freetuple(reltup);
}

/*
 * Copy tuples between relations with different attribute layouts, e.g.,
 * when one chunk was created before a column was dropped and the other
 * after. Loop adapted from heapam_relation_copy_for_cluster().
 */
static void
copy_table_data_with_map(Relation fromrel, Relation torel, TupleConversionMap *map,
						 struct VacuumCutoffs *cutoffs, double *num_tuples, double *tups_vacuumed,
						 double *tups_recently_dead)
{
	RewriteState rwstate = begin_heap_rewrite(fromrel,
											  torel,
											  cutoffs->OldestXmin,
											  cutoffs->FreezeLimit,
											  cutoffs->MultiXactCutoff);
	TableScanDesc scan = table_beginscan_compat(fromrel, SnapshotAny, 0, NULL, 0);
	TupleTableSlot *slot = table_slot_create(fromrel, NULL);
	BufferHeapTupleTableSlot *hslot = (BufferHeapTupleTableSlot *) slot;

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		HeapTuple tuple;
		HeapTuple newtuple;
		Buffer buf = hslot->buffer;
		bool isdead = false;

		CHECK_FOR_INTERRUPTS();

		tuple = ExecFetchSlotHeapTuple(slot, false, NULL);

		/* PG19+ only sets hint bits, which the rewrite needs, under exclusive lock */
#if PG19_GE
		LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
#else
		LockBuffer(buf, BUFFER_LOCK_SHARE);
#endif

		switch (HeapTupleSatisfiesVacuum(tuple, cutoffs->OldestXmin, buf))
		{
			case HEAPTUPLE_DEAD:
				isdead = true;
				break;
			case HEAPTUPLE_RECENTLY_DEAD:
				*tups_recently_dead += 1;
				break;
			case HEAPTUPLE_LIVE:
				break;
			case HEAPTUPLE_INSERT_IN_PROGRESS:
				if (!TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tuple->t_data)))
				{
					elog(WARNING,
						 "concurrent insert in progress within table \"%s\"",
						 RelationGetRelationName(fromrel));
				}
				break;
			case HEAPTUPLE_DELETE_IN_PROGRESS:
				if (!TransactionIdIsCurrentTransactionId(
						HeapTupleHeaderGetUpdateXid(tuple->t_data)))
				{
					elog(WARNING,
						 "concurrent delete in progress within table \"%s\"",
						 RelationGetRelationName(fromrel));
				}
				*tups_recently_dead += 1;
				break;
			default:
				elog(ERROR, "unexpected HeapTupleSatisfiesVacuum result");
				break;
		}

		LockBuffer(buf, BUFFER_LOCK_UNLOCK);

		if (isdead)
		{
			*tups_vacuumed += 1;
			/* The rewrite module still needs to see dead tuples */
			if (rewrite_heap_dead_tuple(rwstate, tuple))
			{
				*tups_vacuumed += 1;
				*tups_recently_dead -= 1;
			}
			continue;
		}

		*num_tuples += 1;
		newtuple = execute_attr_map_tuple(tuple, map);
		rewrite_heap_tuple(rwstate, tuple, newtuple);
		heap_freetuple(newtuple);
	}

	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	end_heap_rewrite(rwstate);
}

static double
copy_table_data(Relation fromrel, Relation torel, struct VacuumCutoffs *cutoffs,
				struct VacuumCutoffs *merged_cutoffs)
{
	const TableAmRoutine *tableam = NULL;
	double num_tuples = 0.0;
	double tups_vacuumed = 0.0;
	double tups_recently_dead = 0.0;
	TupleConversionMap *map =
		convert_tuples_by_name(RelationGetDescr(fromrel), RelationGetDescr(torel));

	/*
	 * Read only rowstore (non-compressed) rows from Hypercore relations
	 * since the compressed data is merged separately through the compressed
	 * relation.
	 */
	if (ts_is_hypercore_am(fromrel->rd_rel->relam))
	{
		tableam = fromrel->rd_tableam;
		fromrel->rd_tableam = GetHeapamTableAmRoutine();
	}

	if (map != NULL)
	{
		copy_table_data_with_map(fromrel,
								 torel,
								 map,
								 cutoffs,
								 &num_tuples,
								 &tups_vacuumed,
								 &tups_recently_dead);
		free_conversion_map(map);
	}
	else
	{
		table_relation_copy_for_cluster(fromrel,
										torel,
										NULL,
										false,
										cutoffs->OldestXmin,
#if PG19_GE
										NULL, /* snapshot (only used by REPACK CONCURRENTLY) */
#endif
										&cutoffs->FreezeLimit,
										&cutoffs->MultiXactCutoff,
										&num_tuples,
										&tups_vacuumed,
										&tups_recently_dead);
	}

	if (tableam != NULL)
	{
		fromrel->rd_tableam = tableam;
	}

	elog(LOG,
		 "merged rows from \"%s\" into \"%s\": tuples %lf vacuumed %lf recently dead %lf",
		 RelationGetRelationName(fromrel),
		 RelationGetRelationName(torel),
		 num_tuples,
		 tups_vacuumed,
		 tups_recently_dead);

	if (TransactionIdPrecedes(merged_cutoffs->FreezeLimit, cutoffs->FreezeLimit))
	{
		merged_cutoffs->FreezeLimit = cutoffs->FreezeLimit;
	}

	if (MultiXactIdPrecedes(merged_cutoffs->MultiXactCutoff, cutoffs->MultiXactCutoff))
	{
		merged_cutoffs->MultiXactCutoff = cutoffs->MultiXactCutoff;
	}

	return num_tuples;
}

typedef struct SessionLockInfo
{
	LockRelId locktag;
	LOCKMODE lockmode;
	bool session_locked;
} SessionLockInfo;

static List *
append_rellock(List *rellocks, Relation rel, LOCKMODE lockmode, MemoryContext mcxt)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(mcxt);
	SessionLockInfo *lockinfo = palloc_object(SessionLockInfo);
	lockinfo->locktag = rel->rd_lockInfo.lockRelId;
	lockinfo->lockmode = lockmode;
	lockinfo->session_locked = false;
	rellocks = lappend(rellocks, lockinfo);
	MemoryContextSwitchTo(oldcontext);

	return rellocks;
}

/*
 * Take session locks on all locked relations that do not have one yet, so
 * that the locks survive a commit.
 */
static void
lock_rels_for_session(List *rellocks)
{
	ListCell *lc;

	foreach (lc, rellocks)
	{
		SessionLockInfo *lockinfo = (SessionLockInfo *) lfirst(lc);

		if (!lockinfo->session_locked)
		{
			LockRelationIdForSession(&lockinfo->locktag, lockinfo->lockmode);
			lockinfo->session_locked = true;
		}
	}
}

static void
unlock_rels_for_session(List *rellocks)
{
	ListCell *lc;

	foreach (lc, rellocks)
	{
		SessionLockInfo *lockinfo = (SessionLockInfo *) lfirst(lc);

		if (lockinfo->session_locked)
		{
			UnlockRelationIdForSession(&lockinfo->locktag, lockinfo->lockmode);
			lockinfo->session_locked = false;
		}
	}
}

/*
 * Commit the current transaction and start a new one without a snapshot.
 *
 * Set pushed_snapshot if the active snapshot was pushed by us rather than by
 * the portal running the procedure.
 */
static void
commit_and_start_transaction(bool pushed_snapshot)
{
	if (pushed_snapshot)
	{
		PopActiveSnapshot();
	}

	/*
	 * Check if we are being called from another procedure that has an SPI
	 * context. In that case, we need to use SPI calls to start a new
	 * transaction.
	 */
	if (SPI_inside_nonatomic_context())
	{
		/*
		 * Commit and retain transaction semantics. The commit_and_chain call
		 * will automatically start a new transaction.
		 */
		SPI_commit_and_chain();
	}
	else
	{
		if (!pushed_snapshot)
		{
			PopActiveSnapshot();
		}

		CommitTransactionCommand();
		StartTransactionCommand();
	}
}

/*
 * Apply the inserts decoded since the last catch-up pass to the new rowstore.
 */
static void
apply_catchup(HypercoreCatchup *catchup, Oid new_relid, Oid new_crelid,
			  RelationMergeInfo *result_minfo, RelationMergeInfo *cresult_minfo,
			  RelationMergeStats *stats, RelationMergeStats *cstats)
{
	/* The old relations are still locked */
	Relation old_rel = table_open(result_minfo->relid, NoLock);
	Relation old_crel = table_open(cresult_minfo->relid, NoLock);
	Relation new_rel = table_open(new_relid, AccessExclusiveLock);
	Relation new_crel = table_open(new_crelid, AccessExclusiveLock);
	double nrows;
	double nbatches;

	hypercore_catchup_apply(catchup,
							old_rel,
							old_crel,
							new_rel,
							new_crel,
							&result_minfo->cutoffs,
							&nrows,
							&nbatches);

	if (nrows > 0)
	{
		result_minfo->rowstore_empty = false;
		stats->reltuples += nrows;
		stats->num_pages = RelationGetNumberOfBlocks(new_rel);
	}

	/* Batches compressed by inserts can overlap with the other batches */
	if (nbatches > 0)
	{
		result_minfo->isunordered = true;
		cstats->reltuples += nbatches;
		cstats->num_pages = RelationGetNumberOfBlocks(new_crel);
		stats->ccs.compressed_heap_size = (int64) cstats->num_pages * BLCKSZ;
		stats->ccs.numrows_post_compression += (int64) nbatches;
	}

	elog(DEBUG1,
		 "caught up with %.0f rows and %.0f batches inserted into \"%s\"",
		 nrows,
		 nbatches,
		 get_rel_name(result_minfo->relid));
	table_close(new_rel, NoLock);
	table_close(new_crel, NoLock);
	table_close(old_rel, NoLock);
	table_close(old_crel, NoLock);
}

static Oid
merge_relinfos(RelationMergeInfo *relinfos, int nrelids, int mergeindex, LOCKMODE old_heap_lockmode,
			   List **rellocks, RelationMergeStats *stats, MemoryContext merge_mcxt,
			   bool concurrently)
{
	RelationMergeInfo *result_minfo = &relinfos[mergeindex];
	Relation result_rel = result_minfo->rel;

	MemSet(stats, 0, sizeof(RelationMergeStats));

	if (result_rel == NULL)
	{
		return InvalidOid;
	}

	stats->relid = result_minfo->relid;
	/* Compressed relinfos carry no Chunk */
	stats->chunk_id = result_minfo->chunk ? result_minfo->chunk->fd.id : INVALID_CHUNK_ID;

	Oid tablespace = result_rel->rd_rel->reltablespace;
	struct VacuumCutoffs *merged_cutoffs = &result_minfo->cutoffs;

	/* Create the transient heap that will receive the re-ordered data */
	Oid new_relid = make_new_heap(RelationGetRelid(result_rel),
								  tablespace,
								  result_rel->rd_rel->relam,
								  result_minfo->relpersistence,
								  old_heap_lockmode);

	Relation new_rel = table_open(new_relid, AccessExclusiveLock);

	*rellocks = append_rellock(*rellocks, new_rel, AccessExclusiveLock, merge_mcxt);

	/* Step 3: write the data from all the rels into a new merged heap */
	for (int i = 0; i < nrelids; i++)
	{
		RelationMergeInfo *relinfo = &relinfos[i];
		struct VacuumCutoffs *cutoffs_i = &relinfo->cutoffs;
		double num_tuples = 0.0;

		if (relinfo->rel)
		{
			num_tuples = copy_table_data(relinfo->rel, new_rel, cutoffs_i, merged_cutoffs);
			stats->reltuples += num_tuples;

			if (concurrently)
			{
				/*
				 * Mark this chunk as being rewritten by adding an entry in the
				 * chunk_rewrite catalog. This allows cleaning up replacement
				 * heaps in case the second transaction fails.
				 *
				 * This should not fail because any conflicting entries were
				 * removed at the start of the merge and a lock on the relation
				 * protects against adding new conflicting entries. However, if
				 * a conflicting entry exists for some reason, adding a new
				 * entry will fail with a unique constraint violation.
				 */
				ts_chunk_rewrite_add(relinfo->relid, new_relid);
			}
		}

		/*
		 * Merge compression chunk size stats.
		 *
		 * Simply sum up the stats for all compressed relations that are
		 * merged. Note that we don't add anything for non-compressed
		 * relations that are merged because they don't have stats. This is a
		 * bit weird because the data from uncompressed relations will not be
		 * reflected in the stats of the merged chunk although the data is
		 * part of the chunk.
		 */
		stats->ccs.compressed_heap_size += relinfo->ccs.compressed_heap_size;
		stats->ccs.compressed_toast_size += relinfo->ccs.compressed_toast_size;
		stats->ccs.compressed_index_size += relinfo->ccs.compressed_index_size;
		stats->ccs.uncompressed_heap_size += relinfo->ccs.uncompressed_heap_size;
		stats->ccs.uncompressed_toast_size += relinfo->ccs.uncompressed_toast_size;
		stats->ccs.uncompressed_index_size += relinfo->ccs.uncompressed_index_size;
		stats->ccs.numrows_post_compression += relinfo->ccs.numrows_post_compression;
		stats->ccs.numrows_pre_compression += relinfo->ccs.numrows_pre_compression;
		stats->ccs.numrows_frozen_immediately += relinfo->ccs.numrows_frozen_immediately;
	}

	/*
	 * Rebuild indexes on new heap (if in concurrent mode). In non-concurrent
	 * mode, indexes are rebuilt as part of the heap swap (this is how PG
	 * normally does it).
	 */
	if (concurrently)
	{
		/* Create versions of the tables indexes for the new table */
		result_minfo->ind_oids_new = ts_chunk_index_duplicate(result_rel->rd_id,
															  new_rel->rd_id,
															  &result_minfo->ind_oids_old,
															  InvalidOid);
	}

	stats->num_pages = RelationGetNumberOfBlocks(new_rel);

	/* Now close all relations */
	for (int i = 0; i < nrelids; i++)
	{
		RelationMergeInfo *relinfo = &relinfos[i];

		/*
		 * Close the relations before the heap swap, but keep the locks until
		 * end of transaction. Note that some relations might be NULL because
		 * not all chunks are compressed. We still maintain a NULL entry in
		 * the the array for the compressed chunk.
		 */
		if (relinfo->rel)
		{
			table_close(relinfo->rel, NoLock);
			relinfo->rel = NULL;
		}
	}

	table_close(new_rel, NoLock);

	return new_relid;
}

static void
close_relinfos(RelationMergeInfo *relinfos, int nrelids)
{
	for (int i = 0; i < nrelids; i++)
	{
		if (relinfos[i].rel)
		{
			table_close(relinfos[i].rel, NoLock);
			relinfos[i].rel = NULL;
		}
	}
}

/*
 * Create the new heap that replaces the result relation of a merge.
 */
static Relation
make_new_merge_heap(RelationMergeInfo *result_minfo, LOCKMODE old_heap_lockmode, List **rellocks,
					MemoryContext merge_mcxt)
{
	Relation result_rel = result_minfo->rel;
	Oid new_relid = make_new_heap(RelationGetRelid(result_rel),
								  result_rel->rd_rel->reltablespace,
								  result_rel->rd_rel->relam,
								  result_minfo->relpersistence,
								  old_heap_lockmode);
	Relation new_rel = table_open(new_relid, AccessExclusiveLock);

	*rellocks = append_rellock(*rellocks, new_rel, AccessExclusiveLock, merge_mcxt);

	return new_rel;
}

/*
 * Merge Hypercore chunks by rewriting them into a new rowstore and a new
 * compressed relation.
 *
 * Unlike merge_relinfos(), which copies the rowstore and the compressed
 * relation separately, this compresses everything that all snapshots see
 * into new frozen batches and keeps the remaining tuples with their
 * visibility information. The merged chunk is thus (re)compressed as a side
 * effect. With a single chunk, this is a compressing rewrite of that chunk.
 */
static void
merge_hypercore_relinfos(RelationMergeInfo *relinfos, RelationMergeInfo *crelinfos, int nrelids,
						 int mergeindex, LOCKMODE old_heap_lockmode, List **rellocks,
						 RelationMergeStats *stats, RelationMergeStats *cstats,
						 MemoryContext merge_mcxt, bool concurrently, Snapshot snapshot,
						 Oid *new_relid, Oid *new_crelid)
{
	RelationMergeInfo *result_minfo = &relinfos[mergeindex];
	RelationMergeInfo *cresult_minfo = &crelinfos[mergeindex];
	struct VacuumCutoffs cutoffs = result_minfo->cutoffs;
	HypercoreRewriteStats rwstats;

	MemSet(stats, 0, sizeof(RelationMergeStats));
	MemSet(cstats, 0, sizeof(RelationMergeStats));

	/*
	 * All sources are classified against the same horizon. The oldest
	 * OldestXmin is safe for all of them, and the freeze limit must not go
	 * backwards for any of them.
	 */
	for (int i = 0; i < nrelids; i++)
	{
		const RelationMergeInfo *minfos[] = { &relinfos[i], &crelinfos[i] };

		for (size_t j = 0; j < lengthof(minfos); j++)
		{
			const struct VacuumCutoffs *c = &minfos[j]->cutoffs;

			if (minfos[j]->rel == NULL)
			{
				continue;
			}

			if (TransactionIdPrecedes(c->OldestXmin, cutoffs.OldestXmin))
			{
				cutoffs.OldestXmin = c->OldestXmin;
			}

			if (TransactionIdPrecedes(cutoffs.FreezeLimit, c->FreezeLimit))
			{
				cutoffs.FreezeLimit = c->FreezeLimit;
			}

			if (MultiXactIdPrecedes(cutoffs.MultiXactCutoff, c->MultiXactCutoff))
			{
				cutoffs.MultiXactCutoff = c->MultiXactCutoff;
			}
		}
	}

	result_minfo->cutoffs = cutoffs;
	cresult_minfo->cutoffs = cutoffs;

	Relation new_rel = make_new_merge_heap(result_minfo, old_heap_lockmode, rellocks, merge_mcxt);
	Relation new_crel = make_new_merge_heap(cresult_minfo, old_heap_lockmode, rellocks, merge_mcxt);
	const CompressionSettings *settings = ts_compression_settings_get(result_minfo->relid);

	Ensure(settings != NULL, "missing compression settings for Hypercore chunk");

	HypercoreRewrite *rw =
		hypercore_rewrite_begin(result_minfo->rel, new_rel, new_crel, settings, &cutoffs, snapshot);

	for (int i = 0; i < nrelids; i++)
	{
		hypercore_rewrite_add(rw,
							  relinfos[i].rel,
							  crelinfos[i].rel,
							  relinfos[i].chunk && ts_chunk_is_unordered(relinfos[i].chunk));

		/*
		 * Record the rewrite so that the new heaps can be cleaned up if the
		 * second transaction fails. See merge_relinfos().
		 */
		if (concurrently)
		{
			ts_chunk_rewrite_add(relinfos[i].relid, RelationGetRelid(new_rel));

			if (crelinfos[i].rel)
			{
				ts_chunk_rewrite_add(crelinfos[i].relid, RelationGetRelid(new_crel));
			}
		}
	}

	hypercore_rewrite_finish(rw, &rwstats);

	elog(DEBUG1,
		 "rewrote \"%s\": %.0f rows compressed into %.0f batches (%.0f batches recompressed, "
		 "%.0f copied), "
		 "%.0f rows and %.0f batches kept, %.0f dead, %.0f recently dead, %.0f skipped",
		 RelationGetRelationName(result_minfo->rel),
		 rwstats.rows_compressed,
		 rwstats.batches_compressed,
		 rwstats.batches_recompressed,
		 rwstats.batches_copied,
		 rwstats.rows_kept,
		 rwstats.batches_kept,
		 rwstats.tuples_dead,
		 rwstats.tuples_recently_dead,
		 rwstats.tuples_skipped);

	/* Indexes are rebuilt by the heap swap since Hypercore indexes cover
	 * both the rowstore and the compressed relation. */
	result_minfo->ind_oids_new = NIL;
	cresult_minfo->ind_oids_new = NIL;
	result_minfo->rowstore_empty = (rwstats.rows_kept == 0);
	/* The rewrite sorts the compressed rows of each segment it recompresses,
	 * and copies only segments of ordered chunks, so batches do not overlap
	 * unless some batches were kept as is. */
	result_minfo->isunordered =
		(rwstats.batches_kept > 0 && rwstats.batches_compressed + rwstats.batches_copied > 0);

	stats->relid = result_minfo->relid;
	stats->chunk_id = result_minfo->chunk->fd.id;
	stats->reltuples = rwstats.rows_kept + rwstats.rows_compressed;
	stats->num_pages = RelationGetNumberOfBlocks(new_rel);

	for (int i = 0; i < nrelids; i++)
	{
		stats->ccs.uncompressed_heap_size += relinfos[i].ccs.uncompressed_heap_size;
		stats->ccs.uncompressed_toast_size += relinfos[i].ccs.uncompressed_toast_size;
		stats->ccs.uncompressed_index_size += relinfos[i].ccs.uncompressed_index_size;
	}

	cstats->relid = cresult_minfo->relid;
	cstats->chunk_id = INVALID_CHUNK_ID;
	cstats->reltuples = rwstats.batches_kept + rwstats.batches_compressed + rwstats.batches_copied;
	cstats->num_pages = RelationGetNumberOfBlocks(new_crel);
	stats->ccs.compressed_heap_size = (int64) cstats->num_pages * BLCKSZ;
	stats->ccs.numrows_post_compression = (int64) cstats->reltuples;
	stats->ccs.numrows_pre_compression = (int64) rwstats.rows_compressed;
	stats->ccs.numrows_frozen_immediately = (int64) rwstats.rows_compressed;

	*new_relid = RelationGetRelid(new_rel);
	*new_crelid = RelationGetRelid(new_crel);

	close_relinfos(relinfos, nrelids);
	close_relinfos(crelinfos, nrelids);
	table_close(new_rel, NoLock);
	table_close(new_crel, NoLock);
}

/*
 * Relock a relation being concurrently merged.
 *
 * The locking happens in the second transaction before swapping
 * the merged heaps.
 */
static void
relock_rel(const Relation hyper_rel, RelationMergeInfo *rmi, LOCKMODE lockmode)
{
	rmi->rel = try_table_open(rmi->relid, lockmode);

	if (NULL == rmi->rel)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s\" was removed concurrently", get_rel_name(rmi->relid))));
	}

	/* Re-lock toast tables, heap swap expects it */
	if (OidIsValid(rmi->rel->rd_rel->reltoastrelid))
	{
		LockRelationOid(rmi->rel->rd_rel->reltoastrelid, lockmode);
	}

	/* Get a lock on the rewrite entry for this merge */
	if (!ts_chunk_rewrite_get_with_lock(rmi->relid, NULL, &rmi->chunk_rewrite_tid))
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk rewrite entry for \"%s\" does not exist",
						RelationGetRelationName(rmi->rel))));
	}

	/* Now that we know the relations still exist, they can be
	 * closed. We just need the locks. */
	table_close(rmi->rel, NoLock);
	rmi->rel = NULL;
}

static bool
is_relation_locktag(const LOCKTAG *tag, const Oid *relids, int nrelids)
{
	if (tag->locktag_type != LOCKTAG_RELATION || tag->locktag_field1 != MyDatabaseId)
	{
		return false;
	}

	for (int i = 0; i < nrelids; i++)
	{
		if (tag->locktag_field2 == relids[i])
		{
			return true;
		}
	}

	return false;
}

/*
 * Check if another backend holds a lock on one of the relations while
 * waiting for a stronger lock on one of them.
 *
 * Such a backend is typically a DML statement that locked the chunk with
 * AccessShareLock during planning and now waits for RowExclusiveLock behind
 * our ExclusiveLock. Upgrading our lock to AccessExclusiveLock would then
 * deadlock.
 */
static bool
relations_have_upgrading_locker(const Oid *relids, int nrelids)
{
	LockData *lockdata = GetLockStatusData();

	for (int i = 0; i < lockdata->nelements; i++)
	{
		const LockInstanceData *waiter = &lockdata->locks[i];

		if (waiter->waitLockMode == NoLock || waiter->pid == MyProcPid ||
			!is_relation_locktag(&waiter->locktag, relids, nrelids))
		{
			continue;
		}

		for (int j = 0; j < lockdata->nelements; j++)
		{
			const LockInstanceData *holder = &lockdata->locks[j];

			if (holder->pid == waiter->pid && holder->holdMask != 0 &&
				is_relation_locktag(&holder->locktag, relids, nrelids))
			{
				return true;
			}
		}
	}

	return false;
}

/*
 * Upgrade the locks on the rewritten relations to AccessExclusiveLock
 * without deadlocking with writers that wait for our ExclusiveLock.
 *
 * A writer that already holds a weaker lock on a relation and waits for a
 * stronger one cannot make progress until we release our ExclusiveLock, so
 * waiting for it would deadlock. Give up the rewrite instead, since the
 * writer should win over a maintenance operation. Writers that arrive after
 * we queue for the lock wait behind us and do not form a cycle.
 */
static void
lock_rels_for_swap(RelationMergeInfo *relinfos, RelationMergeInfo *crelinfos, int nrelids)
{
	Oid *relids = palloc(sizeof(Oid) * nrelids * 2);
	int n = 0;

	for (int i = 0; i < nrelids; i++)
	{
		relids[n++] = relinfos[i].relid;

		if (OidIsValid(crelinfos[i].relid))
		{
			relids[n++] = crelinfos[i].relid;
		}
	}

	for (int i = 0; i < n; i++)
	{
		if (ConditionalLockRelationOid(relids[i], AccessExclusiveLock))
		{
			continue;
		}

		if (relations_have_upgrading_locker(relids, n))
		{
			ereport(ERROR,
					(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
					 errmsg("could not swap in the rewritten chunk \"%s\"",
							get_rel_name(relinfos[0].relid)),
					 errdetail("Another transaction is waiting to modify the chunk."),
					 errhint("Retry when the chunk is not modified concurrently.")));
		}

		LockRelationOid(relids[i], AccessExclusiveLock);
	}

	pfree(relids);
}

static void
lock_merged_rels(Oid hyper_relid, RelationMergeInfo *relinfos, RelationMergeInfo *crelinfos,
				 int nrelids, LOCKMODE lockmode, bool avoid_upgrade_deadlock)
{
	Relation hyper_rel = try_relation_open(hyper_relid, ShareUpdateExclusiveLock);

	if (NULL == hyper_rel)
	{
		const RelationMergeInfo *rmi = &relinfos[0];

		if (NULL != rmi->rel)
		{
			elog(WARNING,
				 "dangling chunk \"%s\" remains, can't fix",
				 RelationGetRelationName(rmi->rel));
		}

		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("hypertable was removed concurrently")));
	}

	if (avoid_upgrade_deadlock)
	{
		Assert(lockmode == AccessExclusiveLock);
		lock_rels_for_swap(relinfos, crelinfos, nrelids);
	}

	for (int i = 0; i < nrelids; i++)
	{
		relock_rel(hyper_rel, &relinfos[i], lockmode);

		if (OidIsValid(crelinfos[i].relid))
		{
			relock_rel(hyper_rel, &crelinfos[i], lockmode);
		}
	}

	table_close(hyper_rel, NoLock);
}

/*
 * Relock the new relation heaps.
 *
 * This lock is taken in the second transaction before these heaps
 * are swapped with the old heaps.
 */
static void
relock_new_rels(Oid new_relid, Oid new_crelid, LOCKMODE lockmode)
{
	/*
	 * Re-lock the new heaps, including any toast tables.
	 */
	Relation new_rel = try_table_open(new_relid, lockmode);

	if (NULL == new_rel)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("new heap was removed concurrently during chunk merge")));
	}

	if (OidIsValid(new_rel->rd_rel->reltoastrelid))
	{
		Relation new_toast_rel = table_open(new_rel->rd_rel->reltoastrelid, lockmode);
		List *indexes = RelationGetIndexList(new_toast_rel);
		ListCell *lc;

		foreach (lc, indexes)
		{
			Oid indexrelid = lfirst_oid(lc);
			LockRelationOid(indexrelid, lockmode);
		}
		table_close(new_toast_rel, NoLock);
	}

	table_close(new_rel, NoLock);

	if (OidIsValid(new_crelid))
	{
		Relation new_crel = try_table_open(new_crelid, lockmode);

		if (NULL == new_crel)
		{
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("new compressed heap was removed concurrently during chunk merge")));
		}

		if (OidIsValid(new_crel->rd_rel->reltoastrelid))
		{
			Relation new_toast_crel = table_open(new_crel->rd_rel->reltoastrelid, lockmode);

			List *indexes = RelationGetIndexList(new_toast_crel);
			ListCell *lc;

			foreach (lc, indexes)
			{
				Oid indexrelid = lfirst_oid(lc);
				LockRelationOid(indexrelid, lockmode);
			}
			table_close(new_toast_crel, NoLock);
		}

		table_close(new_crel, NoLock);
	}
}

/*
 * Merge N chunk relations into one chunk based on Oids.
 *
 * The input chunk relations are ordered according to partition ranges and the
 * "first" relation in that ordered list will be "kept" to hold the merged
 * data. The merged chunk will have its partition ranges updated to cover the
 * ranges of all the merged chunks.
 *
 * The merge happens via a heap rewrite, followed by a heap swap, essentially
 * the same approach implemented by CLUSTER and VACUUM FULL, but applied on
 * several relations in the same operation (many to one).
 *
 *
 * The heap swap approach handles visibility across all PG isolation levels,
 * as implemented by the cluster code.
 *
 * In the first step, all data from each chunk is written to a temporary heap
 * (accounting for vacuum, half-dead/visible, and frozen tuples). In the
 * second step, a heap swap is performed on one of the chunks and all metadata
 * is rewritten to handle, e.g., new partition ranges. Finally, the old chunks
 * are dropped, except for the chunk that received the heap swap.
 *
 * To be able to merge, the function checks that:
 *
 * - all relations are tables (not, e.g,, views)
 * - all relations use same (or compatible) storage on disk
 * - all relations are chunks (and not, e.g., foreign/OSM chunks)
 *
 * Compressed chunks can be merged, and in that case the non-compressed chunk
 * and the (internal) compressed chunk are merged in separate
 * steps. Currently, the merge does not move and recompress data across the
 * two relations so whatever data was compressed or not compressed prior to
 * the merge will remain in the same state after the merge.
 */
typedef enum ChunkRewriteOp
{
	CHUNK_REWRITE_MERGE,
	CHUNK_REWRITE_COMPRESS,			/* Compress with ExclusiveLock */
	CHUNK_REWRITE_COMPRESS_CATCHUP, /* Compress with catch-up of inserts */
} ChunkRewriteOp;

static const char *const chunk_rewrite_op_names[] = {
	[CHUNK_REWRITE_MERGE] = "merge_chunks",
	[CHUNK_REWRITE_COMPRESS] = "compress_hypercore_chunk",
	[CHUNK_REWRITE_COMPRESS_CATCHUP] = "compress_hypercore_chunk",
};

static void chunk_rewrite_chunks(FunctionCallInfo fcinfo, ArrayType *chunks_array,
								 bool concurrently, ChunkRewriteOp op);

Datum
chunk_merge_chunks(PG_FUNCTION_ARGS)
{
	ArrayType *chunks_array = PG_ARGISNULL(0) ? NULL : PG_GETARG_ARRAYTYPE_P(0);
	bool concurrently = (PG_NARGS() > 1 && !PG_ARGISNULL(1)) ? PG_GETARG_BOOL(1) : false;

	chunk_rewrite_chunks(fcinfo, chunks_array, concurrently, CHUNK_REWRITE_MERGE);

	PG_RETURN_VOID();
}

/*
 * Compress a Hypercore chunk by rewriting it.
 *
 * This is a "merge" of a single chunk that compresses all rows visible to
 * every snapshot into frozen batches. It uses the concurrent merge protocol:
 * writers are blocked by an ExclusiveLock during the rewrite while readers
 * continue, and an AccessExclusiveLock is only taken in a second transaction
 * to swap in the new relations.
 *
 * With concurrently, the rewrite takes only a ShareUpdateExclusiveLock, so
 * that writers can continue, and inserts that happen during the rewrite are
 * caught up with via logical decoding. See hypercore_catchup.c.
 */
Datum
chunk_compress_hypercore_chunk(PG_FUNCTION_ARGS)
{
	Oid relid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);
	bool concurrently = PG_ARGISNULL(1) ? false : PG_GETARG_BOOL(1);
	Datum relid_datum = ObjectIdGetDatum(relid);

	if (!OidIsValid(relid))
	{
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid chunk")));
	}

	if (concurrently && !hypercore_catchup_supported())
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("concurrent compression of hypercore chunks requires PostgreSQL 19 or "
						"later")));
	}

	ArrayType *chunks_array =
		construct_array(&relid_datum, 1, REGCLASSOID, sizeof(Oid), true, TYPALIGN_INT);

	chunk_rewrite_chunks(fcinfo,
						 chunks_array,
						 true,
						 concurrently ? CHUNK_REWRITE_COMPRESS_CATCHUP : CHUNK_REWRITE_COMPRESS);

	PG_RETURN_VOID();
}

/*
 * Rewrite one or more chunks into one chunk.
 *
 * Used for merging chunks and for compressing a Hypercore chunk, which is a
 * merge of a single chunk that always uses the Hypercore rewrite.
 */
static void
chunk_rewrite_chunks(FunctionCallInfo fcinfo, ArrayType *chunks_array, bool concurrently,
					 ChunkRewriteOp op)
{
	const char *opname = chunk_rewrite_op_names[op];
	Datum *relids;
	bool *nulls;
	int nrelids;
	RelationMergeInfo *relinfos;
	RelationMergeInfo *crelinfos; /* For compressed relations */
	Oid hypertable_relid = InvalidOid;
	NameData hypertable_name;
	int32 hypertable_id = INVALID_HYPERTABLE_ID;
	Hypercube *merged_cube = NULL;
	const Hypercube *prev_cube = NULL;
	int mergeindex = -1;
	MemoryContext merge_cxt = NULL;
	List *rellocks = NIL;
	bool is_compress = (op != CHUNK_REWRITE_MERGE);
	bool catchup_mode = (op == CHUNK_REWRITE_COMPRESS_CATCHUP);
	HypercoreCatchup *catchup = NULL;
	/*
	 * In catch-up mode, the rewrite only blocks other rewrites, vacuum, and
	 * DDL, but not writers. Otherwise, the concurrent mode blocks writers
	 * but not readers.
	 */
	LOCKMODE lockmode = catchup_mode ? ShareUpdateExclusiveLock :
						concurrently ? ExclusiveLock :
									   AccessExclusiveLock;

	PreventCommandIfReadOnly(opname);

	if (concurrently)
	{
		bool nonatomic = fcinfo->context && IsA(fcinfo->context, CallContext) &&
						 !castNode(CallContext, fcinfo->context)->atomic;

		PreventInTransactionBlock(nonatomic, opname);
	}

	if (chunks_array == NULL)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("no chunks to merge specified")));
	}

	deconstruct_array(chunks_array,
					  REGCLASSOID,
					  sizeof(Oid),
					  true,
					  TYPALIGN_INT,
					  &relids,
					  &nulls,
					  &nrelids);

	if (op == CHUNK_REWRITE_MERGE && nrelids < 2)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("must specify at least two chunks to merge")));
	}

	/* Create a private memory context that will survive transaction boundaries */
	merge_cxt = AllocSetContextCreate(PortalContext, "MergeChunksConcurrent", ALLOCSET_SMALL_SIZES);
	/*
	 * The RelationMergeInfos are allocated on the Portal context since they
	 * need to survive across transactions in case of merge with
	 * "concurrently".
	 */
	relinfos = MemoryContextAllocZero(merge_cxt, sizeof(struct RelationMergeInfo) * nrelids);
	crelinfos = MemoryContextAllocZero(merge_cxt, sizeof(struct RelationMergeInfo) * nrelids);

	/* Sort relids array in order to find duplicates and lock relations in
	 * consistent order to avoid deadlocks. It doesn't matter that we don't
	 * order the nulls array the same since we only care about all relids
	 * being non-null. */
	qsort(relids, nrelids, sizeof(Datum), oid_cmp);

	/* Step 1: Do sanity checks and then prepare to sort rels in consistent order. */
	for (int i = 0; i < nrelids; i++)
	{
		Oid relid = DatumGetObjectId(relids[i]);
		RelationMergeInfo *relinfo = &relinfos[i];
		Chunk *chunk;
		Relation rel;
		ScanTupLock slice_lock = {
			.lockmode = LockTupleKeyShare,
			.waitpolicy = LockWaitBlock,
			.lockflags = TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
		};

		if (nulls[i] || !OidIsValid(relid))
		{
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid relation")));
		}

		if (i > 0 && DatumGetObjectId(relids[i]) == DatumGetObjectId(relids[i - 1]))
		{
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("duplicate relation \"%s\" in merge",
							get_rel_name(DatumGetObjectId(relids[i])))));
		}

		/* Lock the relation before doing other checks that can lock dependent
		 * objects (this can otherwise lead to deadlocks with concurrent
		 * operations). Note that if we take ExclusiveLock here to allow
		 * readers while we are rewriting/merging the relations, the lock
		 * needs to be upgraded to an AccessExclusiveLock later. This can also
		 * lead to deadlocks.
		 *
		 * Ideally, we should probably take locks on all dependent objects as
		 * well, at least on chunk-related objects that will be
		 * dropped. Otherwise, that might also cause deadlocks later. For
		 * example, if doing a concurrent DROP TABLE on one of the chunks will
		 * lead to deadlock because it grabs locks on all dependencies before
		 * dropping.
		 *
		 * However, for now we won't do that because that requires scanning
		 * pg_depends and concurrent operations will probably fail anyway if
		 * we remove the objects. We might as well fail with a deadlock.
		 */
		ts_check_relation_owner(relid, false);
		chunk = ts_chunk_get_by_relid_locked(relid, lockmode, &slice_lock, false);

		if (chunk == NULL)
		{
			/*
			 * The relation is not a chunk, or it was deleted. Use
			 * try_relation_open() to figure out which case. It will
			 * automatically check that the relation still exists after the
			 * lock is acquired. We only need AccessShareLock here since we
			 * know the relation isn't a chunk and we only want to generate an
			 * informative error.
			 */
			rel = try_relation_open(relid, AccessShareLock);

			if (rel)
			{
				bool is_table = (rel->rd_rel->relkind == RELKIND_RELATION);
				relation_close(rel, AccessShareLock);

				if (is_table)
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 op == CHUNK_REWRITE_MERGE ?
								 errmsg("can only merge hypertable chunks") :
								 errmsg("\"%s\" is not a chunk", get_rel_name(relid))));
				}
				else
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("cannot merge non-table relations")));
				}
			}
			else
			{
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_TABLE),
						 errmsg("chunk does not exist"),
						 errdetail("The relation with OID %u might have been removed "
								   "by a concurrent merge or other operation.",
								   relid)));
			}
		}

		if (chunk->fd.osm_chunk)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot merge OSM chunks")));
		}

		if (ts_chunk_is_frozen(chunk))
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot merge frozen chunk \"%s.%s\" scheduled for tiering",
							ts_chunk_get_schema_name(chunk),
							ts_chunk_get_table_name(chunk)),
					 errhint("Untier the chunk before merging.")));
		}

		/*
		 * Clean up after a failed earlier rewrite of the chunk and its
		 * compressed relation, if any.
		 */
		Oid rewrite_relids[] = {
			relid,
			ts_chunk_is_compressed(chunk) ? ts_relation_get_compressed_relid(chunk->fd.relid) :
											InvalidOid,
		};

		for (size_t r = 0; r < lengthof(rewrite_relids); r++)
		{
			if (!OidIsValid(rewrite_relids[r]))
			{
				continue;
			}

			switch (ts_chunk_rewrite_delete(rewrite_relids[r], true))
			{
				case ChunkRewriteOngoing:
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_IN_USE),
							 errmsg("chunk is being rewritten by another process")));
					break;
				case ChunkRewriteEntryDeleted:
				case ChunkRewriteEntryDeletedAndTableDropped:
				case ChunkRewriteEntryDoesNotExist:
					break;
			}
		}

		/* Chunk already locked so we can get the relation directly from the cache */
		rel = table_open(relid, NoLock);

		/* Only owner is allowed to merge */
		if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
		{
			aclcheck_error(ACLCHECK_NOT_OWNER,
						   get_relkind_objtype(rel->rd_rel->relkind),
						   get_rel_name(relid));
		}

		/* Lock toast table to prevent it from being concurrently vacuumed */
		if (rel->rd_rel->reltoastrelid)
		{
			LockRelationOid(rel->rd_rel->reltoastrelid, lockmode);
		}

		/* Add heap relation to the list of locked relations. We need this to
		 * later grab session locks. */
		rellocks = append_rellock(rellocks, rel, lockmode, merge_cxt);

		/*
		 * Check for active uses of the relation in the current transaction,
		 * including open scans and pending AFTER trigger events.
		 */
		CheckTableNotInUse(rel, opname);

		if (!merge_chunks_multidim_allowed())
		{
			Cache *hcache;
			Hypertable *ht = ts_hypertable_cache_get_cache_and_entry(chunk->hypertable_relid,
																	 CACHE_FLAG_NONE,
																	 &hcache);
			Ensure(ht, "missing hypertable for chunk");

			if (ht->fd.num_dimensions > 1)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot merge chunk in multi-dimensional hypertable")));
			}

			ts_cache_release(&hcache);
		}

		/*
		 * Lock also internal compressed relation, if it exists.
		 *
		 * Don't fill in its MergeRelInfo until we sort relations in partition
		 * order below, because the compressed relations need to be in the
		 * same order.
		 */
		if (ts_chunk_is_compressed(chunk))
		{
			/*
			 * The merge clears stored column defaults, so compressed data
			 * that relies on them is rebuilt once the merge is validated.
			 */
			relinfo->rebuild_compressed = compressed_chunk_uses_missing_values(rel);

			if (!relinfo->rebuild_compressed)
			{
				Oid crelid = ts_relation_get_compressed_relid(chunk->fd.relid);
				Relation crel = table_open(crelid, lockmode);
				rellocks = append_rellock(rellocks, crel, lockmode, merge_cxt);
				table_close(crel, NoLock);
			}

			if (mergeindex == -1)
			{
				mergeindex = i;
			}

			/* Read compression chunk size stats */
			bool found = ts_compression_chunk_size_get(chunk->fd.id, &relinfo->ccs);

			if (!found)
			{
				elog(WARNING,
					 "missing compression chunk size stats for compressed chunk \"%s\"",
					 ts_chunk_get_table_name(chunk));
			}
		}

		if (hypertable_id == INVALID_HYPERTABLE_ID)
		{
			hypertable_id = chunk->fd.hypertable_id;
			hypertable_relid = chunk->hypertable_relid;
			namestrcpy(&hypertable_name, get_rel_name(hypertable_relid));
		}
		else if (hypertable_id != chunk->fd.hypertable_id)
		{
			Assert(i > 0);

			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot merge chunks across different hypertables"),
					 errdetail("Chunk \"%s\" is part of hypertable \"%s\" while chunk \"%s\" is "
							   "part of hypertable \"%s\"",
							   get_rel_name(chunk->fd.relid),
							   get_rel_name(chunk->hypertable_relid),
							   get_rel_name(relinfos[i - 1].chunk->fd.relid),
							   get_rel_name(relinfos[i - 1].chunk->hypertable_relid))));
		}

		/* All chunks must have slices for the same dimensions */
		if (i > 0)
		{
			const Hypercube *first_cube = relinfos[0].chunk->cube;
			bool same_dimensions = chunk->cube->num_slices == first_cube->num_slices;

			for (int s = 0; same_dimensions && s < first_cube->num_slices; s++)
			{
				same_dimensions = chunk->cube->slices[s]->fd.dimension_id ==
								  first_cube->slices[s]->fd.dimension_id;
			}

			if (!same_dimensions)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot merge chunks with different dimensions"),
						 errdetail("Chunk \"%s\" and chunk \"%s\" have slices in different "
								   "dimensions.",
								   get_rel_name(chunk->fd.relid),
								   get_rel_name(relinfos[0].chunk->fd.relid))));
			}
		}

		/*
		 * It might not be possible to merge two chunks with different
		 * storage, so better safe than sorry for now.
		 */
		Oid amoid = rel->rd_rel->relam;

		if (amoid != HEAP_TABLE_AM_OID && !ts_is_hypercore_am(amoid))
		{
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("access method \"%s\" is not supported for merge",
							get_am_name(amoid))));
		}

		if (is_compress && !ts_is_hypercore_am(amoid))
		{
			ereport(ERROR,
					(errcode(ERRCODE_WRONG_OBJECT_TYPE),
					 errmsg("chunk \"%s\" is not using hypercore", get_rel_name(relid)),
					 errhint("Convert the chunk with ALTER TABLE ... SET ACCESS METHOD "
							 "hypercore.")));
		}

		relinfo->relid = relid;
		relinfo->rel = rel;
		relinfo->relpersistence = rel->rd_rel->relpersistence;
		/*
		 * Make sure the chunk is on the merge_cxt to survive
		 * transaction when merge is concurrent
		 */
		MemoryContext old_mcxt = MemoryContextSwitchTo(merge_cxt);
		relinfo->chunk = ts_chunk_copy(chunk);
		MemoryContextSwitchTo(old_mcxt);
	}

	/* No compressed chunk found, so use index 0 for resulting merged chunk */
	if (mergeindex == -1)
	{
		mergeindex = 0;
	}

	relinfos[mergeindex].isresult = true;

	/* Sort rels in partition order (in case of chunks). This is necessary to
	 * validate that a merge is possible. */
	qsort(relinfos, nrelids, sizeof(RelationMergeInfo), cmp_relations);

	/*
	 * Step 2: Check alignment/mergeability and create the merged hypercube
	 * (partition ranges).
	 *
	 * Also, create the final MergeRelationInfo array for any compressed
	 * chunks in the same sort order as the non-compressed ones.
	 */
	for (int i = 0; i < nrelids; i++)
	{
		const Chunk *chunk = relinfos[i].chunk;

		Assert(chunk != NULL);

		if (merged_cube == NULL)
		{
			/*
			 * Make sure the chunk is on the merge_cxt to survive
			 * transaction when merge is concurrent
			 */
			MemoryContext old_mcxt = MemoryContextSwitchTo(merge_cxt);
			merged_cube = ts_hypercube_copy(chunk->cube);
			MemoryContextSwitchTo(old_mcxt);
			Assert(prev_cube == NULL);
		}
		else
		{
			Assert(chunk->cube->num_slices == merged_cube->num_slices);
			Assert(prev_cube != NULL);
			validate_merge_possible(prev_cube, chunk->cube);
			merge_cubes(merged_cube, chunk->cube);
		}

		prev_cube = chunk->cube;
		compute_rel_vacuum_cutoffs(relinfos[i].rel, &relinfos[i].cutoffs);

		/* Need to update the index of the result (merged) relation after
		 * resort */
		if (relinfos[i].isresult)
		{
			mergeindex = i;
		}
	}

	/* Rebuild compressed data that relies on stored column defaults */
	for (int i = 0; i < nrelids; i++)
	{
		RelationMergeInfo *relinfo = &relinfos[i];

		if (!relinfo->rebuild_compressed)
		{
			continue;
		}

		/* Run index expressions as the table owner */
		TSSecurityContext secctx;
		ts_security_context_enter(relinfo->rel->rd_rel->relowner, 0, &secctx);
		rebuild_compressed_chunk(relinfo->chunk);
		ts_security_context_exit(&secctx);

		MemoryContext old_mcxt = MemoryContextSwitchTo(merge_cxt);
		relinfo->chunk = ts_chunk_get_by_relid(relinfo->relid, true);
		MemoryContextSwitchTo(old_mcxt);

		compute_rel_vacuum_cutoffs(relinfo->rel, &relinfo->cutoffs);
	}

	for (int i = 0; i < nrelids; i++)
	{
		const Chunk *chunk = relinfos[i].chunk;

		/*
		 * Fill in the compressed mergerelinfo array here after final sort of
		 * rels so that the two arrays have the same order.
		 */
		if (ts_chunk_is_compressed(chunk))
		{
			RelationMergeInfo *crelinfo = &crelinfos[i];
			/* Merging the compressed relation only needs its relid, not a full Chunk. */
			crelinfo->chunk = NULL;
			crelinfo->relid = ts_relation_get_compressed_relid(chunk->fd.relid);
			crelinfo->rel = table_open(crelinfo->relid, lockmode);
			crelinfo->isresult = relinfos[i].isresult;
			crelinfo->iscompressed_rel = true;
			crelinfo->relpersistence = crelinfo->rel->rd_rel->relpersistence;
			compute_rel_vacuum_cutoffs(crelinfos[i].rel, &crelinfos[i].cutoffs);
			rellocks = append_rellock(rellocks, crelinfo->rel, lockmode, merge_cxt);
		}
	}

	/*
	 * All compressed chunks being merged must share the same compression
	 * settings. Without this check, the heap copy in merge_relinfos rewrites
	 * tuples positionally between chunks whose compressed layouts diverge,
	 * silently corrupting the merged chunk and producing decompression errors
	 * or crashes at read time.
	 */
	{
		const CompressionSettings *result_settings = NULL;
		const Chunk *result_chunk = relinfos[mergeindex].chunk;

		int nrelids_compressed = 0;
		if (ts_chunk_is_compressed(result_chunk))
		{
			result_settings = ts_compression_settings_get(result_chunk->fd.relid);
			nrelids_compressed++;
		}

		for (int i = 0; i < nrelids; i++)
		{
			const Chunk *chunk = relinfos[i].chunk;
			const CompressionSettings *settings;

			if (i == mergeindex || !ts_chunk_is_compressed(chunk))
			{
				continue;
			}

			settings = ts_compression_settings_get(chunk->fd.relid);

			if (result_settings == NULL ||
				!ts_compression_settings_equal(result_settings, settings))
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot merge compressed chunks with different "
								"compression settings"),
						 errdetail("Chunk \"%s\" was compressed with different "
								   "settings than chunk \"%s\".",
								   get_rel_name(chunk->fd.relid),
								   get_rel_name(result_chunk->fd.relid)),
						 errhint("Decompress the affected chunks and recompress them "
								 "with the current compression settings before merging.")));
			}
			nrelids_compressed++;
			/* If we merge unordered chunks into the result chunk, set result as UNORDERED */
			if (ts_chunk_is_unordered(chunk))
			{
				relinfos[mergeindex].isunordered = true;
			}
		}

		/* Do we need to set compressed chunk result as UNORDERED because of possibly overlapping
		 * batches in merged chunks? */
		if (!relinfos[mergeindex].isunordered && nrelids_compressed > 1 &&
			result_settings->fd.orderby)
		{
			Cache *hcache;
			Hypertable *ht = ts_hypertable_cache_get_cache_and_entry(result_chunk->hypertable_relid,
																	 CACHE_FLAG_NONE,
																	 &hcache);
			/* If multidimensional merge is allowed and we have multiple dimensions, need to set
			 * result as UNORDERED */
			if (ht->fd.num_dimensions > 1)
			{
				relinfos[mergeindex].isunordered = true;
			}
			/* If 1st orderby column in compression settings is a non-time-partition column, need to
			 * set result as UNORDERED */
			else
			{
				/* We have only 1 dimension and it is time dimension */
				const Dimension *time_dim =
					ts_hyperspace_get_dimension(ht->space, DIMENSION_TYPE_OPEN, 0);
				/* Is the 1st orderby column a time dimension column? */
				const int16 orderby_pos = ts_array_position(result_settings->fd.orderby,
															NameStr(time_dim->fd.column_name));
				if (orderby_pos != 1)
				{
					relinfos[mergeindex].isunordered = true;
				}
			}
			ts_cache_release(&hcache);
		}
	}

	/*
	 * In catch-up mode, the rewrite reads the chunk with the initial snapshot
	 * of a logical replication slot, which must be taken first thing in a
	 * transaction. Keep the locks across the commit with session locks.
	 */
	if (catchup_mode)
	{
		Assert(nrelids == 1);
		lock_rels_for_session(rellocks);
		close_relinfos(relinfos, nrelids);
		close_relinfos(crelinfos, nrelids);
		commit_and_start_transaction(false);

		MemoryContext old_mcxt = MemoryContextSwitchTo(merge_cxt);
		catchup = hypercore_catchup_begin(relinfos[0].relid, crelinfos[0].relid);
		MemoryContextSwitchTo(old_mcxt);
		PushActiveSnapshot(GetTransactionSnapshot());

		for (int i = 0; i < nrelids; i++)
		{
			relinfos[i].rel = table_open(relinfos[i].relid, lockmode);
			compute_rel_vacuum_cutoffs(relinfos[i].rel, &relinfos[i].cutoffs);

			if (OidIsValid(relinfos[i].rel->rd_rel->reltoastrelid))
			{
				LockRelationOid(relinfos[i].rel->rd_rel->reltoastrelid, lockmode);
			}

			if (OidIsValid(crelinfos[i].relid))
			{
				crelinfos[i].rel = table_open(crelinfos[i].relid, lockmode);
				compute_rel_vacuum_cutoffs(crelinfos[i].rel, &crelinfos[i].cutoffs);
			}
		}
	}

	DEBUG_WAITPOINT("merge_chunks_before_rewrite");

	/*
	 * Step 3: create new heaps and copy all data.
	 *
	 * Now merge all the data into a new temporary heap relation. Do it
	 * separately for the non-compressed and compressed relations.
	 */
	RelationMergeStats merge_stats, cmerge_stats;
	Oid new_relid = InvalidOid;
	Oid new_crelid = InvalidOid;
	bool hypercore_rewrite = true;

	/*
	 * Hypercore chunks are rewritten together with their compressed
	 * relations, which (re)compresses the merged data. This requires that
	 * all chunks use Hypercore.
	 */
	for (int i = 0; i < nrelids; i++)
	{
		if (!ts_is_hypercore_am(relinfos[i].rel->rd_rel->relam) || crelinfos[i].rel == NULL)
		{
			hypercore_rewrite = false;
			break;
		}
	}

	if (is_compress && !hypercore_rewrite)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s\" has no compressed relation",
						get_rel_name(relinfos[0].relid))));
	}

	if (hypercore_rewrite)
	{
		merge_hypercore_relinfos(relinfos,
								 crelinfos,
								 nrelids,
								 mergeindex,
								 lockmode,
								 &rellocks,
								 &merge_stats,
								 &cmerge_stats,
								 merge_cxt,
								 concurrently,
								 catchup ? GetActiveSnapshot() : NULL,
								 &new_relid,
								 &new_crelid);

		/*
		 * Catch up with the inserts so far, so that the final catch-up with
		 * AccessExclusiveLock is short.
		 */
		if (catchup)
		{
			apply_catchup(catchup,
						  new_relid,
						  new_crelid,
						  &relinfos[mergeindex],
						  &crelinfos[mergeindex],
						  &merge_stats,
						  &cmerge_stats);
		}
	}
	else
	{
		new_relid = merge_relinfos(relinfos,
								   nrelids,
								   mergeindex,
								   lockmode,
								   &rellocks,
								   &merge_stats,
								   merge_cxt,
								   concurrently);
		new_crelid = merge_relinfos(crelinfos,
									nrelids,
									mergeindex,
									lockmode,
									&rellocks,
									&cmerge_stats,
									merge_cxt,
									concurrently);
	}

	/*
	 * From here on we only need the relinfos arrays.
	 */
	pfree(relids);
	pfree(nulls);

	if (concurrently)
	{
		/*
		 * In concurrent mode, get a session-level lock on each chunk table to
		 * protect against modifications across transactions.
		 *
		 * A session lock also allows us to release all locks on other
		 * objects, reducing the risk of deadlocks when we upgrade the
		 * ExclusiveLock session lock to an AccessExclusivelock transaction
		 * lock to do the heap swap.
		 */
		lock_rels_for_session(rellocks);

		DEBUG_WAITPOINT("merge_chunks_before_first_commit");
		commit_and_start_transaction(catchup_mode);

		DEBUG_WAITPOINT("merge_chunks_after_first_commit");

		/*
		 * In new transaction, get a new snapshot and take AccessExclusivelock
		 * on all merge relations.
		 */
		PushActiveSnapshot(GetTransactionSnapshot());
		lock_merged_rels(hypertable_relid,
						 relinfos,
						 crelinfos,
						 nrelids,
						 AccessExclusiveLock,
						 op == CHUNK_REWRITE_COMPRESS);
		relock_new_rels(new_relid, new_crelid, AccessExclusiveLock);

		/*
		 * All writers are done now, so the last catch-up gets all remaining
		 * inserts.
		 */
		if (catchup)
		{
			apply_catchup(catchup,
						  new_relid,
						  new_crelid,
						  &relinfos[mergeindex],
						  &crelinfos[mergeindex],
						  &merge_stats,
						  &cmerge_stats);
			hypercore_catchup_end(catchup);
			catchup = NULL;
		}
	}
	else
	{
		/* Make new table stats visible */
		CommandCounterIncrement();
	}

	/*
	 * Step 4: Finish the merge by swapping relation files.
	 */
	DEBUG_WAITPOINT("merge_chunks_before_heap_swap");

	/*
	 * Delete chunk_rewrite catalog rows for all non-result chunks (both
	 * uncompressed and compressed) before running merge_chunks_finish.
	 *
	 * The cleanup loop in merge_chunks_finish drops the non-result chunks,
	 * which cascades through chunk_tuple_delete -> ts_chunk_rewrite_delete.
	 * That helper interprets a still-alive new_relid as an "orphaned heap"
	 * and drops it -- but mid-merge the new compressed heap (new_crelid) is
	 * still actively in use as the destination for the second
	 * merge_chunks_finish call. Dropping it here would cascade-remove its
	 * indexes and the second swap would fail with a cache-lookup error.
	 *
	 * Preemptively delete only the catalog rows so the cascade has nothing
	 * to act on. The result-chunk row is still cleaned up inside
	 * merge_chunks_finish.
	 */
	if (concurrently)
	{
		for (int i = 0; i < nrelids; i++)
		{
			if (!relinfos[i].isresult && ItemPointerIsValid(&relinfos[i].chunk_rewrite_tid))
			{
				ts_chunk_rewrite_delete_by_tid(&relinfos[i].chunk_rewrite_tid);
			}

			if (!crelinfos[i].isresult && ItemPointerIsValid(&crelinfos[i].chunk_rewrite_tid))
			{
				ts_chunk_rewrite_delete_by_tid(&crelinfos[i].chunk_rewrite_tid);
			}
		}
	}

	if (hypercore_rewrite)
	{
		/*
		 * Swap the compressed relation first, since rebuilding the Hypercore
		 * indexes during the rowstore swap reads the compressed relation.
		 */
		merge_chunks_finish(new_crelid, crelinfos, nrelids, &cmerge_stats, true);
		CommandCounterIncrement();
		merge_chunks_finish(new_relid, relinfos, nrelids, &merge_stats, true);
	}
	else
	{
		merge_chunks_finish(new_relid, relinfos, nrelids, &merge_stats, false);

		if (OidIsValid(new_crelid))
		{
			merge_chunks_finish(new_crelid, crelinfos, nrelids, &cmerge_stats, false);
		}
	}

	/*
	 * Step 5: Update the dimensional metadata and constraints for the chunk
	 * we are keeping. A single chunk keeps its constraints.
	 */
	if (merged_cube && nrelids > 1)
	{
		RelationMergeInfo *result_minfo = &relinfos[mergeindex];
		Assert(result_minfo->chunk);

		DEBUG_WAITPOINT("merge_chunks_before_constraints");
		chunk_update_constraints(result_minfo->chunk, merged_cube);
		ts_hypercube_free(merged_cube);
	}

	/*
	 * Cleanup for concurrent mode.
	 */
	if (concurrently)
	{
		unlock_rels_for_session(rellocks);
		PopActiveSnapshot();
	}

	MemoryContextDelete(merge_cxt);

	DEBUG_ERROR_INJECTION("merge_chunks_fail");
	DEBUG_WAITPOINT("merge_chunks_before_exit");
}
