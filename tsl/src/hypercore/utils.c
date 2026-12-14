/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/genam.h>
#include <access/htup_details.h>
#include <access/table.h>
#include <access/xact.h>
#include <catalog/dependency.h>
#include <catalog/index.h>
#include <catalog/indexing.h>
#include <catalog/objectaddress.h>
#include <catalog/pg_am.h>
#include <catalog/pg_class.h>
#include <catalog/pg_constraint.h>
#include <catalog/pg_index.h>
#include <commands/defrem.h>
#include <nodes/makefuncs.h>
#include <postgres_ext.h>
#include <storage/lmgr.h>
#include <storage/lockdefs.h>
#include <utils/builtins.h>
#include <utils/fmgroids.h>
#include <utils/lsyscache.h>
#include <utils/syscache.h>

#include "compat/compat.h"
#include "chunk.h"
#include "chunk_constraint.h"
#include "chunk_index.h"
#include "extension_constants.h"
#include "foreign_key.h"
#include "hypertable_cache.h"
#include "src/utils.h"
#include "ts_catalog/compression_settings.h"
#include "utils.h"

static List *get_referencing_fk_constraints(Oid relid);

/*
 * Set autovacuum reloption for chunks using hypercore TAM.
 *
 * This function turns autovacuum on or off for the (internal) compressed
 * chunk associated with the hypercore chunk by setting the
 * "autovacuum_enabled" option to "0" (false) or 1 (true). For Hypercore TAM,
 * vacuum is triggered via the TAM on the "main" chunk, which is then relayed
 * to the internal compressed chunk.
 *
 * Note that it is not necessary to clear this reloption when decompressing
 * since that deletes the compressed chunk.
 */
void
hypercore_set_compressed_autovacuum_reloption(Oid relid, bool enabled)
{
	/*
	 * Update the tuple for the compressed chunk and disable autovacuum on
	 * it. This requires locking the relation (to prevent changes to the
	 * definition), but it is sufficient to take an access share lock.
	 */
	Oid compressed_relid = ts_relation_get_compressed_relid(relid);
	Relation compressed_rel = table_open(compressed_relid, AccessShareLock);

	/* We use makeInteger since makeBoolean does not exist prior to PG15 */
	List *options =
		list_make1(makeDefElem("autovacuum_enabled", (Node *) makeInteger(enabled ? 1 : 0), -1));
	ts_relation_set_reloption(compressed_rel, options, AccessShareLock);

	table_close(compressed_rel, AccessShareLock);
}

/*
 * Switch a relation's TAM between heap and hypercore (and vice versa) without
 * rewriting any data in the heap table. This is done by updating the AM in
 * pg_class. When switching to hypercore, this only works if the relation is
 * already using (non-hypercore) compression.
 *
 * Note that indexes need to be rebuilt, which can take some time depending on
 * the number of indexes.
 */
void
hypercore_set_am(const RangeVar *rv, const char *amname)
{
	HeapTuple tp;
	Oid relid = RangeVarGetRelid(rv, NoLock, false);
	Relation class_rel = table_open(RelationRelationId, RowExclusiveLock);
	bool to_hypercore = strcmp(amname, TS_HYPERCORE_TAM_NAME) == 0;

	Ensure(strcmp(amname, "heap") == 0 || to_hypercore,
		   "can only migrate between heap and %s",
		   TS_HYPERCORE_TAM_NAME);

	tp = SearchSysCacheLockedCopy1(RELOID, ObjectIdGetDatum(relid));

	if (HeapTupleIsValid(tp))
	{
		Form_pg_class reltup = (Form_pg_class) GETSTRUCT(tp);
		Oid amoid = get_table_am_oid(amname, false);
		ItemPointerData otid = tp->t_self;

		elog(DEBUG1, "migrating table \"%s\" to %s", get_rel_name(relid), amname);

		reltup->relam = amoid;
		/* Set the new table access method */
		CatalogTupleUpdate(class_rel, &tp->t_self, tp);
		/* Also update pg_am dependency for the relation */

		if (to_hypercore)
		{
			ObjectAddress depender = {
				.classId = RelationRelationId,
				.objectId = relid,
			};
			ObjectAddress referenced = {
				.classId = AccessMethodRelationId,
				.objectId = amoid,
			};

			recordDependencyOn(&depender, &referenced, DEPENDENCY_NORMAL);
		}
		else
		{
			deleteDependencyRecordsForClass(RelationRelationId,
											relid,
											AccessMethodRelationId,
											DEPENDENCY_NORMAL);
		}

		UnlockTuple(class_rel, &otid, InplaceUpdateTupleLock);

		/*
		 * On compressed tables, indexes only contain non-compressed data, so
		 * need to rebuild indexes.
		 */
		ReindexParams params = {
			.options = 0,
			.tablespaceOid = InvalidOid,
		};

#if PG17_GE
		ReindexStmt stmt = { .kind = REINDEX_OBJECT_TABLE,
							 .relation = (RangeVar *) rv,
							 .params = NULL };
		reindex_relation(&stmt, relid, 0, &params);
#else
		reindex_relation(relid, 0, &params);
#endif
	}

	table_close(class_rel, RowExclusiveLock);
}

/*
 * Drop the chunk indexes that have another type on the target table access
 * method, before converting a chunk between heap and Hypercore.
 */
void
hypercore_drop_replaced_chunk_indexes(Oid relid, bool to_hypercore)
{
	const CompressionSettings *settings = NULL;

	if (to_hypercore)
	{
		settings = ts_compression_settings_get(relid);

		if (settings == NULL)
		{
			const Chunk *chunk = ts_chunk_get_by_relid(relid, false);

			if (chunk != NULL)
			{
				settings = ts_compression_settings_get(chunk->hypertable_relid);
			}
		}
	}

	columnar_drop_replaced_chunk_indexes(relid, to_hypercore, settings);
}

/*
 * Drop the chunk indexes that have another type on the target table access
 * method, before converting a chunk between heap and a columnar table access
 * method (Hypercore TAM or Hyperstripe).
 *
 * On a columnar access method, the chunk index of a hypertable btree index
 * is a sparse btree index when the sparse btree supports the index
 * definition with the chunk's compression settings (see
 * ts_chunk_index_use_sparse_btree()), and on heap it is a btree index. The
 * settings are those the chunk is converted with. The dropped indexes are
 * created again with hypercore_create_missing_chunk_indexes() after the
 * conversion, which saves rebuilding them on the new access method before
 * they are replaced.
 *
 * Indexes created directly on the chunk are not changed.
 */
void
columnar_drop_replaced_chunk_indexes(Oid relid, bool to_columnar,
									 const CompressionSettings *settings)
{
	Chunk *chunk = ts_chunk_get_by_relid(relid, false);

	if (chunk == NULL || (to_columnar && settings == NULL))
	{
		return;
	}

	Relation chunkrel = table_open(relid, AccessExclusiveLock);
	Relation htrel = table_open(chunk->hypertable_relid, AccessShareLock);
	List *indexlist = RelationGetIndexList(htrel);
	ObjectAddresses *objects = new_object_addresses();
	const Oid sbtree_amoid = get_index_am_oid("sparse_btree", true);
	bool drop_constraints = false;

	ListCell *lc;

	foreach (lc, indexlist)
	{
		const Oid ht_indexoid = lfirst_oid(lc);
		Oid chunk_indexoid = ts_chunk_index_get_by_hypertable_indexrelid(chunkrel, ht_indexoid);

		if (!OidIsValid(chunk_indexoid))
		{
			continue;
		}

		Relation ht_indexrel = index_open(ht_indexoid, AccessShareLock);
		Relation chunk_indexrel = index_open(chunk_indexoid, AccessShareLock);
		bool drop = false;

		if (to_columnar)
		{
			if (chunk_indexrel->rd_rel->relam == BTREE_AM_OID)
			{
				IndexInfo *indexinfo = BuildIndexInfo(chunk_indexrel);

				drop =
					ts_chunk_index_use_sparse_btree(chunkrel,
													chunk->hypertable_relid,
													ht_indexrel,
													indexinfo,
													OidIsValid(get_index_constraint(ht_indexoid)),
													settings);
			}
		}
		else
		{
			drop = OidIsValid(sbtree_amoid) && chunk_indexrel->rd_rel->relam == sbtree_amoid;
		}

		if (drop)
		{
			const Oid constraintoid = get_index_constraint(chunk_indexoid);
			ObjectAddress addr = {
				.classId = OidIsValid(constraintoid) ? ConstraintRelationId : RelationRelationId,
				.objectId = OidIsValid(constraintoid) ? constraintoid : chunk_indexoid,
			};

			/* A constraint index goes away with its constraint */
			add_exact_object_address(&addr, objects);
			drop_constraints |= OidIsValid(constraintoid);
		}

		index_close(chunk_indexrel, AccessShareLock);
		index_close(ht_indexrel, AccessShareLock);
	}

	/*
	 * Foreign keys that reference the chunk depend on its unique constraints,
	 * so drop them too. They are created again with the constraints.
	 */
	if (drop_constraints)
	{
		ts_chunk_drop_referencing_fk_by_relid(relid);
		CommandCounterIncrement();
	}

	performMultipleDeletions(objects, DROP_RESTRICT, PERFORM_DELETION_INTERNAL);
	free_object_addresses(objects);
	CommandCounterIncrement();

	table_close(htrel, AccessShareLock);
	table_close(chunkrel, NoLock);
}

/*
 * Check if a relation has a unique index.
 */
static bool
has_unique_index(Oid relid)
{
	Relation rel = table_open(relid, AccessShareLock);
	List *indexlist = RelationGetIndexList(rel);
	bool found = false;

	foreach_oid(indexoid, indexlist)
	{
		HeapTuple tuple = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(indexoid));

		if (HeapTupleIsValid(tuple))
		{
			found = ((Form_pg_index) GETSTRUCT(tuple))->indisunique;
			ReleaseSysCache(tuple);
		}

		if (found)
		{
			break;
		}
	}

	list_free(indexlist);
	table_close(rel, AccessShareLock);
	return found;
}

/*
 * Get the foreign key constraints that reference a relation.
 */
static List *
get_referencing_fk_constraints(Oid relid)
{
	Relation conrel = table_open(ConstraintRelationId, AccessShareLock);
	ScanKeyData key;
	List *result = NIL;

	ScanKeyInit(&key,
				Anum_pg_constraint_confrelid,
				BTEqualStrategyNumber,
				F_OIDEQ,
				ObjectIdGetDatum(relid));

	SysScanDesc scan = systable_beginscan(conrel, InvalidOid, false, NULL, 1, &key);
	HeapTuple tuple;

	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		const Form_pg_constraint con = (Form_pg_constraint) GETSTRUCT(tuple);

		if (con->contype == CONSTRAINT_FOREIGN)
		{
			result = lappend_oid(result, con->oid);
		}
	}

	systable_endscan(scan);
	table_close(conrel, AccessShareLock);
	return result;
}

/*
 * Create the chunk indexes of the hypertable indexes that the chunk does not
 * have, with the type of index for the chunk's table access method.
 */
void
hypercore_create_missing_chunk_indexes(Oid relid)
{
	Chunk *chunk = ts_chunk_get_by_relid(relid, false);

	if (chunk == NULL)
	{
		return;
	}

	CommandCounterIncrement();
	ts_chunk_index_create_all(chunk->fd.hypertable_id,
							  chunk->hypertable_relid,
							  chunk->fd.id,
							  relid,
							  InvalidOid);

	/*
	 * Create the unique and primary key constraints that were dropped with
	 * their indexes, and the foreign keys that reference them.
	 */
	Cache *hcache;
	const Hypertable *ht =
		ts_hypertable_cache_get_cache_and_entry(chunk->hypertable_relid, CACHE_FLAG_NONE, &hcache);

	ts_chunk_constraints_create(ht, chunk);
	CommandCounterIncrement();

	/* Only a relation with a unique index can be referenced by a foreign
	 * key. Avoid scanning the whole pg_constraint otherwise. */
	if (has_unique_index(relid) && get_referencing_fk_constraints(relid) == NIL)
	{
		ts_chunk_copy_referencing_fk(ht, chunk);
	}

	ts_cache_release(&hcache);
}
