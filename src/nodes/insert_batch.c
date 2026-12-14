/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */

/*
 * Batched INSERT into chunks with a table access method.
 *
 * ExecInsert() hands a row that can be batched to ts_insert_batch_add()
 * instead of inserting it. The rows of one chunk are collected and inserted
 * with table_multi_insert(), after which their index entries are added and
 * their AFTER ROW triggers queued, as COPY does. The access method decides
 * what to do with a batch; Hypercore compresses it (see
 * hypercore_multi_insert()), so INSERT ... SELECT gets direct compression
 * without anything specific to compression here.
 *
 * A batched row is not visible until its batch is flushed, so batching is
 * limited to statements where nothing can look at the table before then:
 * plain INSERT without ON CONFLICT, without BEFORE ROW or INSTEAD OF
 * triggers, transition tables, or WITH CHECK OPTIONs, and without volatile
 * functions that could query the table. RETURNING is computed when a row is
 * buffered, so it cannot reference system columns other than tableoid.
 */
#include <postgres.h>

#include <access/sysattr.h>
#include <access/tableam.h>
#include <access/tupdesc.h>
#include <catalog/pg_language.h>
#include <catalog/pg_proc.h>
#include <commands/trigger.h>
#include <executor/executor.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/optimizer.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/rel.h>
#include <utils/syscache.h>

#include "compat/compat.h"
#include "chunk.h"
#include "chunk_insert_state.h"
#include "chunk_tuple_routing.h"
#include "cross_module_fn.h"
#include "dimension_slice.h"
#include "guc.h"
#include "hypercube.h"
#include "hypertable.h"
#include "insert_batch.h"
#include "nodes/modify_hypertable.h"
#include "utils.h"

struct InsertBatch
{
	ChunkInsertState *cis; /* Chunk of the buffered rows */
	Hypercube *cube;	   /* Its hypercube */

	/*
	 * Row type of the slots: a copy of the chunk's, since a relation's
	 * descriptor is reference counted, and a reference per slot makes the
	 * resource owner slow.
	 */
	TupleDesc tupdesc;
	TupleTableSlot **slots;
	int nused;
	int nslots;	  /* Slots created, in the chunk's row type */
	int capacity; /* Entries in slots */
	int maxrows;
};

/*
 * Whether a volatile function could see the rows of the statement as it
 * inserts them, by querying the table. Built-in functions, like random() and
 * nextval(), do not.
 */
static bool
function_is_batch_unsafe(Oid funcid, void *context)
{
	HeapTuple tuple;
	Oid prolang;

	if (func_volatile(funcid) != PROVOLATILE_VOLATILE)
	{
		return false;
	}

	tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcid));

	if (!HeapTupleIsValid(tuple))
	{
		return true;
	}

	prolang = ((Form_pg_proc) GETSTRUCT(tuple))->prolang;
	ReleaseSysCache(tuple);

	return prolang != INTERNALlanguageId;
}

static bool
batch_unsafe_walker(Node *node, void *context)
{
	if (node == NULL)
	{
		return false;
	}

	if (check_functions_in_node(node, function_is_batch_unsafe, context))
	{
		return true;
	}

	if (IsA(node, Query))
	{
		return query_tree_walker((Query *) node, batch_unsafe_walker, context, 0);
	}

	return expression_tree_walker(node, batch_unsafe_walker, context);
}

/*
 * Plan-time check: whether an INSERT query can be batched as far as the
 * query itself goes.
 */
bool
ts_insert_batch_query_is_safe(Query *parse)
{
	if (parse->commandType != CMD_INSERT || parse->onConflict != NULL)
	{
		return false;
	}

	return !batch_unsafe_walker((Node *) parse, NULL);
}

static bool
returning_uses_system_columns(ModifyTableState *mtstate)
{
	ModifyTable *mt = castNode(ModifyTable, mtstate->ps.plan);
	Bitmapset *attnos = NULL;
	int attno = -1;

	if (mt->returningLists == NIL)
	{
		return false;
	}

	pull_varattnos((Node *) linitial(mt->returningLists),
				   mtstate->resultRelInfo->ri_RangeTableIndex,
				   &attnos);

	while ((attno = bms_next_member(attnos, attno)) >= 0)
	{
		AttrNumber sysattno = attno + FirstLowInvalidHeapAttributeNumber;

		if (sysattno < 0 && sysattno != TableOidAttributeNumber)
		{
			return true;
		}
	}

	return false;
}

/*
 * Execution-time check: whether the statement can batch rows.
 */
bool
ts_insert_batch_statement_allowed(ModifyHypertableState *state, bool plan_safe)
{
	ModifyTableState *mtstate = linitial_node(ModifyTableState, state->cscan_state.custom_ps);
	ResultRelInfo *rri = mtstate->resultRelInfo;

	if (!plan_safe || mtstate->operation != CMD_INSERT || state->columnstore_insert ||
		ts_guc_hypercore_direct_compress_min_rows <= 0 ||
		ts_guc_direct_compress_insert_tuple_sort_limit <= 1)
	{
		return false;
	}

	if (mtstate->mt_transition_capture != NULL || rri->ri_WithCheckOptions != NIL)
	{
		return false;
	}

	return !returning_uses_system_columns(mtstate);
}

/*
 * Whether rows of the chunk can be batched. Only chunks with a table access
 * method other than heap gain from it.
 */
bool
ts_insert_batch_chunk_allowed(ModifyHypertableState *state, ChunkInsertState *cis)
{
	ResultRelInfo *rri = cis->result_relation_info;
	TriggerDesc *trigdesc = rri->ri_TrigDesc;

	if (!state->insert_batching || !cis->use_tam)
	{
		return false;
	}

	if (trigdesc != NULL && (trigdesc->trig_insert_before_row ||
							 trigdesc->trig_insert_instead_row || trigdesc->trig_insert_new_table))
	{
		return false;
	}

	return rri->ri_WithCheckOptions == NIL;
}

static void
drop_slots(InsertBatch *batch)
{
	for (int i = 0; i < batch->nslots; i++)
	{
		ExecDropSingleTupleTableSlot(batch->slots[i]);
	}

	batch->nslots = 0;

	if (batch->tupdesc != NULL)
	{
		FreeTupleDesc(batch->tupdesc);
		batch->tupdesc = NULL;
	}
}

/*
 * Buffer a row of a chunk. The caller has run everything that comes before
 * the table insert, such as BEFORE ROW triggers and constraint checks.
 */
void
ts_insert_batch_add(ModifyHypertableState *state, ChunkInsertState *cis, TupleTableSlot *slot)
{
	EState *estate = state->cscan_state.ss.ps.state;
	InsertBatch *batch = state->insert_batch;

	if (batch == NULL)
	{
		MemoryContext oldmcxt = MemoryContextSwitchTo(estate->es_query_cxt);

		batch = palloc0(sizeof(InsertBatch));
		batch->maxrows = ts_guc_direct_compress_insert_tuple_sort_limit;
		batch->capacity = Min(batch->maxrows, 1000);
		batch->slots = palloc(sizeof(TupleTableSlot *) * batch->capacity);
		state->insert_batch = batch;
		MemoryContextSwitchTo(oldmcxt);
	}

	if (batch->cis != cis)
	{
		MemoryContext oldmcxt;
		Chunk *chunk;

		ts_insert_batch_flush(state);
		drop_slots(batch);

		if (batch->cube != NULL)
		{
			pfree(batch->cube);
		}

		oldmcxt = MemoryContextSwitchTo(estate->es_query_cxt);
		chunk = ts_chunk_get_by_id(cis->chunk_id, true);
		batch->cube = ts_hypercube_copy(chunk->cube);
		MemoryContextSwitchTo(oldmcxt);
		batch->cis = cis;
	}

	if (batch->nused == batch->nslots)
	{
		MemoryContext oldmcxt = MemoryContextSwitchTo(estate->es_query_cxt);

		if (batch->tupdesc == NULL)
		{
			batch->tupdesc = CreateTupleDescCopyConstr(RelationGetDescr(cis->rel));
			Assert(batch->tupdesc->tdrefcount == -1);
		}

		if (batch->nslots == batch->capacity)
		{
			batch->capacity = Min(batch->capacity * 2, batch->maxrows);
			batch->slots = repalloc(batch->slots, sizeof(TupleTableSlot *) * batch->capacity);
		}

		batch->slots[batch->nslots++] = MakeSingleTupleTableSlot(batch->tupdesc, &TTSOpsVirtual);
		MemoryContextSwitchTo(oldmcxt);
	}

	ExecCopySlot(batch->slots[batch->nused], slot);
	batch->slots[batch->nused]->tts_tableOid = RelationGetRelid(cis->rel);
	batch->nused++;

	if (batch->nused >= batch->maxrows)
	{
		ts_insert_batch_flush(state);
	}
}

/*
 * Flush the batch before a row is routed to another chunk. Routing can
 * close the insert state of the batch's chunk, so this must happen before.
 */
void
ts_insert_batch_flush_for_point(ModifyHypertableState *state, const Point *point)
{
	InsertBatch *batch = state->insert_batch;

	if (batch == NULL || batch->nused == 0)
	{
		return;
	}

	for (int i = 0; i < batch->cube->num_slices; i++)
	{
		if (ts_dimension_slice_cmp_coordinate(batch->cube->slices[i], point->coordinates[i]) != 0)
		{
			ts_insert_batch_flush(state);
			return;
		}
	}
}

/*
 * Indexes with one entry per compressed segment add nothing for the
 * compressed rows after the first of a segment, so those rows go only to
 * the other indexes, through a copy of the result relation that lists only
 * them. Returns whether the result relation has such indexes, and so
 * whether row_rri is set.
 *
 * Callers that index rows this way pass TS_TABLE_INSERT_SEGMENT_INDEXES_ONCE
 * to table_multi_insert().
 */
bool
ts_insert_batch_row_index_rri(ResultRelInfo *rri, ResultRelInfo *row_rri)
{
	Relation rel = rri->ri_RelationDesc;
	bool per_segment = false;

	if (rri->ri_NumIndices == 0 || ts_cm_functions->index_is_per_segment == NULL ||
		!ts_is_hypercore_am(rel->rd_rel->relam))
	{
		return false;
	}

	*row_rri = *rri;
	row_rri->ri_IndexRelationDescs = palloc(sizeof(Relation) * rri->ri_NumIndices);
	row_rri->ri_IndexRelationInfo = palloc(sizeof(IndexInfo *) * rri->ri_NumIndices);
	row_rri->ri_NumIndices = 0;

	for (int i = 0; i < rri->ri_NumIndices; i++)
	{
		Relation index = rri->ri_IndexRelationDescs[i];

		if (index != NULL && ts_cm_functions->index_is_per_segment(index))
		{
			per_segment = true;
			continue;
		}

		row_rri->ri_IndexRelationDescs[row_rri->ri_NumIndices] = index;
		row_rri->ri_IndexRelationInfo[row_rri->ri_NumIndices] = rri->ri_IndexRelationInfo[i];
		row_rri->ri_NumIndices++;
	}

	return per_segment;
}

/*
 * Insert the index entries of an inserted row. A compressed row goes to the
 * indexes with entries per row, and the first row of a segment also adds the
 * segment's entries to the indexes with entries per segment. Returns the
 * indexes to recheck, as ExecInsertIndexTuples() does.
 */
List *
ts_insert_batch_insert_index_tuples(ResultRelInfo *rri, ResultRelInfo *row_rri, bool use_row_rri,
									TupleTableSlot *slot, EState *estate)
{
	const int32 segment_row = use_row_rri ? ts_cm_functions->tid_segment_row(&slot->tts_tid) : 0;
	List *recheck_indexes = NIL;

	if (segment_row == 0)
	{
		if (rri->ri_NumIndices > 0)
		{
			recheck_indexes =
				ExecInsertIndexTuplesCompat(rri, slot, estate, false, false, NULL, NIL, false);
		}

		return recheck_indexes;
	}

	if (row_rri->ri_NumIndices > 0)
	{
		recheck_indexes =
			ExecInsertIndexTuplesCompat(row_rri, slot, estate, false, false, NULL, NIL, false);
	}

	if (segment_row == 1)
	{
		for (int i = 0; i < rri->ri_NumIndices; i++)
		{
			Relation index = rri->ri_IndexRelationDescs[i];

			if (index != NULL && ts_cm_functions->index_is_per_segment(index))
			{
				ts_cm_functions->segment_index_insert(index,
													  rri->ri_IndexRelationInfo[i],
													  rri->ri_RelationDesc,
													  slot,
													  estate);
			}
		}
	}

	return recheck_indexes;
}

/*
 * Insert the buffered rows, add their index entries, and queue their AFTER
 * ROW triggers.
 */
void
ts_insert_batch_flush(ModifyHypertableState *state)
{
	InsertBatch *batch = state->insert_batch;
	EState *estate = state->cscan_state.ss.ps.state;

	if (batch == NULL || batch->nused == 0)
	{
		return;
	}

	ResultRelInfo *rri = batch->cis->result_relation_info;
	TriggerDesc *trigdesc = rri->ri_TrigDesc;
	bool after_row_triggers = trigdesc != NULL && trigdesc->trig_insert_after_row;
	bool invalidate = state->has_continuous_aggregate && !ts_guc_skip_cagg_invalidation;
	MemoryContext oldmcxt = MemoryContextSwitchTo(GetPerTupleMemoryContext(estate));

	table_multi_insert(rri->ri_RelationDesc,
					   batch->slots,
					   batch->nused,
					   estate->es_output_cid,
					   TS_TABLE_INSERT_SEGMENT_INDEXES_ONCE,
					   NULL);

	ResultRelInfo row_rri;
	bool use_row_rri = ts_insert_batch_row_index_rri(rri, &row_rri);

	for (int i = 0; i < batch->nused; i++)
	{
		TupleTableSlot *slot = batch->slots[i];
		List *recheck_indexes =
			ts_insert_batch_insert_index_tuples(rri, &row_rri, use_row_rri, slot, estate);

		if (after_row_triggers)
		{
			ExecARInsertTriggers(estate, rri, slot, recheck_indexes, NULL);
		}

		list_free(recheck_indexes);

		if (invalidate)
		{
			bool should_free;
			HeapTuple tuple = ExecFetchSlotHeapTuple(slot, false, &should_free);

			ts_cm_functions->continuous_agg_dml_invalidate(state->ht->fd.id,
														   rri->ri_RelationDesc,
														   tuple,
														   NULL,
														   false);
			if (should_free)
			{
				heap_freetuple(tuple);
			}
		}

		ExecClearTuple(slot);
	}

	batch->nused = 0;
	MemoryContextSwitchTo(oldmcxt);
}

void
ts_insert_batch_end(ModifyHypertableState *state)
{
	InsertBatch *batch = state->insert_batch;

	if (batch == NULL)
	{
		return;
	}

	Assert(batch->nused == 0);
	drop_slots(batch);

	if (batch->cube != NULL)
	{
		pfree(batch->cube);
	}

	pfree(batch->slots);
	pfree(batch);
	state->insert_batch = NULL;
}
