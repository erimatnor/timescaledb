/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <executor/tuptable.h>
#include <nodes/execnodes.h>
#include <nodes/parsenodes.h>

typedef struct ChunkInsertState ChunkInsertState;
typedef struct ChunkTupleRouting ChunkTupleRouting;
typedef struct ModifyHypertableState ModifyHypertableState;
typedef struct Point Point;

typedef struct InsertBatch InsertBatch;

extern bool ts_insert_batch_query_is_safe(Query *parse);
extern bool ts_insert_batch_statement_allowed(ModifyHypertableState *state, bool plan_safe);
extern bool ts_insert_batch_chunk_allowed(ModifyHypertableState *state, ChunkInsertState *cis);
extern void ts_insert_batch_add(ModifyHypertableState *state, ChunkInsertState *cis,
								TupleTableSlot *slot);
extern void ts_insert_batch_flush_for_point(ModifyHypertableState *state, const Point *point);
extern void ts_insert_batch_flush(ModifyHypertableState *state);
extern void ts_insert_batch_end(ModifyHypertableState *state);
extern bool ts_insert_batch_row_index_rri(ResultRelInfo *rri, ResultRelInfo *row_rri);
extern List *ts_insert_batch_insert_index_tuples(ResultRelInfo *rri, ResultRelInfo *row_rri,
												 bool use_row_rri, TupleTableSlot *slot,
												 EState *estate);
