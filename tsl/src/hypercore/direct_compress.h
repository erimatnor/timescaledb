/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <executor/tuptable.h>
#include <utils/rel.h>

extern bool hypercore_should_direct_compress(Relation rel, int ntuples, int options);
extern void hypercore_direct_compress(Relation rel, TupleTableSlot **slots, int ntuples,
									  CommandId cid, int options);
extern bool hypercore_index_is_per_segment(Relation index);
extern bool hypercore_tid_is_inner_segment_row(ItemPointer tid);
