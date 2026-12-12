/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <commands/vacuum.h>
#include <utils/rel.h>

/*
 * Catch-up of changes that happen concurrently with a rewrite of a Hypercore
 * chunk, using logical decoding.
 *
 * hypercore_catchup_begin() creates a temporary logical replication slot and
 * makes the slot's initial snapshot the snapshot of the current transaction.
 * The rewrite reads the chunk with that snapshot, and all changes committed
 * after it are decoded from the WAL. Concurrent inserts are applied to the
 * new rowstore and compressed relation with the inserting transaction as
 * xmin, so that they have the same visibility as in the old relations.
 * Concurrent updates and deletes cannot be applied since decoded changes do
 * not identify the old tuple version, so they make the catch-up fail.
 */
typedef struct HypercoreCatchup HypercoreCatchup;

extern bool hypercore_catchup_supported(void);
extern HypercoreCatchup *hypercore_catchup_begin(Oid relid, Oid crelid);
extern void hypercore_catchup_apply(HypercoreCatchup *catchup, Relation old_rel, Relation old_crel,
									Relation new_rel, Relation new_crel,
									const struct VacuumCutoffs *cutoffs, double *nrows,
									double *nbatches);
extern void hypercore_catchup_end(HypercoreCatchup *catchup);
