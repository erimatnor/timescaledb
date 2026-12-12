/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/htup.h>
#include <access/rewriteheap.h>
#include <commands/vacuum.h>
#include <utils/rel.h>
#include <utils/snapshot.h>

#include "ts_catalog/compression_settings.h"

/*
 * Rewrite of one or more chunks (each a rowstore plus an optional compressed
 * relation) into one new rowstore and one new compressed relation.
 *
 * Tuples that every snapshot sees are compressed into frozen batches. All
 * other live or recently dead tuples are copied with their original
 * visibility information, and dead tuples are dropped. Hence, every snapshot
 * sees the same rows in the new relations as in the old ones. See
 * rewrite.README.md.
 */
typedef struct HypercoreRewrite HypercoreRewrite;

typedef struct HypercoreRewriteStats
{
	double rows_compressed;		 /* rows written into new frozen batches */
	double batches_compressed;	 /* new frozen batches written */
	double rows_kept;			 /* rowstore tuples copied with their header */
	double batches_kept;		 /* compressed tuples copied with their header */
	double batches_recompressed; /* old batches decompressed and recompressed */
	double batches_copied;		 /* old batches copied unchanged, frozen */
	double tuples_dead;			 /* tuples dropped */
	double tuples_recently_dead; /* dead tuples kept for older snapshots */
	double tuples_skipped;		 /* tuples left to the catch-up */
} HypercoreRewriteStats;

/*
 * The visibility class of a tuple for the rewrite.
 */
typedef enum HypercoreRewriteAction
{
	HYPERCORE_REWRITE_DROP,		/* dead to every snapshot */
	HYPERCORE_REWRITE_COMPRESS, /* visible to every snapshot */
	HYPERCORE_REWRITE_KEEP,		/* anything else: copy with header */
	HYPERCORE_REWRITE_SKIP,		/* inserted after the rewrite snapshot */
} HypercoreRewriteAction;

extern HypercoreRewriteAction hypercore_rewrite_classify(HeapTuple tuple, Buffer buf,
														 TransactionId oldest_xmin,
														 Snapshot snapshot,
														 HypercoreRewriteStats *stats);

extern HypercoreRewrite *hypercore_rewrite_begin(Relation dest_rel, Relation new_rel,
												 Relation new_crel,
												 const CompressionSettings *settings,
												 const struct VacuumCutoffs *cutoffs,
												 Snapshot snapshot);
extern void hypercore_rewrite_add(HypercoreRewrite *rw, Relation src_rel, Relation src_crel,
								  bool src_unordered);
extern void hypercore_rewrite_finish(HypercoreRewrite *rw, HypercoreRewriteStats *stats);
extern void hypercore_rewrite_insert_tuple(RewriteState rws, HeapTuple tuple, TransactionId xmin);
