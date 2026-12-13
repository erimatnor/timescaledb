/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/relscan.h>
#include <access/sdir.h>
#include <access/skey.h>
#include <storage/itemptr.h>

/*
 * Ordered scan of a sparse btree index.
 *
 * Merges the rows of overlapping segments and rowstore rows so that the
 * scan returns one TID per row, in the order of the index's key column. See
 * sbtree_merge.c.
 */
typedef struct SBTreeMerge SBTreeMerge;

extern SBTreeMerge *sbtree_merge_begin(IndexScanDesc btree_scan);
extern void sbtree_merge_rescan(SBTreeMerge *merge, ScanKey scankeys, int nscankeys);
extern bool sbtree_merge_needs_recheck(const SBTreeMerge *merge);
extern bool sbtree_merge_next(SBTreeMerge *merge, IndexScanDesc scan, ScanDirection dir,
							  ItemPointer tid);
extern void sbtree_merge_end(SBTreeMerge *merge);
extern void sbtree_merge_set_skip_compressed(SBTreeMerge *merge, bool skip);
extern void sbtree_merge_set_reverse_values(SBTreeMerge *merge, bool reverse);
