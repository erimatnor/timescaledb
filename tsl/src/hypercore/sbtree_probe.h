/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/genam.h>
#include <access/skey.h>
#include <utils/relcache.h>
#include <utils/snapshot.h>

/*
 * Equality probes of a sparse btree.
 *
 * A probe finds the rows with a given key: equal values in all key columns.
 * Uniqueness checks, ON CONFLICT arbiter scans and point lookups all have
 * this shape. Instead of the ordered merge, a probe reads the index entries
 * whose range contains the value, checks the visibility of each candidate
 * segment, and looks the value up in a sorted copy of the segment's values.
 * The sorted copies are cached for the rest of the transaction, so a
 * segment is decoded once for all the probes that hit it.
 */
typedef struct SBTreeProbe SBTreeProbe;

extern bool sbtree_probe_supported(Relation index, Relation heaprel);
extern SBTreeProbe *sbtree_probe_create(Relation index, Relation heaprel, IndexScanDesc btree_scan);
extern void sbtree_probe_free(SBTreeProbe *probe);
extern void sbtree_probe_begin(SBTreeProbe *probe, const ScanKeyData *prefix_keys, Datum value,
							   Snapshot snapshot, bool compressed_only);
extern bool sbtree_probe_next(SBTreeProbe *probe, ItemPointer tid);
extern void sbtree_probe_end(SBTreeProbe *probe);
extern void sbtree_probe_set_skip_compressed(SBTreeProbe *probe, bool skip);
