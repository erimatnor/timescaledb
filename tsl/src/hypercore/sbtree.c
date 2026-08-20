/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Sparse btree index access method for Hypercore tables.
 *
 * A sparse btree is a regular btree whose entries point at *segments*
 * (compressed batches) rather than individual rows, plus one entry per
 * rowstore row. Conceptually a rowstore row is a segment of one value, so
 * both kinds of entries live in the same ordered structure over the single
 * table abstraction the Hypercore TAM provides.
 *
 * Entry shape: key = the segment's (or row's) MAX value, include column =
 * the MIN value. Keying on MAX makes the dominant time-series patterns
 * ("col >= c", "col > c") exact suffix scans ("max >= c"), while
 * equality ("col = c") becomes a forward scan on "max >= c" filtered by
 * "min <= c" from the include column, stopping when "min > c". Range
 * queries below ("col <= c") are answered by a backward scan on "max <= c"
 * (everything below) plus the spanning candidates from the equality
 * machinery.
 *
 * The AM is a thin wrapper over PostgreSQL's btree AM: the handler uses the
 * btree callbacks and overrides only the build, insert, and scan callbacks.
 * The build and insert wrappers exist only to make the btree code accept
 * the index (see sbtree_present_as_btree()). Storage, splits, WAL, vacuum,
 * and deduplication are all stock nbtree.
 *
 * See sbtree.README.md for the intended design and how it compares with
 * indexes on the internal compressed relation.
 */

#include <postgres.h>

#include <access/amapi.h>
#include <access/itup.h>
#include <access/nbtree.h>
#include <access/relscan.h>
#include <catalog/pg_am.h>
#include <commands/defrem.h>
#include <commands/vacuum.h>
#include <fmgr.h>
#include <nodes/makefuncs.h>
#include <nodes/parsenodes.h>
#include <nodes/pathnodes.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <storage/itemptr.h>
#include <utils/index_selfuncs.h>
#include <utils/lsyscache.h>
#include <utils/rel.h>
#include <utils/snapmgr.h>
#include <utils/typcache.h>

#include "compat/compat.h"
#include "hypercore/sbtree.h"
#include "hypercore/sbtree_merge.h"

/* ------------------------------------------------------------------------
 * Scan state
 * ------------------------------------------------------------------------
 */

typedef enum SBTreeQualKind
{
	SB_NONE,	/* No scankeys (full scan) */
	SB_LESS,	/* col < c / col <= c */
	SB_EQUAL,	/* col = c */
	SB_GREATER, /* col >= c / col > c */
} SBTreeQualKind;

typedef struct SBTreeScanState
{
	IndexScanDesc btree_scan;
	SBTreeQualKind qual_kind;
	Datum arg;	  /* Qual constant for boundary checks */
	Datum hi_arg; /* Upper-bound constant for range quals (min <= hi) */
	bool have_hi; /* Whether an upper bound was provided */
	Oid typid;	  /* Type of the indexed column */
	Oid cmp_proc; /* B-tree comparison function for the type */
	FmgrInfo cmp_finfo;
	Oid ge_proc; /* The >= operator function for translated scankeys */
	Oid gt_proc; /* The > operator function for translated scankeys */
	FmgrInfo ge_finfo;
	bool checked_spanning; /* For SB_LESS: whether the spanning part is done */
	bool less_equal;	   /* For SB_LESS: the qual is col <= c */

	/*
	 * In segment mode, the scan returns one TID per candidate segment (and
	 * rowstore row), in no particular order, and the caller unwraps the
	 * segments. ArrowIndexScan uses this mode. Otherwise, the scan returns
	 * one TID per row in index order (see sbtree_merge.c), which is what a
	 * regular IndexScan expects.
	 */
	bool segment_mode;
	SBTreeMerge *merge;
} SBTreeScanState;

/* ------------------------------------------------------------------------
 * Helpers
 * ------------------------------------------------------------------------
 */

/*
 * Read the min value (second key column) of the current index tuple.
 */
static Datum
sbtree_read_min(IndexScanDesc scan, bool *isnull)
{
	if (scan->xs_itup == NULL)
	{
		*isnull = true;
		return (Datum) 0;
	}

	return index_getattr(scan->xs_itup, 2, RelationGetDescr(scan->indexRelation), isnull);
}

/*
 * Translate the user scankeys (row semantics) into the btree scankeys (max
 * semantics) and the qual kind.
 */
static void
sbtree_translate_scankeys(SBTreeScanState *state, ScanKey scankey, int nscankeys)
{
	state->qual_kind = SB_NONE;
	state->less_equal = false;
	state->arg = 0;

	state->have_hi = false;

	for (int i = 0; i < nscankeys; i++)
	{
		ScanKey key = &scankey[i];

		/* Only single-column btree strategies are translated */
		if (key->sk_attno != 1 || (key->sk_flags & (SK_SEARCHNULL | SK_SEARCHNOTNULL)))
		{
			continue;
		}

		/*
		 * A "<= c" / "< c" qual is an upper bound on the segment's min value:
		 * a segment can only contain rows below c if its min <= c. Record it
		 * for bounding the scan regardless of the primary qual kind.
		 */
		if (key->sk_strategy == BTLessStrategyNumber ||
			key->sk_strategy == BTLessEqualStrategyNumber)
		{
			state->hi_arg = key->sk_argument;
			state->have_hi = true;
		}

		switch (key->sk_strategy)
		{
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				if (state->qual_kind == SB_NONE)
				{
					state->qual_kind = SB_LESS;
					state->arg = key->sk_argument;
					state->less_equal = key->sk_strategy == BTLessEqualStrategyNumber;
				}
				break;
			case BTEqualStrategyNumber:
				if (state->qual_kind == SB_NONE)
				{
					state->qual_kind = SB_EQUAL;
					state->arg = key->sk_argument;
				}
				break;
			case BTGreaterEqualStrategyNumber:
			case BTGreaterStrategyNumber:
				if (state->qual_kind == SB_NONE)
				{
					state->qual_kind = SB_GREATER;
					state->arg = key->sk_argument;
				}
				break;
			default:
				break;
		}
	}
}

/* ------------------------------------------------------------------------
 * IndexAmRoutine callbacks
 * ------------------------------------------------------------------------
 */

static IndexScanDesc
sbtree_beginscan(Relation rel, int nkeys, int norderbys)
{
	IndexScanDesc scan = (IndexScanDesc) palloc0(sizeof(IndexScanDescData));
	SBTreeScanState *state = palloc0(sizeof(SBTreeScanState));

	/*
	 * index_beginscan() sets the heap relation and snapshot after this
	 * function returns. They are propagated to the inner btree scan on
	 * rescan.
	 */
	scan->indexRelation = rel;
	scan->heapRelation = NULL;
	scan->xs_snapshot = InvalidSnapshot;
	scan->numberOfKeys = nkeys;
	scan->numberOfOrderBys = norderbys;

	/*
	 * Allocate room for at least one key: the ordered merge rescans the
	 * inner btree with an IS NULL key to find segments with NULL values,
	 * also when the outer scan has no keys.
	 */
	state->btree_scan = btbeginscan(rel, Max(nkeys, 1), norderbys);
	state->btree_scan->numberOfKeys = nkeys;
	state->btree_scan->xs_snapshot = InvalidSnapshot;
	/* RelationGetIndexScan uses palloc (not palloc0), so clear the fields
	 * btgettuple/btrescan read that index_beginscan_internal normally sets. */
	state->btree_scan->parallel_scan = NULL;
	state->btree_scan->xs_heap_continue = false;
	state->btree_scan->kill_prior_tuple = false;
	state->btree_scan->xs_want_itup = true;
	state->btree_scan->ignore_killed_tuples = true;

	/* Resolve the type's comparison function for boundary checks */
	if (rel->rd_index->indnatts > 0)
	{
		Relation heap_rel = RelationIdGetRelation(rel->rd_index->indrelid);
		Form_pg_attribute attr =
			TupleDescAttr(RelationGetDescr(heap_rel),
						  AttrNumberGetAttrOffset(rel->rd_index->indkey.values[0]));
		TypeCacheEntry *tce = lookup_type_cache(attr->atttypid, TYPECACHE_BTREE_OPFAMILY);

		state->typid = attr->atttypid;
		state->cmp_proc =
			get_opfamily_proc(tce->btree_opf, tce->type_id, tce->type_id, BTORDER_PROC);
		fmgr_info(state->cmp_proc, &state->cmp_finfo);
		state->ge_proc = get_opcode(get_opfamily_member(tce->btree_opf,
														tce->type_id,
														tce->type_id,
														BTGreaterEqualStrategyNumber));
		state->gt_proc = get_opcode(get_opfamily_member(tce->btree_opf,
														tce->type_id,
														tce->type_id,
														BTGreaterStrategyNumber));
		RelationClose(heap_rel);
	}

	scan->opaque = state;
	return scan;
}

static void
sbtree_rescan(IndexScanDesc scan, ScanKey scankey, int nscankeys, ScanKey orderbys, int norderbys)
{
	SBTreeScanState *state = scan->opaque;

	if (!state->segment_mode)
	{
		if (state->merge == NULL)
		{
			state->merge = sbtree_merge_begin(state->btree_scan);
		}

		sbtree_merge_rescan(state->merge, scankey, nscankeys);
		return;
	}

	sbtree_translate_scankeys(state, scankey, nscankeys);
	state->checked_spanning = false;

	/*
	 * The inner btree desc needs a valid snapshot for btrescan's
	 * IsMVCCSnapshot check, and the heap relation, which btgettuple asserts
	 * on PG18. index_beginscan() sets both on the outer desc only after
	 * sbtree_beginscan() returns, so propagate them here.
	 */
	state->btree_scan->xs_snapshot = scan->xs_snapshot;
	state->btree_scan->heapRelation = scan->heapRelation;

	/*
	 * The sparse btree is a pruning index: it finds a superset of candidate
	 * segments, and the vectorized filter refines rows. Only pass the
	 * scankey that drives the btree's directional scan; other scankeys are
	 * handled by the vectorized filter. Passing multiple scankeys on the
	 * same column (e.g., >= and <= for a between) builds a bounded btree
	 * scan that does not match the sparse entry semantics.
	 */
	if (state->qual_kind == SB_EQUAL && nscankeys > 0)
	{
		/*
		 * Equality (col = c) is a forward scan on "max >= c" with a "min <=
		 * c" filter in sbtree_gettuple.
		 */
		ScanKeyData key;

		ScanKeyEntryInitialize(&key,
							   scankey[0].sk_flags,
							   1,
							   BTGreaterEqualStrategyNumber,
							   scankey[0].sk_subtype,
							   scankey[0].sk_collation,
							   state->ge_proc,
							   state->arg);
		state->btree_scan->numberOfKeys = 1;
		btrescan(state->btree_scan, &key, 1, orderbys, norderbys);
	}
	else if (state->qual_kind == SB_GREATER && nscankeys > 0)
	{
		/*
		 * col >= c / col > c: forward scan on "max >= c". Other scankeys
		 * (e.g., the <= of a between) are left to the vectorized filter.
		 */
		for (int i = 0; i < nscankeys; i++)
		{
			if (scankey[i].sk_attno == 1 &&
				(scankey[i].sk_strategy == BTGreaterEqualStrategyNumber ||
				 scankey[i].sk_strategy == BTGreaterStrategyNumber))
			{
				state->btree_scan->numberOfKeys = 1;
				btrescan(state->btree_scan, &scankey[i], 1, orderbys, norderbys);
				return;
			}
		}
		state->btree_scan->numberOfKeys = 0;
		btrescan(state->btree_scan, NULL, 0, orderbys, norderbys);
	}
	else
	{
		state->btree_scan->numberOfKeys = nscankeys;
		btrescan(state->btree_scan, scankey, nscankeys, orderbys, norderbys);
	}
}

static bool
sbtree_gettuple(IndexScanDesc scan, ScanDirection dir)
{
	SBTreeScanState *state = scan->opaque;

	if (!state->segment_mode)
	{
		Assert(state->merge != NULL);
		const bool found = sbtree_merge_next(state->merge, scan, dir, &scan->xs_heaptid);

		scan->xs_recheck = sbtree_merge_needs_recheck(state->merge);
		return found;
	}

	for (;;)
	{
		bool found = btgettuple(state->btree_scan, dir);
		if (!found)
		{
			/*
			 * For SB_LESS (col <= c / col < c), when the backward "below"
			 * scan is exhausted, also scan the spanning candidates (entries
			 * with max >= c and min <= c).
			 */
			if (state->qual_kind == SB_LESS && !state->checked_spanning)
			{
				state->checked_spanning = true;
				/*
				 * Also scan the spanning candidates: entries above the
				 * backward scan's range with min <= c (segments that
				 * straddle c). The forward scan on "max >= c" for "col < c",
				 * or on "max > c" for "col <= c", with the "min <= c" filter
				 * (SB_EQUAL logic) finds them. For "col <= c", the backward
				 * scan already returned the entries with max = c, so they
				 * must not be returned again.
				 */
				ScanKeyData key;
				ScanKeyEntryInitialize(&key,
									   0,
									   1,
									   state->less_equal ? BTGreaterStrategyNumber :
														   BTGreaterEqualStrategyNumber,
									   state->typid,
									   InvalidOid,
									   state->less_equal ? state->gt_proc : state->ge_proc,
									   state->arg);
				state->btree_scan->numberOfKeys = 1;
				btrescan(state->btree_scan, &key, 1, NULL, 0);
				state->qual_kind = SB_EQUAL; /* Continue with equality logic */
				dir = ForwardScanDirection;
				continue;
			}
			return false;
		}

		/*
		 * Skip the extra entry that a segment with both NULL and non-NULL
		 * values has for its NULL values: it has a NULL max and a non-NULL
		 * min. The segment is returned through its other entry.
		 */
		{
			bool maxnull;
			bool minnull;

			(void) index_getattr(state->btree_scan->xs_itup,
								 1,
								 RelationGetDescr(scan->indexRelation),
								 &maxnull);

			if (maxnull)
			{
				(void) sbtree_read_min(state->btree_scan, &minnull);

				if (!minnull)
				{
					continue;
				}
			}
		}

		/* Boundary logic per qual kind */
		switch (state->qual_kind)
		{
			case SB_EQUAL:
			{
				/*
				 * col = c: the entry is a candidate while its min <= c. The
				 * min is the second key column, so this is a cheap per-entry
				 * filter on the forward "max >= c" scan.
				 */
				bool isnull;
				Datum minval = sbtree_read_min(state->btree_scan, &isnull);

				if (isnull)
				{
					continue; /* NULL min: conservative skip */
				}

				Datum cmp = FunctionCall2Coll(&state->cmp_finfo, InvalidOid, minval, state->arg);

				/*
				 * min > c: this entry is entirely above c. Later entries
				 * (sorted by max) might still have min <= c (segments can
				 * overlap), so skip this entry and keep scanning.
				 */
				if (DatumGetInt32(cmp) > 0)
				{
					continue;
				}

				break;
			}
			case SB_GREATER:
				/*
				 * col >= c / col > c: "max >= c" is the candidate set. For a
				 * range (between), also require min <= hi so segments above
				 * the range are pruned.
				 */
				if (state->have_hi)
				{
					bool isnull;
					Datum minval = sbtree_read_min(state->btree_scan, &isnull);

					if (!isnull)
					{
						Datum cmp =
							FunctionCall2Coll(&state->cmp_finfo, InvalidOid, minval, state->hi_arg);

						if (DatumGetInt32(cmp) > 0)
						{
							continue; /* min > hi: segment is above the range */
						}
					}
				}
				break;
			case SB_LESS:
				/* col <= c / col < c on the backward "below" scan: entries
				 * with max <= c are all candidates */
				break;
			default:
				break;
		}

		/* Return this entry */
		scan->xs_heaptid = state->btree_scan->xs_heaptid;
		scan->xs_recheck = true; /* Segments must be rechecked row-wise */
		return true;
	}
}

static void
sbtree_endscan(IndexScanDesc scan)
{
	SBTreeScanState *state = scan->opaque;

	if (state->merge != NULL)
	{
		sbtree_merge_end(state->merge);
	}

	if (state->btree_scan != NULL)
	{
		btendscan(state->btree_scan);
	}
	pfree(state);
}

/*
 * Make a sparse btree index look like a btree index to PostgreSQL's btree
 * code.
 *
 * The build and insert code of nbtree checks that the index's access method
 * is btree: BTGetFillFactor() and BTGetDeduplicateItems() assert it, as does
 * tuplesort_begin_index_btree(), and before PG18,
 * PrepareSortSupportFromIndexRel() raises an error for any other access
 * method. Since the on-disk format of a sparse btree is a plain btree, its
 * reloptions are btree reloptions (amoptions is btoptions), and its
 * opfamilies provide the btree comparison support function, the btree code
 * works unmodified once it sees btree as the access method. Reimplementing
 * the build and insert paths is not an option since they consist of static
 * functions in nbtsort.c and nbtinsert.c.
 *
 * Therefore, temporarily set relam in the index's relcache entry to btree
 * while calling into btree, and restore it afterwards, also on error, since
 * the relcache entry outlives the transaction. The relcache entry is local
 * to the backend, so no other backend sees the change.
 *
 * Code that runs while the index is presented as btree and needs to know
 * whether it deals with a sparse btree, such as the Hypercore TAM's index
 * build scan, must use ts_is_sbtree_index(), which does not look at relam.
 */
static inline Oid
sbtree_present_as_btree(Relation index)
{
	Oid relam = index->rd_rel->relam;

	index->rd_rel->relam = BTREE_AM_OID;
	return relam;
}

static inline void
sbtree_restore_am(Relation index, Oid relam)
{
	index->rd_rel->relam = relam;
}

/*
 * Build the sparse btree: delegate entirely to btree's build. The Hypercore
 * TAM's index build callback produces the sparse entries (one per segment
 * with max as key and min as include, plus one entry per rowstore row).
 */
static IndexBuildResult *
sbtree_build(Relation heap, Relation index, struct IndexInfo *indexInfo)
{
	IndexBuildResult *result;
	Oid relam = sbtree_present_as_btree(index);

	PG_TRY();
	{
		result = btbuild(heap, index, indexInfo);
	}
	PG_FINALLY();
	{
		sbtree_restore_am(index, relam);
	}
	PG_END_TRY();

	return result;
}

static bool
sbtree_insert(Relation index, Datum *values, bool *isnull, ItemPointer ht_ctid, Relation heapRel,
			  IndexUniqueCheck checkUnique, bool indexUnchanged, struct IndexInfo *indexInfo)
{
	bool result;
	Oid relam = sbtree_present_as_btree(index);

	PG_TRY();
	{
		result = btinsert(index,
						  values,
						  isnull,
						  ht_ctid,
						  heapRel,
						  checkUnique,
						  indexUnchanged,
						  indexInfo);
	}
	PG_FINALLY();
	{
		sbtree_restore_am(index, relam);
	}
	PG_END_TRY();

	return result;
}

static void
sbtree_costestimate(struct PlannerInfo *root, struct IndexPath *path, double loop_count,
					Cost *indexStartupCost, Cost *indexTotalCost, Selectivity *indexSelectivity,
					double *indexCorrelation, double *indexPages)
{
	IndexOptInfo *index = path->indexinfo;
	RelOptInfo *rel = path->path.parent;

	/*
	 * Selectivity: fraction of the table covered by candidate segments. Use
	 * the clause selectivity as an approximation; segments are big, so this
	 * skews conservative (more segments overlap a range than the row
	 * selectivity suggests), which is the right direction for a pruning
	 * index.
	 */
	List *rinfos = NIL;
	ListCell *lc;

	foreach (lc, path->indexclauses)
	{
		IndexClause *iclause = lfirst_node(IndexClause, lc);
		rinfos = lappend(rinfos, iclause->rinfo);
	}

	*indexSelectivity = clauselist_selectivity(root, rinfos, rel->relid, JOIN_INNER, NULL);
	*indexCorrelation = 0.5;

	/*
	 * Cost model: the sparse btree is descended like a regular btree, but
	 * has far fewer entries (one per segment instead of one per row), so
	 * descent and leaf scans are cheap. The dominant cost is fetching and
	 * processing the candidate segments: each candidate segment is a
	 * compressed batch that must be fetched and its rows processed (by the
	 * TAM's index fetch or the vectorized filter). Charge the descent (log
	 * of the entry count) plus a per-candidate-segment cost scaled by
	 * selectivity.
	 */
	double num_entries = index->tuples > 0 ? index->tuples : 1000.0;
	double table_rows = rel->tuples > 0 ? rel->tuples : 1.0;
	double sel = *indexSelectivity;

	/*
	 * Number of candidate segments. Selectivity is against table rows;
	 * candidate segments overlap the quals, so scale by the segment
	 * density. With ~1000 rows per segment, selectivity 0.001 (~1000 rows)
	 * touches roughly 1-2 segments.
	 */
	double num_segments = num_entries * sel;

	if (num_segments < 1.0)
	{
		num_segments = 1.0;
	}

	/* Descent + leaf scan cost: log of entry count plus a page per leaf. */
	*indexStartupCost = log(num_entries + 1.0) * cpu_operator_cost * 50.0;
	*indexPages = index->pages > 0 ? index->pages : 1;

	/*
	 * Per-segment processing cost: each candidate segment costs roughly a
	 * page fetch plus processing its rows. Since the TAM unwraps batches,
	 * charge a per-segment cost that scales with typical batch size (~1000
	 * rows) at a fraction of cpu_tuple_cost (the vectorized filter or the
	 * TAM's index fetch handles the rows).
	 */
	double batch_rows = table_rows / num_entries;

	if (batch_rows < 1.0)
	{
		batch_rows = 1.0;
	}

	/*
	 * Per-segment cost: fetching a candidate segment and processing its
	 * rows through the TAM's index fetch (row-at-a-time unwrap with per-row
	 * recheck) is significantly more expensive than a vectorized batch
	 * scan. Charge a per-row cost that reflects the plain index scan's
	 * real execution cost, so the planner only picks the sparse btree when
	 * the number of candidate segments is small (high selectivity) and
	 * falls back to a vectorized scan (ArrowScan) for large scans.
	 */
	Cost per_segment_cost = 1.0 + batch_rows * cpu_tuple_cost * 0.5;

	*indexTotalCost = *indexStartupCost + num_segments * per_segment_cost;
}

/* ------------------------------------------------------------------------
 * Handler
 * ------------------------------------------------------------------------
 */

/*
 * Note that, since PG18, the planner calls this handler during planning of
 * ordinary queries whenever it looks up an operator that is part of one of
 * this access method's opfamilies, so it should stay cheap. See the NOTE
 * about the planning cost of the operator classes in
 * sql/pre_install/tam.sql.
 */
Datum
ts_sbtree_handler(PG_FUNCTION_ARGS)
{
	/*
	 * Construct the sparse btree handler without calling
	 * GetIndexAmRoutine(BTREE_AM_OID): the handler is invoked when pg_am
	 * rows are inserted during extension creation, before the catalog is
	 * fully consistent. The callbacks match PostgreSQL's btree AM (see
	 * nbtree.c), with the sparse-specific ones overridden.
	 */
	IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

	amroutine->amstrategies = 5;
	amroutine->amsupport = 1;
	amroutine->amoptsprocnum = 0;
	amroutine->amcanorder = true;
	amroutine->amcanorderbyop = false;
	/* An ordered scan cannot change direction (see sbtree_merge.c) */
	amroutine->amcanbackward = false;
	amroutine->amcanunique = false;
	amroutine->amcanmulticol = true;
	amroutine->amoptionalkey = true;
	amroutine->amsearcharray = true;
	amroutine->amsearchnulls = true;
	amroutine->amstorage = false;

	amroutine->ampredlocks = true;
	amroutine->amcanparallel = false;
	amroutine->amcaninclude = true;
	amroutine->amusemaintenanceworkmem = false;
	amroutine->amparallelvacuumoptions = VACUUM_OPTION_PARALLEL_BULKDEL;
	amroutine->amkeytype = InvalidOid;
	amroutine->ambuild = sbtree_build;
	amroutine->amoptions = btoptions;
	amroutine->ambuildempty = btbuildempty;
	amroutine->ambuildphasename = btbuildphasename;
	amroutine->aminsert = sbtree_insert;
	amroutine->ambulkdelete = btbulkdelete;
	amroutine->amvacuumcleanup = btvacuumcleanup;
	amroutine->amcanreturn = btcanreturn;
	amroutine->amcostestimate = sbtree_costestimate;
	amroutine->amvalidate = btvalidate;
	amroutine->amadjustmembers = btadjustmembers;
	amroutine->ambeginscan = sbtree_beginscan;
	amroutine->amrescan = sbtree_rescan;
	amroutine->amgettuple = sbtree_gettuple;
	amroutine->amgetbitmap = NULL;
	amroutine->amendscan = sbtree_endscan;
	/* The scan state is not a btree scan, so mark and restore do not apply */
	amroutine->ammarkpos = NULL;
	amroutine->amrestrpos = NULL;
	amroutine->amestimateparallelscan = btestimateparallelscan;
	amroutine->aminitparallelscan = btinitparallelscan;
	amroutine->amparallelrescan = btparallelrescan;
#if PG18_GE
	/*
	 * Since PG18, the planner finds an index's "<" operator through
	 * amtranslatecmptype and maps it to a btree opfamily to get the sort
	 * order. Without it, the index is treated as unordered and cannot
	 * provide sorted output.
	 *
	 * Do not set amtranslatestrategy: get_ordering_op_properties() would
	 * then accept the sparse btree opfamilies as sort orderings for
	 * operators such as "<" on int4, and the planner could choose them
	 * over the btree opfamilies. Pathkeys would then no longer match
	 * regular btree indexes, which loses ordered index scans and merge
	 * joins on all tables.
	 */
	amroutine->amtranslatecmptype = bttranslatecmptype;
#endif

	PG_RETURN_POINTER(amroutine);
}

/*
 * Check whether an AM oid is the sparse btree index access method.
 */
bool
ts_is_sbtree_am(Oid amoid)
{
	static Oid sbtree_amoid = InvalidOid;

	if (!OidIsValid(sbtree_amoid))
	{
		sbtree_amoid = get_index_am_oid("sparse_btree", true);
	}

	if (!OidIsValid(amoid) || !OidIsValid(sbtree_amoid))
	{
		return false;
	}

	return amoid == sbtree_amoid;
}

/*
 * Check whether an index relation is a sparse btree.
 *
 * Unlike ts_is_sbtree_am(), this also works while the index is presented as
 * a btree to the btree code (see sbtree_present_as_btree()).
 */
bool
ts_is_sbtree_index(Relation index)
{
	return index->rd_indam != NULL && index->rd_indam->ambuild == sbtree_build;
}

/*
 * Make a sparse btree scan return one TID per candidate segment instead of
 * one TID per row in index order. Must be called before the first rescan.
 */
void
ts_sbtree_scan_set_segment_mode(IndexScanDesc scan)
{
	SBTreeScanState *state = scan->opaque;

	Assert(ts_is_sbtree_index(scan->indexRelation));
	Assert(state->merge == NULL);
	state->segment_mode = true;
}

/* ------------------------------------------------------------------------
 * CREATE INDEX interception
 * ------------------------------------------------------------------------
 */

/*
 * Intercept CREATE INDEX: a sparse btree stores the max and min of its value
 * column (the last declared column) per segment, but the user declares the
 * column once. Duplicate the last column so that the build emits both the
 * max and the min. Leading columns, which must be segmentby columns, are
 * stored as is.
 *
 * A statement whose last two columns are already the same, such as the
 * definition that pg_dump emits for a sparse btree, is not changed.
 *
 * This is called from the TSL ddl_command_start hook, which runs on a copy
 * of the statement, so the statement can be modified in place. A
 * ProcessUtility hook cannot be used since the loader restores the hook
 * chain after loading the versioned extension, which drops any hook that
 * the TSL module installs while being loaded.
 */
void
sbtree_process_index_stmt(IndexStmt *stmt)
{
	const int nparams = list_length(stmt->indexParams);

	if (stmt->accessMethod == NULL || nparams == 0 ||
		pg_strcasecmp(stmt->accessMethod, "sparse_btree") != 0)
	{
		return;
	}

	Node *last = llast(stmt->indexParams);

	if (nparams >= 2 && equal(list_nth(stmt->indexParams, nparams - 2), last))
	{
		return;
	}

	stmt->indexParams = lappend(stmt->indexParams, copyObject(last));
}

void
_sbtree_init(void)
{
}
