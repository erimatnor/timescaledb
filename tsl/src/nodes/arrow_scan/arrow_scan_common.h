/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>

#include <executor/executor.h>
#include <executor/tuptable.h>
#include <nodes/extensible.h>
#include <nodes/parsenodes.h>
#include <nodes/pathnodes.h>
#include <optimizer/cost.h>

#include "hypercore/arrow_tts.h"
#include "hypercore/hypercore_handler.h"
#include "hypercore/vector_quals.h"
#include "nodes/columnar_scan/vector_quals.h"

/*
 * State for a "simple" projection: a projection that copies a subset of
 * scan attributes to the projection slot, possibly in a different order,
 * without firing up the expression execution engine.
 */
typedef struct SimpleProjInfo
{
	ProjectionInfo *pi;	 /* Original projection info for falling back to PG projection */
	int16 *projmap;		 /* Map of attribute numbers from scan tuple to projection tuple */
	int16 numprojattrs;	 /* Number of projected attributes */
	int16 maxprojattoff; /* Max attribute number in scan tuple that is part of
						  * projected tuple */
} SimpleProjInfo;

/*
 * State for plan-time qual classification.
 *
 * The original quals are split into scankey quals, vectorized and
 * non-vectorized (regular) quals. The non-vectorized quals are further
 * split into quals on segmentby columns and non-segmentby columns.
 */
typedef struct QualProcessState
{
	Relation rel;
	Index relid;
	/*
	 * The original quals are split into scankey quals, vectorized and
	 * non-vectorized (regular) quals.
	 */
	List *scankey_quals;
	List *vectorized_quals;
	List *nonvectorized_quals;

	/*
	 * Further split nonvectorized quals into quals on segmentby columns and
	 * non-segmentby columns.
	 */
	List *segmentby_quals;
	List *nonsegmentby_quals;

	/*
	 * Quals that the bloom filters of segments can check (see
	 * arrow_scan_bloom_qual_parse()). They stay in the other lists too,
	 * since a bloom filter only skips segments that cannot match.
	 */
	List *bloom_quals;

	/*
	 * The value of each scankey qual: a Const, or an expression that the
	 * executor evaluates when the scan starts, such as now() or a Param
	 */
	List *scankey_values;

	/* Scankeys created from scankey_quals */
	ScanKey scankeys;
	unsigned int scankeys_capacity;
	unsigned int nscankeys;

	/* Scratch area for processing */
	bool relvar_found;
} QualProcessState;

/*
 * An equality qual on a column with bloom filter metadata, checked against
 * the bloom filter of each compressed segment before any column of the
 * segment is decoded.
 */
typedef struct ArrowBloomKey
{
	AttrNumber attno; /* Column of the relation */
	ExprState *value; /* The value, or the array of values for = ANY */
	bool is_array;
	Oid elemtype; /* Type of the hashed values */
	int16 elemlen;
	bool elembyval;
	char elemalign;
	PGFunction hash_fn;
	FmgrInfo *hash_finfo;
	uint64 *hashes; /* Hashes of the non-NULL values */
	int nhashes;
} ArrowBloomKey;

/*
 * The bloom keys of a scan. The values do not reference the relation, so
 * they are hashed once when the scan reads its first segment, and again
 * after a rescan.
 */
typedef struct ArrowBloomKeys
{
	int nkeys;
	ArrowBloomKey *keys;
	bool hashed;		/* The hashes are those of the current values */
	MemoryContext mcxt; /* Holds the hashes */
	uint64 nskipped;	/* Segments skipped, over all rescans */
} ArrowBloomKeys;

/*
 * Shared qual-execution state for arrow-producing scan nodes (ArrowScan,
 * ArrowIndexScan). The nodes differ only in their tuple source; everything
 * downstream of fetching an arrow slot is shared.
 */
typedef struct ArrowScanQualState
{
	ArrowVectorQualState vqstate;
	ExprState *segmentby_exprstate;
	ArrowBloomKeys bloomkeys;
	SimpleProjInfo sprojinfo;
} ArrowScanQualState;

/*
 * Fetch callback: fetch the next tuple from the node's tuple source into
 * the scan slot, returning false when the source is exhausted. Modeled on
 * PostgreSQL's ExecScanAccessMtd (see ExecScan in execScan.c).
 */
typedef bool (*ArrowScanFetchFn)(void *fetch_state, ScanDirection direction, TupleTableSlot *slot);

extern void arrow_scan_quals_init(ArrowScanQualState *aqstate, ScanState *ss,
								  List *vectorized_quals_orig);
extern TupleTableSlot *arrow_scan_exec_quals(ArrowScanQualState *aqstate, ScanState *ss,
											 ArrowScanFetchFn fetch, void *fetch_state);

/* Plan-time qual processing */
extern bool match_relvar(Expr *expr, Index relid);
extern List *process_scan_key_quals(QualProcessState *qpi, const List *quals);
extern void classify_quals(QualProcessState *qpi, const VectorQualInfo *vqinfo, List *quals,
						   bool scankey_pushdown);
extern ScanKey create_scankeys_from_quals(Relation rel, Index relid, const List *quals,
										  List **values);
extern bool arrow_scan_is_runtime_scankey_value(Expr *expr);
extern bool arrow_scan_bloom_qual_parse(const HypercoreInfo *hcinfo, Index relid, Expr *qual,
										AttrNumber *attno, Expr **value, bool *is_array);
extern void arrow_scan_bloom_keys_init(ArrowScanQualState *aqstate, ScanState *ss,
									   List *bloom_quals);

/*
 * Hash the bloom key values again when the scan reads its next segment,
 * since a rescan can change them.
 */
static inline void
arrow_scan_bloom_keys_reset(ArrowScanQualState *aqstate)
{
	aqstate->bloomkeys.hashed = false;
}

extern void arrow_scan_explain_bloom(const ArrowScanQualState *aqstate, struct ExplainState *es);

/*
 * The scankeys of a scan whose values the executor evaluates when the scan
 * starts and on each rescan, such as now() or a Param. The plan holds the
 * expressions instead of their values, so that a cached plan gets new values
 * in each execution.
 */
typedef struct ArrowScanRuntimeKeys
{
	int nkeys;
	ExprState **exprs; /* Per scankey, NULL for a non-NULL Const value */
	ExprContext *econtext;
} ArrowScanRuntimeKeys;

extern void arrow_scan_runtime_keys_init(ArrowScanRuntimeKeys *rtkeys, PlanState *ps,
										 const List *values);
extern bool arrow_scan_runtime_keys_eval(ArrowScanRuntimeKeys *rtkeys, ScanKey keys);

static inline bool
arrow_scan_has_runtime_keys(const ArrowScanRuntimeKeys *rtkeys)
{
	return rtkeys->exprs != NULL;
}
extern bool *arrow_scan_build_vector_attrs(const ColumnCompressionSettings *columns,
										   int numcolumns);

/* Exec-time qual application and projection */
extern int arrow_scan_parallel_workers(const RelOptInfo *rel);

/*
 * Planner estimates for the costs of the scans of a Hypercore TAM relation,
 * which read compressed segments and rowstore rows (see
 * arrow_scan_cost_info_init()).
 */
typedef struct ArrowScanCostInfo
{
	double num_segments;  /* Compressed segments */
	double segment_rows;  /* Average rows per segment */
	double rowstore_rows; /* Rows in the rowstore */
	double num_groups;	  /* Segmentby groups, or 0 until estimated */

	/* Restrictions on segmentby columns only, which filter whole segments */
	List *segmentby_quals;

	/*
	 * Restrictions that ArrowScan turns into scan keys on the min and max of
	 * a column, which also filter whole segments
	 */
	List *minmax_quals;

	/* Restrictions that the bloom filters of segments check */
	List *bloom_quals;
	int num_scankeys; /* All quals that ArrowScan turns into scan keys */

	/* Columns that the vectorized filters decode, excluding segmentby columns */
	int num_filter_columns;
	Cost filter_decode_cost;  /* Decoding the values of these columns, per row */
	Bitmapset *filter_attnos; /* Offset by FirstLowInvalidHeapAttributeNumber */
	bool has_row_filters;	  /* Vectorized or other quals filter the rows */

	/* Compressed rows that pass the segment and vectorized filters, and all quals */
	double filtered_rows;
	double output_rows;

	Cost segment_qual_cost; /* Segmentby quals, per segment */
	Cost row_qual_cost;		/* Non-vectorized quals, per row of the vectorized filters */
	Cost qual_cost;			/* All quals, per rowstore row */
} ArrowScanCostInfo;

extern void arrow_scan_cost_info_init(PlannerInfo *root, RelOptInfo *rel, ArrowScanCostInfo *info);
extern Cost arrow_scan_decode_cost(const RelOptInfo *rel, Oid relid, const HypercoreInfo *hcinfo,
								   AttrNumber attno);
extern double arrow_scan_estimate_segments(PlannerInfo *root, RelOptInfo *rel,
										   ArrowScanCostInfo *info, List *quals);
extern Cost arrow_scan_segments_cost(const ArrowScanCostInfo *info, double segments,
									 double rowstore_rows);
extern double arrow_scan_parallel_divisor(const Path *path);
extern Cost arrow_scan_vector_agg_cost(PlannerInfo *root, const Path *path, const Bitmapset *attnos,
									   int num_row_steps);

/*
 * Cost of reading a segment: fetching its compressed tuple, detoasting its
 * columns and setting up their decoders.
 */
#define ARROW_SCAN_SEGMENT_COST (8.0 * cpu_tuple_cost)
extern bool ExecSegmentbyQual(ExprState *qual, ExprContext *econtext);
extern void create_simple_projection_state_if_possible(SimpleProjInfo *sprojinfo, ScanState *ss);

/*
 * Project the scan tuple of the projection's expression context.
 */
static pg_attribute_always_inline TupleTableSlot *
exec_projection(SimpleProjInfo *spi)
{
	TupleTableSlot *result_slot = spi->pi->pi_state.resultslot;

	/* Check for special case when projecting zero scan attributes. This could
	 * be, e.g., count(*)-type queries. */
	if (spi->numprojattrs == 0)
	{
		if (TTS_EMPTY(result_slot))
		{
			return ExecStoreVirtualTuple(result_slot);
		}

		return result_slot;
	}

	/* If there's a projection map, it is possible to do a simple projection,
	 * i.e., return a subset of the scan attributes (or a different order). */
	if (spi->projmap != NULL)
	{
		TupleTableSlot *slot = spi->pi->pi_exprContext->ecxt_scantuple;

		/*
		 * A virtual tuple that is stored in the result slot, and that does
		 * not own any memory, can be overwritten in place instead of clearing
		 * and storing the slot.
		 */
		const bool overwrite = !TTS_EMPTY(result_slot) && !TTS_SHOULDFREE(result_slot) &&
							   result_slot->tts_ops == &TTSOpsVirtual;

		slot_getsomeattrs(slot, AttrOffsetGetAttrNumber(spi->maxprojattoff));

		if (!overwrite)
		{
			ExecClearTuple(result_slot);
		}

		for (int i = 0; i < spi->numprojattrs; i++)
		{
			result_slot->tts_values[i] = slot->tts_values[spi->projmap[i]];
			result_slot->tts_isnull[i] = slot->tts_isnull[spi->projmap[i]];
		}

		return overwrite ? result_slot : ExecStoreVirtualTuple(result_slot);
	}

	/* Fall back to regular projection */
	ResetExprContext(spi->pi->pi_exprContext);

	return ExecProject(spi->pi);
}

static inline bool
should_project(const CustomScanState *state)
{
	const CustomScan *scan = castNode(CustomScan, state->ss.ps.plan);
	return scan->flags & CUSTOMPATH_SUPPORT_PROJECTION;
}

/*
 * Return the projection of the scan, or NULL if the scan returns its scan
 * tuples. The VectorAgg node could have requested no projection by unsetting
 * the "projection support flag", so only project if the flag is still set.
 */
static inline ProjectionInfo *
arrow_scan_projinfo(ScanState *ss)
{
	return should_project((CustomScanState *) ss) ? ss->ps.ps_ProjInfo : NULL;
}

/*
 * Check if the scan has quals that arrow_scan_exec_quals() applies.
 */
static inline bool
arrow_scan_has_quals(const ArrowScanQualState *aqstate, const ScanState *ss)
{
	return ss->ps.qual != NULL || aqstate->vqstate.base.vectorized_quals_constified != NIL ||
		   aqstate->segmentby_exprstate != NULL || aqstate->bloomkeys.nkeys > 0;
}

/*
 * Return the fetched scan tuple of a scan without quals, or its projection.
 */
static pg_attribute_always_inline TupleTableSlot *
arrow_scan_return_tuple(ArrowScanQualState *aqstate, ScanState *ss, TupleTableSlot *slot,
						bool gottuple)
{
	ProjectionInfo *projinfo = arrow_scan_projinfo(ss);

	if (!projinfo)
	{
		return gottuple ? slot : NULL;
	}

	if (!gottuple)
	{
		/* Nothing to return, but be careful to use the projection result
		 * slot so it has correct tupleDesc. */
		return ExecClearTuple(projinfo->pi_state.resultslot);
	}

	ss->ps.ps_ExprContext->ecxt_scantuple = slot;
	return exec_projection(&aqstate->sprojinfo);
}

/*
 * In a forward scan without quals, project the next row of the current
 * segment directly into the virtual tuple of the result slot, without setting
 * it in the scan slot first. Returns NULL when the scan has no simple
 * projection, or when the next row must be fetched, such as at the end of a
 * segment.
 */
static pg_attribute_always_inline TupleTableSlot *
arrow_scan_project_next(ArrowScanQualState *aqstate, ScanState *ss)
{
	ProjectionInfo *projinfo = arrow_scan_projinfo(ss);
	const SimpleProjInfo *spi = &aqstate->sprojinfo;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;

	if (projinfo == NULL || spi->projmap == NULL || !TTS_IS_ARROWTUPLE(slot) ||
		!ScanDirectionIsForward(ss->ps.state->es_direction))
	{
		return NULL;
	}

	TupleTableSlot *result_slot = projinfo->pi_state.resultslot;

	if (!TTS_EMPTY(result_slot) && !TTS_SHOULDFREE(result_slot) &&
		result_slot->tts_ops == &TTSOpsVirtual &&
		arrow_slot_project_next(slot,
								spi->projmap,
								spi->numprojattrs,
								result_slot->tts_values,
								result_slot->tts_isnull))
	{
		return result_slot;
	}

	return NULL;
}
