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

	/* Scankeys created from scankey_quals */
	ScanKey scankeys;
	unsigned int scankeys_capacity;
	unsigned int nscankeys;

	/* Scratch area for processing */
	bool relvar_found;
} QualProcessState;

/*
 * Shared qual-execution state for arrow-producing scan nodes (ArrowScan,
 * ArrowIndexScan). The nodes differ only in their tuple source; everything
 * downstream of fetching an arrow slot is shared.
 */
typedef struct ArrowScanQualState
{
	ArrowVectorQualState vqstate;
	ExprState *segmentby_exprstate;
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
extern ScanKey create_scankeys_from_quals(Relation rel, Index relid, const List *quals);
extern bool *arrow_scan_build_vector_attrs(const ColumnCompressionSettings *columns,
										   int numcolumns);

/* Exec-time qual application and projection */
extern TupleTableSlot *exec_projection(SimpleProjInfo *spi);
extern bool should_project(const CustomScanState *state);
extern int arrow_scan_parallel_workers(const RelOptInfo *rel);
extern bool ExecSegmentbyQual(ExprState *qual, ExprContext *econtext);
extern void create_simple_projection_state_if_possible(SimpleProjInfo *sprojinfo, ScanState *ss);
