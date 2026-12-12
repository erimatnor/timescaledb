/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Catch-up of concurrent changes for the rewrite of a Hypercore chunk.
 *
 * This works like REPACK (CONCURRENTLY) in PostgreSQL 19, except that the
 * decoding happens in the backend doing the rewrite, and only inserts can be
 * applied:
 *
 * 1. A temporary logical replication slot is created at the start of a
 *    REPEATABLE READ transaction, and the slot's initial snapshot becomes the
 *    transaction snapshot. All transactions that committed before the
 *    snapshot are visible in it, and all transactions that commit after it
 *    are decoded from the WAL.
 *
 * 2. The rewrite skips tuples whose inserting transaction the snapshot does
 *    not see, since decoding delivers them.
 *
 * 3. Each catch-up pass decodes the WAL up to its current end, and writes the
 *    inserted tuples into the new rowstore or compressed relation with the
 *    inserting transaction as xmin. Since that transaction is committed, the
 *    tuple has the same visibility as the original one. Inserts into the
 *    compressed relation are batches that bulk inserts compressed directly.
 *
 * Decoded updates and deletes do not identify the old tuple version (they
 * have no TID), so they cannot be applied to the copy of the old tuple, and
 * they make the catch-up fail. This includes deletes of compressed batches,
 * which happen when compressed data is updated or deleted.
 *
 * The slot uses the "pgoutput" plugin since only libraries listed in
 * output_plugin_libraries can be used for decoding, but the plugin's
 * callbacks are replaced with our own.
 */
#include <postgres.h>
#include <access/heaptoast.h>
#include <access/htup_details.h>
#include <access/rewriteheap.h>
#include <access/xact.h>
#include <access/xlog.h>
#include <access/xlogutils.h>
#include <executor/tuptable.h>
#include <miscadmin.h>
#include <storage/proc.h>
#include <utils/inval.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/snapmgr.h>
#include <utils/tuplestore.h>

#include "compat/compat.h"
#include "hypercore_catchup.h"
#include "hypercore_rewrite.h"

#if PG19_GE
#include <replication/decode.h>
#include <replication/logical.h>
#include <replication/logicalctl.h>
#include <replication/reorderbuffer.h>
#include <replication/slot.h>
#include <replication/snapbuild.h>

/*
 * Decoded inserts of one transaction, in the order they are stored in the
 * tuplestore.
 */
typedef struct CatchupRun
{
	TransactionId xid;
	int64 ntuples;
} CatchupRun;

/*
 * Decoded inserts into one relation of the chunk.
 */
typedef struct CatchupTarget
{
	Oid relid;
	Tuplestorestate *tuples; /* inserts decoded in the current pass */
	List *runs;				 /* CatchupRun for each transaction in tuples */
} CatchupTarget;

#define CATCHUP_ROWSTORE 0
#define CATCHUP_COMPRESSED 1

struct HypercoreCatchup
{
	LogicalDecodingContext *ctx;
	MemoryContext mcxt;
	CatchupTarget targets[2]; /* rowstore and compressed relation */
	const char *conflict;	  /* first change that cannot be applied */
};

static void
catchup_begin_txn(LogicalDecodingContext *ctx, ReorderBufferTXN *txn)
{
}

static void
catchup_commit_txn(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, XLogRecPtr commit_lsn)
{
}

static void
catchup_set_conflict(HypercoreCatchup *catchup, const char *what)
{
	if (catchup->conflict == NULL)
	{
		catchup->conflict = what;
	}
}

static const char *
change_action_name(ReorderBufferChangeType action)
{
	switch (action)
	{
		case REORDER_BUFFER_CHANGE_INSERT:
			return "INSERT";
		case REORDER_BUFFER_CHANGE_UPDATE:
			return "UPDATE";
		case REORDER_BUFFER_CHANGE_DELETE:
			return "DELETE";
		default:
			return "change";
	}
}

static void
catchup_change(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, Relation relation,
			   ReorderBufferChange *change)
{
	HypercoreCatchup *catchup = ctx->output_plugin_private;
	Oid relid = RelationGetRelid(relation);
	CatchupTarget *target = NULL;
	HeapTuple tuple;
	CatchupRun *run;

	for (size_t i = 0; i < lengthof(catchup->targets); i++)
	{
		if (relid == catchup->targets[i].relid)
		{
			target = &catchup->targets[i];
		}
	}

	if (target == NULL)
	{
		return;
	}

	if (change->action != REORDER_BUFFER_CHANGE_INSERT || change->data.tp.newtuple == NULL)
	{
		catchup_set_conflict(catchup, change_action_name(change->action));
		return;
	}

	/* Nothing will be applied after a conflict */
	if (catchup->conflict != NULL)
	{
		return;
	}

	/*
	 * Toasted values point into memory of the reorder buffer, which is freed
	 * after the callback, so store the values inline.
	 */
	tuple = change->data.tp.newtuple;

	if (HeapTupleHasExternal(tuple))
	{
		tuple = toast_flatten_tuple(tuple, RelationGetDescr(relation));
	}

	tuplestore_puttuple(target->tuples, tuple);

	run = target->runs ? llast(target->runs) : NULL;

	if (run == NULL || run->xid != txn->xid)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(catchup->mcxt);

		run = palloc0_object(CatchupRun);
		run->xid = txn->xid;
		target->runs = lappend(target->runs, run);
		MemoryContextSwitchTo(oldcxt);
	}

	run->ntuples++;
}

static void
catchup_truncate(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, int nrelations,
				 Relation relations[], ReorderBufferChange *change)
{
	HypercoreCatchup *catchup = ctx->output_plugin_private;

	for (int i = 0; i < nrelations; i++)
	{
		Oid relid = RelationGetRelid(relations[i]);

		if (relid == catchup->targets[CATCHUP_ROWSTORE].relid ||
			relid == catchup->targets[CATCHUP_COMPRESSED].relid)
		{
			catchup_set_conflict(catchup, "TRUNCATE");
		}
	}
}

bool
hypercore_catchup_supported(void)
{
	return true;
}

/*
 * Start the catch-up for a chunk.
 *
 * Must be called first thing in a transaction, before any snapshot is
 * taken, since the slot's initial snapshot becomes the transaction snapshot,
 * and the transaction becomes REPEATABLE READ. Waits for all transactions
 * with an xid to finish, like creating a logical replication slot does.
 *
 * The catch-up state is allocated in the current memory context, which must
 * survive the transactions that use the catch-up.
 */
HypercoreCatchup *
hypercore_catchup_begin(Oid relid, Oid crelid)
{
	HypercoreCatchup *catchup = palloc0_object(HypercoreCatchup);
	LogicalDecodingContext *ctx;
	char slotname[NAMEDATALEN];
	Snapshot snapshot;

	Assert(!TransactionIdIsValid(GetTopTransactionIdIfAny()));

	if (FirstSnapshotSet)
	{
		elog(ERROR, "catch-up must start before the first snapshot of the transaction");
	}

	if (MyReplicationSlot != NULL)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cannot compress concurrently while using a replication slot")));
	}

	CheckLogicalDecodingRequirements(false);

	/*
	 * A temporary slot is dropped on error and at session end, so nothing
	 * needs cleanup after a failure. The slot is not released until we are
	 * done, so that nobody else can consume our changes.
	 */
	snprintf(slotname, sizeof(slotname), "ts_compress_%u_%d", relid, MyProcPid);
	ReplicationSlotCreate(slotname, true, RS_TEMPORARY, false, false, false, false);
	EnsureLogicalDecodingEnabled();

	catchup->targets[CATCHUP_ROWSTORE].relid = relid;
	catchup->targets[CATCHUP_COMPRESSED].relid = crelid;
	catchup->mcxt = CurrentMemoryContext;

	ctx = CreateInitDecodingContext("pgoutput",
									NIL,
									true,
									false,
									InvalidXLogRecPtr,
									XL_ROUTINE(.page_read = read_local_xlog_page,
											   .segment_open = wal_segment_open,
											   .segment_close = wal_segment_close),
									NULL,
									NULL,
									NULL);

	/* Replace the plugin's callbacks, which have done nothing but startup */
	MemSet(&ctx->callbacks, 0, sizeof(ctx->callbacks));
	ctx->callbacks.begin_cb = catchup_begin_txn;
	ctx->callbacks.change_cb = catchup_change;
	ctx->callbacks.truncate_cb = catchup_truncate;
	ctx->callbacks.commit_cb = catchup_commit_txn;
	ctx->output_plugin_private = catchup;
	ctx->streaming = false;
	ctx->twophase = false;
	Assert(!ctx->fast_forward);

	DecodingContextFindStartpoint(ctx);

	/* Never wait for more WAL to arrive in a catch-up pass */
	ctx->reader->routine.page_read = read_local_xlog_page_no_wait;
	ctx->reader->private_data =
		MemoryContextAllocZero(ctx->context, sizeof(ReadLocalXLogPageNoWaitPrivate));

	catchup->ctx = ctx;

	/* There is no nicer API for this */
	XactIsoLevel = XACT_REPEATABLE_READ;
	snapshot = SnapBuildInitialSnapshot(ctx->snapshot_builder);
	RestoreTransactionSnapshot(snapshot, MyProc);

	return catchup;
}

/*
 * Decode all WAL written so far, collecting inserts into the chunk.
 */
static void
catchup_decode(HypercoreCatchup *catchup)
{
	LogicalDecodingContext *ctx = catchup->ctx;
	ReadLocalXLogPageNoWaitPrivate *priv = ctx->reader->private_data;
	MemoryContext oldcxt;
	XLogRecPtr end;

	/* The page reader only reads flushed WAL */
	XLogFlush(GetXLogInsertRecPtr());
	end = GetFlushRecPtr(NULL);

	/* Invalidate catalog cache entries that are not for time travel */
	InvalidateSystemCaches();

	/*
	 * The WAL reader (re)allocates its buffers in the current memory
	 * context, which must survive the transaction.
	 */
	oldcxt = MemoryContextSwitchTo(ctx->context);

	while (ctx->reader->EndRecPtr < end)
	{
		char *errm = NULL;
		XLogRecord *record = XLogReadRecord(ctx->reader, &errm);

		if (record != NULL)
		{
			LogicalDecodingProcessRecord(ctx, ctx->reader);
		}
		else if (errm != NULL)
		{
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not read WAL at %X/%08X: %s",
							LSN_FORMAT_ARGS(ctx->reader->EndRecPtr),
							errm)));
		}
		else if (priv->end_of_wal)
		{
			priv->end_of_wal = false;
			break;
		}
		else
		{
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("could not read WAL record")));
		}

		CHECK_FOR_INTERRUPTS();
	}

	MemoryContextSwitchTo(oldcxt);

	/*
	 * The WAL decoded so far is never needed again, so let it be recycled.
	 * The slot's xmin is not advanced.
	 */
	if (ctx->reader->EndRecPtr > MyReplicationSlot->data.restart_lsn)
	{
		LogicalIncreaseRestartDecodingForSlot(ctx->reader->EndRecPtr, ctx->reader->EndRecPtr);
		LogicalConfirmReceivedLocation(ctx->reader->EndRecPtr);
	}
}

/*
 * Insert the decoded tuples of a target into the new relation.
 */
static double
catchup_apply_target(CatchupTarget *target, Relation old_rel, Relation new_rel,
					 const struct VacuumCutoffs *cutoffs)
{
	double ntuples = 0;
	RewriteState rws;
	TupleTableSlot *slot;
	ListCell *lc;

	if (target->runs == NIL)
	{
		return 0;
	}

	/*
	 * The old relation's relfrozenxid precedes the xmin of all tuples
	 * inserted into it, while the new relation's can be newer than a
	 * transaction that we decoded.
	 */
	rws = begin_heap_rewrite(old_rel,
							 new_rel,
							 cutoffs->OldestXmin,
							 cutoffs->FreezeLimit,
							 cutoffs->MultiXactCutoff);
	slot = MakeSingleTupleTableSlot(RelationGetDescr(new_rel), &TTSOpsMinimalTuple);

	foreach (lc, target->runs)
	{
		const CatchupRun *run = lfirst(lc);

		for (int64 i = 0; i < run->ntuples; i++)
		{
			bool should_free;
			HeapTuple tuple;

			if (!tuplestore_gettupleslot(target->tuples, true, false, slot))
			{
				elog(ERROR, "missing decoded tuple");
			}

			tuple = ExecFetchSlotHeapTuple(slot, false, &should_free);
			tuple->t_tableOid = RelationGetRelid(new_rel);
			hypercore_rewrite_insert_tuple(rws, tuple, run->xid);

			if (should_free)
			{
				heap_freetuple(tuple);
			}

			ntuples += 1;
		}
	}

	end_heap_rewrite(rws);
	ExecDropSingleTupleTableSlot(slot);

	return ntuples;
}

/*
 * Decode the changes committed since the last pass and insert them into the
 * new rowstore and the new compressed relation.
 *
 * Returns the number of tuples inserted into each. Raises an error if a
 * change cannot be applied.
 */
void
hypercore_catchup_apply(HypercoreCatchup *catchup, Relation old_rel, Relation old_crel,
						Relation new_rel, Relation new_crel, const struct VacuumCutoffs *cutoffs,
						double *nrows, double *nbatches)
{
	MemoryContext oldcxt = MemoryContextSwitchTo(catchup->mcxt);

	/* Temporary files must survive the subtransactions of the decoding */
	for (size_t i = 0; i < lengthof(catchup->targets); i++)
	{
		catchup->targets[i].tuples = tuplestore_begin_heap(false, true, work_mem);
		catchup->targets[i].runs = NIL;
	}

	MemoryContextSwitchTo(oldcxt);

	catchup_decode(catchup);

	if (catchup->conflict != NULL)
	{
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("could not compress chunk \"%s\" concurrently",
						get_rel_name(catchup->targets[CATCHUP_ROWSTORE].relid)),
				 errdetail("A concurrent %s on the chunk cannot be applied to the compressed "
						   "chunk.",
						   catchup->conflict),
				 errhint("Retry when the chunk is not updated or deleted from, or compress the "
						 "chunk without concurrently.")));
	}

	*nrows = catchup_apply_target(&catchup->targets[CATCHUP_ROWSTORE], old_rel, new_rel, cutoffs);
	*nbatches =
		catchup_apply_target(&catchup->targets[CATCHUP_COMPRESSED], old_crel, new_crel, cutoffs);

	for (size_t i = 0; i < lengthof(catchup->targets); i++)
	{
		tuplestore_end(catchup->targets[i].tuples);
		catchup->targets[i].tuples = NULL;
		list_free_deep(catchup->targets[i].runs);
		catchup->targets[i].runs = NIL;
	}
}

/*
 * Stop decoding and drop the slot.
 */
void
hypercore_catchup_end(HypercoreCatchup *catchup)
{
	FreeDecodingContext(catchup->ctx);
	catchup->ctx = NULL;
	ReplicationSlotDropAcquired(true);
	pfree(catchup);
}

#else /* !PG19_GE */

bool
hypercore_catchup_supported(void)
{
	return false;
}

HypercoreCatchup *
hypercore_catchup_begin(Oid relid, Oid crelid)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("concurrent compression of hypercore chunks requires PostgreSQL 19 or "
					"later")));
	pg_unreachable();
}

void
hypercore_catchup_apply(HypercoreCatchup *catchup, Relation old_rel, Relation old_crel,
						Relation new_rel, Relation new_crel, const struct VacuumCutoffs *cutoffs,
						double *nrows, double *nbatches)
{
	pg_unreachable();
}

void
hypercore_catchup_end(HypercoreCatchup *catchup)
{
	pg_unreachable();
}

#endif /* PG19_GE */
