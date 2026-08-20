/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/heapam.h>
#include <access/multixact.h>
#include <access/table.h>
#include <catalog/pg_class.h>
#include <commands/vacuum.h>
#include <utils/rel.h>
#include <utils/syscache.h>

#include "compat/compat.h"
#include "relstats.h"

void
relstats_fetch(Oid relid, RelStats *stats)
{
	Relation rd = table_open(RelationRelationId, AccessShareLock);
	HeapTuple ctup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));

	if (!HeapTupleIsValid(ctup))
	{
		elog(ERROR, "pg_class entry for relid %u vanished when updating relstats", relid);
	}

	Form_pg_class pgcform = (Form_pg_class) GETSTRUCT(ctup);
	stats->reltuples = pgcform->reltuples;
	stats->relpages = pgcform->relpages;
	stats->relallvisible = pgcform->relallvisible;
#if PG18_GE
	stats->relallfrozen = pgcform->relallfrozen;
#endif
	ReleaseSysCache(ctup);

	table_close(rd, AccessShareLock);
}

void
relstats_update(Oid relid, const RelStats *stats)
{
	Relation rel = RelationIdGetRelation(relid);

	/*
	 * vac_update_relstats() also sets relhasindex, so pass whether the
	 * relation has indexes. Otherwise, the planner ignores the relation's
	 * indexes after a vacuum, until an index is created.
	 */
	List *indexes = RelationGetIndexList(rel);
	const bool hasindex = (indexes != NIL);

	list_free(indexes);

	vac_update_relstats(rel,
						stats->relpages,
						stats->reltuples,
						stats->relallvisible,
#if PG18_GE
						stats->relallfrozen,
#endif
						hasindex,
						InvalidTransactionId,
						InvalidMultiXactId,
						NULL,
						NULL,
						false);

	RelationClose(rel);
}
