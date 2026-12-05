/*-------------------------------------------------------------------------
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 * pg_iceberg_dispatch.c
 *	  What segments send the coordinator alongside a statement's results.
 *
 * The one file that looks inside a PGresult, which libpq keeps to itself:
 * the extras of a 'y' message have no public accessor.  Cloudberry's own
 * readers of them (VACUUM, table statistics) do the same.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_dispatch.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "cdb/cdbdispatchresult.h"
#include "libpq-int.h"

#include "am_iceberg/pg_iceberg_dispatch.h"

void
pg_iceberg_take_dispatch_extras(CdbDispatcherState *ds, const char *tag,
								void (*each) (const char *data, int len))
{
	CdbDispatchResults *results;
	int			i;

	if (ds == NULL || ds->primaryResults == NULL)
		return;
	results = ds->primaryResults;

	for (i = 0; i < results->resultCount; i++)
	{
		CdbDispatchResult *dispatchResult = &results->resultArray[i];
		int			nres = cdbdisp_numPGresult(dispatchResult);
		int			j;

		for (j = 0; j < nres; j++)
		{
			PGresult   *res = cdbdisp_getPGresult(dispatchResult, j);

			if (res == NULL || res->extras == NULL ||
				(int) res->extraType != ICEBERG_FILES_EXTRA_TYPE ||
				strcmp(res->cmdStatus, tag) != 0)
				continue;

			/* Taken before it is read: a failure below must not repeat it. */
			res->extraType = PGExtraTypeNone;
			each((const char *) res->extras, res->extraslen);
		}
	}
}
