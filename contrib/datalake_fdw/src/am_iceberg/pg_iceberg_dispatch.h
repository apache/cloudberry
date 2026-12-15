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
 * pg_iceberg_dispatch.h
 *	  What segments send the coordinator alongside a statement's results.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_dispatch.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_DISPATCH_H
#define PG_ICEBERG_DISPATCH_H

#include "cdb/cdbdisp.h"

/*
 * The extra type a segment's 'y' message carries.  Cloudberry's PGExtraType
 * numbers its own from zero up; this is far from them, and the command tag is
 * checked as well.
 */
#define ICEBERG_FILES_EXTRA_TYPE	0x4C414B45	/* "LAKE" */

/*
 * Hand `each` the payload of every result of the dispatched statement that
 * is a 'y' message with our extra type and `tag`, and mark it taken: the
 * collector can be called twice for one statement, and a payload must not be
 * counted twice.  Coordinator only.
 */
extern void pg_iceberg_take_dispatch_extras(CdbDispatcherState *ds,
											const char *tag,
											void (*each) (const char *data,
														  int len));

#endif							/* PG_ICEBERG_DISPATCH_H */
