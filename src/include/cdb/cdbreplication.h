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
 * cdbreplication.h
 *	  Cloudberry entry points into the replication code.
 *
 * IDENTIFICATION
 *	    src/include/cdb/cdbreplication.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef CDBREPLICATION_H
#define CDBREPLICATION_H

#include "access/xlogdefs.h"

/*
 * Create one logical slot, as pg_create_logical_replication_slot() does.
 * A cluster-wide slot is the same slot on every node, made all or nothing;
 * that policy belongs to the caller.  The slot is left acquired.
 */
extern void CdbCreateLogicalReplicationSlot(char *name, char *plugin,
											bool temporary, bool two_phase,
											XLogRecPtr restart_lsn,
											bool find_startpoint);

#endif							/* CDBREPLICATION_H */
