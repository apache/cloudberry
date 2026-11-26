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
 * pg_iceberg_scan.h
 *	  Reading lake tables: a custom scan over the data files of a version.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_scan.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_SCAN_H
#define PG_ICEBERG_SCAN_H

#include "nodes/pg_list.h"
#include "nodes/plannodes.h"
#include "storage/itemptr.h"

/*
 * A row's ctid: which file of the scan's list it is in, and its position in
 * that file, Iceberg's "pos".  UPDATE and DELETE carry it from the scan to the
 * segment that writes the row's position delete, which looks the file up in
 * the same list.  The block number holds the file and the high bits of the
 * position, the offset its low 15 bits with the top bit set, so that the
 * offset is never the 0 that marks a ctid invalid.
 */
#define ICEBERG_TID_POS_LOW_BITS	15
#define ICEBERG_TID_POS_HIGH_BITS	13
#define ICEBERG_TID_FILE_BITS		(32 - ICEBERG_TID_POS_HIGH_BITS)
#define ICEBERG_TID_MAX_FILES		(1 << ICEBERG_TID_FILE_BITS)
#define ICEBERG_TID_MAX_POS \
	(INT64CONST(1) << (ICEBERG_TID_POS_LOW_BITS + ICEBERG_TID_POS_HIGH_BITS))

/*
 * Iceberg's reserved field ids for a position delete file's two columns, both
 * required: the path of the data file a row was in, and its position there.
 */
#define ICEBERG_DELETE_FILE_PATH_ID		2147483546
#define ICEBERG_DELETE_POS_ID			2147483545

/* Sets *tid invalid when the file or the position does not fit. */
static inline void
pg_iceberg_encode_tid(ItemPointer tid, int file, int64 pos)
{
	if (file < 0 || file >= ICEBERG_TID_MAX_FILES || pos < 0 ||
		pos >= ICEBERG_TID_MAX_POS)
	{
		ItemPointerSetInvalid(tid);
		return;
	}
	ItemPointerSet(tid,
				   ((BlockNumber) file << ICEBERG_TID_POS_HIGH_BITS) |
				   (BlockNumber) (pos >> ICEBERG_TID_POS_LOW_BITS),
				   (OffsetNumber) ((pos & ((1 << ICEBERG_TID_POS_LOW_BITS) - 1)) |
								   (1 << ICEBERG_TID_POS_LOW_BITS)));
}

/* False for a ctid no scan of a lake table made. */
static inline bool
pg_iceberg_decode_tid(ItemPointer tid, int *file, int64 *pos)
{
	BlockNumber block;
	OffsetNumber offset;

	if (!ItemPointerIsValid(tid))
		return false;
	block = ItemPointerGetBlockNumberNoCheck(tid);
	offset = ItemPointerGetOffsetNumberNoCheck(tid);
	if ((offset & (1 << ICEBERG_TID_POS_LOW_BITS)) == 0)
		return false;
	*file = (int) (block >> ICEBERG_TID_POS_HIGH_BITS);
	*pos = ((int64) (block & ((1 << ICEBERG_TID_POS_HIGH_BITS) - 1))
			<< ICEBERG_TID_POS_LOW_BITS) |
		(offset & ((1 << ICEBERG_TID_POS_LOW_BITS) - 1));
	return true;
}

/* Registers the scan and installs the planner and executor hooks.  From _PG_init. */
extern void pg_iceberg_scan_init(void);

#endif							/* PG_ICEBERG_SCAN_H */
