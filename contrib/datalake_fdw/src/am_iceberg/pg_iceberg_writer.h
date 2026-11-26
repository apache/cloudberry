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
 * pg_iceberg_writer.h
 *	  The writer a statement's rows for a lake table go to on a segment: data
 *	  files (pg_iceberg_data_writer.c), and what it is given to write them.
 *
 * pg_iceberg_modify.c opens one for each table a statement writes, hands it
 * the rows, and finishes it when the statement is done; it returns the files
 * it wrote.  It knows nothing about transactions or about the coordinator.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_writer.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_WRITER_H
#define PG_ICEBERG_WRITER_H

#include "executor/tuptable.h"
#include "nodes/pg_list.h"
#include "utils/uuid.h"

#include "common/file_system_wrapper.h"
#include "format/arrow_builder.h"
#include "format/format.h"

/* Target row-group memory budget per table writer on each segment. */
#define ICEBERG_MAX_ROW_GROUP_BYTES	(64 * 1024 * 1024)

/* A file a statement wrote. */
typedef struct IcebergWrittenFile
{
	char	   *path;			/* absolute URI */
	int64		file_size;
	int64		record_count;
} IcebergWrittenFile;

/*
 * Where one table's files go, for one statement on one segment, and what
 * names them: <dir>/<segment>-<run>-<n>.parquet.  The writer allocates what
 * outlives a row in `context`, the statement's, and uses `row_context` for
 * what does not.
 */
typedef struct IcebergWriteDest
{
	DatalakeFileSystem fs;
	char	   *base;			/* the volume's base path */
	char	   *dir;			/* the data directory, relative to it */
	char		run[UUID_LEN * 2 + 5];
	int			nfiles_opened;
	MemoryContext context;
	MemoryContext row_context;
} IcebergWriteDest;

/* The next file's path, relative to the volume's base; in dest->context. */
extern char *pg_iceberg_dest_next_file(IcebergWriteDest *dest);

/* Flush a non-empty builder batch into writer (the batch is always consumed). */
extern void pg_iceberg_flush_batch(DlArrowBuilder builder, FormatWriter *writer);

/* Allocate an IcebergWrittenFile summary in dest->context. */
extern IcebergWrittenFile *pg_iceberg_make_written_file(IcebergWriteDest *dest,
														const char *relative_path,
														int64 file_size,
														int64 record_count);

/* Data files: rows, rolled at iceberg.target_file_size. */
typedef struct IcebergDataWriter IcebergDataWriter;

extern IcebergDataWriter *pg_iceberg_data_writer_open(IcebergWriteDest *dest,
													  TupleDesc tupdesc,
													  const int32 *field_ids);
extern void pg_iceberg_data_writer_write(IcebergDataWriter *writer,
										 TupleTableSlot *slot);
extern List *pg_iceberg_data_writer_finish(IcebergDataWriter *writer);

#endif							/* PG_ICEBERG_WRITER_H */
