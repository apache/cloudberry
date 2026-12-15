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
 *	  The two writers a statement's changes to a lake table go to on a
 *	  segment: data files (pg_iceberg_data_writer.c) and position delete
 *	  files (pg_iceberg_delete_writer.c), and what they share.
 *
 * pg_iceberg_modify.c opens them for each table a statement writes, hands
 * them its rows, and finishes them when the statement is done; each returns
 * the files it wrote.  Neither knows about the other, about transactions or
 * about the coordinator.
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

#include "am_iceberg/pg_iceberg_partition.h"
#include "common/file_system_wrapper.h"
#include "format/arrow_builder.h"
#include "format/format.h"

/*
 * Target row-group memory budget per table writer on each segment.  A
 * partitioned data writer divides this across iceberg.max_open_files (with a
 * 1 MiB floor per open file); a table's data and delete writers are budgeted
 * separately.
 */
#define ICEBERG_MAX_ROW_GROUP_BYTES	(64 * 1024 * 1024)

/* A file a statement wrote. */
typedef struct IcebergWrittenFile
{
	char	   *path;			/* absolute URI */
	int64		file_size;
	int64		record_count;
	int			content;		/* META_CONTENT_* */
	char	   *partition_json; /* NULL when unpartitioned */
} IcebergWrittenFile;

/*
 * Where one table's files go, for one statement on one segment, and what
 * names them: <dir>/<segment>-<run>-<n>[-deletes].parquet, n counting the
 * files of both writers.  The writers allocate what outlives a row in
 * `context`, the statement's, and use `row_context` for what does not.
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

/*
 * The file index map: the files of the scan an UPDATE or DELETE reads, as the
 * plan lists them, which a changed row's ctid names by position, and the
 * partition of each.  Every segment is handed the same list.
 */
typedef struct IcebergFileIndex
{
	Oid			relid;
	int			nest_level;
	char	  **paths;
	char	  **partitions;		/* each file's partition_json, NULL if none */
	int			npaths;
} IcebergFileIndex;

/* The next file's path, relative to the volume's base; in dest->context. */
extern char *pg_iceberg_dest_next_file(IcebergWriteDest *dest, const char *dir,
									   const char *suffix);

/* Flush a non-empty builder batch into writer (the batch is always consumed). */
extern void pg_iceberg_flush_batch(DlArrowBuilder builder, FormatWriter *writer);

/* Allocate an IcebergWrittenFile summary in dest->context. */
extern IcebergWrittenFile *pg_iceberg_make_written_file(IcebergWriteDest *dest,
														const char *relative_path,
														int64 file_size,
														int64 record_count,
														int content,
														const char *partition_json);

/* Data files: rows, a file per partition, rolled at iceberg.target_file_size. */
typedef struct IcebergDataWriter IcebergDataWriter;

extern IcebergDataWriter *pg_iceberg_data_writer_open(IcebergWriteDest *dest,
													  TupleDesc tupdesc,
													  const int32 *field_ids,
													  const IcebergPartitionSpec *spec);
extern void pg_iceberg_data_writer_write(IcebergDataWriter *writer,
										 TupleTableSlot *slot);
extern List *pg_iceberg_data_writer_finish(IcebergDataWriter *writer);

/* Position delete files: the rows deleted, a file per partition. */
typedef struct IcebergDeleteWriter IcebergDeleteWriter;

extern IcebergDeleteWriter *pg_iceberg_delete_writer_open(IcebergWriteDest *dest,
														  const IcebergFileIndex *files);

/* False when the row was already deleted by the statement. */
extern bool pg_iceberg_delete_writer_delete(IcebergDeleteWriter *writer,
											int file, int64 pos);
extern List *pg_iceberg_delete_writer_finish(IcebergDeleteWriter *writer);

#endif							/* PG_ICEBERG_WRITER_H */
