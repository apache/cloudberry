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
 * pg_iceberg_data_writer.c
 *	  The data files of one table a statement writes, on one segment.
 *
 * Rows are written into Parquet files under the table's data directory, a
 * new file started when one reaches iceberg.target_file_size.
 *
 * A partitioned table (pg_iceberg_partition.c) is written a file per
 * partition: each row's partition picks the file it goes in, under a directory
 * of the partition's own, and the file is reported with its partition.  Rows
 * arrive in any order, so each partition gathers its rows in a batch of its
 * own, which is cheap, and only a full batch is written to a file, which is
 * not: a file open holds a row group and a stream to the store.  At most
 * iceberg.max_open_files are open at once per table, the one written to least
 * recently finished to make room; and the rows gathered across partitions are
 * bounded too, the largest batch written first when they reach it.  However
 * the rows interleave, a partition's file then changes at most once a batch.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_data_writer.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"

#include "am_iceberg/pg_iceberg_guc.h"
#include "am_iceberg/pg_iceberg_scan.h"
#include "am_iceberg/pg_iceberg_writer.h"
#include "am_iceberg/pg_iceberg_schema.h"
#include "format/arrow_builder.h"
#include "format/decimal.h"
#include "format/format.h"
#include "meta/iceberg_meta_engine.h"

/*
 * One partition's rows -- for an unpartitioned table, the only one: the batch
 * they gather in, and the file it is written to, when one is open.
 */
typedef struct PartWriter
{
	char	   *partition;		/* partition_json, the key; "" when unpartitioned */
	char	   *dir;			/* relative to the volume's base */
	DlArrowBuilder builder;
	FormatWriter *writer;		/* the file being written, if any */
	char	   *file;			/* its path, relative to the volume's base */
	int64		file_rows;
	uint64		used;			/* when its file was last written to */
} PartWriter;

struct IcebergDataWriter
{
	IcebergWriteDest *dest;
	TupleDesc	tupdesc;
	const int32 *field_ids;
	const IcebergPartitionSpec *spec;	/* NULL when unpartitioned */

	HTAB	   *parts;			/* PartWriter, by partition */
	int			nopen;			/* parts with a file open */
	int64		gathered;		/* rows in the parts' batches */
	uint64		writes;			/* batches written, which orders the files by use */
	Datum	   *values;			/* a row as the builder is handed it */

	List	   *written;		/* IcebergWrittenFile, finished */
};

static void
open_data_file(IcebergDataWriter *w, PartWriter *pw)
{
	const FormatRoutine *routine = GetFormatRoutine("parquet");
	WriterOptions options = {0};
	int64		row_group_bytes = ICEBERG_MAX_ROW_GROUP_BYTES;
	DlErrCode	rc;

	if (routine == NULL)
		dl_error_report(ERROR, DL_ERR_NOT_SUPPORTED, "look up file format");

	pw->file = pg_iceberg_dest_next_file(w->dest, pw->dir, "");

	/* A partitioned table's open files share what one file may hold. */
	if (w->spec != NULL)
		row_group_bytes = Max(row_group_bytes / iceberg_max_open_files,
							  1024 * 1024);

	options.field_ids = (int32 *) w->field_ids;
	options.row_group_bytes = Min((int64) iceberg_target_file_size * 1024 * 1024,
								  row_group_bytes);
	rc = routine->open_writer(w->dest->fs, pw->file, w->tupdesc, &options,
							  &pw->writer);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "create data file");
	pw->file_rows = 0;
}

static void
finish_part_file(IcebergDataWriter *w, PartWriter *pw)
{
	FileMeta	meta = {0};
	FileMeta   *metap = &meta;
	IcebergWrittenFile *file;
	MemoryContext oldcontext;
	int64		nrows = dl_arrow_builder_nrows(pw->builder);
	DlErrCode	rc;

	if (nrows > 0)
	{
		pg_iceberg_flush_batch(pw->builder, pw->writer);
		pw->file_rows += nrows;
		w->gathered -= nrows;
	}

	rc = pw->writer->ops->finish(&pw->writer, &metap);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "finish data file");

	file = pg_iceberg_make_written_file(w->dest, pw->file, meta.file_size,
										pw->file_rows, META_CONTENT_DATA,
										pw->partition);
	oldcontext = MemoryContextSwitchTo(w->dest->context);
	w->written = lappend(w->written, file);
	MemoryContextSwitchTo(oldcontext);
	w->nopen--;
}

/* The part whose file was written to least recently, among those with one. */
static PartWriter *
least_recent_file(IcebergDataWriter *w)
{
	HASH_SEQ_STATUS status;
	PartWriter *pw;
	PartWriter *oldest = NULL;

	hash_seq_init(&status, w->parts);
	while ((pw = (PartWriter *) hash_seq_search(&status)) != NULL)
	{
		if (pw->writer != NULL && (oldest == NULL || pw->used < oldest->used))
			oldest = pw;
	}
	return oldest;
}

/*
 * Write a part's batch to its file, opening one if it has none -- past
 * iceberg.max_open_files, after finishing the one written to least recently --
 * and roll the file once it reaches the target size or ctid row limit.
 */
static void
write_part(IcebergDataWriter *w, PartWriter *pw)
{
	int64		nrows = dl_arrow_builder_nrows(pw->builder);
	int64		written;
	DlErrCode	rc;

	if (nrows == 0)
		return;
	if (pw->writer == NULL)
	{
		if (w->nopen >= iceberg_max_open_files)
			finish_part_file(w, least_recent_file(w));
		open_data_file(w, pw);
		w->nopen++;
	}

	pg_iceberg_flush_batch(pw->builder, pw->writer);
	pw->file_rows += nrows;
	pw->used = ++w->writes;
	w->gathered -= nrows;

	rc = pw->writer->ops->bytes_written(pw->writer, &written);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "get data file size");
	if (written >= (int64) iceberg_target_file_size * 1024 * 1024 ||
		pw->file_rows > ICEBERG_TID_MAX_POS - iceberg_batch_rows)
		finish_part_file(w, pw);
}

/* The part with the most rows gathered. */
static PartWriter *
largest_batch(IcebergDataWriter *w)
{
	HASH_SEQ_STATUS status;
	PartWriter *pw;
	PartWriter *largest = NULL;

	hash_seq_init(&status, w->parts);
	while ((pw = (PartWriter *) hash_seq_search(&status)) != NULL)
	{
		if (largest == NULL ||
			dl_arrow_builder_nrows(pw->builder) > dl_arrow_builder_nrows(largest->builder))
			largest = pw;
	}
	return largest;
}

/* The partition key a part is found by: the address of its text. */
static uint32
part_hash(const void *key, Size keysize)
{
	const char *partition = *(const char *const *) key;

	return hash_bytes((const unsigned char *) partition, strlen(partition));
}

static int
part_match(const void *key1, const void *key2, Size keysize)
{
	return strcmp(*(const char *const *) key1, *(const char *const *) key2);
}

/*
 * The part of a partition, `partition` "" for an unpartitioned table; `path`
 * is the partition's directory under the data directory.
 */
static PartWriter *
part_for(IcebergDataWriter *w, const char *partition, const char *path)
{
	PartWriter *pw;
	MemoryContext oldcontext;
	bool		found;
	DlErrCode	rc;

	pw = (PartWriter *) hash_search(w->parts, &partition, HASH_FIND, NULL);
	if (pw != NULL)
		return pw;

	oldcontext = MemoryContextSwitchTo(w->dest->context);
	partition = pstrdup(partition);
	pw = (PartWriter *) hash_search(w->parts, &partition, HASH_ENTER, &found);
	memset(((char *) pw) + sizeof(char *), 0, sizeof(PartWriter) - sizeof(char *));
	pw->dir = path[0] == '\0' ? w->dest->dir : psprintf("%s/%s", w->dest->dir, path);
	MemoryContextSwitchTo(oldcontext);

	rc = dl_arrow_builder_open(w->tupdesc, &pw->builder);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "open batch builder");
	return pw;
}

IcebergDataWriter *
pg_iceberg_data_writer_open(IcebergWriteDest *dest, TupleDesc tupdesc,
							const int32 *field_ids,
							const IcebergPartitionSpec *spec)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(dest->context);
	IcebergDataWriter *w = palloc0(sizeof(IcebergDataWriter));
	HASHCTL		ctl;

	w->dest = dest;
	w->tupdesc = tupdesc;
	w->field_ids = field_ids;
	w->spec = spec;
	w->values = palloc(Max(tupdesc->natts, 1) * sizeof(Datum));

	ctl.keysize = sizeof(char *);
	ctl.entrysize = sizeof(PartWriter);
	ctl.hash = part_hash;
	ctl.match = part_match;
	ctl.hcxt = dest->context;
	w->parts = hash_create("iceberg partitions written", 64, &ctl,
						   HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
	MemoryContextSwitchTo(oldcontext);
	return w;
}

void
pg_iceberg_data_writer_write(IcebergDataWriter *w, TupleTableSlot *slot)
{
	PartWriter *pw;
	MemoryContext oldcontext;
	DlErrCode	rc;
	int			natts = w->tupdesc->natts;
	int			i;

	slot_getallattrs(slot);

	/*
	 * The Arrow side runs as C++ and must not allocate, so a value that is
	 * compressed or stored out of line is expanded here, and a numeric is
	 * turned into the decimal it is stored as, which can fail.  The copies die
	 * with the row, the builder having taken its own; the slot is left as it
	 * was, for RETURNING and whatever else reads it after this.
	 */
	oldcontext = MemoryContextSwitchTo(w->dest->row_context);
	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(w->tupdesc, i);

		w->values[i] = slot->tts_values[i];
		if (!slot->tts_isnull[i] && !attr->attisdropped && attr->attlen == -1)
			w->values[i] =
				PointerGetDatum(PG_DETOAST_DATUM_PACKED(slot->tts_values[i]));
		if (!slot->tts_isnull[i] && !attr->attisdropped &&
			attr->atttypid == TIMEOID)
			pg_iceberg_check_time(DatumGetTimeADT(w->values[i]), NULL);
	}

	/* The partition is of the values as they are, before any is converted. */
	if (w->spec != NULL)
	{
		StringInfoData partition;
		StringInfoData path;

		initStringInfo(&partition);
		initStringInfo(&path);
		pg_iceberg_partition_of(w->spec, w->tupdesc, w->values,
								slot->tts_isnull, &partition, &path);
		pw = part_for(w, partition.data, path.data);
	}
	else
		pw = part_for(w, "", "");

	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(w->tupdesc, i);

		if (!slot->tts_isnull[i] && !attr->attisdropped &&
			attr->atttypid == NUMERICOID)
		{
			DlDecimal128 *unscaled = palloc(sizeof(DlDecimal128));

			dl_decimal_from_numeric(w->values[i], attr->atttypmod, unscaled);
			w->values[i] = PointerGetDatum(unscaled);
		}
	}
	rc = dl_arrow_builder_append(pw->builder, w->values, slot->tts_isnull,
								 natts);
	MemoryContextSwitchTo(oldcontext);
	MemoryContextReset(w->dest->row_context);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "append row");

	/*
	 * A full batch is written; so is the largest when all of them together
	 * reach what iceberg.max_open_files full batches would hold.
	 */
	w->gathered++;
	if (dl_arrow_builder_nrows(pw->builder) >= iceberg_batch_rows)
		write_part(w, pw);
	else if (w->gathered >= (int64) iceberg_batch_rows * iceberg_max_open_files)
		write_part(w, largest_batch(w));
}

/* Write what every part has gathered, finish every file, and close the batches. */
List *
pg_iceberg_data_writer_finish(IcebergDataWriter *w)
{
	HASH_SEQ_STATUS status;
	PartWriter *pw;

	hash_seq_init(&status, w->parts);
	while ((pw = (PartWriter *) hash_seq_search(&status)) != NULL)
	{
		write_part(w, pw);
		if (pw->writer != NULL)
			finish_part_file(w, pw);
		dl_arrow_builder_close(&pw->builder);
	}
	hash_destroy(w->parts);
	w->parts = NULL;
	return w->written;
}
