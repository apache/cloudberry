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
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_data_writer.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_type.h"
#include "utils/memutils.h"

#include "am_iceberg/pg_iceberg_guc.h"
#include "am_iceberg/pg_iceberg_scan.h"
#include "am_iceberg/pg_iceberg_writer.h"
#include "am_iceberg/pg_iceberg_schema.h"
#include "format/arrow_builder.h"
#include "format/decimal.h"
#include "format/format.h"
#include "meta/iceberg_meta_engine.h"

struct IcebergDataWriter
{
	IcebergWriteDest *dest;
	TupleDesc	tupdesc;
	const int32 *field_ids;

	DlArrowBuilder builder;		/* the rows not yet written */
	FormatWriter *writer;		/* the file being written, if any */
	char	   *file;			/* its path, relative to the volume's base */
	int64		file_rows;
	Datum	   *values;			/* a row as the builder is handed it */

	List	   *written;		/* IcebergWrittenFile, finished */
};

static void
open_data_file(IcebergDataWriter *w)
{
	const FormatRoutine *routine = GetFormatRoutine("parquet");
	WriterOptions options = {0};
	DlErrCode	rc;

	if (routine == NULL)
		dl_error_report(ERROR, DL_ERR_NOT_SUPPORTED, "look up file format");

	w->file = pg_iceberg_dest_next_file(w->dest, "");

	options.field_ids = (int32 *) w->field_ids;
	options.row_group_bytes = Min((int64) iceberg_target_file_size * 1024 * 1024,
								  ICEBERG_MAX_ROW_GROUP_BYTES);
	rc = routine->open_writer(w->dest->fs, w->file, w->tupdesc, &options,
							  &w->writer);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "create data file");
	w->file_rows = 0;
}

static void
finish_data_file(IcebergDataWriter *w)
{
	FileMeta	meta = {0};
	FileMeta   *metap = &meta;
	IcebergWrittenFile *file;
	MemoryContext oldcontext;
	int64		nrows = dl_arrow_builder_nrows(w->builder);
	DlErrCode	rc;

	if (nrows > 0)
	{
		pg_iceberg_flush_batch(w->builder, w->writer);
		w->file_rows += nrows;
	}

	rc = w->writer->ops->finish(&w->writer, &metap);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "finish data file");

	file = pg_iceberg_make_written_file(w->dest, w->file, meta.file_size,
										w->file_rows, META_CONTENT_DATA);
	oldcontext = MemoryContextSwitchTo(w->dest->context);
	w->written = lappend(w->written, file);
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Write the batch to the file, opening one if there is none, and roll the
 * file once it reaches the target size or ctid row limit.
 */
static void
write_batch(IcebergDataWriter *w)
{
	int64		nrows = dl_arrow_builder_nrows(w->builder);
	int64		written;
	DlErrCode	rc;

	if (nrows == 0)
		return;
	if (w->writer == NULL)
		open_data_file(w);

	pg_iceberg_flush_batch(w->builder, w->writer);
	w->file_rows += nrows;

	rc = w->writer->ops->bytes_written(w->writer, &written);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "get data file size");
	if (written >= (int64) iceberg_target_file_size * 1024 * 1024 ||
		w->file_rows > ICEBERG_TID_MAX_POS - iceberg_batch_rows)
		finish_data_file(w);
}

IcebergDataWriter *
pg_iceberg_data_writer_open(IcebergWriteDest *dest, TupleDesc tupdesc,
							const int32 *field_ids)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(dest->context);
	IcebergDataWriter *w = palloc0(sizeof(IcebergDataWriter));
	DlErrCode	rc;

	w->dest = dest;
	w->tupdesc = tupdesc;
	w->field_ids = field_ids;
	w->values = palloc(Max(tupdesc->natts, 1) * sizeof(Datum));
	MemoryContextSwitchTo(oldcontext);

	rc = dl_arrow_builder_open(w->tupdesc, &w->builder);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "open batch builder");
	return w;
}

void
pg_iceberg_data_writer_write(IcebergDataWriter *w, TupleTableSlot *slot)
{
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
	rc = dl_arrow_builder_append(w->builder, w->values, slot->tts_isnull,
								 natts);
	MemoryContextSwitchTo(oldcontext);
	MemoryContextReset(w->dest->row_context);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "append row");

	if (dl_arrow_builder_nrows(w->builder) >= iceberg_batch_rows)
		write_batch(w);
}

/* Write what is gathered, finish the file, and close the batch. */
List *
pg_iceberg_data_writer_finish(IcebergDataWriter *w)
{
	write_batch(w);
	if (w->writer != NULL)
		finish_data_file(w);
	dl_arrow_builder_close(&w->builder);
	return w->written;
}
