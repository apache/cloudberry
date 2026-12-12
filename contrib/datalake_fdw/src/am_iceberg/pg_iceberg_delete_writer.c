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
 * pg_iceberg_delete_writer.c
 *	  The position delete files of one table a statement changes the rows
 *	  of, on one segment.
 *
 * A deleted row is a file of the scan's list, by position (IcebergFileIndex),
 * and a position in it.  The rows are kept until the statement is done, a row
 * deleted twice -- a join that matched it twice -- kept once, and then written
 * sorted by data file and position, as Iceberg asks and a reader may rely on
 * to merge rather than look up: a file per partition, because a delete file
 * applies to the data files of its own partition.
 *
 * They are kept as bitmaps: the positions of a data file in chunks of
 * DELETE_CHUNK_ROWS, a bit each, a chunk an entry of a hash table keyed by the
 * file and the chunk.  A statement that deletes most rows of a file costs a
 * few bits a row; one that deletes only a row here and there, about a hash
 * entry a row.  Nothing is written before the statement is done, so they are
 * all in memory until then.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_delete_writer.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_type.h"
#include "port/pg_bitutils.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"

#include "am_iceberg/pg_iceberg_guc.h"
#include "am_iceberg/pg_iceberg_scan.h"
#include "am_iceberg/pg_iceberg_writer.h"
#include "format/arrow_builder.h"
#include "format/format.h"
#include "meta/iceberg_meta_engine.h"

/* How many positions of a data file one bitmap covers. */
#define DELETE_CHUNK_ROWS	256

/*
 * Positions [chunk * DELETE_CHUNK_ROWS, (chunk + 1) * DELETE_CHUNK_ROWS) of a
 * data file, by its position in the file index map.
 */
typedef struct DeletedChunkKey
{
	int64		file;
	int64		chunk;
} DeletedChunkKey;

/* The chunk's deleted positions: bit (pos % DELETE_CHUNK_ROWS) of `bits`. */
typedef struct DeletedChunk
{
	DeletedChunkKey key;
	uint64		bits[DELETE_CHUNK_ROWS / 64];
} DeletedChunk;

struct IcebergDeleteWriter
{
	IcebergWriteDest *dest;
	const IcebergFileIndex *files;
	HTAB	   *deleted;		/* DeletedChunk */
	List	   *written;		/* IcebergWrittenFile */
};

IcebergDeleteWriter *
pg_iceberg_delete_writer_open(IcebergWriteDest *dest, const IcebergFileIndex *files)
{
	IcebergDeleteWriter *w = MemoryContextAllocZero(dest->context,
													sizeof(IcebergDeleteWriter));
	HASHCTL		ctl;

	w->dest = dest;
	w->files = files;
	ctl.keysize = sizeof(DeletedChunkKey);
	ctl.entrysize = sizeof(DeletedChunk);
	ctl.hcxt = dest->context;
	w->deleted = hash_create("iceberg deleted rows", 1024, &ctl,
							 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	return w;
}

bool
pg_iceberg_delete_writer_delete(IcebergDeleteWriter *w, int file, int64 pos)
{
	DeletedChunkKey key;
	DeletedChunk *chunk;
	int			bit = (int) (pos % DELETE_CHUNK_ROWS);
	uint64		mask = UINT64CONST(1) << (bit % 64);
	bool		found;

	Assert(pos >= 0);
	memset(&key, 0, sizeof(key));
	key.file = file;
	key.chunk = pos / DELETE_CHUNK_ROWS;
	chunk = (DeletedChunk *) hash_search(w->deleted, &key, HASH_ENTER, &found);
	if (!found)
		memset(chunk->bits, 0, sizeof(chunk->bits));
	else if ((chunk->bits[bit / 64] & mask) != 0)
		return false;
	chunk->bits[bit / 64] |= mask;
	return true;
}

static int
compare_strings(const char *a, const char *b)
{
	if (a == NULL || b == NULL)
		return (a == NULL) - (b == NULL);
	return strcmp(a, b);
}

/*
 * By partition, then data file path, then chunk: the order of the positions
 * the chunks hold, as each chunk holds its positions in order.
 */
static int
compare_deleted(const void *a, const void *b, void *arg)
{
	const IcebergFileIndex *files = (const IcebergFileIndex *) arg;
	const DeletedChunk *x = *(const DeletedChunk *const *) a;
	const DeletedChunk *y = *(const DeletedChunk *const *) b;
	int			c;

	if (x->key.file != y->key.file)
	{
		c = compare_strings(files->partitions[x->key.file],
							files->partitions[y->key.file]);
		if (c == 0)
			c = strcmp(files->paths[x->key.file], files->paths[y->key.file]);
		if (c != 0)
			return c;
	}
	return x->key.chunk < y->key.chunk ? -1 : x->key.chunk > y->key.chunk ? 1 : 0;
}

/*
 * One position delete file: the positions chunks[0..n) hold, which all name
 * data files of one partition, the chunks already in Iceberg's order.
 */
static void
write_delete_file(IcebergDeleteWriter *w, DeletedChunk *const *chunks, long n,
				  const char *partition)
{
	const FormatRoutine *routine = GetFormatRoutine("parquet");
	static const int32 field_ids[2] = {ICEBERG_DELETE_FILE_PATH_ID,
	ICEBERG_DELETE_POS_ID};
	IcebergWriteDest *dest = w->dest;
	TupleDesc	tupdesc;
	DlArrowBuilder builder = NULL;
	FormatWriter *writer = NULL;
	WriterOptions options = {0};
	FileMeta	meta = {0};
	FileMeta   *metap = &meta;
	IcebergWrittenFile *file;
	char	   *relative;
	Datum		values[2];
	bool		nulls[2] = {false, false};
	text	   *path = NULL;
	int64		current = -1;
	int64		nrows = 0;
	long		i;
	MemoryContext oldcontext;
	DlErrCode	rc;

	if (routine == NULL)
		dl_error_report(ERROR, DL_ERR_NOT_SUPPORTED, "look up file format");

	oldcontext = MemoryContextSwitchTo(dest->context);
	tupdesc = CreateTemplateTupleDesc(2);
	TupleDescInitEntry(tupdesc, 1, "file_path", TEXTOID, -1, 0);
	TupleDescInitEntry(tupdesc, 2, "pos", INT8OID, -1, 0);
	TupleDescAttr(tupdesc, 0)->attnotnull = true;
	TupleDescAttr(tupdesc, 1)->attnotnull = true;
	MemoryContextSwitchTo(oldcontext);
	relative = pg_iceberg_dest_next_file(dest, dest->dir, "-deletes");

	rc = dl_arrow_builder_open(tupdesc, &builder);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "open batch builder");
	options.field_ids = (int32 *) field_ids;
	options.row_group_bytes = ICEBERG_MAX_ROW_GROUP_BYTES;
	options.not_null_required = true;	/* as Iceberg declares both */
	rc = routine->open_writer(dest->fs, relative, tupdesc, &options, &writer);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "create delete file");

	for (i = 0; i < n; i++)
	{
		const DeletedChunk *chunk = chunks[i];
		int			word;

		if (chunk->key.file != current)
		{
			current = chunk->key.file;
			oldcontext = MemoryContextSwitchTo(dest->row_context);
			MemoryContextReset(dest->row_context);
			path = cstring_to_text(w->files->paths[current]);
			MemoryContextSwitchTo(oldcontext);
		}
		for (word = 0; word < DELETE_CHUNK_ROWS / 64; word++)
		{
			uint64		bits = chunk->bits[word];

			/* The set bits, lowest first. */
			while (bits != 0)
			{
				int			bit = pg_rightmost_one_pos64(bits);

				bits &= bits - 1;
				values[0] = PointerGetDatum(path);
				values[1] = Int64GetDatum(chunk->key.chunk * DELETE_CHUNK_ROWS +
										  word * 64 + bit);
				rc = dl_arrow_builder_append(builder, values, nulls, 2);
				if (rc != DL_OK)
					dl_error_report(ERROR, rc, "append delete row");
				nrows++;

				if (dl_arrow_builder_nrows(builder) >= iceberg_batch_rows)
					pg_iceberg_flush_batch(builder, writer);
			}
		}
	}
	if (dl_arrow_builder_nrows(builder) > 0)
		pg_iceberg_flush_batch(builder, writer);
	MemoryContextReset(dest->row_context);

	rc = writer->ops->finish(&writer, &metap);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "finish delete file");
	dl_arrow_builder_close(&builder);

	file = pg_iceberg_make_written_file(dest, relative, meta.file_size, nrows,
										META_CONTENT_POSITION_DELETES,
										partition);
	oldcontext = MemoryContextSwitchTo(dest->context);
	w->written = lappend(w->written, file);
	MemoryContextSwitchTo(oldcontext);
}

List *
pg_iceberg_delete_writer_finish(IcebergDeleteWriter *w)
{
	DeletedChunk **chunks;
	DeletedChunk *chunk;
	HASH_SEQ_STATUS status;
	long		nchunks = hash_get_num_entries(w->deleted);
	long		n = 0;
	long		first = 0;
	long		i;

	if (nchunks == 0)
		return NIL;

	chunks = MemoryContextAllocExtended(w->dest->context,
										nchunks * sizeof(DeletedChunk *),
										MCXT_ALLOC_HUGE);
	hash_seq_init(&status, w->deleted);
	while ((chunk = (DeletedChunk *) hash_seq_search(&status)) != NULL)
		chunks[n++] = chunk;
	qsort_arg(chunks, n, sizeof(DeletedChunk *), compare_deleted,
			  (void *) w->files);

	for (i = 1; i <= n; i++)
	{
		if (i == n ||
			compare_strings(w->files->partitions[chunks[i]->key.file],
							w->files->partitions[chunks[first]->key.file]) != 0)
		{
			write_delete_file(w, chunks + first, i - first,
							  w->files->partitions[chunks[first]->key.file]);
			first = i;
		}
	}
	pfree(chunks);
	return w->written;
}
