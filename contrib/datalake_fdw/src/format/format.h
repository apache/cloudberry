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
 * format.h
 *	  Reader and writer interfaces for lake table data files.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/format/format.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef DL_FORMAT_H
#define DL_FORMAT_H

#include <stdbool.h>
#include <stdint.h>

#include "common/file_system_wrapper.h"

#include "common/dl_err.h"

/* Arrow C data interface: stable public ABI. */
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

struct ArrowSchema {
	const char *format;
	const char *name;
	const char *metadata;
	int64_t flags;
	int64_t n_children;
	struct ArrowSchema **children;
	struct ArrowSchema *dictionary;
	void (*release)(struct ArrowSchema *);
	void *private_data;
};

struct ArrowArray {
	int64_t length;
	int64_t null_count;
	int64_t offset;
	int64_t n_buffers;
	int64_t n_children;
	const void **buffers;
	struct ArrowArray **children;
	struct ArrowArray *dictionary;
	void (*release)(struct ArrowArray *);
	void *private_data;
};
#endif						/* ARROW_C_DATA_INTERFACE */

/*
 * One unit of read work.  A fragment is a range of row groups rather than a
 * whole file, because that is the granularity a scan can be divided at: several
 * segments can then read one large file at once, which file-at-a-time
 * assignment cannot express.
 */
typedef struct Fragment
{
	DatalakeFileSystem fs;			/* where the file lives; never NULL */
	const char *path;				/* relative to that file system's root */
	int			first_row_group;	/* 0-based */
	int			n_row_groups;		/* 0 == to the end of the file */
} Fragment;

/*
 * The columns to materialise, named by Iceberg field id, in the order the batch
 * is to present them.  A file's columns are matched by the field id each of
 * them carries -- never by position and never by name: an older file lacks the
 * columns added since, a renamed column keeps its id, and a file written by
 * something else may order its columns as it likes.  A field id the file does
 * not have comes back as a column of Arrow's null type, every value NULL,
 * which is what the Iceberg spec says a column added after the file was written
 * holds.  A column of the file that carries no field id can never be matched.
 *
 * A NULL set means every column the file has, in the file's order.  That is
 * for reading a file on its own terms -- the test functions do -- and not for
 * reading a table, whose columns the file may not agree with.
 */
typedef struct ProjectionSet
{
	const int32_t *field_ids;
	int			nfields;
} ProjectionSet;

/*
 * A writer holds a whole row group before it can write one, so this is a bound
 * on memory as much as on the file's shape.  It is Parquet's own default
 * maximum, which is what makes it a sane ceiling for any format.
 */
#define DL_MAX_ROW_GROUP_ROWS (1024 * 1024)

typedef struct WriterOptions
{
	const char *compression;	/* format-defined name; NULL for the default */
	int64_t		row_group_size; /* rows per row group; 0 for the default */

	/*
	 * The Iceberg field id of each attribute of the descriptor the writer is
	 * opened with, dropped attributes included (and ignored), so that the
	 * array is indexed the way the descriptor is.  NULL numbers the live
	 * columns 1..n in order, which is what a new table's ids are; a table that
	 * has evolved has to say what its ids are.
	 */
	const int32_t *field_ids;

	/*
	 * A bound on a row group in memory as well as in rows; 0 leaves it to the
	 * row count.  A writer holds a whole row group before it can write one, so
	 * this is what bounds its memory with wide rows, and what lets a file that
	 * rolls by size see its size grow.
	 */
	int64_t		row_group_bytes;

	/*
	 * Whether a NOT NULL attribute is written as a required column.  A table's
	 * data files leave every column optional (see DlArrowSchemaFromTupleDesc);
	 * a file whose layout a specification fixes -- an Iceberg position delete
	 * file -- has to say required where it says so.
	 */
	bool		not_null_required;
} WriterOptions;

typedef struct RowGroupFilterSet RowGroupFilterSet;

/*
 * What a finished file is, as a commit reports it.  The caller owns it:
 * finish() fills the one *meta points to, so no allocation crosses the format
 * boundary.
 */
typedef struct FileMeta
{
	int64_t		file_size;		/* bytes, footer included */
} FileMeta;
typedef struct DeleteFileSet DeleteFileSet;

/* Readers/writers are INSTANCES (ops + impl); configuration travels with the instance.
 * No global slots or trampolines, ever. */
typedef struct FormatReader FormatReader;
typedef struct FormatReaderOps {
	/* Each batch yields ArrowArray+ArrowSchema.  A hidden trailing int64 column
	 * carrying the file-row ordinal is what merge-on-read positional deletes
	 * will match against; it arrives with them, so a batch is the projected
	 * columns and nothing else for now. */
	DlErrCode (*next_batch)(FormatReader *, struct ArrowArray *out,
							struct ArrowSchema *schema, bool *eof);
	/* void cleanup ABI: noexcept, never ereport.  Takes the caller's handle so
	 * that it can clear it -- these run on the resource-owner path during
	 * abort, where the same cleanup can be reached twice, and a second call
	 * has to find nothing left rather than a freed reader. */
	void      (*close)(FormatReader **);
} FormatReaderOps;
struct FormatReader { const FormatReaderOps *ops; void *impl; };

typedef struct FormatWriter FormatWriter;
typedef struct FormatWriterOps {
	/*
	 * The batch is consumed whether or not the write succeeds: an
	 * implementation hands it to a library that takes ownership at the call,
	 * and there is no point at which it could hand it back.  The caller is
	 * left with a released ArrowArray either way.
	 */
	DlErrCode (*write_batch)(FormatWriter *, struct ArrowArray *batch);
	/* Rolling support: actual bytes encoded into the sink so far. Valid to query after a
	 * successful write_batch; on failure returns an error code and *out is invalid.
	 * The write.c orchestration layer rolls files (finish -> new open_writer) when this
	 * reaches the soft target.  A format writes in units it cannot split -- a Parquet
	 * row group is one -- and what has not been written is not counted, so the target
	 * is overshot by at most one such unit. */
	DlErrCode (*bytes_written)(FormatWriter *, int64_t *out);
	/* Reportable close-time errors surface ONLY here.  The writer is consumed
	 * and the caller's handle cleared whether or not it succeeds: a file whose
	 * footer could not be written is not one anything can retry against.
	 * When meta and *meta are not NULL, the caller's FileMeta is filled in. */
	DlErrCode (*finish)(FormatWriter **, FileMeta **meta);
	/* void cleanup ABI, as for close() above: discards the file being written
	 * and clears the caller's handle. */
	void      (*abort)(FormatWriter **);
} FormatWriterOps;
struct FormatWriter { const FormatWriterOps *ops; void *impl; };

/*
 * Bumped when an existing field changes meaning; appending does not need it.
 * 2: ProjectionSet names field ids rather than positions in the file.
 * 3: a fragment and a writer name a file system, and their paths are relative
 *    to its root, so a format reads and writes wherever the volume is.
 */
#define DL_FORMAT_ABI_VERSION 3

typedef struct FormatRoutine {
	uint32_t abi_version, struct_size;    /* same prefix-compat semantics as meta engine */
	const char *name;                     /* "parquet" */
	DlErrCode (*open_reader)(const Fragment *, const ProjectionSet *,
							 const RowGroupFilterSet *, FormatReader **out);
	DlErrCode (*open_writer)(DatalakeFileSystem fs, const char *path,
							 /* TupleDesc */ void *tupdesc,
							 const WriterOptions *, FormatWriter **out);
} FormatRoutine;

/* The formats GetFormatRoutine knows, by the name a table or fragment gives. */
#define DL_FORMAT_PARQUET "parquet"

extern const FormatRoutine *GetFormatRoutine(const char *format);

/* MoR positional-delete decorator: consumes the inner instance, returns a new instance.
 * close(outer) exactly-once: releases itself then close(inner); idempotent; on open
 * failure the wrapper owns releasing inner. */
extern DlErrCode WrapPositionDeleteFilter(FormatReader *inner, const DeleteFileSet *,
										  FormatReader **out);

#endif						/* DL_FORMAT_H */
