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
 * pg_iceberg_options.h
 *	  How a lake table names its catalog and volume, and how that is read back.
 *
 * A relation using this access method holds no data locally: its metadata lives
 * in an external Iceberg catalog and its files live on external storage.  The
 * mapping from the relation to the two foreign servers that describe those
 * places is therefore part of the table definition, and every operation on the
 * table starts by reading it.
 *
 * pg_iceberg_get_table_info_rel() is that read.  It is the only place that
 * knows where the mapping is stored (the relation's reloptions), so callers
 * stay independent of the storage layout.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_options.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_OPTIONS_H
#define PG_ICEBERG_OPTIONS_H

#ifdef __cplusplus
/*
 * IcebergTableOptions.namespace is a C++ keyword, so this header is C-only.
 * A C++ layer that needs table metadata should receive an accessor instead.
 */
#error "pg_iceberg_options.h is C-only; see the comment above this #error"
#endif

#include "postgres.h"

#include "common/datalake_location.h"
#include "common/dl_err.h"
#include "meta/iceberg_meta_engine.h"
#include "utils/relcache.h"

/* Table-level options parsed from a lake table's reloptions and pg_class. */
typedef struct IcebergTableOptions
{
	char	   *catalog;		/* catalog name within the external catalog */
	char	   *namespace;		/* namespace within the external catalog */
	char	   *table;			/* table name within the external catalog */

	/*
	 * Whether DROP TABLE should delete the lake data as well.  Defaults to
	 * false so dropping a local table reference cannot destroy data another
	 * reader still expects to find.
	 */
	bool		purge_on_drop;
} IcebergTableOptions;

/* Resolved catalog/volume binding for a lake table. */
typedef struct IcebergTableInfo
{
	char	   *catalog_name;
	char	   *catalog_server_name;
	char	   *volume_server_name;
	IcebergTableOptions *opts;

	Oid			catalog_srvid;	/* for USAGE checks and dependency records */
	Oid			volume_srvid;
	DatalakeLocation volume_location;	/* parsed once from the volume server */
	MetaKv	   *catalog_props;	/* catalog server options, non-secret only */
	int			n_catalog_props;
} IcebergTableInfo;

extern void pg_iceberg_register_reloptions(void);
extern bytea *pg_iceberg_amoptions(Datum reloptions, char relkind,
								   bool validate);

/*
 * Resolve a lake table's catalog/volume binding from an open Relation.
 * Errors out when `rel` is not a lake table with a resolvable mapping.
 */
extern IcebergTableInfo *pg_iceberg_get_table_info_rel(Relation rel);
extern void pg_iceberg_free_table_info(IcebergTableInfo *info);

/*
 * Record pg_depend rows linking the lake table to its catalog and volume
 * foreign servers so those servers cannot be dropped while referenced.
 */
extern void InsertLakeTableEntry(Oid relid, const IcebergTableInfo *info);

/* OID of this extension's access method, InvalidOid when it does not exist. */
extern Oid pg_iceberg_am_oid(void);

extern MetaKv *pg_iceberg_resolve_credentials(Oid serverid, Oid auth_userid,
											  int *n_props);
extern void pg_iceberg_check_server_usage(Oid serverid);
/*
 * A form of a location URI that is safe to quote back in an error message:
 * the parts that carry secrets -- userinfo, a query string -- are reported as
 * present rather than reproduced.  Anything that echoes a base_path a user
 * typed has to go through this, message and detail alike.
 */
extern char *pg_iceberg_redacted_location_uri(const char *uri);
extern DlErrCode pg_iceberg_parse_location(const char *uri,
										   const char *endpoint,
										   const char *region,
										   DatalakeLocation *out,
										   char **errdetail);
extern Oid pg_iceberg_catalog_fdw_oid(bool missing_ok);
extern Oid pg_iceberg_volume_fdw_oid(bool missing_ok);

#endif							/* PG_ICEBERG_OPTIONS_H */
