/*-------------------------------------------------------------------------
 *
 * gp_toolkit_compat.c
 *    Compatibility entry points for binary upgrades from older branches.
 *
 * gpcontrib/gp_toolkit/gp_toolkit_compat.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "fmgr.h"

PG_FUNCTION_INFO_V1(pg_create_mdb_admin_role);

/*
 * REL_2_STABLE gp_toolkit 1.7 declares this function in gp_toolkit.so.
 * Binary upgrade restores extension members individually, before an ALTER
 * EXTENSION UPDATE can remove the old SQL declaration.  The C validator
 * requires both this symbol and its function information even when
 * check_function_bodies is off.
 *
 * Main uses pg_manage_resource_groups and must not provision the old fixed-OID
 * role.  Retain this entry point while upgrades from 1.7 are supported.
 */
Datum
pg_create_mdb_admin_role(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("pg_create_mdb_admin_role is not supported on this branch"),
			 errhint("Use the predefined role \"pg_manage_resource_groups\" instead.")));

	PG_RETURN_NULL();
}
