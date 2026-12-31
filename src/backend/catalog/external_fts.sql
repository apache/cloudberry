/*
 * external fts view
 *
 * Portions Copyright (c) 2006-2010, Greenplum inc.
 * Portions Copyright (c) 2012-Present VMware, Inc. or its affiliates.
 * Copyright (c) 1996-2021, PostgreSQL Global Development Group
 *
 * src/backend/catalog/external_fts.sql
 *
 */

-- Cloudberry: the same column types as in the catalog table of this name, or
-- functions that take them, such as f(port int), do not match.
CREATE VIEW gp_segment_configuration AS
    SELECT dbid::int2, content::int2, role, preferred_role, mode, status,
           port::int4, hostname, address, datadir
    FROM gp_get_segment_configuration();

REVOKE ALL ON gp_segment_configuration FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION gp_get_segment_configuration() FROM PUBLIC;