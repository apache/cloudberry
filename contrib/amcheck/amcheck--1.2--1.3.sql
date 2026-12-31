/* contrib/amcheck/amcheck--1.2--1.3.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "ALTER EXTENSION amcheck UPDATE TO '1.3'" to load this file. \quit

--
-- verify_heapam()
--
CREATE FUNCTION verify_heapam_internal(relation regclass,
							  on_error_stop boolean default false,
							  check_toast boolean default false,
							  skip text default 'none',
							  startblock bigint default null,
							  endblock bigint default null,
							  blkno OUT bigint,
							  offnum OUT integer,
							  attnum OUT integer,
							  msg OUT text)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'verify_heapam'
LANGUAGE C;

-- Cloudberry: verify_heapam() runs on every segment, where the user data
-- lives, while verify_heapam_internal() checks only the instance it runs on.
-- Both are the same C function.  Do not wrap the call in SQL or PL/pgSQL:
-- amcheck is relocatable, so a wrapper could find verify_heapam_internal()
-- only through search_path, and pg_amcheck connects with an empty one.
CREATE FUNCTION verify_heapam(relation regclass,
							  on_error_stop boolean default false,
							  check_toast boolean default false,
							  skip text default 'none',
							  startblock bigint default null,
							  endblock bigint default null,
							  blkno OUT bigint,
							  offnum OUT integer,
							  attnum OUT integer,
							  msg OUT text)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'verify_heapam'
LANGUAGE C
EXECUTE ON ALL SEGMENTS;

-- Don't want this to be available to public
REVOKE ALL ON FUNCTION verify_heapam(regclass,
									 boolean,
									 boolean,
									 text,
									 bigint,
									 bigint)
FROM PUBLIC;

-- Cloudberry: verify_heapam_internal() is the same C function, which checks
-- no privileges itself, so revoke it as well.
REVOKE ALL ON FUNCTION verify_heapam_internal(regclass,
											  boolean,
											  boolean,
											  text,
											  bigint,
											  bigint)
FROM PUBLIC;
