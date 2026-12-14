/* gpcontrib/gp_toolkit/gp_toolkit--1.7--2.0.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION gp_toolkit UPDATE TO '2.0'" to load this file. \quit

-- REL_2_STABLE 1.7 adds this function to the objects of 1.6.  Main uses the
-- predefined pg_manage_resource_groups role instead.  Keep the C entry point
-- in gp_toolkit.so so binary upgrade can restore 1.7 before this script runs.
DROP FUNCTION gp_toolkit.pg_create_mdb_admin_role();
