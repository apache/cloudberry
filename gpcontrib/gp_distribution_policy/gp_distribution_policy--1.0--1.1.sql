/* contrib/gp_distribution_policy/gp_distribution_policy--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION gp_distribution_policy UPDATE TO '1.1'" to load this file. \quit

-- gp_distribution_policy_table_check() scans table data, so its result
-- depends on the table contents and it must not be IMMUTABLE.
ALTER FUNCTION gp_distribution_policy_table_check(regclass) VOLATILE;
