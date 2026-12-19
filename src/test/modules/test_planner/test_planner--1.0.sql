/* src/test/modules/test_planner/test_planner--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION test_planner" to load this file. \quit

CREATE FUNCTION test_planner() RETURNS VOID
STRICT
AS 'MODULE_PATHNAME' LANGUAGE C;

CREATE FUNCTION get_plan_targetlist_origins(query text)
RETURNS TABLE (
    resno int2,
    resname text,
    resorigtbl regclass,
    resorigcol int2,
    plan_gen text
)
STRICT
AS 'MODULE_PATHNAME' LANGUAGE C;
