/* src/test/modules/test_mcxt_mem_tracker/test_mcxt_mem_tracker--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION test_mcxt_mem_tracker" to load this file. \quit

CREATE FUNCTION check_peak_usage_propagation()
RETURNS BOOLEAN
AS 'MODULE_PATHNAME'
LANGUAGE C;

CREATE FUNCTION check_alloc_and_free_for_context_types()
RETURNS BOOLEAN
AS 'MODULE_PATHNAME'
LANGUAGE C;

CREATE FUNCTION check_rebind()
RETURNS BOOLEAN
AS 'MODULE_PATHNAME'
LANGUAGE C;

CREATE FUNCTION check_mcxt_set_peak_space()
RETURNS BOOLEAN
AS 'MODULE_PATHNAME'
LANGUAGE C;

CREATE FUNCTION check_no_double_substraction()
RETURNS BOOLEAN
AS 'MODULE_PATHNAME'
LANGUAGE C;

CREATE FUNCTION check_accuracy_peak_usage_aggregation()
RETURNS BOOLEAN
AS 'MODULE_PATHNAME'
LANGUAGE C;
