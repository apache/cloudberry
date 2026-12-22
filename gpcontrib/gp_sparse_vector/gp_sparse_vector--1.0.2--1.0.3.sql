-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION gp_sparse_vector UPDATE TO '1.0.3'" to load this file. \quit

ALTER FUNCTION sparse_vector.float8arr_eq(float8[], float8[]) STRICT;
ALTER FUNCTION sparse_vector.l2norm(float8[]) STRICT;
ALTER FUNCTION sparse_vector.unnest(sparse_vector.svec) STRICT;
