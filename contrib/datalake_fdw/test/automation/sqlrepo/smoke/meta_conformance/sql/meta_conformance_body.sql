-- The metadata engine contract, as one sequence of table lifecycle calls.
-- Included by one file per engine, which sets :engine, :catalog, :ns, :tbl
-- and :tbl2 first.  Every answer is reduced to the code that came back and
-- whether the engine said why, so what differs between engines is what they
-- do, not how they word it.

-- A table that is not there.
SELECT datalake_meta_call(:'engine', 'exists', :'catalog', :'ns', :'tbl') AS exists_before;
SELECT datalake_meta_call(:'engine', 'load', :'catalog', :'ns', :'tbl') AS load_absent;
SELECT datalake_meta_call(:'engine', 'drop', :'catalog', :'ns', :'tbl') AS drop_absent;

-- Created, it is there, it loads, and it cannot be created twice.
SELECT datalake_meta_call(:'engine', 'create', :'catalog', :'ns', :'tbl') AS create_new;
SELECT datalake_meta_call(:'engine', 'exists', :'catalog', :'ns', :'tbl') AS exists_after_create;
SELECT datalake_meta_call(:'engine', 'load', :'catalog', :'ns', :'tbl') AS load_created;
SELECT datalake_meta_call(:'engine', 'create', :'catalog', :'ns', :'tbl') AS create_again;

-- Dropped, it is gone, and a second drop finds nothing.
SELECT datalake_meta_call(:'engine', 'drop', :'catalog', :'ns', :'tbl') AS drop_created;
SELECT datalake_meta_call(:'engine', 'exists', :'catalog', :'ns', :'tbl') AS exists_after_drop;
SELECT datalake_meta_call(:'engine', 'load', :'catalog', :'ns', :'tbl') AS load_dropped;
SELECT datalake_meta_call(:'engine', 'drop', :'catalog', :'ns', :'tbl') AS drop_again;

-- A drop that takes the data with it.
SELECT datalake_meta_call(:'engine', 'create', :'catalog', :'ns', :'tbl2') AS create_second;
SELECT datalake_meta_call(:'engine', 'drop', :'catalog', :'ns', :'tbl2', purge => true) AS drop_purge;
SELECT datalake_meta_call(:'engine', 'exists', :'catalog', :'ns', :'tbl2') AS exists_after_purge;

-- A table that is not fully named.
SELECT datalake_meta_call(:'engine', 'exists', :'catalog', :'ns', '') AS unnamed;
