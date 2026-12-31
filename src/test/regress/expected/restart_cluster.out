-- Cloudberry: restart the cluster, for tests that fail if any transaction is
-- still unfinished, like uao_catalog_tables and uao_compaction/threshold.
-- Use fast mode: smart mode would wait forever for this very session to
-- disconnect, while this session is itself waiting for gpstop to return.
-- start_ignore
\! gpstop -ari
-- end_ignore
