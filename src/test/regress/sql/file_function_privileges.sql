--
-- Privileges for the built-in functions that write, rename and delete server
-- files (pg_write_server_files) or list the log directory
-- (pg_read_server_files).
--
CREATE ROLE regress_genfile_user;
CREATE ROLE regress_genfile_reader;
CREATE ROLE regress_genfile_writer;
GRANT pg_read_server_files TO regress_genfile_reader;
GRANT pg_write_server_files TO regress_genfile_writer;
SELECT pg_file_write('regress_genfile_a', 'one', false);

-- an ordinary role is rejected, on the coordinator and on the segments
SET ROLE regress_genfile_user;
SELECT pg_file_write('regress_genfile_b', 'test', false);
SELECT pg_file_write('regress_genfile_a', 'test', true);
SELECT pg_file_rename('regress_genfile_a', 'regress_genfile_b', NULL);
SELECT pg_file_rename('regress_genfile_a', 'regress_genfile_b', 'regress_genfile_c');
SELECT pg_file_unlink('regress_genfile_a');
SELECT pg_logdir_ls();
SELECT pg_file_unlink('regress_genfile_a') FROM gp_dist_random('gp_id');
RESET ROLE;

-- pg_read_server_files only allows to list the log directory
SET ROLE regress_genfile_reader;
SELECT pg_file_write('regress_genfile_b', 'test', false);
SELECT pg_file_write('regress_genfile_a', 'test', true);
SELECT pg_file_rename('regress_genfile_a', 'regress_genfile_b', NULL);
SELECT pg_file_rename('regress_genfile_a', 'regress_genfile_b', 'regress_genfile_c');
SELECT pg_file_unlink('regress_genfile_a');
DO $$
BEGIN
  PERFORM * FROM pg_logdir_ls() AS t(starttime timestamp, filename text);
EXCEPTION
  WHEN invalid_parameter_value THEN NULL;  -- unsupported log_filename
END
$$;
RESET ROLE;

-- pg_write_server_files only allows to write, rename and delete files, and
-- without pg_read_server_files only below the data and log directories
SET ROLE regress_genfile_writer;
SELECT pg_logdir_ls();
SELECT pg_file_write('../regress_genfile_a', 'test', false);
SELECT pg_file_write('regress_genfile_a', 'two', true);
SELECT pg_file_rename('regress_genfile_a', 'regress_genfile_b', NULL);
SELECT pg_file_write('regress_genfile_a', 'three', false);
SELECT pg_file_rename('regress_genfile_a', 'regress_genfile_b', 'regress_genfile_c');
SELECT pg_file_unlink('regress_genfile_a');
SELECT pg_file_unlink('regress_genfile_b');
RESET ROLE;

-- a superuser can use all the functions
SELECT pg_read_file('regress_genfile_c');
SELECT pg_file_write('regress_genfile_c', 'four', true);
SELECT pg_file_rename('regress_genfile_c', 'regress_genfile_a', NULL);
SELECT pg_read_file('regress_genfile_a');
SELECT pg_file_unlink('regress_genfile_a');
DO $$
BEGIN
  PERFORM * FROM pg_logdir_ls() AS t(starttime timestamp, filename text);
EXCEPTION
  WHEN invalid_parameter_value THEN NULL;  -- unsupported log_filename
END
$$;

-- clean up
DROP ROLE regress_genfile_user;
DROP ROLE regress_genfile_reader;
DROP ROLE regress_genfile_writer;
