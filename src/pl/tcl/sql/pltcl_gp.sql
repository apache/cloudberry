--
-- Cloudberry: run PL/Tcl functions on the segments.
--

-- suppress CONTEXT so that function OIDs aren't in output
\set VERBOSITY terse

CREATE TABLE tcl_dist (id int, v text) DISTRIBUTED BY (id);
INSERT INTO tcl_dist SELECT g, 'v' || g FROM generate_series(1, 100) g;
CREATE TABLE tcl_repl (id int, v text) DISTRIBUTED REPLICATED;
INSERT INTO tcl_repl SELECT g, 'r' || g FROM generate_series(1, 100) g;
ANALYZE tcl_dist;
ANALYZE tcl_repl;

-- A plain function, evaluated for each row
CREATE FUNCTION tcl_upper(text) RETURNS text AS $$
    if {[argisnull 1]} { return_null }
    return [string toupper $1]
$$ LANGUAGE pltcl IMMUTABLE;

SELECT id, tcl_upper(v) FROM tcl_dist WHERE tcl_upper(v) IN ('V7', 'V42')
ORDER BY id;

-- The same through the untrusted language
CREATE EXTENSION pltclu;
CREATE FUNCTION tclu_upper(text) RETURNS text AS $$
    return [string toupper $1]
$$ LANGUAGE pltclu IMMUTABLE;

SELECT id, tclu_upper(v) FROM tcl_dist WHERE tclu_upper(v) IN ('V7', 'V42')
ORDER BY id;

-- pltclu can use commands that the safe interpreter of pltcl hides
CREATE FUNCTION tcl_has_exec(int) RETURNS bool AS $$
    return [expr {[llength [info commands exec]] > 0}]
$$ LANGUAGE pltcl VOLATILE;
CREATE FUNCTION tclu_has_exec(int) RETURNS bool AS $$
    return [expr {[llength [info commands exec]] > 0}]
$$ LANGUAGE pltclu VOLATILE;

SELECT DISTINCT tcl_has_exec(id) AS pltcl, tclu_has_exec(id) AS pltclu
FROM tcl_dist;

-- A new function body must reach interpreters that cached the old one
CREATE FUNCTION tcl_version(int) RETURNS int AS $$ return 1 $$
LANGUAGE pltcl VOLATILE;
SELECT DISTINCT tcl_version(id) FROM tcl_dist;
CREATE OR REPLACE FUNCTION tcl_version(int) RETURNS int AS $$ return 2 $$
LANGUAGE pltcl VOLATILE;
SELECT DISTINCT tcl_version(id) FROM tcl_dist;

-- An aggregate whose partial states are combined across segments
CREATE FUNCTION tcl_add(int, int) RETURNS int AS $$
    return [expr {$1 + $2}]
$$ LANGUAGE pltcl IMMUTABLE STRICT;
CREATE AGGREGATE tcl_total(int) (
    sfunc = tcl_add,
    stype = int,
    combinefunc = tcl_add,
    initcond = 0
);
SELECT tcl_total(id), sum(id) FROM tcl_dist;

-- SPI on a segment can read catalogs and replicated tables.  The plan is
-- prepared once in each process and kept in GD.
CREATE FUNCTION tcl_lookup(int) RETURNS text AS $$
    if {![info exists GD(plan)]} {
        set GD(plan) [spi_prepare "SELECT v FROM tcl_repl WHERE id = \$1" int4]
    }
    set n [spi_execp -count 1 $GD(plan) [list $1]]
    if {$n == 0} { return "none" }
    return $v
$$ LANGUAGE pltcl VOLATILE;

SELECT count(*) FROM tcl_dist WHERE tcl_lookup(id) = 'r' || id;

CREATE FUNCTION tcl_type_name(oid) RETURNS text AS $$
    spi_exec "SELECT typname FROM pg_catalog.pg_type WHERE oid = $1"
    return $typname
$$ LANGUAGE pltcl VOLATILE;

SELECT DISTINCT tcl_type_name(20 + (id % 2) * 3) FROM tcl_dist ORDER BY 1;

-- It cannot read distributed tables or write.  The error aborts only the
-- subtransaction around the SPI call, and the function can go on.
CREATE FUNCTION tcl_try(text, int) RETURNS text AS $$
    if {[catch {spi_exec $1} msg]} {
        spi_exec "SELECT v FROM tcl_repl WHERE id = $2"
        return "$msg, then read ok"
    }
    return "no error"
$$ LANGUAGE pltcl VOLATILE;

SELECT tcl_try('SELECT * FROM tcl_dist', id) AS result, count(*)
FROM tcl_dist GROUP BY 1;
SELECT tcl_try('INSERT INTO tcl_repl VALUES (0)', id) AS result, count(*)
FROM tcl_dist GROUP BY 1;

-- Explicit subtransactions, committed and rolled back
CREATE FUNCTION tcl_subxact(int) RETURNS text AS $$
    subtransaction {
        spi_exec "SELECT v FROM tcl_repl WHERE id = $1"
    }
    if {[catch {
        subtransaction {
            spi_exec "SELECT 1/0"
        }
    } msg]} {
        return $msg
    }
    return "no error"
$$ LANGUAGE pltcl VOLATILE;

SELECT tcl_subxact(id) AS result, count(*) FROM tcl_dist GROUP BY 1;

-- An error that is not caught
SELECT count(tcl_lookup(id) || tcl_type_name((id - id)::oid)) FROM tcl_dist;

-- A set-returning function that runs on every segment
CREATE FUNCTION tcl_seg_rows(OUT seg int, OUT n int) RETURNS SETOF record AS $$
    spi_exec "SELECT pg_catalog.gp_execution_segment() AS seg"
    foreach n {1 2} {
        return_next [list seg $seg n $n]
    }
$$ LANGUAGE pltcl VOLATILE EXECUTE ON ALL SEGMENTS;

SELECT count(*) = (SELECT count(*) FROM gp_segment_configuration
                   WHERE role = 'p' AND content >= 0) AS all_segments,
       bool_and(ns = '{1,2}') AS two_each
FROM (SELECT seg, array_agg(n ORDER BY n) AS ns
      FROM tcl_seg_rows() GROUP BY seg) s;

-- Composite arguments
CREATE FUNCTION tcl_row_v(tcl_dist) RETURNS text AS $$
    return "$1(id)-$1(v)"
$$ LANGUAGE pltcl IMMUTABLE;
SELECT tcl_row_v(t) FROM tcl_dist t WHERE id <= 3 ORDER BY 1;

-- Functions called from the coordinator can read and write distributed tables
CREATE FUNCTION tcl_copy_rows() RETURNS int AS $$
    set n 0
    spi_exec -array r "SELECT id, v FROM tcl_dist WHERE id <= 5" {
        incr n [spi_exec "INSERT INTO tcl_dist VALUES ([expr {$r(id) + 100}], '[quote $r(v)]')"]
    }
    return $n
$$ LANGUAGE pltcl VOLATILE;
SELECT tcl_copy_rows();
SELECT count(*) FROM tcl_dist WHERE id > 100;

-- Composite results
CREATE FUNCTION tcl_powers(IN int, OUT square int, OUT cube int) AS $$
    return [list square [expr {$1 ** 2}] cube [expr {$1 ** 3}]]
$$ LANGUAGE pltcl IMMUTABLE;
SELECT (tcl_powers(id)).* FROM tcl_dist WHERE id <= 3 ORDER BY 1;

-- A function cannot end the transaction on a segment
CREATE FUNCTION tcl_end_xact(int) RETURNS text AS $$
    catch {commit} msg1
    catch {rollback} msg2
    return "$msg1, $msg2"
$$ LANGUAGE pltcl VOLATILE;
SELECT tcl_end_xact(id) AS result, count(*) FROM tcl_dist GROUP BY 1;

-- Each user has a separate pltcl interpreter on the segments too.  So does each
-- process, so keep these queries to a single slice below the Gather Motion.
CREATE FUNCTION tcl_set_global(int) RETURNS int AS $$
    set ::secret $1
$$ LANGUAGE pltcl VOLATILE;
CREATE FUNCTION tcl_see_global(int) RETURNS bool AS $$
    return [info exists ::secret]
$$ LANGUAGE pltcl VOLATILE;
CREATE ROLE regress_pltcl_user;
GRANT SELECT ON tcl_dist TO regress_pltcl_user;
SELECT count(tcl_set_global(id)) FROM tcl_dist;
SELECT count(*) FROM tcl_dist WHERE tcl_see_global(id);
SET ROLE regress_pltcl_user;
SELECT count(*) FROM tcl_dist WHERE tcl_see_global(id);
RESET ROLE;

-- pltcl.start_proc reaches the segments.  It runs when an interpreter is
-- created, so start new sessions.
CREATE FUNCTION tcl_start() RETURNS void AS $$
    proc add_1000 {x} { return [expr {$x + 1000}] }
$$ LANGUAGE pltcl;
CREATE FUNCTION tcl_use_start(int) RETURNS int AS $$
    return [add_1000 $1]
$$ LANGUAGE pltcl VOLATILE;
\c -
\set VERBOSITY terse
SET pltcl.start_proc = 'tcl_start';
SELECT min(tcl_use_start(id)) FROM tcl_dist;
\c -
\set VERBOSITY terse
SET pltcl.start_proc = 'no_such_function';
SELECT min(tcl_use_start(id)) FROM tcl_dist;
RESET pltcl.start_proc;

DROP EXTENSION pltclu CASCADE;
DROP TABLE tcl_dist, tcl_repl CASCADE;
DROP ROLE regress_pltcl_user;
