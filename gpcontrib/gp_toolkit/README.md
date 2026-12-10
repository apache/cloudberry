# gp_toolkit extension versions

Keep REL_2_STABLE versions in 1.x and main versions in 2.x, starting at 2.0.
Versions through 1.6 share the same SQL definitions; REL_2_STABLE 1.7 adds
`pg_create_mdb_admin_role()`. Do not assign an existing version string to
different SQL definitions.

For every supported source version, main must provide an update path to its
`default_version`. When releasing a new 1.x version on REL_2_STABLE, add the
necessary bridge script to main and extend the source version matrix in
`t/001_upgrade.pl`. Paths may use intermediate versions.

After the cluster upgrade, run `ALTER EXTENSION gp_toolkit UPDATE` in every
database containing the extension, including `template1`. Binary upgrade
preserves the source extension version and does not run its update scripts.

For example, if the extension is installed in `template1`, `postgres`, and
`appdb`, connect to the upgraded cluster and run:

```sh
psql -d template1 -c 'ALTER EXTENSION gp_toolkit UPDATE;'
psql -d postgres -c 'ALTER EXTENSION gp_toolkit UPDATE;'
psql -d appdb -c 'ALTER EXTENSION gp_toolkit UPDATE;'
```
