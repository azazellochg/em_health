# EMHealth

Health monitoring for Thermo Fisher electron microscopes. Health Monitor XML exports are
imported into TimescaleDB (`tem` and `sem` databases) and shown in provisioned Grafana dashboards.
Most of the logic is in SQL (`em_health/sql/`). Python is the CLI, the importer and maintenance tooling.

## Environment
- Linux only. Users install with `pip install em_health`, developers with `pip install -e .` from a git
  clone. Both must work: never find files relative to the repo root.
- `em_health/config.py` holds all paths and shared constants (container, volume and service names, `MANAGER`,
  `COMPOSE`, DB host/port, `SCHEMA_VERSION`, `HM_EXE`, `DEBUG`, `BACKUP_HOST_PATH`). It loads `config.env` when imported,
  so services and CLI see the same values. Add new constants there, not in new modules.
- Packages: `em_health/db/` (`client`, `manager`, `stats`, `analyze`), `em_health/fdw/` (`base`, `mssql`, `pg`) and
  `em_health/utils/` (CLI helpers and the services). Don't move `utils/watcher.py` or `utils/collector.py`:
  the systemd units run them by module name.
- Site files (edited by the user) are in the config dir `$EMHEALTH_CONFIG` (default `~/.config/emhealth`):
  `config.env`, `instruments.json` and `emhealth.log`. `emhealth init` creates them from
  `em_health/docker/config_example.env` (with random passwords) and `em_health/instruments_example.json`
  (a git clone's old `docker/.env` is copied instead of the example).
  Every command except `init` stops if `config.env` is missing. There's no `-s` option.
- Shipped files are package data: `em_health/sql/` and the runtime stack in `em_health/docker/`
  (`compose.yaml`, init/reset scripts, pgbackrest.conf, Grafana provisioning). A new file there must match
  `package-data` in `pyproject.toml` (globs skip dotfiles: list them explicitly). Check a release with
  `python -m build` (wheel built from the sdist) against `git ls-files em_health`.
- Users never edit shipped files (pip upgrades replace them): new settings go into `config.env` as
  `${VAR:-default}` in `compose.yaml`.
- Containers mount files from the installed package. A pip upgrade replaces that folder, so running containers
  see stale mounts until `emhealth update` recreates them.
- Container manager is `MANAGER_TYPE` (`podman` by default, or `docker`). Containers are
  `emhealth-db`, `emhealth-grafana` and `emhealth-renderer`. Compose mounts `em_health/sql` at `/sql`.
  Run compose only through `emhealth compose ...` / `maintenance.compose_cmd()`, which add `-f` and `--env-file`.
  Variables already in the process environment win over `--env-file`: reload `config.env` after changing it.
- Only the CLI logs to `emhealth.log` (`setup_cli_logging`, weekly rotation). The systemd services
  (`python -m em_health.utils.watcher|collector`, units from `create-watcher`/`dev create-service`) log to the journal.
- Python `>=3.11,<3.16`.

## Containers
- `config.env` fills `${VAR}` in `compose.yaml`. No container gets the whole file: each service lists
  only the variables it uses under `environment:`. If `init-db.sh` or `reset-db.sh` needs a new
  variable, add it to the `timescaledb` service too. `reset-db.sh` runs later through `exec`, so it
  only sees what the container was started with.
- The DB healthcheck uses `pg_isready -h 127.0.0.1` on purpose. During the first start, `init-db.sh`
  runs on a temporary server that only listens on the Unix socket, so a socket check reports
  ready too early (`up --wait` and `update()` depend on this).
- `BACKUP_DIR` (host) is mounted at `/backups` in the DB container only. It holds both `pg_dump`
  files and the pgBackRest repository. Grafana backup/restore goes through `podman cp` and a
  temporary busybox container.
- Postgres logs are `postgresql-%a.log` (one file per weekday, truncated on rotation), so at most 7 files.
- The image is built from `em_health/docker/Dockerfile` with context `em_health/docker`. The Dockerfile copies nothing
  from the context, so `em_health/docker/.dockerignore` excludes everything (`*`).

## Common commands
```bash
emhealth init                                            # create config.env and instruments.json
emhealth compose up -d                                   # any compose arguments
emhealth import -i file.xml.gz
emhealth db -d tem migrate                               # apply pending migrations/NNN.sql
emhealth stats -d tem create all                         # create missing caggs/mviews/views and their jobs
emhealth test                                            # see Testing below
ruff check && mypy                                       # lint and type check (pip install -e '.[dev]'), config in pyproject.toml
```

## Versioning: each version is written in one place only
| Version | Edit only | Notes |
|---|---|---|
| App | `em_health/__init__.py` (`__version__`) | `pyproject.toml` and `docs/conf.py` read it. Add a `docs/changelog.rst` entry. |
| Docker image tag | `em_health/docker/compose.yaml` (`timescaledb` image) | Independent of the app version. Bump it whenever `em_health/docker/Dockerfile` changes. The publish workflow refuses to overwrite an existing tag. |
| Image components | `ARG` lines in `em_health/docker/Dockerfile` | `PG_IMAGE` (`postgres:<version>-<distro>@sha256:<digest>`, update tag and digest together), `TS_VERSIONS` (space-separated and quoted; all are built so old backups can be restored, the last one is the default), `TLK_VERSION`, `TDS_VERSION`. CI reads these lines with `sed` for the GHCR description, so keep the `ARG NAME=value` format. |
| DB schema | the highest `em_health/sql/migrations/NNN.sql` | `config.SCHEMA_VERSION`, `init-db.sh` and `reset-db.sh` all work it out from the file names. Every `PgClient` connection checks `public.schema_info` against it (only `migrate()` passes `check_schema=False`). |

## Schema changes
- Add a new `em_health/sql/migrations/NNN.sql` (3 digits). Follow the existing files: check
  `current_version = NNN-1`, then end with `UPDATE public.schema_info SET version = NNN`.
- Never edit a migration that has already been released. Databases already at that version will never run it again.
- Apply the same change to the base DDL (`sql/init_db.sql`, `sql/events/`, `sql/uec/`,
  `sql/pganalyze/`). New installs get the version number without running migrations, so if the
  base DDL is missing the change, they report a version they don't have.

## SQL and database conventions
- Roles: `emhealth` owns the `events` and `uec` schemas and does imports. `pganalyze` owns the `pganalyze` schema.
  `grafana` is read-only. Use `postgres` (superuser) only for migrations and admin tasks.
- `PgClient.run_query(query, identifiers=..., strings=..., values=...)`: `identifiers` are quoted with
  `sql.Identifier`, `strings` with `sql.Literal`, and `values` are bound `%s` parameters. Use `values` for
  everything except DDL that can't take parameters (FDW server/user mapping options).
  `fetch="one"`/`"all"` returns rows.
- The connection is in autocommit mode: every statement commits right away. Statements that must succeed or fail
  together go in a `with self.conn.transaction():` block (commits at the end, rolls back on an exception).
  Never call `commit()`/`rollback()` or switch `autocommit`.
- `execute_file()` runs a whole `.sql` file in one transaction (one multi-statement message) and commits it. Variables are written
  `:'var_name'` (psql quoting). `execute_file(variables=...)` substitutes them as `sql.Literal` and raises
  on a missing one. `psql -v var_name=raw_value` (the init scripts) quotes them itself, so pass raw values.
- `init_db.sql` uses `\i /sql/...` and runs only through psql inside the container.
- One object per file: caggs live in `sql/events/caggs/`, mviews in `sql/events/mviews/` and plain views in
  `sql/events/views/`, the file name is the object name. They're registered in `db/stats.py` (`STATS`) with their kind,
  databases, `deps` and, for caggs, the refresh policy (`HOURLY`/`DAILY`). `deps` are the registered
  views the SQL reads from: keep them in sync by hand, no test checks them against the SQL.
  Mviews refresh by a job every `interval` (default `MVIEW_REFRESH_INTERVAL`, 12 h; the `*_ready_states` use
  30 min). `refresh_upstream=True` (the `*_ready_states`) makes the job refresh the mviews the view reads from first,
  in order (job config `upstream`), so `em_off`, the cryo cycles, sessions and acquiring periods are fresh every 30 min. `emhealth stats create|drop|refresh VIEW...|all` work out the order: `create`
  adds missing views (and missing upstream ones), `create -f` and `drop` also rebuild/drop the downstream views,
  `refresh` refreshes downstream views after the target. Drops use no CASCADE. Each view's comment is the md5 of its SQL file (set last in
  `create_one`, so don't put a `COMMENT ON` in the view SQL): `create` also recreates views whose file changed, with
  their downstream views, and a view without the comment counts as changed. A view change needs no migration,
  only a changelog entry describing the fix (don't add "rerun stats create" to it). A dropped or renamed view
  does need a migration that drops it (and its refresh job). `emhealth update` runs `stats create all` after
  migrating, so new, changed and dropped views are (re)created there.
- A cagg only sees the points of its own day, and most parameters are logged only when they change:
  - Counters: never `delta(counter_agg)` per day (the step from yesterday's last value is lost, and a drop counts
    as a reset to 0). Store per-day first/last/min/max in a `*_counter_values_daily` cagg, and compute daily
    increments in a plain view with the old name (`LAG(last_value)`) in `sql/events/views/`. See
    `caggs/load_counter_values_daily.sql` and `views/load_counters_daily.sql`.
  - States: carry the previous day's state with `interpolated_duration_in`/`interpolated_state_periods` and
    `LAG(agg)`. Periods that cross midnight must be merged in an mview. A state logged only on change with few
    points (e.g. `sem_cryocycles`) is simpler to read from raw data in an mview (`LEAD(time)`).
  - Gaps (e.g. a missing heartbeat) are invisible to a cagg: `em_off` reads the raw heartbeat with `LEAD(time)`.
  - Merging very many short periods (beam blank/unblank: millions of periods) with `range_agg` and filling small
    gaps is slow: use gaps-and-islands (running `MAX(end_time)` over the preceding rows, a new island when a period
    starts at least the gap after it), see `sem_acquiring_periods.sql`. Put such heavy steps in their own mview
    and read it from the `*_ready_states` (their jobs refresh it first) instead of recomputing it there.
  - Views that sum time per state cut the `em_off` periods out with multiranges (`range_agg`, `tstzmultirange -`),
    see `vacuum_state_daily.sql`.
  - Replacements/resets (aperture strips, sources) are a drop from a non-zero value to 0 or below half: after a
    restart a counter can come back a little lower. Read them from raw data in an mview (`LAG(value_num)`), see
    `fibsem_source_replacements.sql`. Mviews read `events.data` per parameter with the same LATERAL `OFFSET 0`
    pattern as the dashboards.
  - Mviews are rebuilt in full at every refresh, keep them fast: put `LAG`/`LEAD` over one parameter inside the LATERAL
    with `ORDER BY time DESC` (the compressed order; `LEAD` is then the previous value) instead of a window over all
    points, keep only the rows needed before materializing a CTE, collapse dense points (e.g. last value per 10 min
    step) before merging them with a grid, read sums per day from the state caggs (`interpolated_duration_in`)
    instead of unnesting their periods, and join `em_off` once per instrument (`range_agg`), not per row.
    Toolkit aggregates over a whole parameter inside the LATERAL are faster still: `state_agg` + `state_periods`
    for runs of a state, `heartbeat_agg` + `dead_ranges` for gaps (see `em_off.sql`).
- At a server start (end of an `em_off` period) the server logs placeholder values before the real ones:
  temperatures of 0 K, `Chamber.StateSC` 0 (Uninitialized), `ColumnTemperatureState` 0 (Undefined, often not
  logged again), FEG UNKNOWN, TEM HT goes Off, Ready, On. Skip those points (`*_fleet_signals`, `sem_ready_states`) or
  ignore the states for 5 min after the `em_off` end (`*_ready_states`).
- Join `enum_values` on `enum_id` and `value` only: enum ids are unique across instruments.
- TEM and SEM views come in pairs that follow the same rules (`*_fleet_signals`, `*_ready_states`,
  `*_ppal_base_daily`, `*_cryocycles`): when a rule changes in one, check the other.
- Cagg expressions must be immutable (e.g. `EXTRACT(EPOCH FROM time - 'epoch'::timestamptz)`, not
  `EXTRACT(EPOCH FROM time)`), otherwise TimescaleDB warns.
- Scheduled jobs use static procedures with a `config` JSONB, never generated per-object code:
  `public.refresh_mview` (`{"view": "schema.name"}`, optional `"upstream": [...]` refreshed first) for mviews and `uec.import_errors`
  (`{"instrument_id"}`) for UEC import, one job per instrument.
- Foreign tables live in the `fdw` schema (owned by `emhealth`, no grants to `grafana`/`pganalyze`),
  named `<server>_<table>`, e.g. `fdw.ms_5_error_notifications`. tds_fdw maps one foreign server to one
  microscope, so each instrument has its own tables. With the `query` option tds_fdw matches columns by
  exact name: alias them in lower case. `fdw/base.py` (`ForeignServer`) is the base class; `fdw/mssql.py` (`MssqlFdw`,
  tds_fdw, UEC from the SQL Server `qry` views, TEMs only) and `fdw/pg.py` (`PgFdw`, postgres_fdw, HM events from
  the microscope Postgres `core` schema) create their server and tables. Declare foreign table columns
  explicitly (no IMPORT FOREIGN SCHEMA: names would collide, and remote types like citext don't exist here).
  Pass import watermarks as values, not subqueries on local tables, so the filter runs on the microscope.

## Grafana dashboard SQL
- Dashboards are v2 JSON in `em_health/docker/grafana/provisioning/dashboards/{TEM,SEM}/{Fleet,System,Modules}`; queries are
  `rawSql` strings. Edit them by replacing the JSON-encoded string, not by re-serializing the file. The number at
  the end of the file name (export time) changes when a dashboard is re-exported: find files by title, not by name.
- Datasources: TEM queries set no datasource and use the default `tem` one. SEM queries use the hidden
  `${sourceSEM}` variable (regex `^sem$`). The provisioned uids (`hm-tem`, `hm-sem`) are for alert rules.
- Read `events.data` per parameter: `params p CROSS JOIN LATERAL (SELECT ... FROM data d WHERE d.param_id = p.param_id
  AND d.instrument_id = $instrument AND $__timeFilter(d.time) OFFSET 0) d`. The instrument filter is needed for
  compressed-batch pruning (segmentby `instrument_id`). Don't disable nested loops to force plans.
- `GROUP BY time` after `time_bucket(...) AS time` groups by the raw `data.time` column: use `GROUP BY 1`.
- Compressed scans return rows mostly newest first: time series need an explicit `ORDER BY`.
- Match subsystem/component/param names case-insensitively (`lower()`); they differ in case between instruments.
  Field overrides that cover several labels use `byRegexp`.

## Data import
- The XML is parsed in streaming order: enumerations, then parameters, then values. Rows go through COPY
  in large text batches (`WRITE_DATA_CHUNK_SIZE`) into a temp staging table, then
  `INSERT ... ON CONFLICT DO NOTHING`. Keep the batching. Don't switch to row-by-row inserts.
- String values are plain text. `import_xml.COPY_ESCAPE` removes backslashes and turns tab, newline and CR
  into spaces. That loss is accepted.

## Testing
- `emhealth test` runs unittest plus pgTAP (`pg_prove`) inside the **running `emhealth-db` container
  against the live `tem`/`sem` databases**. `test_client` creates and deletes instrument serial
  `TEST_SERIAL` (9999). No test database is involved.
- pgTAP tests are in `em_health/sql/tests/pgtap/`. CI runs no tests, only lint.

## CI
- `lint.yml`: every push to `devel` runs `ruff check` and `mypy` (Python 3.11, `.[dev]` installed). mypy has
  `check_untyped_defs`: fix errors with annotations, not `# type: ignore` or ignore_missing_imports.
- `publish_and_tag.yml`: every push to `master` builds the sdist and the wheel, publishes them to PyPI and tags `v<version>`.
  Bump `__version__` before merging to master.
- `docker-publish.yml` (run manually) builds the image and pushes it to GHCR under the `compose.yaml` tag and `latest`.
