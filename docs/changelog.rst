Changelog
=========

Version 0.1a13
^^^^^^^^^^^^^^

* refactor psycopg transactions: use autocommit=true, refactor run_query and tasks that need to complete or fail in one transaction, __exit__ does not hide the original exception anymore
* replace toolkit_experimental funcs due to all dependent views being dropped when toolkit extension is updated
* updated Docker image 835 -> 527 Mb, extensions built in parallel stages
* em_off is built from the raw server heartbeat and has a state column: off (controlled shutdown, a 0 was logged) or down (the heartbeat stopped without a 0, at least 2 missed beats: crash, power cut or missing data). Down periods were counted as server up before. Both states count as off in vacuum_state_daily and sem_beamtime_daily. The em_off_daily cagg is dropped.
* image, data and load counter caggs filter out zero values
* fix vacuum_state_daily: a vacuum period (logged only when the state changes, so it can last days) that overlapped a server off period was dropped completely instead of being cut around it. The off and down periods are now cut out and the rest of the vacuum period is kept
* fix tomo_runs and epu_runs: the running time was summed only from the state points inside the session, so the state at the session start was lost (on some instruments Running is logged a few ms before the new session ID: about half of their sessions and running time were missing) and the last state ended at its last point. The state periods are now clipped to the session.
* epu_sessions end at the last acquisition state change (Stopped, Completed or Terminated) instead of when the next session ID is logged: without a reset of the ID to 0 a session lasted until the next session started, often hours or days later. Sessions still Running at the next ID keep that end.
* fix epu_counters image count: zeros are skipped (EPU also logs 0 while a session is stopped, MIN was then 0 and the previous session's images were counted) and MAX - MIN + 1 counts the first image of the session.
* fix epu_sessions: the end is 1 ms after the last state change, the views using the sessions read time < end_time and missed the last state: sessions ending in Terminated lost has_terminated in epu_runs.
* tomo_sessions end at the last activity (tilt series state change or non-zero image, tilt series or search map counter point) instead of when the next session ID or 0 is logged, often hours later. A session closed while Acquiring ends with its last counter point.
* fix tomo_counters: tilt series and search maps are the sum of the counter increments like the images. Summing the last value before each 0 lost the last batch when its 0 was logged with the session close, and the value before a drop to a non-zero value (next job without a 0).
* drop epud_runs and the EPU-D counters panel: EPU-D has no acquisition runs in the data. Migration 015 drops the view and its refresh job
* fix epu_running_daily and tomo_running_daily (utilization panels): the epu/tomo_state_daily caggs have no row for a day without a state point, so whole days in Running were missing (e.g. 26 days on one instrument). The running periods of the sessions (as in epu_runs/tomo_runs, so a tomo session closed while Acquiring stops at its last activity) are split by day instead, the days add up to the runs. The old 5.x Tomo has no sessions and no running time. Migration 015 drops the epu/tomo_state_daily caggs
* TEM cryo cycles: new tem_cryocycles mview (one row per cycle, read from the raw duration counters) replaces the tem_cryocycle_daily cagg (migration 015 drops it) and the cycle merging in the dashboard queries. Fixes: the SemiAutomatedLoader CLS/Microscope counters count minutes, not seconds; on instruments that log the counter hourly the cycle ends at its reset instead of the last hourly point (cycles were up to 1 h short); cycles shorter than 1 h (aborted starts) are ignored, also for the loads since the last cryo cycle
* SEM Column dashboard, GIS daily usage: total usage divided by the days of the time range instead of an average over the days with data. A GIS counter logged only when it changes has no row on days without usage
* new SEM mview aperture_strip_replacements: the replacement dates of each FIB/SEM aperture strip (at least half of its aperture counters drop to 0 or below half within minutes), with the erosion time of the most used aperture before the replacement. The Apertures dashboard BDA panel reads its last replacement from it instead of scanning raw data
* new SEM mview sem_temperature_states: cryo / room temperature / transition periods of the column temperature state (autoloader systems: Cryo, Room) and of the cryo stage thermometer (Aquilos: below -150 C, above +15 C). Fleet overview: new Temperature state pie chart per instrument, the Last cryo cycle/warm-up row shows the last cryo stage warm-up as QuickLoader again
* fix sem_beamtime_daily: vacuum actions are Pumping, Venting, Vented, PlasmaCleaning and Busy only, read from raw data (whole days without a chamber state change were missing). The off and down periods are cut out of all other states. Migration 015 drops the sem_chamber_state_daily cagg
* new SEM mview fibsem_source_replacements: the replacement times of the FIB and FEG sources with the age of the replaced source (the source age counter drops to 0 or below half; a counter restored a little lower after a restart is not a replacement).
* one SQL file per cagg, mview or view: the *_counters_daily views moved from the cagg files to sql/events/views/, migration 015 drops the old *_counters_daily caggs
* new emhealth stats command replaces db create-stats. The views are registered with their dependencies: list, create (missing views only, so it can be rerun, -f to recreate a view and the views reading from it), drop and refresh take view names or all and handle the dependent views. Cagg refresh policies are set per view instead of by the name suffix
* emhealth update runs stats create all for tem and sem: views that are new or were dropped by a migration are created automatically
* stats create recreates the views whose SQL file changed (the md5 of the file is stored as the view comment), with the views that read from them; list shows them as changed. Views created before have no comment and are recreated once
* mviews can have their own refresh interval (default 12 hours): em_off and tem_cryocycles are refreshed every 30 minutes. stats create reschedules an existing mview whose interval changed
* fix tem_pressure_hourly: pressures <= 0 are left out. A gauge that is off logs -1 or 0 (e.g. Krios 1 IGPco and IGPcl during cryo cycles), which pulled the hourly, daily and monthly values below zero
* new TEM view tem_fleet_signals: the latest value of each fleet health signal per instrument with its module (Server, Last data, Vacuum, Source, High Tension, Motion, Column, Autoloader, Detectors), severity and what is not ok (e.g. EF-CCD down). Column: lens coils, column dewar temperature and LN2 level, IGPco (HM limits) and IGPcl as the 24 h mean of the hourly values. Autoloader: dewar, docker, holder and gripper temperatures, LN2 level, PPal as the 24 h time-weighted mean while the TMPal speed is above 95 %. Tundra: SemiAutomatedLoader compartment and LN2 states (CLS for the autoloader, gate for the column). All signals of an instrument are unknown when its server heartbeat is 2 h or older. A cold FEG in IGPf on is ok
* new TEM mview tem_ready_states (refreshed every 30 minutes): acquiring (an EPU or Tomo session while the server is on, whatever the other states), ready, cryo cycle (column cryo cycles from tem_cryocycles, count as ready in the dashboard), not ready (with the failing states), off and no data periods. Ready is server on, FEG Operate (or IGPf on for a cold FEG, which stops emission 12 h after its last flash), HT On and All Vacuum; failures shorter than 3 min (VacuumState Busy around valve operations, cold FEG flash cycles) count as ready. The failing states listed for a not ready period are those lasting at least 3 min
* fix tem_cryocycles: a column cycle (Column, Microscope) ended when the cryo cycle duration counter stopped, which measures only the warm-up (about 2 h). It now ends when the vacuum leaves the conditioning that follows (TMPmOnColumn, ColumnConditioning), often 4 h or 12 h after the start. Autoloader and CLS cycles are unchanged
* new TEM Fleet overview dashboard (replaces the old one): health matrix (modules x instruments from the latest values, colored by the worst state of each module, with OK or what is not ok), ready states timeline, uptime gauges and state pie charts, not ready periods
* TEM dashboards moved into Fleet, System and Modules subfolders, each dashboard has a dropdown menu per subfolder (tags fleet, system, module). The old Fleet overview is renamed Specimen & data throughput
* TEM dashboards: the hidden sourceTEM datasource variable is removed, all queries point to the tem datasource uid (hm-tem)
* TEM Service info: new tables with the latest FEG operate time, ion getter pump lifetimes, Falcon accumulated dose, total cartridge/cassette loads and sample transfers, PC disk power-on time. PC Health: new Reallocated Sector Count panel
* TEM Detectors: new Screen current with the beam blocked panel: the screen current while the screen is Down and the column valves are closed (up to 0.1 nA), green below 0.025 nA, yellow from 0.025 nA, orange from 0.04 nA
* TEM Autoloader: new Axis errors count and Last axis errors table for the cartridge (X) and cassette (Z) axes: MoveError on newer autoloaders, the start of each ALX/ALZ_ErrorState error on older ones
* new TEM mview tem_ppal_base_daily: the daily autoloader base pressure, the median of the last known PPal taken every 10 min while the TMPal pump is running at 85 % speed or more and the autoloader dewar is at 85 K or colder, outside server off periods. The Autoloader PPal pressure panel shows it instead of the raw values


Version 0.1a12
^^^^^^^^^^^^^^

* improve logging for systemd services: send msg to journal instead of emhealth.log
* DB performance: index cache hit ratio per interval instead of since the stats reset, WAL size panel shows the pg_wal directory sizem, SEM copies of the per-database alerts, database picker on Health checks, SEM table list on Schema statistics, WAL rates averaged per bucket, STANDBY instead of REPLICA
* postgres_fdw import (not used yet) fixed for the fdw schema: foreign tables fdw.pg_<id>_<table> with explicit columns instead of IMPORT FOREIGN SCHEMA, application_name is a server option, new events are filtered on the microscope instead of fetching the whole event_property table, and inactive parameters are imported too (their values are still in event_property). FDW code split into fdw_manager.py (base), fdw_mssql.py (UEC) and fdw_pg.py (HM events)
* migration 014: UEC foreign tables of all instruments live in one fdw schema (fdw.ms_<id>_error_notifications etc.) instead of a schema per instrument, which emhealth had no privilege to create. Rerun 'emhealth dev -d tem import-uec' after migrating
* fix import-uec FDW setup: row_estimate_method is a tds_fdw server option (user mappings only take username and password), and UEC error times are sent as UTC by SQL Server because FreeTDS drops the datetimeoffset offset (summer-time errors were 1 h late)
* migration 013, fix UEC import: databases created before the uec column rename get the uec tables recreated with the new names (they were never filled), the first run for an instrument imported no errors (no previous error time to compare with), and error definition 0 was never imported
* migration 012 for pganalyze schema changes: database_stats collects the next transaction ID and multixact ID; DB performance transaction ID panels use them instead of commits + rollbacks (read-only transactions use no transaction ID), and utilization covers all databases
* TEM/SEM dashboards read events.data per parameter (using LATERAL instead of standard JOIN)
* fix: time-series panels were grouped by raw time instead of the time bucket
* cryocycle_daily cagg groups points by cycle (start time, end time, peak duration) instead of a daily state_agg
* fix all counters_daily: first point of a day was not counted. All counter views treat only a drop below the first value of the day as a reset. Increments between days were lost
* images/day and data/day now sum all counters of the instrument per day before averaging
* fix beamtime, cryo cycles and server-off periods come that carry on over midnight
* new pressure_monthly cagg (rollup of pressure_daily), hourly/daily/monthly pressure tiers are kept forever
* enum members are identified by value (new PK), renamed members are updated on import instead of failing
* warn when parameter storage/display units change on import
* drop unused chunk skipping on events.data.param_id
* remove "_new" suffix from events constraint and sequence names, name events.data constraints in base DDL
* move dockerignore to the right place
* fix pyproject classifiers and status
* rename pg log file to keep only 1 week of logs
* git clone depth 1
* pg healthcheck via localhost not socket to make sure init-db has finished before e.g. restore
* remove POSTGRES_HOST
* load only required env vars to db container instead of the whole file
* fix pattern matching for new watchdog 7.0+
* fix CRLF for Windows task file
* fix manifest file
* static type checks with mypy and ruff
* do not mount backups dir for grafana since we only need it for busybox container during restore
* reduce max connections for roles to 50, limit to 20 per grafana datasource
* refactor work_mem calculation and increase it for create-stats
* track cagg refreshes in stat statements
* increase shm_size for pg container

Version 0.1a11
^^^^^^^^^^^^^^

* update podman images. PG 18.6
* update pgbackrest config and setup
* update uec schema column names
* implement host metrics collector, update pganalyze schema/funcs
* postgres connection limited to container host only
* change shm size for containers
* add infinity datasource and plugin for Grafana
* connection limits for all PG roles
* add pgtune.sh script instead of timescaledb-tune
* create Systemd unit files for watchdog and host metrics collector
* disconnect all roles during migration
* remove unused project deps
* new mviews in pganalyze schema
* new dashboards for health checks, IO, host and WAL metrics
* single source version for package, image, schemas
* secure code from shell and sql injections
* refactor to have one shared public.refresh_mview proc
* escape special chars in data.value_text
* add CLAUDE.md
* do not use shell=True in subprocess
* stricter backup filename matching

Version 0.1a10
^^^^^^^^^^^^^^

* remove import skip-duplicates arg, we always use COPY and ignore duplicates from data_staging table
* remove enum_values_history and related triggers
* refactor events schema to:

   - get better column padding alignment
   - store params and enums as a dict in events.configurations
   - move from INT to BIGINT for PKs
   - add is_active column to parameters and enums
   - param limits replaced with numrange columns
   - verify parameter value_type

* refactor import XML to reduce unnecessary row updates
* parse and import thresholds
* new pgTAP tests to verify import after TEM server updates
* verify current DB schema before running import and other cmds
* move migrate cmd from dev to db commands group
* remove performance test scripts
* pass RAISE output from PG to the logger
* remove pgstattuple extension, add amcheck for future use
* parse XML parameters that have no subsystem category
* add pgtune.sh script for future use

Version 0.1a8
^^^^^^^^^^^^^

* move schema version from .env
* fix image link in README
* change segmentby and orderby for events.data to improve compression
* fix update-passwd cmd for podman-compose
* split query identifier string properly
* make staging table unlogged
* fix constraints and remove some unnecessary indexes
* fix pganalyze index and tabl stats collection for hypertable chunks
* remove pganalyze.stat_snapshots
* follow mozilla sql style guide
* update all DB performance dashboards
* new alerts for DB performance

Version 0.1a7
^^^^^^^^^^^^^

* set debug=false by default
* big docs update
* increase grafana security
* update all dashboards to V2
* set explicit read permissions for GH action
* debug=false
* refactor ownership and privileges of tables and schemas
* move public tables to events schema
* set pganalyze funcs to security invoker
* remove run query, test-query cmd
* dbmanager default user is emhealth
* fix default chunk size in the .env_example
* fix passwd for perf tests

Version 0.1a6
^^^^^^^^^^^^^

* pg 18 support
* columnstore policy is now automatically set by tsdb
* index stats simplified
* fix vacuum stats parsing from logs
* bump schema
* add hierarchical caggs, remove cagg vars
* sql files reorganized
* stats retention set to 3 months
* set chunk size for data to 7 days, to be further increased
* fix column types for several caggs
* refactor multiple LAG-based queries
* add is_active column to instruments table
* refactor CLI
* add dockerignore
* track WAL usage properly
* fixes to pganalyze tables
* clean-inst to be replaced by is_active boolean, refactor command to prune old data
* increase containers security
* delete grafana_client
* add annotations for GHCR
* improve action security
* separate sql to reset db
* set clear network and container names
* remove unused GRAFANA_API_TOKEN
* backup dbs separately

Version 0.1a4
^^^^^^^^^^^^^

* rename tem_off to em_off view, add em_off_daily cagg and cagg for TEM cryo cycle periods
* new set of dashboards, views and caggs for SEM
* new SAL dashboard for Tundra
* new Vacuum & Temperature overview dashboard for TEM
* add Podman support, as an option instead of Docker
* db performance: track only top-level statements, run get_statements before everything else to populate queries table
* update tsdb extension and toolkit in the docker image
* fix datasources yaml for new grafana
* fix pgtap tests, scope all queries to the test instrument
* fix PG log rotation config var

Version 0.1a3
^^^^^^^^^^^^^

* new dashboard for acquisition software
* add BACKUP_DIR variable
* backup and restore tested. Update untested yet

Version 0.1a2
^^^^^^^^^^^^^

* add emhealth r/w user for importing data
* split init-db sql into separate files, bind mount the whole sql dir
* pass all vars from .env to timescale container
* add userid to pganalyze statements table
* update tds_fdw version
* fix GHA cache
* update screenshots
* update schema version and add the first migration
* add missing db migrate command
* pgTAP tests passing
* drop unused indexes and update some PKs
* fix epu/tomo sessions calculation and associated counters
* create separate image renderer service since the plugin is deprecated
* fix docker image labels
* add aceiot-svg-panel plugin for future use

Version 0.1a1
^^^^^^^^^^^^^

* Initial release
