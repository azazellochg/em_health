Changelog
=========

Version 0.1a14
^^^^^^^^^^^^^^

**Infrastructure**

* import no longer fails on parameters without an EventName (migration 016)
* the instrument ``template`` column is dropped (migration 016): dashboards tell instruments apart by the parameters they log. The ``template`` key in instruments.json is no longer needed
* TimescaleDB telemetry is off (it failed on every run: the image has no CA certificates). Job runs are logged, so refresh durations can be checked in timescaledb_information.job_history
* the hourly pressure caggs (TEM and SEM) recompute the last 3 days instead of 6 hours, so late imports are no longer missing from them (migration 016)
* the TEM and SEM ready states refresh their inputs first (EPU/Tomo sessions, cryo cycles, acquiring periods, server off periods), every 30 min: running sessions, acquisitions and cryo cycles no longer show as not ready for up to 12 h (migration 016)
* faster mview refreshes, same results: em_off, tem_cryocycles, epu_counters, vacuum_state_daily, tem_ppal_base_daily, sem_ppal_base_daily, sem_chamber_base_daily, sem_beamtime_daily, fibsem_source_replacements, aperture_strip_replacements

**TEM views**

* tem_ready_states: not ready rules per state instead of a 3 min limit for all failures
* tomo_counters: tilt series are counted per target instead of per stage position
* tem_fleet_signals and sem_fleet_signals: the 0 K temperatures logged at server start no longer show as a warning

**SEM views**

* sem_ready_states: not ready rules per state like tem_ready_states. New sem_acquiring_periods mview makes the refresh faster
* sem_fleet_signals: MultiChem GIS ports are shown
* fibsem_source_replacements: number of LMIS heatings at each replacement
* new sem_quickloader_loads mview: Quickloader sample loads (Aquilos, approximate)
* daily and monthly pressure caggs dropped for TEM and SEM (migration 016), the panels use the hourly ones

**Dashboards**

* TEM and SEM pressure panels show medians and leave out the hours when the vacuum or source state was not normal
* TEM Source Flash counters count cold FEGs only. TEM Detectors Projection vacuum and Sensor temperature only while All Vacuum
* SEM Source: emission currents only in the operating state, new LMIS suppressor voltage, Ion column stability and Plasma gas usage panels, LMIS heating annotation
* SEM Service info: new Source changes and Aperture strip changes tables, Quickloader loads
* SEM Productivity: new Quickloader loads per day panel
* SEM Chamber (renamed from Column): new average cryo stage warm-up and cool-down times (Aquilos)
* SEM Autoloader, SEM FLM and TEM SemiAutoloader list only the instruments that have these modules
* TEM Detectors Projection vacuum picks the gauge from the parameters the instrument logs instead of its template

Version 0.1a13
^^^^^^^^^^^^^^

**Infrastructure**

* new ``emhealth stats`` command replaces ``db create-stats``. ``emhealth update`` recreates the views whose SQL changed
* toolkit extension updates no longer drop views
* Docker image 835 -> 527 MB

**Shared and TEM views**

* em_off tells controlled shutdowns from lost heartbeats
* EPU/Tomo sessions, runs and counters fixed: sessions end at their last activity, running time is no longer missing
* new tem_cryocycles mview replaces tem_cryocycle_daily
* new tem_fleet_signals, tem_ready_states and tem_ppal_base_daily

**SEM views**

* new mviews for aperture strip and FIB/FEG source replacements, temperature states, autoloader and chamber base pressures
* sem_cryocycles also lists warm-ups and cool-downs
* new sem_fleet_signals and sem_ready_states, like the TEM ones

**Dashboards**

* new TEM and SEM Fleet overview
* dashboards in Fleet, System and Modules subfolders
* TEM and SEM Service info: consumables and lifetime counters
* new TEM panels: PC Health, Detectors dark current, Autoloader axis errors and base pressure
* SEM Autoloader and Column panels like the TEM ones

Version 0.1a12
^^^^^^^^^^^^^^

**Infrastructure**

* systemd services log to the journal
* UEC error import fixed and moved to one fdw schema (migrations 013, 014). Rerun ``emhealth dev -d tem import-uec`` after migrating
* pganalyze collects transaction IDs (migration 012)
* enum members renamed on the microscope are updated on import, unit changes are logged as warnings
* Docker and Postgres setup fixes: healthcheck, connection limits, work_mem, log rotation, shared memory

**Views**

* daily counters fixed: the first point of a day and increments between days were lost
* images/day and data/day sum all counters of the instrument
* beam time, cryo cycles and server-off periods that run over midnight fixed
* hourly, daily and monthly pressure aggregates kept forever

**Dashboards**

* TEM and SEM panels faster, time series grouped by time bucket
* DB performance dashboards: fixes and SEM support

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
