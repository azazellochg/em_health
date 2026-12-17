Changelog
=========

Version 0.1a14
^^^^^^^^^^^^^^

**Infrastructure**

* parameters and parameters_history: event_name was NOT NULL, so importing an XML with a parameter without an EventName failed. The column now accepts NULL (migration 016)

**TEM views**

* tem_ready_states: not ready rules per state instead of ignoring all failures shorter than 3 min. HT and other FEG states fail at once, vacuum failures under 10 s and FEG flashing or ramping under 3 min are ignored, as are all states for 5 min after a server start and the vacuum for 2 min after a cryo cycle. Not ready periods under 30 s count as ready. The failing states list every failing value of the period: short restarts no longer have an empty list
* tomo_counters: tilt series counted stage positions (TiltSeriesNumberOfPositions), so beam-shift sessions with many targets per position showed far too few and single-tilt positions counted as tilt series. Tilt series are now the targets of each position (its most images at one tilt angle), positions with images at a single tilt angle count 0
* tem_fleet_signals and sem_fleet_signals: the autoloader and column temperatures log 0 K at server start, which showed as a warning until the next reading. These points are now skipped

**SEM views**

* sem_fleet_signals: the gis signal only read the GIS_Port SystemStatus modules, so MultiChem GIS ports (Hydra) were never shown. It now reads the MultiChem_Port modules too; modules that were never Available stay hidden
* sem_ready_states: not ready rules per state like tem_ready_states instead of ignoring all failures shorter than 3 min. Ignored: all states for 5 min after a server start, the plasma FIB for 5 min from a purge (gas change) and in WaitingForHtEnable followed by On, the chamber for 2 min from a Quickloader transfer and Busy, Unknown or Pumping under 3 min at a Hivac/Lovac switch (sputtering). The Ga FIB source in Maintain, Idle, Acquiring or Heatingonrequest counts as ready, the plasma FIB source only in On. Not ready periods under 30 s count as ready. The failing states list every failing value of the period
* new sem_acquiring_periods mview: the acquisition periods (a beam in use, gaps under 1 min merged) read by sem_ready_states, refreshed every 12 h. sem_ready_states no longer merges the beam periods at each refresh: 2.6 s instead of 9-10 s
* fibsem_source_replacements: new heats_at_replacement column, the number of heatings of the replaced LMIS: the last value of the heat counter (Total Source Lifetime Heats) or, without the counter, the Heat steps of the FIB Internal State since the previous replacement
* tem_pressure_daily and tem_pressure_monthly caggs are dropped (migration 016): the TEM pressure panels roll their daily medians up from tem_pressure_hourly
* new sem_quickloader_loads mview: Quickloader sample loads (Aquilos) detected from the Quickloader pressure and the chamber vacuum interlock (pumped from atmosphere, gate valve open for more than 5 s, not vented right after). Approximate: the Quickloader logs no valve states
* sem_pressure_daily and sem_pressure_monthly caggs are dropped (migration 016): nothing reads them. The SEM IGP panels roll their daily medians up from sem_pressure_hourly, as does the QuickLoader pressure panel

**Dashboards**

* TEM Source Flash counters: X-FEGs showed 1 flash over the whole time range (their filament test line is a constant setting, never below 1). The panel now only counts flashes on cold FEGs
* TEM Detectors Projection vacuum: only the pressures while the VacuumState is All Vacuum (column valves or liners opened or closed), between 0 and 80000 Pa: the -1 Pa (Krios) and 100000 Pa (Glacios, Tundra) values are dropped
* TEM Detectors Sensor temperature: only the temperatures while the VacuumState is All Vacuum (column valves or liners opened or closed)
* SEM Chamber QuickLoader pressure: the daily series is rolled up from sem_pressure_hourly (same daily medians as before)
* TEM pressure panels (Column and Vacuum & Temperature IGPcl/IGPco, Source IGPa, IGPf): hourly and daily medians from tem_pressure_hourly. IGPcl and IGPco leave out the hours with a VacuumState other than All Vacuum lasting 10 s or more, IGPa and IGPf the hours with a FegState other than Operate. The series are medians, renamed from average
* TEM Source SF6 pressure: only the hourly series from tem_pressure_hourly, the daily series is removed
* SEM Service info: new Source changes and Aperture strip changes tables listing the FIB/FEG source replacements (with the age of the replaced source) and the aperture strip replacements (with the erosion time of the most used aperture)
* SEM Source LMIS emission current: hourly average of the emission current while the FIB External State is Maintain, instead of all samples. A new LMIS heating annotation marks the source heatings on this panel: the increments of the heat counter, or the Heat steps of the FIB Internal State on instruments without the counter
* SEM Service info Source changes: new Heats column (heats_at_replacement). SEM Source LMIS heat cycles: instruments without the heat counter show the Heat steps of the FIB Internal State since the last source replacement
* SEM Productivity: new Quickloader loads per day panel. The Specimen throughput row is no longer Arctis only
* SEM Service info Total loads: new Quickloader column, the loads detected since the start of the data (Aquilos)
* SEM Source: new Ion column stability (50-300h) panel: loss of emission events (LossOfEmissionTotal increments) over the LMIS operating time of the current LMIS, threshold at 5 (Aquilos)
* SEM Column: new Avg warm-up time (-170 to 0 °C) panel, the cryo stage warm-up time averaged over the last 10 warm-ups (Aquilos)
* SEM Column: new Avg cool-down time (+15 to -180 °C) panel, the cryo stage/shield cool-down time averaged over the last 10 cool-downs (Aquilos)
* SEM Source FEG emission current: hourly average of the emission current while the FEG External State is OPERATE, instead of all samples
* SEM Source IGP1 and IGP2 pressure: only the hours when the E-column mid-section was Pumped (E-Column.MidSectionState). The series are medians, renamed from average
* SEM Source IGP3 pressure: only the hours when the I-column was Pumped (I-Column.State). The series are medians, renamed from average
* SEM Source IGP4 pressure (Arctis): only the hours when the I-column differential pumping chamber was Pumped (IDP.State). The series are medians, renamed from average
* SEM Source: new LMIS suppressor voltage panel, the hourly median of the FIB suppressor voltage while the FIB External State is Maintain, the maximum of each LMIS heating cycle and a linear trend line of these maxima, with the LMIS heating annotation (Aquilos, Scios)
* SEM Module | Column dashboard renamed to Module | Chamber
* SEM Source: new Plasma gas usage panel in the PFIB row, the hours of plasma source use per gas and day (GasUsage counters) as stacked bars

Version 0.1a13
^^^^^^^^^^^^^^

**Infrastructure**

* psycopg transactions refactored: autocommit on, multi-step tasks run in one transaction, ``__exit__`` no longer hides the original exception
* toolkit_experimental functions replaced, so updating the toolkit extension no longer drops the views that use them
* Docker image 835 -> 527 MB, extensions built in parallel stages
* new ``emhealth stats`` command replaces ``db create-stats``: views are registered with their dependencies, and list, create (missing only, ``-f`` to recreate with the views reading from them), drop and refresh take view names or ``all``. Cagg refresh policies and mview refresh intervals (default 12 h) are set per view
* ``stats create`` recreates views whose SQL file changed (md5 stored as the view comment), with the views that read from them. ``emhealth update`` runs ``stats create all`` for tem and sem
* one SQL file per cagg, mview or view, the ``*_counters_daily`` views moved to ``sql/events/views/``

**Shared and TEM views**

* em_off is built from the raw server heartbeat, with states off (controlled shutdown) and down (heartbeat lost: crash, power cut or missing data). Down periods counted as server up before. em_off_daily is dropped
* vacuum_state_daily: server off/down periods are cut out of the vacuum periods instead of dropping the whole overlapping period
* image, data and load counter caggs skip zero values. tem_pressure_hourly skips pressures <= 0 (a gauge that is off logs -1 or 0)
* EPU/Tomo sessions end at their last activity instead of at the next session ID (often hours or days later). epu_runs/tomo_runs clip the state periods to the session (about half of the running time was missing on some instruments). The last Terminated state is no longer lost
* epu_counters and tomo_counters: images, tilt series and search maps are summed from counter increments, zeros skipped, the first image counted
* epu_running_daily and tomo_running_daily split the session running periods by day: whole days in Running were missing. epud_runs and the EPU-D counters panel are dropped (EPU-D has no runs)
* new tem_cryocycles mview (one row per cycle, from the raw duration counters) replaces tem_cryocycle_daily. A column cycle ends when the vacuum leaves conditioning (often 4 h or 12 h), not after the ~2 h warm-up. SemiAutomatedLoader counters are in minutes. Cycles under 1 h are ignored
* new tem_fleet_signals view: the latest value, severity and problem of each fleet health signal per instrument and module, unknown when the heartbeat is 2 h or older
* new tem_ready_states mview: acquiring, ready, cryo cycle, not ready (with the failing states), off and no data periods. Failures shorter than 3 min are ignored, a cold FEG in IGPf on counts as ready
* new tem_ppal_base_daily mview: daily median of the autoloader base pressure (PPal every 10 min while the TMPal pump runs at >= 85 % and the dewar is at <= 85 K, outside server off periods)

**SEM views**

* sem_beamtime_daily lists only the beam time per day (ion beam, electron beam, iFLM): server off/down periods are cut out.
* new mviews aperture_strip_replacements (with the erosion time before each replacement), fibsem_source_replacements (FIB and FEG source replacements with the age of the replaced source) and sem_temperature_states (cryo / room / transition periods)
* sem_cryocycles also lists warm-ups and cool-downs, new cycle_type column. Warm-up: Heating followed by Room on the Arctis (often run instead of a cryo cycle), the cryo stage warming up to room temperature on the Aquilos (from sem_temperature_states). Cool-down: Cooling after a cryo cycle or warm-up (not a re-cool of a cold module), the cryo stage cooling down on the Aquilos. Cryo cycles and warm-ups shorter than 30 min (was 1 h) and cool-downs shorter than 5 min are left out. Cryo cycle durations use cryo cycles only. The Fleet overview shows the days cold (since the end of the last cool-down), the Autoloader cassette loads count from the end of the last cool-down
* new sem_fleet_signals view, like tem_fleet_signals: chamber vacuum, FEG and FIB source states, stage and aperture errors of the last 24 h, IGP pressures, column and autoloader dewars, SystemStatus of the optics, cooling water, compressed air, GIS, sputter coater and detectors
* new sem_ready_states view, like tem_ready_states: acquiring (e-beam, i-beam or FLM in use), cryo cycle (column cryo cycles, warm-ups and cool-downs, Aquilos cryo stage warm-ups and cool-downs), ready (chamber pumped, FEG operate, FIB source on, column Cryo or Room on autoloader systems, Undefined logged at xT start is skipped), not ready with the failing states, off and no data
* new sem_ppal_base_daily mview, like tem_ppal_base_daily: daily median of the Arctis autoloader base pressure
* new sem_chamber_base_daily mview: daily median of the chamber base pressure (HVG every 10 min while the chamber is pumped, outside server off periods)

**Dashboards**

* new TEM and SEM Fleet overview: health matrix, ready states timeline, uptime and state charts, not ready periods.
* TEM/SEM dashboards in Fleet, System and Modules subfolders with a dropdown menu per subfolder. The hidden sourceTEM variable is removed, queries use the default tem datasource
* TEM Service info: latest FEG operate time, ion getter pump lifetimes, Falcon accumulated dose, total loads and sample transfers, PC disk power-on time
* new TEM panels: PC Health Reallocated Sector Count, Detectors dark current, Autoloader axis errors (count and last errors), Autoloader PPal base pressure (from tem_ppal_base_daily)
* SEM Service info: Fleet consumables table with the PFIB source age, the LMIS operating time, the GIS valve open time and the BDA apertures with a degraded beam current per instrument
* SEM Autoloader like the TEM one: PPal base pressure (from sem_ppal_base_daily) instead of the raw PPal, axis errors (count and last errors), faster CRT and docker temperature recovery
* SEM Column: chamber base pressure (daily median, from sem_chamber_base_daily) replaces the rolling HVG median
* SEM: Fleet overview temperature state pie chart per instrument. Apertures BDA panel and Aperture strips table read the last replacement from the new mview (the table showed the last 0 of an unused aperture), the BDA panel is faster. GIS daily usage is averaged over all days of the time range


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
