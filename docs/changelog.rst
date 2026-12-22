Changelog
=========

Version 0.1a14
^^^^^^^^^^^^^^

**Installation**

* EMHealth can be installed with ``pip install em_health``, a git clone is only needed for development
* settings are in ``~/.config/emhealth`` (or **EMHEALTH_CONFIG**): ``config.env`` (was ``docker/.env``), ``instruments.json`` and ``emhealth.log`` (rotated weekly). The ``-s`` option is removed
* new commands: ``emhealth init`` (creates the settings with random passwords), ``emhealth compose`` (runs compose for the containers), ``emhealth passwd`` (replaces the generate-keys.sh and update-passwd.sh scripts)
* Grafana reverse proxy settings moved from compose.yaml to ``config.env``
* the database schema version is checked on every connection, also by the services. ``emhealth update`` restarts the services
* ``em_health/instruments.json`` is renamed to ``instruments_example.json``. To upgrade a git clone: ``cp em_health/instruments.json ~/.config/emhealth/`` (create the folder first), ``git checkout em_health/instruments.json && git pull``, then ``emhealth init`` (copies ``docker/.env``), ``emhealth update``, run ``create-watcher`` and ``dev create-service`` again and restart the services
* Python 3.10 is no longer supported (end of life)

**Infrastructure**

* migration 016: import accepts parameters without an EventName; the instrument ``template`` column is dropped (dashboards tell instruments apart by their parameters, instruments.json no longer needs ``template``)
* TimescaleDB telemetry is off (it always failed: no CA certificates in the image). Job runs are logged in timescaledb_information.job_history
* hourly pressure caggs recompute the last 3 days, so late imports are included
* ready states refresh their inputs first, every 30 min: running sessions, acquisitions and cryo cycles no longer show as not ready for up to 12 h
* ten mviews refresh faster (up to 13x), same results

**TEM views**

* tem_ready_states: not ready rules per state
* tomo_counters: tilt series counted per target instead of per stage position
* tem/sem_fleet_signals: 0 K temperatures at server start are no longer a warning

**SEM views**

* sem_ready_states: not ready rules per state, new sem_acquiring_periods mview
* sem_fleet_signals: MultiChem GIS ports
* fibsem_source_replacements: LMIS heatings per replacement
* new sem_quickloader_loads mview (Aquilos, approximate)
* daily and monthly pressure caggs dropped (TEM and SEM), panels use the hourly ones

**Dashboards**

* pressure panels show medians and skip hours with abnormal vacuum or source state
* TEM: Source Flash counters for cold FEGs only; Detectors Projection vacuum and sensor temperature only while All Vacuum, the gauge picked from the instrument parameters
* SEM Source: emission currents in the operating state only, new LMIS suppressor voltage, ion column stability and plasma gas usage panels, LMIS heating annotation
* SEM Service info: source changes, aperture strip changes and Quickloader loads tables; SEM Productivity: Quickloader loads per day
* SEM Chamber (was Column): average cryo stage warm-up and cool-down times (Aquilos)
* SEM Autoloader, SEM FLM and TEM SemiAutoloader list only instruments with these modules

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

**Infrastructure**

* Postgres 18.6, updated podman images, pgBackRest config and setup
* host metrics collector and watchdog as systemd services
* pgtune.sh replaces timescaledb-tune; container shared memory changed
* Postgres accepts connections from the container host only, with connection limits for all roles; all roles are disconnected during migration
* one version source for package, image and schema
* protection against shell and SQL injection; special characters in data.value_text escaped
* one shared public.refresh_mview procedure
* UEC schema column names updated

**Dashboards**

* new health checks, IO, host and WAL metrics dashboards, with new pganalyze mviews
* Infinity datasource plugin for Grafana

Version 0.1a10
^^^^^^^^^^^^^^

**Infrastructure**

* events schema reworked: BIGINT keys, is_active on parameters and enums, parameter limits as numrange, params and enums stored in events.configurations, value types checked. enum_values_history dropped
* import: duplicates always skipped (``--skip-duplicates`` removed), fewer row updates, thresholds imported, parameters without a subsystem accepted
* commands check the DB schema version first; ``migrate`` moved to the ``db`` group
* Postgres RAISE output goes to the log
* amcheck replaces pgstattuple
* new pgTAP tests for import after TEM server updates

Version 0.1a8
^^^^^^^^^^^^^

**Infrastructure**

* events.data compression: new segmentby and orderby
* schema version moved out of .env
* staging table unlogged, constraints fixed, unneeded indexes dropped
* ``update-passwd`` fixed for podman-compose
* pganalyze: chunk index and table stats fixed, stat_snapshots dropped

**Dashboards**

* DB performance dashboards updated, new DB performance alerts

Version 0.1a7
^^^^^^^^^^^^^

**Infrastructure**

* tables moved from public to the events schema, ownership and privileges reworked
* pganalyze functions are security invoker
* debug is off by default; DatabaseManager connects as emhealth
* ``run-query`` and ``test-query`` commands removed
* Grafana security tightened
* docs updated

**Dashboards**

* all dashboards moved to the v2 format

Version 0.1a6
^^^^^^^^^^^^^

**Infrastructure**

* Postgres 18; columnstore policy set by TimescaleDB
* events.data chunks of 7 days
* CLI reworked; ``clean-inst`` replaced by instruments.is_active and a command to prune old data
* databases backed up separately
* pganalyze: simpler index stats, WAL usage tracked, vacuum log parsing fixed, stats kept 3 months
* container and GitHub Action security tightened, fixed network and container names

**Views**

* hierarchical caggs, cagg column types fixed, LAG queries reworked

Version 0.1a4
^^^^^^^^^^^^^

**Infrastructure**

* Podman supported as an alternative to Docker
* TimescaleDB and toolkit updated in the image
* DB performance tracks top-level statements only

**Views**

* tem_off renamed to em_off; new em_off_daily and TEM cryo cycle caggs
* views and caggs for SEM

**Dashboards**

* new SEM dashboards, SAL dashboard for Tundra, TEM Vacuum & Temperature overview

Version 0.1a3
^^^^^^^^^^^^^

* new acquisition software dashboard
* BACKUP_DIR variable; backup and restore tested

Version 0.1a2
^^^^^^^^^^^^^

* emhealth read/write role for imports
* first migration and the ``db migrate`` command
* EPU/Tomo sessions and counters fixed
* separate image renderer service (the Grafana plugin is deprecated)
* pgTAP tests pass

Version 0.1a1
^^^^^^^^^^^^^

* Initial release
