CLI
===

This section describes ``EMHealth`` commands available through the command-line interface.

.. code::

    emhealth COMMAND arg1 arg2 ...

Main Tasks
----------

Configuration
~~~~~~~~~~~~~

Description
^^^^^^^^^^^

Create the configuration folder `~/.config/emhealth` (or the folder set in **EMHEALTH_CONFIG**) with `config.env`
(settings, new random passwords) and `instruments.json` (example). Existing files are not changed. All commands read these files,
and `emhealth.log` is written to the same folder.

Syntax
^^^^^^

.. code-block::

    emhealth init

----

Containers
~~~~~~~~~~

Description
^^^^^^^^^^^

Run `podman-compose` or `docker compose` (depending on **MANAGER_TYPE**) for the EMHealth containers, with the variables from `config.env`.
All arguments are passed on, e.g. `up -d`, `down`, `ps` or `logs`.

Syntax
^^^^^^

.. code-block::

    emhealth compose up -d

----

Passwords
~~~~~~~~~

Description
^^^^^^^^^^^

Apply the passwords from `config.env` to the database and Grafana, then recreate the containers. With `--generate`, new random
passwords and keys are written to `config.env` first (the old file is kept as `config.env.old`). The containers must be running.

Syntax
^^^^^^

.. code-block::

    emhealth passwd [--generate]

----

Importing Data
~~~~~~~~~~~~~~

Description
^^^^^^^^^^^

Import health monitor data from XML file. Compressed files (\*.xml.gz) are also supported. Instruments are read from `instruments.json` in the configuration folder.

Syntax
^^^^^^

.. code-block::

    emhealth import -i /path/to/file.xml.gz

----

Create Windows Batch Script
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Description
^^^^^^^^^^^

Create a Windows batch file to export Health Monitor data. Depending on the HM version, you may need to modify
the executable path via `-e` option. The output `export_hm_data.cmd` file is created in the current directory.

Syntax
^^^^^^

.. code-block::

    emhealth create-task [-e "C:\Program Files (x86)\Thermo Scientific Health Monitor\HealthMonitorCmd.exe"]

----

Watchdog
~~~~~~~~

Description
^^^^^^^^^^^

Create Systemd unit file to watch a directory for XML file changes and trigger import. The watchdog can import several files in parallel.
Optional `t` argument specifies the polling interval in seconds, the default is 5 minutes.

Syntax
^^^^^^

.. code-block::

    emhealth create-watcher -i /path/to/xml/dir [-t 300]

----

Update EMHealth
~~~~~~~~~~~~~~~

Description
^^^^^^^^^^^

Upgrade the package first (`pip install -U em_health`, or `git pull` in a git clone), then run this command straight away: the containers keep using the old SQL and Grafana files until it recreates them. The update command below will migrate the databases schema to the latest
version, update container images and create the statistics views that are new, changed or were dropped by a migration.

Syntax
^^^^^^

.. code-block::

    emhealth update

----

Run tests
~~~~~~~~~

Description
^^^^^^^^^^^

Run unit tests to check the XML import parser and import functions. Also executes `pgTAP <https://pgtap.org/>`_ tests on the database.
Tests are run on a live tem/sem databases and create a temporary test instrument which is later deleted.

Syntax
^^^^^^

.. code-block::

    emhealth test

Statistics
----------

The dashboards read daily statistics like autoloader counters, EPU/Tomo sessions, pressures etc. from continuous
aggregates (caggs), materialized views and views. Create them once after you have imported a large batch of
historical data, they are refreshed automatically afterwards.

Each command takes view names (the ``events`` schema is optional) or ``all`` (every view of the database), and
works out the dependencies between the views:

* ``list``: the views with their kind, state (``ok``, ``changed``: the SQL file changed since the view was created,
  or ``missing``), refresh schedule and the views they read from.
* ``create``: creates the views that are missing, and the missing views they read from. Views whose SQL file has
  changed are recreated, together with the views that read from them. Up-to-date views are skipped, so
  ``create all`` can be rerun at any time (``emhealth update`` runs it).
* ``create -f``: drops and recreates the views and all views that read from them, even if they are up to date.
  ``create -f all`` recreates everything.
* ``drop``: drops the views and all views that read from them. ``create all`` brings them back.
* ``refresh``: refreshes the views now (caggs over the whole history), then the views that read from them,
  e.g. after importing historical data.


.. code-block::

    emhealth stats -d tem list
    emhealth stats -d tem create all
    emhealth stats -d sem create -f sem_beamtime_daily
    emhealth stats -d tem drop epu_sessions
    emhealth stats -d tem refresh epu_sessions

----

Database Operations
-------------------

Migrate database
~~~~~~~~~~~~~~~~

Description
^^^^^^^^^^^

Migrate TimescaleDB schema to the latest version (if required). This command should be only used by developers.

Syntax
^^^^^^

.. code-block::

    emhealth db -d tem migrate
    emhealth db -d sem migrate

----

Backup
~~~~~~

Description
^^^^^^^^^^^

Perform a logical backup of TimescaleDB (either TEM or SEM) or a physical backup of Grafana databases. The backups are saved into `BACKUP_DIR` folder.

Syntax
^^^^^^

.. code-block::

    emhealth db -d tem backup
    emhealth db -d sem backup
    emhealth db -d grafana backup

----

Restore
~~~~~~~

Description
^^^^^^^^^^^

Restore either TimescaleDB or Grafana database from a backup file.

Syntax
^^^^^^

.. code-block::

    emhealth db -d tem restore
    emhealth db -d sem restore

----

Erase database
~~~~~~~~~~~~~~

Description
^^^^^^^^^^^

ALL data will be removed from a specified database! Empty tables will be re-initialized.

Syntax
^^^^^^

.. code-block::

    emhealth db -d tem erase
    emhealth db -d sem erase

----

Remove Old Data
~~~~~~~~~~~~~~~

Description
^^^^^^^^^^^

Data older than X days will be removed from a database (asks for confirmation).
Due to the database `design <https://docs2.tigerdata.com/docs/reference/timescaledb/hypertables/drop_chunks>`_, only the data
chunks that are fully within the specified time range will be removed. For the UEC codes, prune will delete individual rows by exact time.

Syntax
^^^^^^

.. code-block::

    emhealth db -d tem prune --days 360
    emhealth db -d sem prune --days 360


Developer Tools
---------------

Reset performance stats
~~~~~~~~~~~~~~~~~~~~~~~

Description
^^^^^^^^^^^

The periodic database statistics collection is enabled by default. Below command can be used if you
modify the pganalyze tables or functions and want to update the jobs and views. The output is used in dashboards under *DB performance* folder.
Optional `f` flag will erase existing database statistics.

Syntax
^^^^^^

.. code-block::

    emhealth dev -d tem create-stats [-f]
    emhealth dev -d sem create-stats [-f]

----

Import Alarms
~~~~~~~~~~~~~

.. note:: This functionality is currently under development

Universal Error Codes (UECs) or Alarms from an instrument are stored (from TEM server 6.2) in a database separate from Health Monitor events and
can be typically displayed with UEC Viewer. If you have the credentials to access the MSSQL server on MPC,
you can import UECs from MSSQL into ``EMHealth`` database. To make it work, MSSQL_USER and MSSQL_PASSWORD (in `config.env`) have to be defined,
as well as the *server* field with IP address for each instrument in `instruments.json`. UECs only exist for TEM instruments.

.. code-block::

    emhealth dev -d tem import-uec

----

Create Service
~~~~~~~~~~~~~~

Create Systemd unit file for host OS statistics collector which populates `pganalyze.sys_info` and `pganalyze.sys_stats` tables.
Optionally, you can change the default time intervals (in seconds) for metrics collection.

.. code-block::

    emhealth dev create-service [-f FAST] [-s SLOW]
