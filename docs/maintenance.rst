Backup, restore & update
========================

We provide tools to perform both physical and logical database backups. For physical backups, we use `pgBackRest <https://pgbackrest.org/>`_ installed inside
the Podman container with TimescaleDB. Logical backups are done with standard PostgreSQL tools and can be used to migrate
between major PostgreSQL versions.

Backups are stored in `BACKUP_DIR`. The directory is mounted from the host and has 777 permissions.
We suggest to keep this folder on a separate filesystem, compared to the Podman volumes.

Physical backup
---------------

The default pgBackRest stanza name is *main*. We leave physical backups for the user to setup. Login into the container to manage the backups:

.. code-block::

    podman exec -it emhealth-db bash
    pgbackrest --stanza=main info
    ...

Our suggestion is to setup a cron job on the host to periodically run full and incremental backups:

.. code-block::

    # Full backup every Sunday at 02:00
    0 2 * * 0 /usr/bin/podman exec emhealth-db pgbackrest --stanza=main --type=full backup >> $HOME/emhealth-backup.log 2>&1
    # Incremental backup Monday-Saturday at 02:00
    0 2 * * 1-6 /usr/bin/podman exec emhealth-db pgbackrest --stanza=main --type=incr backup >> $HOME/emhealth-backup.log 2>&1

By default we keep 2 full backups and archive WAL continuously. See `em_health/docker/pgbackrest.conf` for details.

Point-in-time recovery (PITR) restores the whole cluster (both `tem` and `sem`) to a given time.
First check that a backup finished before the target time and that WAL is archived up to it:

.. code-block::

    podman exec emhealth-db pgbackrest --stanza=main info

Then stop the stack (without `-v`, which would delete the database volume) and restore into the existing volume.
`--delta` keeps unchanged files and replaces the rest:

.. code-block::

    IMAGE=$(podman container inspect -f '{{.ImageName}}' emhealth-db)
    EMHEALTH_DOCKER=$(python -c "from em_health.config import DOCKER_DIR; print(DOCKER_DIR)")
    BACKUP_DIR=$(python -c "from em_health.config import BACKUP_HOST_PATH; print(BACKUP_HOST_PATH)")
    emhealth compose down
    podman run --rm \
        -v emhealth_pgdata:/var/lib/postgresql/18/docker \
        -v "${BACKUP_DIR}:/backups" \
        -v "${EMHEALTH_DOCKER}/pgbackrest.conf:/etc/pgbackrest.conf:ro" \
        --entrypoint pgbackrest \
        "${IMAGE}" \
        --stanza=main --delta \
        --type=time \
        --target="2026-10-03 15:36:59+01" \
        --target-action=promote \
        restore
    emhealth compose up -d

Check that the recovery stopped at the target time and the server is ready:

.. code-block::

    podman exec emhealth-db sh -c 'grep -hE "recovery stopping|new timeline|ready to accept" /var/lib/postgresql/18/docker/log/*.csv'

If the restore fails halfway, run it again. The server continues on a new timeline: run a full backup afterwards
(`podman exec emhealth-db pgbackrest --stanza=main --type=full backup`).

To test a recovery without touching the database, restore into a new volume instead
(`podman volume create emhealth_pgdata_restored`, then mount it in place of `emhealth_pgdata` and leave out `--delta`).

For Grafana, we simply backup its SQLite database file:

.. code-block::

    emhealth db -d grafana backup


Logical backup
--------------

Both TimescaleDB databases can be backed up. For Timescale, we perform a full logical backup with `pg_dump`
which can be used to restore the database between different PostgreSQL versions.

.. code-block::

    emhealth db -d tem backup
    emhealth db -d sem backup

----

Restore a backup
----------------

You can restore either TimescaleDB or Grafana database from a backup file.

.. code-block::

    emhealth db -d tem restore
    emhealth db -d sem restore

Updating
--------

Due to Timescale extension, updating the database might get complicated, we recommend the procedure below:

1. Upgrade the package: `pip install -U em_health` (or `git pull origin master` in a git clone). This will update the python package and current schema version
2. Run `emhealth update` straight away, before any other `emhealth` command: the running containers keep using the SQL and Grafana files of the old package until the update recreates them. For each database, this will try to:

    * backup Grafana db
    * migrate the current tem/sem schemas to the latest version
    * backup tem/sem db
    * delete container volumes
    * pull the latest container images which may contain newer PostgreSQL / Timescale / Grafana versions
    * restore PostgreSQL and Grafana db from the backup
    * upgrade Timescale and other extensions
    * re-run `emhealth dev create-stats` for pganalyze
    * create the statistics views that are new, changed or were dropped by a migration (`emhealth stats create all`)
    * restart the importer and collector services if they are running

Updating PostgreSQL from v17 to v18
-----------------------------------

Starting from EMHealth 0.1a6 we have migrated PostgreSQL from v17 to v18. Major server version upgrades are not automated, so please follow the steps below:

.. code-block:: bash

    git checkout v0.1a4
    emhealth update
    podman-compose -f docker/compose.yaml down
    podman run --rm -it -v emhealth_pgdata:/var/lib/postgresql/data ghcr.io/azazellochg/timescaledb:0.1a4 bash -c "pg_checksums -D /var/lib/postgresql/data -e -P"
    podman-compose -f docker/compose.yaml up -d
    git checkout v0.1a6
    podman rename timescaledb emhealth-db; podman rename renderer emhealth-renderer; podman rename grafana emhealth-grafana
    emhealth update

The general idea above is to:

a) update extensions to the latest version on PG17
b) enable checksums on the old cluster
c) update EMHealth code
d) rename containers to a new convention
e) make backups
f) start new PG18 and other containers and empty volumes
g) restore old logical backups
h) update extensions on PG18
