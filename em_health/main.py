# **************************************************************************
# *
# * Authors:     Grigory Sharov (gsharov@mrclmb.ac.uk) [1]
# *
# * [1] MRC Laboratory of Molecular Biology (MRC-LMB)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# * This program is distributed in the hope that it will be useful,
# * but WITHOUT ANY WARRANTY; without even the implied warranty of
# * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# * GNU General Public License for more details.
# *
# * You should have received a copy of the GNU General Public License
# * along with this program; if not, write to the Free Software
# * Foundation, Inc., 59 Temple Place, Suite 330, Boston, MA
# * 02111-1307  USA
# *
# *  All comments concerning this program package may be sent to the
# *  e-mail address 'gsharov@mrclmb.ac.uk'
# *
# **************************************************************************

import os
import sys
import argparse
import subprocess
from em_health import __version__
from em_health.config import ENV_FILE, INSTRUMENTS_FILE, LOG_FILE, HM_EXE, IMPORTER_SERVICE, COLLECTOR_SERVICE, DEBUG


# Command handlers: each subcommand sets one with set_defaults(func=...). Modules are imported
# here, so 'emhealth init' and '--help' don't load the database code.

def init_cmd(args):
    from em_health.utils.site_config import init
    init()


def compose_cmd(args):
    from em_health.utils.maintenance import compose_cmd
    sys.exit(subprocess.run(compose_cmd(*args.compose_args), check=False).returncode)


def passwd_cmd(args):
    from em_health.utils.site_config import passwd
    passwd(args.generate)


def import_cmd(args):
    from em_health.utils.import_xml import import_file
    import_file(args.input, str(INSTRUMENTS_FILE))


def create_task_cmd(args):
    from em_health.utils.hm_export_task import create_task
    create_task(str(INSTRUMENTS_FILE), args.exe)


def create_watcher_cmd(args):
    if not os.path.isdir(args.input):
        raise FileNotFoundError(f"Invalid directory: {args.input}")

    from em_health.utils.systemd_unit import write_unit
    write_unit(module="em_health.utils.watcher",
               service_name=IMPORTER_SERVICE,
               desc="EMHealth XML watchdog",
               restart=10,
               i=os.path.abspath(args.input),
               t=args.interval)


def update_cmd(args):
    from em_health.utils.maintenance import update
    update()


def test_cmd(args):
    import unittest
    from em_health.tests.test_app import TestEMHealth
    suite = unittest.TestLoader().loadTestsFromTestCase(TestEMHealth)
    verbosity = 2 if DEBUG else 1
    result = unittest.TextTestRunner(verbosity=verbosity).run(suite)
    if not result.wasSuccessful():
        raise SystemExit(1)


def check_tem_sem(dbname: str) -> None:
    """ db -d also accepts grafana, which only backup and restore support. """
    if dbname not in ("tem", "sem"):
        raise ValueError(f"Database '{dbname}' not recognized. 'tem' or 'sem' only")


def db_migrate_cmd(args):
    check_tem_sem(args.database)
    from em_health.utils.maintenance import migrate
    migrate(args.database)


def db_backup_cmd(args):
    from em_health.utils.maintenance import backup
    backup(args.database)


def db_restore_cmd(args):
    from em_health.utils.maintenance import restore_interactive
    restore_interactive(args.database)


def db_erase_cmd(args):
    check_tem_sem(args.database)
    from em_health.db.manager import erase
    erase(args.database)


def db_prune_cmd(args):
    check_tem_sem(args.database)
    from em_health.db.manager import prune
    prune(args.database, args.days)


def stats_list_cmd(args):
    from em_health.db import stats as db_stats
    db_stats.list_views(args.database)


def stats_create_cmd(args):
    from em_health.db import stats as db_stats
    db_stats.create(args.database, args.views, force=args.force)


def stats_drop_cmd(args):
    from em_health.db import stats as db_stats
    db_stats.drop(args.database, args.views)


def stats_refresh_cmd(args):
    from em_health.db import stats as db_stats
    db_stats.refresh(args.database, args.views)


def dev_create_stats_cmd(args):
    from em_health.db.analyze import create_stats
    create_stats(args.database, args.force)


def dev_import_uec_cmd(args):
    from em_health.db.manager import import_uec
    import_uec(args.database)


def dev_create_service_cmd(args):
    from em_health.utils.systemd_unit import write_unit
    write_unit(module="em_health.utils.collector",
               service_name=COLLECTOR_SERVICE,
               desc="EMHealth System Metrics Collector",
               restart=10,
               f=args.fast,
               s=args.slow)


def main():
    parser = argparse.ArgumentParser(
        prog="emhealth",
        description=f"EMHealth CLI (v{__version__})",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )

    parser.add_argument("-v", "--version", action="version", version=f"EMHealth v{__version__}")

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init", help=f"Create {ENV_FILE} and {INSTRUMENTS_FILE} "
                                       "(set EMHEALTH_CONFIG to use another folder)").set_defaults(func=init_cmd)

    # all arguments, including options like --help, are passed to compose
    compose_parser = subparsers.add_parser("compose", add_help=False,
                                           help="Run podman-compose or docker compose for the EMHealth "
                                                "containers, e.g. 'emhealth compose up -d'")
    compose_parser.add_argument("compose_args", nargs=argparse.REMAINDER, help="compose arguments")
    compose_parser.set_defaults(func=compose_cmd)

    passwd_parser = subparsers.add_parser("passwd", help=f"Apply passwords from {ENV_FILE} to the database and Grafana")
    passwd_parser.add_argument("--generate", action="store_true",
                               help="Write new random passwords to config.env first")
    passwd_parser.set_defaults(func=passwd_cmd)

    # --- Import command ---
    import_parser = subparsers.add_parser("import", help="Import health monitor data from XML file")
    import_parser.add_argument("-i", dest="input", required=True,
                               help="Path to XML file (.xml or .xml.gz)")
    import_parser.set_defaults(func=import_cmd)

    # --- Create Task command ---
    task_parser = subparsers.add_parser("create-task",
                                        help="Create a Windows batch file to export Health Monitor data")
    task_parser.add_argument("-e", dest="exe", type=str, default=HM_EXE,
                             help=f"Custom path to the Health Monitor executable (default: '{HM_EXE}')")
    task_parser.set_defaults(func=create_task_cmd)

    # --- Watch command ---
    watch_parser = subparsers.add_parser("create-watcher",
                                         help="Create Systemd unit file to watch a directory for XML file "
                                              "changes and trigger import")
    watch_parser.add_argument("-i", dest="input", required=True,
                              help="Target directory with XML data files")
    watch_parser.add_argument("-t", dest="interval", type=int, default=None,
                              help="Polling time interval in seconds "
                                   "(default: WATCH_INTERVAL from config.env, or 300)")
    watch_parser.set_defaults(func=create_watcher_cmd)

    subparsers.add_parser("update", help="Update EMHealth to the latest version").set_defaults(func=update_cmd)
    subparsers.add_parser("test", help="Run unit tests to check the parser and import functions").set_defaults(func=test_cmd)

    # --- Database commands ---
    db_parser = subparsers.add_parser("db", help="Database operations")
    db_parser.add_argument("-d", dest="database", default="tem", choices=["tem", "sem", "grafana"],
                           help="Database name (default: tem; grafana for backup and restore only)")
    db_subparsers = db_parser.add_subparsers(dest="action", required=True)

    db_subparsers.add_parser("migrate", help="Migrate database to the latest schema").set_defaults(func=db_migrate_cmd)
    db_subparsers.add_parser("backup", help="Back up the database").set_defaults(func=db_backup_cmd)
    db_subparsers.add_parser("restore", help="Restore database from backup").set_defaults(func=db_restore_cmd)
    db_subparsers.add_parser("erase", help="Erase ALL data in the database").set_defaults(func=db_erase_cmd)

    clean_parser = db_subparsers.add_parser("prune", help="Prune old data in the database")
    clean_parser.add_argument("--days", dest="days", type=int, required=True,
                              help="Retain data newer than X days for ALL instruments")
    clean_parser.set_defaults(func=db_prune_cmd)

    # --- Statistics views ---
    stats_parser = subparsers.add_parser("stats", help="Statistics views used by the dashboards")
    stats_parser.add_argument("-d", dest="database", default="tem", choices=["tem", "sem"],
                              help="Database name (default: tem)")
    stats_subparsers = stats_parser.add_subparsers(dest="action", required=True)

    stats_subparsers.add_parser("list", help="List the views with their dependencies and "
                                             "refresh schedule").set_defaults(func=stats_list_cmd)
    views_help = "View names or 'all'"
    create_parser = stats_subparsers.add_parser("create", help="Create missing views")
    create_parser.add_argument("views", nargs="+", metavar="VIEW", help=views_help)
    create_parser.add_argument("-f", "--force", dest="force", action="store_true",
                               help="Drop and recreate the views")
    create_parser.set_defaults(func=stats_create_cmd)
    drop_parser = stats_subparsers.add_parser("drop", help="Drop views")
    drop_parser.add_argument("views", nargs="+", metavar="VIEW", help=views_help)
    drop_parser.set_defaults(func=stats_drop_cmd)
    refresh_parser = stats_subparsers.add_parser("refresh", help="Refresh views")
    refresh_parser.add_argument("views", nargs="+", metavar="VIEW", help=views_help)
    refresh_parser.set_defaults(func=stats_refresh_cmd)

    # --- Developer tools ---
    dev_parser = subparsers.add_parser("dev", help="Developer tools")
    dev_parser.add_argument("-d", dest="database", default="tem", choices=["tem", "sem"],
                            help="Database name (default: tem)")
    dev_subparsers = dev_parser.add_subparsers(dest="action", required=True)

    perf = dev_subparsers.add_parser("create-stats", help="Create DB performance statistics")
    perf.add_argument("-f", "--force", dest="force", action="store_true",
                      help="Erase existing pganalyze data and recreate tables")
    perf.set_defaults(func=dev_create_stats_cmd)

    dev_subparsers.add_parser("import-uec", help="Import UEC data from microscope servers").set_defaults(func=dev_import_uec_cmd)

    service_parser = dev_subparsers.add_parser("create-service",
                                               help="Create Systemd unit file for host statistics collector")
    service_parser.add_argument("-f", dest="fast", type=int, default=15,
                                help="Fast time interval in seconds (default: 15)")
    service_parser.add_argument("-s", dest="slow", type=int, default=900,
                                help="Slow time interval in seconds (default: 900)")
    service_parser.set_defaults(func=dev_create_service_cmd)

    args, unknown = parser.parse_known_args()
    if args.command == "compose":
        args.compose_args = unknown + args.compose_args
    elif unknown:
        parser.error(f"unrecognized arguments: {' '.join(unknown)}")

    if args.command != "init":
        if not ENV_FILE.exists():
            sys.exit(f"{ENV_FILE} not found. Run 'emhealth init' first")
        from em_health.utils.tools import setup_cli_logging
        setup_cli_logging(LOG_FILE)

    args.func(args)


if __name__ == '__main__':
    main()
