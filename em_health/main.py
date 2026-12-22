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
from dotenv import load_dotenv
from em_health import __version__
from em_health.config import ENV_FILE, INSTRUMENTS_FILE, LOG_FILE

HM_EXE = r"C:\Program Files (x86)\Thermo Scientific Health Monitor\HealthMonitorCmd.exe"


def import_cmd(args):
    from em_health.utils.import_xml import main as func
    func(args.input, str(INSTRUMENTS_FILE))


def create_task_cmd(args):
    from em_health.utils.create_task import main as func
    func(args.exe, str(INSTRUMENTS_FILE))


def create_watcher_cmd(args):
    if not os.path.isdir(args.input):
        raise FileNotFoundError(f"Invalid directory: {args.input}")

    from em_health.utils.create_service import main as func
    func(module="em_health.utils.watcher",
         service_name="emhealth-importer",
         desc="EMHealth XML watchdog",
         restart=10,
         i=os.path.abspath(args.input),
         t=args.interval)


def update_cmd(args):
    from em_health.utils.maintenance import main as func
    func("update")


def test_cmd(args):
    import unittest
    from em_health.tests.test_app import TestEMHealth
    suite = unittest.TestLoader().loadTestsFromTestCase(TestEMHealth)
    debug = os.getenv("EMHEALTH_DEBUG", "false").lower() in ("true", "1", "yes")
    verbosity=2 if debug else 1
    result = unittest.TextTestRunner(verbosity=verbosity).run(suite)
    if not result.wasSuccessful():
        raise SystemExit(1)


def db_cmd(args):
    dbname = args.database
    action = args.action

    if action in ["erase", "prune"]:
        if dbname not in ["tem", "sem"]:
            raise ValueError(f"Database '{dbname}' not recognized. 'tem' or 'sem' only")
        from em_health.db_manager import main as func
        func(dbname, action, getattr(args, "days", None))

    elif action in ["backup", "restore", "migrate"]:
        if dbname not in ["tem", "sem", "grafana"]:
            raise ValueError(f"Database '{dbname}' not recognized. 'tem', 'sem' or 'grafana' only")
        from em_health.utils.maintenance import main as func
        func(action, dbname)


def stats_cmd(args):
    dbname = args.database
    if dbname not in ["tem", "sem"]:
        raise ValueError(f"Database '{dbname}' not recognized. 'tem' or 'sem' only")
    from em_health.db_stats import main as func
    func(dbname, args.action, getattr(args, "views", None), getattr(args, "force", False))


def dev_cmd(args):
    dbname = args.database
    action = args.action

    if dbname not in ["tem", "sem"]:
        raise ValueError(f"Database '{dbname}' not recognized. 'tem' or 'sem' only")

    if action == "create-stats":
        from em_health.db_analyze import main as func
        func(dbname, action, getattr(args, "force", False))

    elif action == "import-uec":
        from em_health.db_manager import main as func
        func(dbname, action)

    elif action == "create-service":
        from em_health.utils.create_service import main as func
        func(module="em_health.utils.system_stats",
             service_name="emhealth-collector",
             desc="EMHealth System Metrics Collector",
             restart=10,
             f=args.fast,
             s=args.slow)


def init_cmd(args):
    from em_health.utils.site_config import init as func
    func()


def compose_cmd(args):
    from em_health.utils.maintenance import compose_cmd as func
    sys.exit(subprocess.run(func(*args.compose_args), check=False).returncode)


def passwd_cmd(args):
    from em_health.utils.site_config import passwd as func
    func(args.generate)


COMMAND_DISPATCH = {
    "init": init_cmd,
    "compose": compose_cmd,
    "passwd": passwd_cmd,
    "import": import_cmd,
    "create-task": create_task_cmd,
    "create-watcher": create_watcher_cmd,
    "update": update_cmd,
    "test": test_cmd,
    "db": db_cmd,
    "stats": stats_cmd,
    "dev": dev_cmd
}


def main():
    parser = argparse.ArgumentParser(
        prog="emhealth",
        description=f"EMHealth CLI (v{__version__})",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )

    parser.add_argument("-v", "--version", action="version", version=f"EMHealth v{__version__}")

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init", help=f"Create {ENV_FILE} and {INSTRUMENTS_FILE} "
                                       "(set EMHEALTH_CONFIG to use another folder)")

    # all arguments, including options like --help, are passed to compose
    compose_parser = subparsers.add_parser("compose", add_help=False,
                                           help="Run podman-compose or docker compose for the EMHealth "
                                                "containers, e.g. 'emhealth compose up -d'")
    compose_parser.add_argument("compose_args", nargs=argparse.REMAINDER, help="compose arguments")

    passwd_parser = subparsers.add_parser("passwd", help=f"Apply passwords from {ENV_FILE} to the database and Grafana")
    passwd_parser.add_argument("--generate", action="store_true",
                               help="Write new random passwords to config.env first")

    # --- Import command ---
    import_parser = subparsers.add_parser("import", help="Import health monitor data from XML file")
    import_parser.add_argument("-i", dest="input", required=True,
                               help="Path to XML file (.xml or .xml.gz)")

    # --- Create Task command ---
    task_parser = subparsers.add_parser("create-task",
                                        help="Create a Windows batch file to export Health Monitor data")
    task_parser.add_argument("-e", dest="exe", type=str, default=HM_EXE,
                             help=f"Custom path to the Health Monitor executable (default: '{HM_EXE}')")

    # --- Watch command ---
    watch_parser = subparsers.add_parser("create-watcher",
                                         help="Create Systemd unit file to watch a directory for XML file "
                                              "changes and trigger import")
    watch_parser.add_argument("-i", dest="input", required=True,
                              help="Target directory with XML data files")
    watch_parser.add_argument("-t", dest="interval", type=int, default=None,
                              help="Polling time interval in seconds "
                                   "(default: WATCH_INTERVAL from config.env, or 300)")

    subparsers.add_parser("update", help="Update EMHealth to the latest version")
    subparsers.add_parser("test", help="Run unit tests to check the parser and import functions")

    # --- Database commands ---
    db_parser = subparsers.add_parser("db", help="Database operations")
    db_parser.add_argument("-d", dest="database", default="tem",
                           help="Database name (default: tem)")
    db_subparsers = db_parser.add_subparsers(dest="action", required=True)

    db_subparsers.add_parser("migrate", help="Migrate database to the latest schema")
    db_subparsers.add_parser("backup", help="Back up the database")
    db_subparsers.add_parser("restore", help="Restore database from backup")
    db_subparsers.add_parser("erase", help="Erase ALL data in the database")

    clean_parser = db_subparsers.add_parser("prune", help="Prune old data in the database")
    clean_parser.add_argument("--days", dest="days", type=int, required=True,
                                   help="Retain data newer than X days for ALL instruments")

    # --- Statistics views ---
    stats_parser = subparsers.add_parser("stats", help="Statistics views used by the dashboards")
    stats_parser.add_argument("-d", dest="database", default="tem",
                              help="Database name (default: tem)")
    stats_subparsers = stats_parser.add_subparsers(dest="action", required=True)

    stats_subparsers.add_parser("list", help="List the views with their dependencies and refresh schedule")
    views_help = "View names or 'all'"
    create_parser = stats_subparsers.add_parser("create", help="Create missing views")
    create_parser.add_argument("views", nargs="+", metavar="VIEW", help=views_help)
    create_parser.add_argument("-f", "--force", dest="force", action="store_true",
                               help="Drop and recreate the views")
    drop_parser = stats_subparsers.add_parser("drop", help="Drop views")
    drop_parser.add_argument("views", nargs="+", metavar="VIEW", help=views_help)
    refresh_parser = stats_subparsers.add_parser("refresh", help="Refresh views")
    refresh_parser.add_argument("views", nargs="+", metavar="VIEW", help=views_help)

    # --- Developer tools ---
    dev_parser = subparsers.add_parser("dev", help="Developer tools")
    dev_parser.add_argument("-d", dest="database", default="tem",
                            help="Database name (default: tem)")
    dev_subparsers = dev_parser.add_subparsers(dest="action", required=True)

    perf = dev_subparsers.add_parser("create-stats", help="Create DB performance statistics")
    perf.add_argument("-f", "--force", dest="force", action="store_true",
                      help="Erase existing pganalyze data and recreate tables")

    dev_subparsers.add_parser("import-uec", help="Import UEC data from microscope servers")

    service_parser = dev_subparsers.add_parser("create-service",
                                               help="Create Systemd unit file for host statistics collector")
    service_parser.add_argument("-f", dest="fast", type=int, default=15,
                              help="Fast time interval in seconds (default: 15)")
    service_parser.add_argument("-s", dest="slow", type=int, default=900,
                                help="Slow time interval in seconds (default: 900)")

    args, unknown = parser.parse_known_args()
    if args.command == "compose":
        args.compose_args = unknown + args.compose_args
    elif unknown:
        parser.error(f"unrecognized arguments: {' '.join(unknown)}")

    if args.command != "init":
        if not ENV_FILE.exists():
            sys.exit(f"{ENV_FILE} not found. Run 'emhealth init' first")
        load_dotenv(dotenv_path=ENV_FILE)
        from em_health.utils.tools import setup_cli_logging
        setup_cli_logging(LOG_FILE)

    COMMAND_DISPATCH[args.command](args)


if __name__ == '__main__':
    main()
