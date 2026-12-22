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

"""Shared constants: where EMHealth finds its files, container and service names, and settings from config.env.

Site files (edited by the user, kept across upgrades) are in the config dir: $EMHEALTH_CONFIG,
or ~/.config/emhealth. Shipped files (SQL, compose stack, examples) are in the package, so an
editable install uses the files of the git clone.
"""

import os
import sys
from pathlib import Path
from dotenv import load_dotenv

PACKAGE_DIR = Path(__file__).resolve().parent
SQL_DIR = PACKAGE_DIR / "sql"
DOCKER_DIR = PACKAGE_DIR / "docker"
COMPOSE_FILE = DOCKER_DIR / "compose.yaml"
ENV_EXAMPLE = DOCKER_DIR / "config_example.env"
INSTRUMENTS_EXAMPLE = PACKAGE_DIR / "instruments_example.json"
# docker/.env of a git clone before the config dir existed, copied by 'emhealth init'
LEGACY_ENV_FILE = PACKAGE_DIR.parent / "docker" / ".env"

CONFIG_DIR = Path(os.getenv("EMHEALTH_CONFIG") or Path.home() / ".config" / "emhealth").expanduser().resolve()
ENV_FILE = CONFIG_DIR / "config.env"
INSTRUMENTS_FILE = CONFIG_DIR / "instruments.json"
LOG_FILE = CONFIG_DIR / "emhealth.log"

# config.env is loaded here, so the settings below and all modules see it (also in the systemd services).
# Variables already in the environment win. 'emhealth init' runs before the file exists: defaults are used.
load_dotenv(dotenv_path=ENV_FILE)

DEBUG = os.getenv("EMHEALTH_DEBUG", "false").lower() in ("true", "1", "yes")

# Database
SCHEMA_VERSION = max(int(p.stem) for p in (SQL_DIR / "migrations").glob("[0-9][0-9][0-9].sql"))
PG_HOST = "localhost"
PG_PORT = 5432

# Containers
MANAGER = os.getenv("MANAGER_TYPE", "podman")
if MANAGER not in ("docker", "podman"):
    raise RuntimeError(f"Unsupported MANAGER_TYPE '{MANAGER}', use 'docker' or 'podman'")
# podman-compose is a dependency: run it with this Python, so it's found also when the venv is not activated
COMPOSE = [sys.executable, "-m", "podman_compose"] if MANAGER == "podman" else ["docker", "compose"]
PG_CONTAINER = "emhealth-db"
GRAFANA_CONTAINER = "emhealth-grafana"
RENDERER_CONTAINER = "emhealth-renderer"
GRAFANA_VOLUME = "emhealth_grafana-storage"
PG_EXEC = [MANAGER, "exec", PG_CONTAINER]
# host folder mounted at /backups in the DB container
BACKUP_HOST_PATH = Path(os.getenv("BACKUP_DIR", "/backups"))

# systemd user services
IMPORTER_SERVICE = "emhealth-importer"
COLLECTOR_SERVICE = "emhealth-collector"

HM_EXE = r"C:\Program Files (x86)\Thermo Scientific Health Monitor\HealthMonitorCmd.exe"
