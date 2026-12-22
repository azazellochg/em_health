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

"""Where EMHealth finds its files.

Site files (edited by the user, kept across upgrades) are in the config dir: $EMHEALTH_CONFIG,
or ~/.config/emhealth. Shipped files (SQL, compose stack, examples) are in the package, so an
editable install uses the files of the git clone.
"""

import os
from pathlib import Path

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
