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

"""Create the config dir (emhealth init) and change passwords (emhealth passwd)."""

import os
import re
import secrets
import shutil
import subprocess
from pathlib import Path
from dotenv import load_dotenv

from em_health.config import (CONFIG_DIR, ENV_FILE, ENV_EXAMPLE, LEGACY_ENV_FILE,
                              INSTRUMENTS_FILE, INSTRUMENTS_EXAMPLE)

SECRET_VARS = (
    "POSTGRES_PASSWORD",
    "POSTGRES_GRAFANA_PASSWORD",
    "POSTGRES_EMHEALTH_PASSWORD",
    "POSTGRES_PGANALYZE_PASSWORD",
    "GRAFANA_ADMIN_PASSWORD",
    "GRAFANA_RENDER_TOKEN",
)

# Passwords reach psql as environment variables of 'exec', never as command-line arguments
# (those are visible to other users in 'ps'). psql quotes them (:'var'), so any character is safe.
ALTER_USERS_SQL = r"""
\getenv pw_admin PW_ADMIN
\getenv pw_grafana PW_GRAFANA
\getenv pw_emhealth PW_EMHEALTH
\getenv pw_pganalyze PW_PGANALYZE
ALTER USER :"pg_user" WITH PASSWORD :'pw_admin';
ALTER USER grafana WITH PASSWORD :'pw_grafana';
ALTER USER emhealth WITH PASSWORD :'pw_emhealth';
ALTER USER pganalyze WITH PASSWORD :'pw_pganalyze';
"""


def new_secrets() -> dict[str, str]:
    return {name: secrets.token_hex(16) for name in SECRET_VARS}


def set_env_values(text: str, values: dict[str, str]) -> str:
    """Replace NAME=... lines of an env file, keeping all other lines."""
    for name, value in values.items():
        text, count = re.subn(rf"^{name}=.*$", f"{name}={value}", text, flags=re.MULTILINE)
        if count != 1:
            raise ValueError(f"{name} not found in the env file")
    return text


def write_private(path: Path, text: str) -> None:
    """Write a new file readable by the owner only."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)


def init() -> None:
    """Create the config dir with config.env and instruments.json. Existing files are never changed."""
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)

    if ENV_FILE.exists():
        print(f"{ENV_FILE} exists, not changed")
    elif LEGACY_ENV_FILE.exists():
        write_private(ENV_FILE, LEGACY_ENV_FILE.read_text(encoding="utf-8"))
        print(f"Copied {LEGACY_ENV_FILE} to {ENV_FILE}")
    else:
        write_private(ENV_FILE, set_env_values(ENV_EXAMPLE.read_text(encoding="utf-8"), new_secrets()))
        print(f"Created {ENV_FILE} with new random passwords")

    if INSTRUMENTS_FILE.exists():
        print(f"{INSTRUMENTS_FILE} exists, not changed")
    else:
        shutil.copyfile(INSTRUMENTS_EXAMPLE, INSTRUMENTS_FILE)
        print(f"Created {INSTRUMENTS_FILE} from the example")

    print("\nEdit both files, then start EMHealth with 'emhealth compose up -d'")


def passwd(generate: bool = False) -> None:
    """Apply the passwords from config.env to the running database and Grafana.
    With generate=True, new random passwords are written to config.env first (the old file is kept as config.env.old).
    """
    from em_health.config import MANAGER, PG_CONTAINER, GRAFANA_CONTAINER
    from em_health.utils.maintenance import compose_cmd
    from em_health.utils.tools import logger, run_command

    if generate:
        prompt = f"Write new passwords to {ENV_FILE} and apply them to the database and Grafana (y/N)? "
    else:
        prompt = f"Update database and Grafana passwords using values from {ENV_FILE} (y/N)? "
    if input(prompt).lower() not in ("y", "yes"):
        print("Aborted.")
        return

    for container in (PG_CONTAINER, GRAFANA_CONTAINER):
        result = run_command([MANAGER, "inspect", "-f", "{{.State.Running}}", container], capture_output=True)
        if result.stdout.strip() != "true":
            raise RuntimeError(f"Container {container} is not running")

    if generate:
        values = new_secrets()
        old_file = ENV_FILE.with_name("config.env.old")
        shutil.copy2(ENV_FILE, old_file)
        ENV_FILE.write_text(set_env_values(ENV_FILE.read_text(encoding="utf-8"), values), encoding="utf-8")
        logger.info("New passwords written to %s, the old file is %s", ENV_FILE, old_file)
        # compose takes variables from the environment before --env-file: replace the old values loaded at start
        load_dotenv(dotenv_path=ENV_FILE, override=True)
    else:
        values = {name: os.environ[name] for name in SECRET_VARS}

    try:
        pg_user = os.environ["POSTGRES_USER"]
        env = {
            **os.environ,
            "PW_ADMIN": values["POSTGRES_PASSWORD"],
            "PW_GRAFANA": values["POSTGRES_GRAFANA_PASSWORD"],
            "PW_EMHEALTH": values["POSTGRES_EMHEALTH_PASSWORD"],
            "PW_PGANALYZE": values["POSTGRES_PGANALYZE_PASSWORD"],
        }
        subprocess.run([MANAGER, "exec", "-i", "-e", "PW_ADMIN", "-e", "PW_GRAFANA", "-e", "PW_EMHEALTH",
                        "-e", "PW_PGANALYZE", PG_CONTAINER, "psql", "-X", "-U", pg_user,
                        "-v", "ON_ERROR_STOP=1", "-v", f"pg_user={pg_user}"],
                       input=ALTER_USERS_SQL, text=True, env=env, check=True)
        logger.info("PostgreSQL passwords updated")

        # the password is passed on stdin, not as a command-line argument
        subprocess.run([MANAGER, "exec", "-i", GRAFANA_CONTAINER,
                        "grafana", "cli", "admin", "reset-admin-password", "--password-from-stdin"],
                       input=values["GRAFANA_ADMIN_PASSWORD"], text=True, check=True)
        logger.info("Grafana admin password updated")

        # compose only passes environment variables to a container when it is created
        run_command(compose_cmd("up", "-d", "--force-recreate"))
    except Exception:
        if generate:
            logger.error("Passwords were not fully applied. %s has the new values, %s the old ones. "
                         "Fix the error and run 'emhealth passwd' to apply the new values",
                         ENV_FILE, ENV_FILE.with_name("config.env.old"))
        raise
