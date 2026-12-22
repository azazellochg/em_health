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

import logging
import logging.handlers
import shlex
import subprocess
from collections.abc import Sequence
from pathlib import Path

from em_health.config import DEBUG

PG_LOG_LEVELS = {
    "DEBUG": logging.DEBUG,
    "LOG": logging.INFO,
    "INFO": logging.INFO,
    "NOTICE": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
}


class PrefixFormatter(logging.Formatter):
    def format(self, record):
        prefix = getattr(record, "prefix", "")
        record.message = record.getMessage()

        if self.usesTime():
            record.asctime = self.formatTime(record, self.datefmt)

        if prefix:
            record.message = f"[{prefix}] {record.message}"

        return self.formatMessage(record)


logger = logging.getLogger(__name__)
fmt = PrefixFormatter(
    fmt='[%(levelname)s] %(asctime)s %(message)s',
    datefmt='%d-%m-%Y %H:%M:%S'
)

stream_handler = logging.StreamHandler()
stream_handler.setLevel(logging.INFO)
stream_handler.setFormatter(fmt)

logger.setLevel(logging.DEBUG if DEBUG else logging.INFO)
logger.handlers = []  # Clear any existing handlers
logger.addHandler(stream_handler)


def setup_cli_logging(log_file: Path):
    """ For the CLI: also log to a file in the config dir, rotated every Monday (4 old weeks kept). """
    file_handler = logging.handlers.TimedRotatingFileHandler(log_file, when="W0", backupCount=4, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(fmt)
    logger.addHandler(file_handler)


def setup_service_logging():
    """ For systemd services: log only to stderr (journal), without timestamps. """
    for handler in logger.handlers:
        handler.close()
    handler = logging.StreamHandler()
    handler.setFormatter(PrefixFormatter(fmt="[%(levelname)s] %(message)s"))
    logger.handlers = [handler]


def run_command(command: Sequence[str],
                capture_output: bool = False) -> subprocess.CompletedProcess:
    """Run a command with logging. """
    if isinstance(command, str):
        raise TypeError("run_command() expects a list of arguments, not a string")
    argv = [str(arg) for arg in command]
    logger.debug("Running command: %s", shlex.join(argv))

    try:
        return subprocess.run(argv, check=True, capture_output=capture_output, text=True)
    except subprocess.CalledProcessError as e:
        if e.stdout:
            logger.error("STDOUT: %s", e.stdout)
        if e.stderr:
            logger.error("STDERR: %s", e.stderr)
        raise
