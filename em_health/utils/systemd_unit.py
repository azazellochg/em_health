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
from pathlib import Path

from em_health.config import CONFIG_DIR, ENV_FILE


def write_unit(module: str,
         service_name: str,
         desc: str,
         restart: int = 10,
         **kwargs):
    """ Create systemd unit file for the current user.
    :param module: Python module to run (python -m)
    :param service_name: output systemd service name
    :param desc: service description
    :param restart: restart service every N seconds
    :param kwargs: custom arguments for the module
    """
    python_path = Path(sys.executable)
    systemd_dir = Path.home() / ".config" / "systemd" / "user"
    service_file = systemd_dir / f"{service_name}.service"
    kwargs = {k: v for k, v in kwargs.items() if v is not None}  # unset options are left out
    opts = ' '.join([f"-{k} {v}" for k, v in kwargs.items()])

    systemd_dir.mkdir(parents=True, exist_ok=True)
    content = f"""
[Unit]
Description={desc}
After=network.target

[Service]
Type=simple
Environment="EMHEALTH_CONFIG={CONFIG_DIR}"
EnvironmentFile={ENV_FILE}
ExecStart="{python_path}" -m {module} {opts}
WorkingDirectory={CONFIG_DIR}

Restart=on-failure
RestartSec={restart}
KillSignal=SIGTERM
TimeoutStopSec=120

[Install]
WantedBy=default.target

"""

    with open(service_file, "w") as f:
        f.write(content)

    print(f"Created file: {os.path.abspath(service_file)}\n"
          f"Run:\n\tsystemctl --user daemon-reload\n\tsystemctl --user enable --now {service_name}.service")
