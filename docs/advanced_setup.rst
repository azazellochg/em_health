Advanced Setup
==============

Instruments Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^

`instruments.json` file in the configuration folder (`~/.config/emhealth`, or **EMHEALTH_CONFIG** if set) provides main configuration for the microscopes. ``emhealth init`` creates it from an example.

.. code-block:: json

    {
        "instrument": "4248, Krios G4 (4.1)",
        "serial": 4248,
        "model": "Titan Krios G4",
        "name": "Krios 4",
        "type": "tem",
        "server": "192.168.76.2"
    }

.. image:: /_static/HM_settings.png

.. important:: An instrument can have several associated DataSources (for HM, APM, AutoCTF, AutoStar, ToolReadiness, Velox etc). You need to select the one that has `Software->Server` parameter.

- **instrument**: this field has to match the instrument in the Health Monitor. The format is `"serial number, model name"`. Model name can be found in the Health Monitor, it's the text inside [] brackets (#3 on the screenshot above).
- **serial**: serial number of the instrument. Digits only (#2 on the screenshot above).
- **model**: custom field, used for display purposes. You can customize this.
- **name**: custom field, used for display purposes. You can customize this.
- **type**: database name. "tem" or "sem" only.
- **server**: IP address of the microscope PC (#1 on the screenshot above). This is used to create a Windows batch file and also to directly connect to MSSQL/PostgreSQL servers on the MPC.

Security Configuration
^^^^^^^^^^^^^^^^^^^^^^

All settings are in `config.env` in the configuration folder. ``emhealth init`` creates it with new random passwords and keys.

- DB accounts:

  - POSTGRES_USER (default: *postgres*) - superuser, password: POSTGRES_PASSWORD
  - *emhealth* - r/w user, password: POSTGRES_EMHEALTH_PASSWORD
  - *grafana* - read-only user, password: POSTGRES_GRAFANA_PASSWORD
  - *pganalyze* - database metrics user, password: POSTGRES_PGANALYZE_PASSWORD
  - [optional] MSSQL_USER and MSSQL_PASSWORD are used to connect to the MSSQL/PostgreSQL database on the MPC

- Grafana accounts:

  - *admin* - administrator account, password: GRAFANA_ADMIN_PASSWORD

- GRAFANA_RENDER_TOKEN is required for secure connection between the image renderer service and Grafana.

To change the passwords of a running installation, edit them in `config.env` and run:

.. code-block:: bash

    emhealth passwd

``emhealth passwd --generate`` writes new random passwords and keys to `config.env` first (the old file is kept as `config.env.old`).

Setup Grafana behind reverse proxy
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

If you have a reverse proxy (e.g. Nginx) in front of Grafana that exposes it through a sub-path, set these variables in `config.env` and run ``emhealth compose up -d``:

.. code-block:: bash

    GRAFANA_ROOT_URL=http://my-server/emhealth
    GRAFANA_SERVE_FROM_SUB_PATH=true

Creating a Windows Task
^^^^^^^^^^^^^^^^^^^^^^^

To create a new task in Windows 10/11 Task Scheduler:

1. Open Computer Management -> System Tools -> Task Scheduler -> Task Scheduler Library
2. Right click and select `Create New Task`
3. On the *General* tab enter a task name and make sure `Run only when user is logged on` is selected

.. image:: /_static/task-01.png

4. On the *Triggers* tab add a new trigger to repeat the task every 30 min indefinitely

.. image:: /_static/task-02.png

5. On the *Action* tab add a new action to start the program. Enter full path to the created batch script

.. image:: /_static/task-03.png

6. On the *Settings* tab select options which are shown below

.. image:: /_static/task-04.png

7. Right click and run the newly created task to verify it finishes successfully.
