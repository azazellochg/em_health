TEM dashboards
==============

.. contents:: On this page
   :local:
   :depth: 2

The dashboards are grouped into subfolders of the TEM folder: Fleet (all instruments), System (one or
several instruments) and Modules. Each dashboard has a dropdown menu for each subfolder.

Fleet
^^^^^

Fleet overview
``````````````

Current health and ready states of all active instruments. Data is imported in batches (about every 30 min) and HM
logs most parameters only when they change, so the values are the last known ones.

- Instruments, reporting (data under 2 h old), ready now, age of the oldest data and the number of alerts
- Health matrix: one row per module (server, last data, vacuum, source, high tension, motion, column, autoloader,
  detectors)
  and one column per instrument from the latest values, colored by the worst state of the module. The text says
  OK or what is not ok (e.g. EF-CCD down). An instrument without data for 2 h is grey
- Ready states: timeline of acquiring, ready, cryo cycle, not ready, off and no data periods. Ready means server on,
  FEG Operate, HT On and All Vacuum
- Uptime: ready time (including acquiring and cryo cycles) as % of the time with data, one gauge per instrument,
  and a pie chart per instrument with the time in each state
- Downtime: the not ready periods with the states that failed
- Trends (collapsed): LN2 dewar levels, IGPco pressure, last cryo cycle and FEG operation time

Service info
````````````

Table of all active instruments: name, serial number, model, product family, server IP and Data Services version

Latest values (whatever the time range) of the selected instruments:

- FEG operate time in hours and years. The counter restarts from 0 at each FEG start, except on a cold FEG
- Total lifetime of the ion getter pumps in years
- Falcon accumulated dose: per pixel (Falcon EC) and mean over 128x128 px subareas
- Total cartridge and cassette loads, sample transfers on the Tundra
- Power-on time of the microscope PC disks in years

System
^^^^^^

Specimen & data throughput
``````````````````````````

Compares several key metrics across the selected instruments for the last 30 days

- Beam Time: pie chart based on the vacuum state of instrument (column valves open, closed, cryo cycle or TEM off)
- Utilization: daily average time the instrument spent actively acquiring data with EPU or Tomo
- Last Cryo Cycle for autoloader and column
- Specimen Throughput: the number of cartridges and cassettes loaded daily
- Data Throughput: the number of offloaded movies (both TFS and Gatan cameras) and total data volume (TFS cameras only)

.. image:: /_static/tem/dash-overview.png

Data browser
````````````

Mostly used for visualizing raw data from the database

.. image:: /_static/tem/dash-browser.png

Productivity
````````````

This view shows per-instrument counters for autoloader cartridges/cassettes, acquired images, and EPU/Tomo sessions.
The utilization and beam time bar charts provide alternative representations of running acquisition time from the main dashboard.

For each EPU session, we track:

- Session ID
- Start and End Time
- Actual Acquisition Time
- Total Number of Images Acquired
- Skipped Images Counter
- Acquisition Speed
- Terminated Status (whether the session ended with an error)

For each Tomo session, we track:

- Session ID
- Start and End Time
- Actual Acquisition Time
- Total Number of Images, Tilt Series, and Search Maps Acquired
- Tilt series per hour
- Acquisition Speed
- Terminated Status (whether the session ended with an error)

.. image:: /_static/tem/dash-prod.png

Modules
^^^^^^^

Acquisition
```````````

A simple view to show the drift measurements done by EPU (during automated acquisition) and atlas realignment values (after cartridge reloading) from Tomo5.

Autoloader
``````````

Pressure, axes movements, temperatures, and LN levels are continuously monitored. This view helps you:

- Estimate the baseline pressure of the autoloader
- Verify the reproducibility of axes movements
- Track autoloader components temperatures
- Track LN dewar refilling frequency
- Display average autoloader cryo cycle duration and number of cassette loads since
- Monitor temperature recovery of the CRT and docker after cassette loading

.. image:: /_static/tem/dash-al.png

Column
``````

This view displays:

- Buffer cycle statistics
- Column cryo cycle frequency and duration
- Optics board errors
- Lens temperatures
- Column IGPs vacuum levels, states and lifetime
- TMP errors

.. image:: /_static/tem/dash-column.png

Detectors
`````````

This dashboard monitors:

- Overall status for each camera
- CSU disconnects and GMS errors
- Energy filter and slit status
- Projection vacuum (PIRco on Tundra, PPm on Talos and CCGp on Krios systems)
- Screen current
- Sensor temperature for each camera

.. image:: /_static/tem/dash-detectors.png

Motion
``````

Tracks motion errors and reproducibility of axes movements for all stage axes and apertures

.. image:: /_static/tem/dash-motion.png

PC Health
`````````

Show TEM server status and typical PC stats: CPU, memory load etc.

.. image:: /_static/tem/dash-pc.png

SemiAutoloader
``````````````

This dashboard is used for Tundra system only. It display parameters similar to the Autoloader dashboard above:

- CLS / Gate pressure
- Loading/unloading process stages
- Transfer device (TD) positions deviations and motor errors
- Temperature mode and values for CLS and microscope column
- Column LN dewar level
- CLS/column cryo cycle duration ans sample loads since the last cryo cycle

Source
``````

Various parameters for FEG and HT are being monitored:

- FEG operate time, warm/cold start counts and states
- IGPf operate time and current
- FEG emission current and vessel temperature
- IGPa pressure
- HT tank errors and interlocks
- HT emission (dark current)
- HT emission vs voltage
- SF6 pressure

For C-FEG we do track extra parameters:

- high/low temperature flash counts and duration
- average time between flashes
- extractor voltage vs optimal voltage
- beam current

.. image:: /_static/tem/dash-source.png
