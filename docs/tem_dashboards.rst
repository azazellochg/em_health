TEM dashboards
==============

.. contents:: On this page
   :local:
   :depth: 2

The dashboards are grouped into subfolders of the TEM folder: Fleet (all instruments), System (one or
several instruments) and Modules. Each dashboard has a dropdown menu for each subfolder.

Fleet
^^^^^

Overview
````````

Current health and ready states of all active instruments. Data is imported in batches (about every 30 min) and HM
logs most parameters only when they change, so the values are the last known ones.

- Instruments: active instruments and the number of warning and critical signals
- Health matrix: one row per module (last data, server, vacuum, source, high tension, motion, column, autoloader,
  detectors) and one column per instrument from the latest values, colored by the worst state of the module. The
  text says OK or what is not ok (e.g. EF-CCD down). An instrument without data for 2 h is grey
- Last cryo cycle: days since the start of the last cryo cycle of the autoloader and column (CLS and microscope on
  the Tundra), yellow after 21 days, red after 28
- Ready states: timeline of acquiring, ready, cryo cycle, not ready, off and no data periods. Acquiring means an EPU
  or Tomo session. Ready means server on, FEG Operate (or IGPf on for a cold FEG), HT On and All Vacuum
- Uptime: ready time (including acquiring and cryo cycles) as % of the time with data, one gauge per instrument,
  and a pie chart per instrument with the time in each state
- Downtime: the not ready periods of at least 30 s with the states that failed. Ignored: vacuum failures under
  10 s, FEG flashing or ramping under 3 min, all states for 5 min after a server start and the vacuum for 2 min
  after a cryo cycle
- Autoloader counters: cartridge and cassette loads per day and in total in the time range

.. image:: /_static/tem/dash-overview.png

Service info
````````````

Table of all active instruments: name, serial number, model, product family, server IP and Data Services version

Latest values (whatever the time range) of the selected instruments:

- FEG operate time in hours and years. The counter restarts from 0 at each FEG start, except on a cold FEG
- Total lifetime of the ion getter pumps in years
- Falcon accumulated dose: per pixel (Falcon EC) and mean over 128x128 px subareas
- Total cartridge and cassette loads, sample transfers on the Tundra
- Power-on time of the microscope PC disks in years

.. image:: /_static/tem/dash-service.png

Specimen & data throughput
``````````````````````````

Daily counters of the selected instruments:

- Specimen throughput: autogrid and cassette loads per day
- Data throughput: acquisitions per day (TFS and Gatan cameras) and offloaded data per day (TFS cameras only)

.. image:: /_static/tem/dash-throughput.png

System
^^^^^^

Acquisition throughput
``````````````````````

EPU and Tomo statistics of one instrument:

- Acquisitions: images and data volume per day and in total (data volume for TFS cameras only)
- EPU and Tomo runs: completed and terminated runs, total running duration, total and skipped images, images per
  run (EPU) or per day (Tomo), tilt series and search maps (Tomo)
- Running time of EPU and Tomo sessions (automated acquisition) per day, as % of 24 h
- EPU and Tomo acquisition speed
- EPU drift measurements (during automated acquisition) and Tomo atlas realignment (after cartridge reloading)

.. image:: /_static/tem/dash-throughput2.png

Data browser
````````````

Mostly used for visualizing raw data from the database

.. image:: /_static/tem/dash-browser.png

Vacuum & Temperature
````````````````````

Vacuum and temperatures of one instrument:

- Beam time: bar chart based on the vacuum state of the instrument
- Autoloader and column temperatures
- IGPcl and IGPco pressure: hourly and daily median while the vacuum is All Vacuum
- PPal base pressure (daily median), as in the Autoloader dashboard

.. image:: /_static/tem/dash-vacuum-temp.png

Modules
^^^^^^^

Autoloader
``````````

Pressure, axes movements, temperatures, and LN levels are continuously monitored. This view helps you:

- Estimate the base pressure of the autoloader: daily median of PPal while the TMPal pump is running at 85 % speed or
  more and the autoloader dewar is at 85 K or colder, outside server off periods. Vacuum leak factor
- Verify the reproducibility of axes movements, count the axis errors and list the last ones
- Track autoloader components temperatures
- Track LN dewar refilling frequency
- Display average autoloader cryo cycle duration and number of cassette loads since the last cryo cycle
- Monitor temperature recovery of the CRT and docker after cassette loading

.. image:: /_static/tem/dash-al.png

Column
``````

This view displays:

- Buffer cycle statistics
- Column cryo cycle duration and time between LN refills
- Optics board firmware errors and board status
- Lens temperatures (1-hour and 24-hour median) and stability (12-hour max-min difference)
- Column IGPs vacuum levels (hourly and daily median while the vacuum is All Vacuum), states and lifetime
- TMP errors

.. image:: /_static/tem/dash-column.png

Detectors
`````````

This dashboard monitors:

- Overall status for each camera
- CSU disconnects and GMS errors
- Energy filter and slit status
- Projection vacuum (PIRco on Tundra, PPm on Talos and CCGp on Krios systems) while the vacuum is All Vacuum,
  between 0 and 80000 Pa
- Screen current
- Dark current: screen current while the screen is down and the column valves are closed
- Sensor temperature for each camera while the vacuum is All Vacuum, 0 K values dropped

.. image:: /_static/tem/dash-detectors.png

Motion
``````

Tracks motion errors and reproducibility of axes movements for all stage axes and apertures

.. image:: /_static/tem/dash-motion.png

PC Health
`````````

Shows the TEM server status and microscope PC stats: CPU and memory load, free disk space, GPU, disk and
motherboard temperatures, reallocated and uncorrectable sector counts of the disk

.. image:: /_static/tem/dash-pc.png

SemiAutoloader
``````````````

This dashboard is used for Tundra system only. It displays parameters similar to the Autoloader dashboard above:

- CLS / Gate pressure
- Loading/unloading process stages
- Transfer device (TD) positions deviations and motor errors
- Temperature mode and values for CLS and microscope column
- Column LN dewar level
- CLS/column cryo cycle duration and sample loads since the last cryo cycle

.. image:: /_static/tem/dash-sal.png

Source
``````

Various parameters for FEG and HT are being monitored:

- FEG operate time, warm/cold start counts and states
- IGPf operate time and current (hourly and daily median while the FEG is Operate)
- FEG emission current and vessel temperature
- IGPa pressure (hourly and daily median while the FEG is Operate)
- HT tank errors and interlocks
- HT emission (dark current): the latest value
- Emission spikes: HT emission current and setting voltage, threshold 6 µA
- SF6 pressure

For C-FEG we do track extra parameters:

- high/low temperature flash counts and duration
- average time between flashes
- extractor voltage vs optimal voltage
- beam current and beam current ratio before/after a flash

.. image:: /_static/tem/dash-source.png
