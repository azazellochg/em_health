SEM dashboards
==============

.. contents:: On this page
   :local:
   :depth: 2

The dashboards are grouped into subfolders of the SEM folder: Fleet (all instruments), System (one instrument) and
Modules. Each dashboard has a dropdown menu for each subfolder.

Fleet
^^^^^

Overview
````````

Current health and ready states of all active instruments. Data is imported in batches (about every 30 min) and HM
logs most parameters only when they change, so the values are the last known ones.

- Instruments: active instruments and the number of warning and critical signals
- Health matrix: one row per module (last data, server, vacuum, SEM, FIB, motion, column, autoloader, insertables,
  detectors) and one column per instrument from the latest values, colored by the worst state of the module. The
  text says OK or what is not ok. An instrument without data for 2 h is grey
- Days cold: days since the last cool-down after a cryo cycle or warm-up, for autoloader and column (autoloader
  systems) and the cryo stage (QuickLoader, Aquilos)
- Ready states: timeline of acquiring, ready, cryo cycle, not ready, off and no data periods. Acquiring means e-beam
  or ion beam unblanked or FLM running. Ready means server on, chamber pumped, FEG operate, FIB source on and, on
  autoloader systems, column cryo or room
- Uptime: ready time (including acquiring and cryo cycles) as % of the time with data, one gauge per instrument,
  and a pie chart per instrument with the time in each state
- Downtime: the not ready periods with the states that failed
- Autoloader counters: autogrid and cassette loads in the time range, cassette loads since the last cool-down
  (autoloader systems)

Overview (old)
``````````````

The previous overview which compares several key metrics across all active instruments for the last 30 days

- Beam Time: pie chart based on instrument utilization (ion beam, electron beam, iFLM, vacuum actions, cryo cycle or offline)
- Ion source lifetime: source age and last replacement date
- Temperature state: pie chart of cryo, room temperature and warming/cooling time (column state on autoloader systems, cryo stage temperature on Aquilos)
- Days cold: days since the last cool-down after a cryo cycle or warm-up, for autoloader and column (autoloader systems) and the cryo stage (QuickLoader, Aquilos)
- Total GIS usage since counter start, in hours
- Specimen Throughput: the number of cartridges and cassettes loaded daily (Arctis only)

.. image:: /_static/sem/dash-overview.png

Productivity
````````````

This view shows per-instrument counters and time series:

- autoloader cartridges/cassettes (Arctis only)
- beam time: pie chart of the ion beam, electron beam and iFLM time, the rest of the time range is not acquiring
- PFIB gas type usage (Arctis only) over time
- GIS usage over time

.. image:: /_static/sem/dash-prod.png

Service info
````````````

Table of all instruments: name, serial number, model, product family, server IP and Data Services version

Fleet consumables: one row per instrument with the latest PFIB source age, Ga LMIS operating time and valve open time
of each GIS, in hours, and the BDA apertures: green without and yellow with a beam current degraded by 20 % or more
(as in the Apertures dashboard). N/A: the instrument has no such counter or no beam current data

System
^^^^^^

Data browser
````````````

Mostly used for visualizing raw data from the database

.. image:: /_static/sem/dash-browser.png

Modules
^^^^^^^

Apertures
`````````

This view display overall summary of FIB/SEM aperture strips and detailed utilization for each aperture index

.. image:: /_static/sem/dash-apertures.png

Autoloader
``````````

Pressure, axes movements, temperatures, and LN levels are continuously monitored. This view helps you:

- Estimate the baseline pressure of the autoloader
- Verify the reproducibility of axes movements
- Track autoloader components temperatures
- Track LN dewar refilling frequency
- Display average autoloader cryo cycle duration and number of cassette loads since the last cool-down (after a cryo cycle or warm-up)
- Monitor temperature recovery of the CRT and docker after cassette loading

.. image:: /_static/sem/dash-al.png

Column
``````

This view displays:

- Chamber base pressure: daily median of the HVG pressure while the chamber is pumped
- Column cryo cycle frequency and duration
- GIS usage summary
- PVP lifetime and states
- Chamber interlocks
- Buffer cycle statistics

For Aquilos systems, we track extra parameters:

- Quickloader pressure
- stage and shield temperatures
- chamber state/modes
- holder types

.. image:: /_static/sem/dash-column.png

Detectors
`````````

This dashboard monitors:

- Overall status for each detectors
- Sensor temperature for each detector

.. image:: /_static/sem/dash-detectors.png

FLM
```

Arctis only dashboard which shows:

- filter type used: reflection or fluorescence
- LED type used: UV, Green/yellow or red
- Objective lens errors
- Overall status of area scan camera and filter exchanger

.. image:: /_static/sem/dash-flm.png

Motion
``````

Tracks motion errors and reproducibility of axes movements for all stage axes and FIB/SEM apertures

.. image:: /_static/sem/dash-motion.png

PC Health
`````````

Show xT server status and typical PC stats: CPU, memory load etc.

.. image:: /_static/sem/dash-pc.png

Source
``````

Various parameters for FEG and ion gun are being monitored:

- FEG operate time and states
- IGP pressures
- FEG emission current
- Ion gun IGP pressures and spikes
- LMIS/PFIB source age, last replacement date, heat cycles / ignition counts
- LMIS emission current
- PFIB gas usage, jacket flow and ignition ratio

.. image:: /_static/sem/dash-source.png
