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
  systems) and the cryo stage (Aquilos)
- PFIB/LMIS source: operational lifetime of the source in hours and its last replacement
- Ready states: timeline of acquiring, ready, cryo cycle, not ready, off and no data periods. Acquiring means e-beam
  or ion beam unblanked or FLM running. Ready means server on, chamber pumped, FEG operate, FIB source on and, on
  autoloader systems, column cryo or room
- Uptime: ready time (including acquiring and cryo cycles) as % of the time with data, one gauge per instrument,
  and a pie chart per instrument with the time in each state
- Downtime: the not ready periods of at least 5 min with the states that failed

.. image:: /_static/sem/dash-overview.png

Productivity
````````````

This view shows per-instrument counters and time series:

- Beam time: pie chart of the ion beam, electron beam and iFLM time, the rest of the time range is not acquiring
- Specimen throughput (Arctis only): autogrid and cassette loads per day, average and total per instrument

.. image:: /_static/sem/dash-prod.png

Service info
````````````

Table of all instruments: name, serial number, model, product family, server IP and Data Services version

Fleet consumables: one row per instrument with the latest PFIB source age, Ga LMIS operating time and valve open time
of each GIS, in hours, and the BDA apertures: green without and yellow with a beam current degraded by 20 % or more
(as in the Apertures dashboard). N/A: the instrument has no such counter or no beam current data

Total loads: the latest lifetime cartridge and cassette load counters (autoloader systems)

.. image:: /_static/tem/dash-service.png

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

This view displays an overall summary of the FIB/SEM aperture strips and detailed utilization for each aperture
index:

- Aperture strips: number of apertures and the last replacement of each strip
- FIB beam decelerating apertures (BDA): erosion time, average daily usage and the degradation of the measured beam
  current against the target current. The median of the last 10 measurements of each aperture and target current
  since the last strip replacement (or the last week), values below 95 % or above 500 % of the target are ignored
- FIB beam accelerating apertures (BAA): erosion time against the lifetime of each aperture and average daily usage
  of the last week
- SEM apertures: erosion time

.. image:: /_static/sem/dash-apertures.png

Autoloader
``````````

Arctis only. Pressure, axes movements, temperatures, and LN levels are continuously monitored. This view helps you:

- Estimate the base pressure of the autoloader: daily median of PPal while the TMPal pump is on at 85 % speed or
  more and the autoloader dewar is at 85 K or colder, outside server off periods
- Verify the reproducibility of axes movements, count the axis errors and list the last ones
- Track autoloader components temperatures
- Track LN dewar refilling frequency
- Display average autoloader cryo cycle duration and number of cassette loads since the last cool-down (after a cryo cycle or warm-up)
- Monitor temperature recovery of the CRT and docker after cassette loading

.. image:: /_static/sem/dash-al.png

Column
``````

This view displays:

- Chamber base pressure: daily median of the HVG pressure while the chamber is pumped
- Column cryo cycle duration and time between LN refills (Arctis)
- GIS usage summary
- PVP1 lifetime
- Chamber states (SC gauge) and interlocks
- Buffer cycle statistics

For Aquilos systems, we track extra parameters:

- Quickloader pressure
- stage and shield temperatures
- chamber modes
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

Tracks motion errors and reproducibility of axes movements for all stage axes and FIB/SEM apertures, and the stage
and pole piece touch alarms

.. image:: /_static/sem/dash-motion.png

PC Health
`````````

Shows the xT server status and microscope PC stats: CPU load, available memory and free disk space

.. image:: /_static/sem/dash-pc.png

Source
``````

Various parameters for the electron and ion gun are being monitored:

- Electron gun: FEG operate time, states and emission current, IGP1 and IGP2 pressures and spikes
- Ion gun: IGP3 and IGP4 pressures and spikes, source operational lifetime and last replacement, LMIS heat cycles
  and emission current
- PFIB: gas usage, ignition count, ignition ratio of the last week and jacket water flow

.. image:: /_static/sem/dash-source.png
