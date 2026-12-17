/* Create a view of the latest value of each SEM fleet overview signal per instrument, with its module and severity:
   ok, caution, warning, critical or unknown. HM logs most of these parameters only when they change, so the latest
   value holds until the next one however old it is.
   The age of the data is judged per instrument from the server heartbeat (Server Value, every 60 s):
   when it is 2 h or older, all signals are unknown (value_severity keeps the severity of the value).
   detail names what is not ok in a few words (NULL when the value is ok), e.g. 'FIB Disabled', 'R Tracking error x2'.
   SystemStatus parameters (Available ok, Limited caution, Unavailable critical) count only when they have been
   Available at least once: the others are modules that are not installed. HM logs them at each xT server start.
   Signals (value is in the display unit), by module:
   - Server: server (Server Value: 1 ok, else critical)
   - Last data: last_data (time of the last heartbeat: under 45 min ok, under 2 h warning, older critical)
   - Vacuum: vacuum (Chamber.StateSC: Pumped ok, else critical; 0 is logged at server start and is skipped),
     ion_column_vacuum (SystemStatus Ion_Column.Vacuum)
   - SEM: sem (FEG ExternalStateParameter: OPERATE ok, else critical)
   - FIB: fib (plasma FIB PlasmaSourceStateParameter: On ok; Ga FIB ExternalStateFIBParameter: Maintain, Idle,
     Acquiring, Heatingonrequest ok; else critical)
   - Motion: stage (X/Y/Z/R/AT_ErrorState) and apertures (SEMX/SEMY/FIBX/FIBY_ErrorState, Sem/Fib X/Y.RootError):
     the errors that start in the 24 h before the last heartbeat, one row per axis. An error clears within
     seconds, so the latest value is not used. Any error is a warning. RootError is a bit field: only the
     error bits count (not Trajectory Complete, Settling Complete, Area Sensor Active or Sample Load)
   - Column:
     - igp1, igp2, igp3, igp4: E-Column.IGP1, E-Column.IGP2, I-Column.IGP3, IGP4Parameter (Pa), mean of the hourly
       medians (sem_pressure_hourly) over the 24 h before the last heartbeat, against the HM warning and critical
       limits of the parameter (the filtered one: IGP1 and IGP2 also have a Non-filtered parameter of the same name).
       IGP4 has no HM limits: 1e-4 warning, 5e-4 critical
     - temp_column_dewar: Tcldwr (K), see the temperature limits below
     - ln2_column: Lcldwr (%). 15 or more ok, under 15 warning, under 10 critical, negative (no reading) unknown
     - cooling_water, compressed_air, electron_optics, ion_optics: SystemStatus Console.Cooling_Water,
       Console.Compressed_Air, Electron_Column.Optics, Ion_Column.Optics
   - Autoloader (Arctis):
     - temp_autoloader_dewar (Taldwr), temp_docker (Tdocker), temp_holder (TSample), temp_cartridge_gripper
       (Tcartridge), temp_cassette_gripper (Tcassette): K, see the temperature limits below
     - ln2_autoloader: Laldwr (%), as ln2_column
     - ppal: Autoloader.PPal (Pa), time-weighted mean over the time the turbo pump is On (Autoloader.TMPal.State) and
       above 95 % (Autoloader.TMP) in the 24 h before the last heartbeat (none if it was not). Under 1e-4 ok,
       under 5e-4 caution, else warning
   - Insertables: gis (SystemStatus Insertable_Devices.GIS_Port_* and Insertable_Devices.MultiChem_Port_*),
     sputter_coater (Insertable_Devices.Sputter_Coater)
   - Detectors: detector (SystemStatus Detectors.*)
   Temperature limits (K): from the caution, warning and critical maximum upwards caution, warning, critical.
   Dewars 85 / 130 / 140, docker and grippers 110 / 130 / 140, holder 90 / 100 / 140. 0 K is logged at server
   start and is skipped.
*/
CREATE VIEW events.sem_fleet_signals AS
  WITH
    temp_limits (signal, param_name, caution_max, warn_max, crit_max) AS (
      VALUES
        ('temp_autoloader_dewar', 'taldwr', 85, 130, 140),
        ('temp_column_dewar', 'tcldwr', 85, 130, 140),
        ('temp_docker', 'tdocker', 110, 130, 140),
        ('temp_holder', 'tsample', 90, 100, 140),
        ('temp_cartridge_gripper', 'tcartridge', 110, 130, 140),
        ('temp_cassette_gripper', 'tcassette', 110, 130, 140)
    ),

    signal_params AS (
      SELECT
        instrument_id,
        param_id,
        enum_id,
        param_name,
        lower(component) = 'systemstatus' AS is_status,
        CASE
          WHEN lower(component) = 'server' THEN 'server'
          WHEN lower(param_name) = 'chamber.statesc' THEN 'vacuum'
          WHEN lower(param_name) = 'externalstateparameter' THEN 'sem'
          WHEN lower(param_name) IN ('plasmasourcestateparameter', 'externalstatefibparameter') THEN 'fib'
          WHEN lower(param_name) = 'lcldwr' THEN 'ln2_column'
          WHEN lower(param_name) = 'laldwr' THEN 'ln2_autoloader'
          WHEN lower(param_name) = 'ion_column.vacuum' THEN 'ion_column_vacuum'
          WHEN lower(param_name) = 'console.cooling_water' THEN 'cooling_water'
          WHEN lower(param_name) = 'console.compressed_air' THEN 'compressed_air'
          WHEN lower(param_name) = 'electron_column.optics' THEN 'electron_optics'
          WHEN lower(param_name) = 'ion_column.optics' THEN 'ion_optics'
          WHEN (lower(param_name) LIKE 'insertable\_devices.gis\_port%'
                OR lower(param_name) LIKE 'insertable\_devices.multichem\_port%') THEN 'gis'
          WHEN lower(param_name) = 'insertable_devices.sputter_coater' THEN 'sputter_coater'
          WHEN lower(param_name) LIKE 'detectors.%' THEN 'detector'
          ELSE (SELECT t.signal FROM temp_limits t WHERE t.param_name = lower(p.param_name))
        END AS signal
      FROM
        events.parameters p
      WHERE
        is_active
        AND (
          (lower(component) = 'server' AND lower(param_name) = 'value')
          OR lower(param_name) IN ('chamber.statesc', 'lcldwr', 'laldwr')
          OR lower(param_name) IN (SELECT t.param_name FROM temp_limits t)
          OR (lower(component) = 'feg' AND lower(param_name) = 'externalstateparameter')
          OR (lower(component) = 'fib'
              AND lower(param_name) IN ('plasmasourcestateparameter', 'externalstatefibparameter'))
          OR (lower(component) = 'systemstatus'
              AND (lower(param_name) IN ('ion_column.vacuum', 'console.cooling_water', 'console.compressed_air',
                                         'electron_column.optics', 'ion_column.optics',
                                         'insertable_devices.sputter_coater')
                   OR lower(param_name) LIKE 'insertable\_devices.gis\_port%'
                   OR lower(param_name) LIKE 'insertable\_devices.multichem\_port%'
                   OR lower(param_name) LIKE 'detectors.%'))
        )
    ),

    -- the latest point of each parameter: LATERAL with a constant param_id per loop. SystemStatus parameters that
    -- were never Available (1) are modules that are not installed
    latest AS (
      SELECT
        sp.instrument_id,
        sp.signal,
        sp.param_name,
        sp.is_status,
        d.time,
        d.value_num,
        e.member_name
      FROM
        signal_params sp
        CROSS JOIN LATERAL (
          SELECT time, value_num
          FROM events.data d
          WHERE d.instrument_id = sp.instrument_id
            AND d.param_id = sp.param_id
            AND NOT (sp.signal = 'vacuum' AND d.value_num = 0)
            -- temperatures log 0 at server start
            AND NOT (sp.signal LIKE 'temp\_%' AND d.value_num = 0)
          ORDER BY time DESC
          LIMIT 1
        ) d
        LEFT JOIN events.enum_values e
          ON e.enum_id = sp.enum_id
          AND e.value = d.value_num
      WHERE
        NOT sp.is_status
        OR EXISTS (
          SELECT 1
          FROM events.data x
          WHERE x.instrument_id = sp.instrument_id
            AND x.param_id = sp.param_id
            AND x.value_num = 1
        )
    ),

    -- the 24 h before the last heartbeat
    windows AS (
      SELECT
        instrument_id,
        time - '24 hours'::INTERVAL AS start_time,
        time AS end_time
      FROM
        latest
      WHERE
        signal = 'server'
    ),

    -- LATERAL per instrument and parameter: the window bounds are constants for the scan, so TimescaleDB reads
    -- only the chunks of the last day
    pressures AS (
      SELECT
        w.instrument_id,
        n.signal,
        n.param_name,
        h.time,
        h.value
      FROM
        windows w
        CROSS JOIN (VALUES ('igp1', 'E-Column.IGP1'), ('igp2', 'E-Column.IGP2'), ('igp3', 'I-Column.IGP3'),
                           ('igp4', 'IGP4Parameter')) n (signal, param_name)
        CROSS JOIN LATERAL (
          SELECT MAX(x.hour) AS time, AVG(x.mean_value) AS value
          FROM events.sem_pressure_hourly x
          WHERE x.instrument_id = w.instrument_id
            AND lower(x.param_name) = lower(n.param_name)
            AND x.hour > w.start_time
            AND x.hour <= w.end_time
        ) h
      WHERE
        h.time IS NOT NULL
    ),

    -- motion error parameters: stage axes and aperture axes
    motion_params AS (
      SELECT
        w.instrument_id,
        w.start_time,
        w.end_time,
        p.param_id,
        p.enum_id,
        -- Fib.X and Sem.X both log X.RootError: add the component
        CASE WHEN p.param_name ILIKE '%.RootError' THEN p.component || ' ' || p.param_name
             ELSE p.param_name END AS param_name,
        CASE WHEN p.param_name ~* '^(X|Y|Z|R|AT)_ErrorState$' THEN 'stage' ELSE 'apertures' END AS signal,
        -- axis name for the detail: R, SEMX, Sem X
        CASE WHEN p.param_name ILIKE '%.RootError' THEN replace(p.component, '.', ' ')
             ELSE split_part(p.param_name, '_', 1) END AS axis,
        p.param_name ILIKE '%.RootError' AS is_bitfield
      FROM
        windows w
        JOIN events.parameters p
          ON p.instrument_id = w.instrument_id
          AND p.is_active
          AND (p.param_name ~* '^(X|Y|Z|R|AT|SEMX|SEMY|FIBX|FIBY)_ErrorState$'
               OR (p.param_name ~* '^[XY]\.RootError$' AND p.component ~* '^(Sem|Fib)\.[XY]$'))
    ),

    -- error starts in the window: an error value that differs from the point before it (the same error can be
    -- logged again). RootError error bits: Tracking Limit, Settling Timeout, Position Range Limit, Setpoint Limit,
    -- Calculation Fault, Saturation, Motion Not Allowed, Position Move Blocked (2+8+32+64+128+256+1024+2048)
    motion_errors AS (
      SELECT
        mp.instrument_id,
        mp.signal,
        mp.param_name,
        mp.axis,
        mp.end_time,
        COUNT(z.time) AS errors,
        (ARRAY_AGG(e.member_name ORDER BY z.time DESC) FILTER (WHERE z.time IS NOT NULL))[1] AS last_error
      FROM
        motion_params mp
        LEFT JOIN LATERAL (
          SELECT
            y.time,
            y.value_num
          FROM (
            SELECT
              x.time,
              x.value_num,
              LAG(x.value_num) OVER (ORDER BY x.time) AS prev_value
            FROM (
              (SELECT d.time, d.value_num
               FROM events.data d
               WHERE d.instrument_id = mp.instrument_id AND d.param_id = mp.param_id AND d.time <= mp.start_time
               ORDER BY d.time DESC
               LIMIT 1)
              UNION ALL
              (SELECT d.time, d.value_num
               FROM events.data d
               WHERE d.instrument_id = mp.instrument_id AND d.param_id = mp.param_id
                 AND d.time > mp.start_time AND d.time <= mp.end_time)
            ) x
          ) y
          WHERE
            y.time > mp.start_time
            AND y.value_num IS DISTINCT FROM y.prev_value
            AND CASE WHEN mp.is_bitfield THEN (y.value_num::INTEGER & 3562) <> 0 ELSE y.value_num <> 0 END
        ) z ON TRUE
        LEFT JOIN events.enum_values e
          ON e.enum_id = mp.enum_id
          AND e.value = z.value_num
      GROUP BY
        mp.instrument_id,
        mp.signal,
        mp.param_name,
        mp.axis,
        mp.end_time
    ),

    -- PPal and the turbo pump speed and state in the window, with the point before it (a value holds until the next
    -- point)
    ppal_points AS (
      SELECT
        w.instrument_id,
        lower(p.param_name) AS name,
        d.value_num,
        tstzrange(
          GREATEST(d.time, w.start_time),
          COALESCE(LEAD(d.time) OVER (PARTITION BY w.instrument_id, p.param_id ORDER BY d.time), w.end_time)
        ) AS r
      FROM
        windows w
        JOIN events.parameters p
          ON p.instrument_id = w.instrument_id
          AND p.is_active
          AND lower(p.component) = 'autoloader'
          AND lower(p.param_name) IN ('autoloader.ppal', 'autoloader.tmp', 'autoloader.tmpal.state')
        CROSS JOIN LATERAL (
          (SELECT x.time, x.value_num
           FROM events.data x
           WHERE x.instrument_id = p.instrument_id AND x.param_id = p.param_id AND x.time <= w.start_time
           ORDER BY x.time DESC
           LIMIT 1)
          UNION ALL
          (SELECT x.time, x.value_num
           FROM events.data x
           WHERE x.instrument_id = p.instrument_id AND x.param_id = p.param_id
             AND x.time > w.start_time AND x.time <= w.end_time)
        ) d
    ),

    -- the turbo pump On and above 95 %: the speed is logged a few seconds late when the autoloader is vented, the
    -- state is not
    fast AS (
      SELECT
        instrument_id,
        range_agg(r) FILTER (WHERE name = 'autoloader.tmp' AND value_num > 95)
          * range_agg(r) FILTER (WHERE name = 'autoloader.tmpal.state' AND value_num = 1) AS ranges
      FROM
        ppal_points
      GROUP BY
        instrument_id
    ),

    ppal AS (
      SELECT
        pp.instrument_id,
        SUM(pp.value_num * EXTRACT(EPOCH FROM upper(x) - lower(x)))
          / NULLIF(SUM(EXTRACT(EPOCH FROM upper(x) - lower(x))), 0) AS value
      FROM
        ppal_points pp
        JOIN fast f
          ON f.instrument_id = pp.instrument_id
        CROSS JOIN LATERAL unnest(f.ranges * tstzmultirange(pp.r)) x
      WHERE
        pp.name = 'autoloader.ppal'
      GROUP BY
        pp.instrument_id
    ),

    signals AS (
      SELECT
        l.instrument_id,
        l.signal,
        l.param_name,
        l.time,
        l.value_num AS value,
        l.member_name AS label,
        CASE
          WHEN l.signal = 'server' THEN CASE WHEN l.value_num = 1 THEN 'ok' ELSE 'critical' END
          WHEN l.is_status THEN
            CASE WHEN l.value_num = 1 THEN 'ok' WHEN l.value_num = 2 THEN 'caution' ELSE 'critical' END
          WHEN l.signal = 'vacuum' THEN CASE WHEN l.member_name = 'Pumped' THEN 'ok' ELSE 'critical' END
          WHEN l.signal = 'sem' THEN CASE WHEN l.member_name = 'OPERATE' THEN 'ok' ELSE 'critical' END
          WHEN l.signal = 'fib' THEN
            CASE WHEN l.member_name IN ('On', 'Maintain', 'Idle', 'Acquiring', 'Heatingonrequest') THEN 'ok'
                 ELSE 'critical' END
          WHEN l.signal IN ('ln2_column', 'ln2_autoloader') THEN
            CASE WHEN l.value_num < 0 THEN 'unknown'
                 WHEN l.value_num < 10 THEN 'critical'
                 WHEN l.value_num < 15 THEN 'warning'
                 ELSE 'ok' END
          WHEN t.signal IS NOT NULL THEN
            CASE WHEN l.value_num >= t.crit_max THEN 'critical'
                 WHEN l.value_num >= t.warn_max THEN 'warning'
                 WHEN l.value_num >= t.caution_max THEN 'caution'
                 ELSE 'ok' END
        END AS value_severity
      FROM
        latest l
        LEFT JOIN temp_limits t
          ON t.signal = l.signal

      UNION ALL

      SELECT
        instrument_id,
        'last_data' AS signal,
        param_name,
        time,
        NULL AS value,
        NULL AS label,
        CASE WHEN now() - time < '45 minutes'::INTERVAL THEN 'ok'
             WHEN now() - time < '2 hours'::INTERVAL THEN 'warning'
             ELSE 'critical' END AS value_severity
      FROM
        latest
      WHERE
        signal = 'server'

      UNION ALL

      SELECT
        pr.instrument_id,
        pr.signal,
        pr.param_name,
        pr.time,
        pr.value,
        NULL AS label,
        CASE WHEN pr.signal = 'igp4' THEN
               CASE WHEN pr.value >= 5e-4 THEN 'critical' WHEN pr.value >= 1e-4 THEN 'warning' ELSE 'ok' END
             WHEN NOT COALESCE(lim.crit_limits, '(,)') @> pr.value::NUMERIC THEN 'critical'
             WHEN NOT COALESCE(lim.warn_limits, '(,)') @> pr.value::NUMERIC THEN 'warning'
             WHEN NOT COALESCE(lim.caution_limits, '(,)') @> pr.value::NUMERIC THEN 'caution'
             ELSE 'ok' END AS value_severity
      FROM
        pressures pr
        LEFT JOIN LATERAL (
          SELECT p.caution_limits, p.warn_limits, p.crit_limits
          FROM events.parameters p
          WHERE p.instrument_id = pr.instrument_id
            AND lower(p.param_name) = lower(pr.param_name)
            AND p.is_active
            AND p.display_name NOT ILIKE '%non-filtered%'
          LIMIT 1
        ) lim ON TRUE

      UNION ALL

      SELECT
        me.instrument_id,
        me.signal,
        me.param_name,
        me.end_time AS time,
        me.errors AS value,
        CASE WHEN me.errors > 0 THEN me.axis || ' ' || COALESCE(me.last_error, 'error')
             || CASE WHEN me.errors > 1 THEN ' x' || me.errors ELSE '' END END AS label,
        CASE WHEN me.errors > 0 THEN 'warning' ELSE 'ok' END AS value_severity
      FROM
        motion_errors me

      UNION ALL

      SELECT
        w.instrument_id,
        'ppal' AS signal,
        'Autoloader.PPal' AS param_name,
        w.end_time AS time,
        pp.value,
        NULL AS label,
        CASE WHEN pp.value < 1e-4 THEN 'ok'
             WHEN pp.value < 5e-4 THEN 'caution'
             ELSE 'warning' END AS value_severity
      FROM
        ppal pp
        JOIN windows w
          ON w.instrument_id = pp.instrument_id
      WHERE
        pp.value IS NOT NULL
    )

  SELECT
    s.instrument_id,
    CASE
      WHEN s.signal = 'server' THEN 'Server'
      WHEN s.signal = 'last_data' THEN 'Last data'
      WHEN s.signal IN ('vacuum', 'ion_column_vacuum') THEN 'Vacuum'
      WHEN s.signal = 'sem' THEN 'SEM'
      WHEN s.signal = 'fib' THEN 'FIB'
      WHEN s.signal IN ('stage', 'apertures') THEN 'Motion'
      WHEN s.signal IN ('igp1', 'igp2', 'igp3', 'igp4', 'temp_column_dewar', 'ln2_column', 'cooling_water',
                        'compressed_air', 'electron_optics', 'ion_optics') THEN 'Column'
      WHEN s.signal IN ('gis', 'sputter_coater') THEN 'Insertables'
      WHEN s.signal = 'detector' THEN 'Detectors'
      ELSE 'Autoloader'
    END AS module,
    s.signal,
    s.param_name,
    s.time,
    s.value,
    s.label,
    s.value_severity,
    CASE WHEN s.value_severity = 'ok' THEN NULL
         WHEN s.signal = 'server' THEN 'Server off'
         WHEN s.signal = 'last_data' THEN
           CASE WHEN now() - s.time < '2 days'::INTERVAL
                THEN FLOOR(EXTRACT(EPOCH FROM now() - s.time) / 3600) || ' h ago'
                ELSE FLOOR(EXTRACT(EPOCH FROM now() - s.time) / 86400) || ' days ago' END
         WHEN s.signal = 'vacuum' THEN 'Chamber ' || COALESCE(s.label, 'unknown')
         WHEN s.signal = 'sem' THEN 'FEG ' || COALESCE(s.label, 'unknown')
         WHEN s.signal = 'fib' THEN 'FIB ' || COALESCE(s.label, 'unknown')
         -- SystemStatus: the module name and its state, e.g. 'Cooling Water Unavailable', 'GIS Port 3 Limited'
         WHEN s.signal IN ('ion_column_vacuum', 'cooling_water', 'compressed_air', 'electron_optics', 'ion_optics',
                           'gis', 'sputter_coater', 'detector') THEN
           regexp_replace(replace(replace(s.param_name, '_', ' '), '.', ' '),
                          '^(Console|Detectors|Insertable Devices) ', '')
           || ' ' || COALESCE(s.label, 'unknown')
         WHEN s.signal IN ('stage', 'apertures') THEN s.label
         WHEN s.signal LIKE 'igp_' THEN upper(s.signal) || ' high P'
         WHEN s.signal = 'ln2_column' THEN 'Column LN2 low'
         WHEN s.signal = 'ln2_autoloader' THEN 'AL LN2 low'
         WHEN s.signal = 'temp_column_dewar' THEN 'Col. dewar high T'
         WHEN s.signal = 'temp_autoloader_dewar' THEN 'AL dewar high T'
         WHEN s.signal = 'temp_docker' THEN 'Docker high T'
         WHEN s.signal = 'temp_holder' THEN 'Holder high T'
         WHEN s.signal = 'temp_cartridge_gripper' THEN 'CRT arm high T'
         WHEN s.signal = 'temp_cassette_gripper' THEN 'CST arm high T'
         WHEN s.signal = 'ppal' THEN 'PPal high P'
         ELSE COALESCE(s.label, 'unknown')
    END AS detail,
    CASE WHEN s.signal = 'last_data' THEN s.value_severity
         -- no heartbeat for 2 h (or none at all): the values may be out of date
         WHEN hb.time IS NULL OR now() - hb.time >= '2 hours'::INTERVAL THEN 'unknown'
         ELSE s.value_severity END AS severity
  FROM
    signals s
    LEFT JOIN latest hb
      ON hb.instrument_id = s.instrument_id
      AND hb.signal = 'server'
