/* Create a view of the latest value of each TEM fleet overview signal per instrument, with its module and severity:
   ok, caution, warning, critical or unknown. HM logs most of these parameters only when they change
   (state parameters also every hour), so the latest value holds until the next one however old it is.
   The age of the data is judged per instrument from the server heartbeat (Server Value, every 120 s):
   when it is 2 h or older, all signals are unknown (value_severity keeps the severity of the value).
   detail names what is not ok in a few words (NULL when the value is ok), e.g. 'EF-CCD down', 'MiniCondenser'.
   Signals (value is in the display unit), by module:
   - Server: server (Server Value: 1 ok, else critical)
   - Last data: last_data (time of the last heartbeat: under 45 min ok, under 2 h warning, older critical)
   - Vacuum: vacuum (VacuumState: All Vacuum, opened or closed, ok, else critical)
   - Source: source (FegState: Operate ok, and IGPf on for a cold FEG: it stops emission 12 h after its last
     flash until it is flashed again; else critical. Glacios and Tundra also log the extraction mode
     (Standard/Low) as FegState: only the one displayed as Feg State is used)
   - High Tension: ht (HTTankState: On ok, else critical), ht_voltage (HTTankSettingVoltage in kV, no severity)
   - Motion: motion (CompuStage state: StageState, Status on the Glacios, CompuStageStatus on older Krioses.
     Enabled ok, else critical)
   - Column:
     - lens_temp: the hottest lens coil (*CoilTemperature, stored in K, value in C). Under 75 ok, 75 caution,
       80 warning, 95 or more critical
     - temp_column_dewar: Tcldwr (K), see the temperature limits below
     - ln2_column: Lcldwr (%). 15 or more ok, under 15 warning, under 10 critical, negative (no reading) unknown
     - igpco: IGPcoPressure (Pa), mean of the hourly medians (tem_pressure_hourly) over the 24 h before the last
       heartbeat, against the HM warning and critical limits of the parameter
     - igpcl: IGPclPressure (Pa), the same mean. 8e-5 caution, 1e-4 warning
     - sal_gate, ln2_gate (Tundra SemiAutomatedLoader): CompartmentStateMicroscope (Room, Cryo ok, Busy caution,
       Error critical, else unknown) and LN2LevelGateState (OK, Full ok, Low warning, Critical, Empty, Error
       critical; only checked while the compartment is Cryo)
   - Autoloader:
     - temp_autoloader_dewar (Taldwr), temp_docker (Tdocker), temp_holder (TSample), temp_cartridge_gripper
       (Tcartridge), temp_cassette_gripper (Tcassette): K, see the temperature limits below
     - ln2_autoloader: Laldwr (%), as ln2_column
     - ppal: PPal (Pa), time-weighted mean over the time TMPalSpeed is above 95 % in the 24 h before the last
       heartbeat (none if the turbo pump was not above 95 %). Under 1e-7 caution, under 1e-4 ok, under 5e-4
       caution, else warning
     - sal_cls, ln2_cls (Tundra): CompartmentStateCLS and LN2LevelCLSState, as sal_gate and ln2_gate
   - Detectors: falcon, ceta, ef_ccd (detector Availability: Up ok, Down critical)
   Temperature limits (K): below the minimum warning, from the caution, warning and critical maximum upwards
   caution, warning, critical. Dewars 75 / 85 / 130 / 140, docker and grippers 75 / 110 / 130 / 140,
   holder 78 / 90 / 100 / 140.
*/
CREATE VIEW events.tem_fleet_signals AS
  WITH
    temp_limits (signal, param_name, warn_min, caution_max, warn_max, crit_max) AS (
      VALUES
        ('temp_autoloader_dewar', 'taldwr', 75, 85, 130, 140),
        ('temp_column_dewar', 'tcldwr', 75, 85, 130, 140),
        ('temp_docker', 'tdocker', 75, 110, 130, 140),
        ('temp_holder', 'tsample', 78, 90, 100, 140),
        ('temp_cartridge_gripper', 'tcartridge', 75, 110, 130, 140),
        ('temp_cassette_gripper', 'tcassette', 75, 110, 130, 140)
    ),

    signal_params AS (
      SELECT
        instrument_id,
        param_id,
        enum_id,
        param_name,
        CASE
          WHEN lower(component) = 'server' THEN 'server'
          WHEN lower(param_name) = 'vacuumstate' THEN 'vacuum'
          WHEN lower(param_name) = 'fegstate' THEN 'source'
          WHEN lower(param_name) = 'httankstate' THEN 'ht'
          WHEN lower(param_name) = 'httanksettingvoltage' THEN 'ht_voltage'
          WHEN lower(param_name) = 'lcldwr' THEN 'ln2_column'
          WHEN lower(param_name) = 'laldwr' THEN 'ln2_autoloader'
          WHEN lower(param_name) LIKE '%coiltemperature' THEN 'lens_temp'
          WHEN lower(param_name) = 'compartmentstatecls' THEN 'sal_cls'
          WHEN lower(param_name) = 'compartmentstatemicroscope' THEN 'sal_gate'
          WHEN lower(param_name) = 'ln2levelclsstate' THEN 'ln2_cls'
          WHEN lower(param_name) = 'ln2levelgatestate' THEN 'ln2_gate'
          WHEN lower(component) LIKE '%falcon%' THEN 'falcon'
          WHEN lower(component) LIKE '%ceta%' THEN 'ceta'
          WHEN lower(component) = 'ef-ccd' THEN 'ef_ccd'
          WHEN lower(component) IN ('compustage status', 'compustagestatus') THEN 'motion'
          ELSE (SELECT t.signal FROM temp_limits t WHERE t.param_name = lower(p.param_name))
        END AS signal,
        -- a cold FEG (FegState has a Flashing member) stops emission 12 h after its last flash and waits in
        -- IGPf on until it is flashed again: not a fault, it counts as Operate
        EXISTS (
          SELECT 1
          FROM events.enum_values e
          WHERE e.instrument_id = p.instrument_id AND e.enum_id = p.enum_id AND e.member_name = 'Flashing'
        ) AS cold_feg
      FROM
        events.parameters p
      WHERE
        is_active
        AND (
          (lower(component) = 'server' AND lower(param_name) = 'value')
          OR lower(param_name) IN ('vacuumstate', 'httankstate', 'httanksettingvoltage', 'lcldwr', 'laldwr',
                                   'compartmentstatecls', 'compartmentstatemicroscope', 'ln2levelclsstate',
                                   'ln2levelgatestate')
          OR lower(param_name) IN (SELECT t.param_name FROM temp_limits t)
          OR lower(param_name) LIKE '%coiltemperature'
          OR (lower(param_name) = 'availability'
              AND (lower(component) LIKE '%falcon%' OR lower(component) LIKE '%ceta%' OR lower(component) = 'ef-ccd'))
          OR (lower(param_name) = 'fegstate' AND lower(display_name) = 'feg state')
          OR (lower(component) IN ('compustage status', 'compustagestatus')
              AND lower(param_name) IN ('stagestate', 'status', 'compustagestatus'))
        )
    ),

    -- the latest point of each parameter: LATERAL with a constant param_id per loop
    latest AS (
      SELECT
        sp.instrument_id,
        sp.signal,
        sp.param_name,
        sp.cold_feg,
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
          ORDER BY time DESC
          LIMIT 1
        ) d
        LEFT JOIN events.enum_values e
          ON e.instrument_id = sp.instrument_id
          AND e.enum_id = sp.enum_id
          AND e.value = d.value_num
    ),

    -- one row per signal: the hottest coil for lens_temp, the latest point otherwise
    picked AS (
      SELECT DISTINCT ON (instrument_id, signal)
        instrument_id,
        signal,
        param_name,
        cold_feg,
        time,
        CASE signal
          WHEN 'lens_temp' THEN value_num - 273.15
          WHEN 'ht_voltage' THEN value_num / 1000
          ELSE value_num
        END AS value,
        member_name AS label
      FROM
        latest
      ORDER BY
        instrument_id,
        signal,
        CASE WHEN signal = 'lens_temp' THEN value_num END DESC NULLS LAST,
        time DESC
    ),

    -- the 24 h before the last heartbeat
    windows AS (
      SELECT
        instrument_id,
        time - '24 hours'::INTERVAL AS start_time,
        time AS end_time
      FROM
        picked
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
        CROSS JOIN (VALUES ('igpco', 'IGPcoPressure'), ('igpcl', 'IGPclPressure')) n (signal, param_name)
        CROSS JOIN LATERAL (
          SELECT MAX(x.hour) AS time, AVG(x.mean_value) AS value
          FROM events.tem_pressure_hourly x
          WHERE x.instrument_id = w.instrument_id
            AND x.param_name = n.param_name
            AND x.hour > w.start_time
            AND x.hour <= w.end_time
        ) h
      WHERE
        h.time IS NOT NULL
    ),

    -- PPal and TMPalSpeed in the window, with the point before it (a value holds until the next point)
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
          AND lower(p.param_name) IN ('ppal', 'tmpalspeed')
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

    fast AS (
      SELECT
        instrument_id,
        range_agg(r) AS ranges
      FROM
        ppal_points
      WHERE
        name = 'tmpalspeed'
        AND value_num > 95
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
        pp.name = 'ppal'
      GROUP BY
        pp.instrument_id
    ),

    signals AS (
      SELECT
        pk.instrument_id,
        pk.signal,
        pk.param_name,
        pk.time,
        pk.value,
        pk.label,
        CASE
          WHEN pk.signal = 'server' THEN CASE WHEN pk.value = 1 THEN 'ok' ELSE 'critical' END
          WHEN pk.signal = 'vacuum' THEN
            CASE WHEN pk.label IN ('All Vacuum [Closed]', 'AllVacuumColumnValvesClosed', 'AllVacuum_LinersClosed',
                                   'All Vacuum [Opened]', 'AllVacuumColumnValvesOpened', 'AllVacuum_LinersOpened')
                 THEN 'ok' ELSE 'critical' END
          WHEN pk.signal = 'source' THEN
            CASE WHEN pk.label = 'Operate' OR (pk.cold_feg AND pk.label = 'IGPf on') THEN 'ok' ELSE 'critical' END
          WHEN pk.signal = 'ht' THEN CASE WHEN pk.label = 'On' THEN 'ok' ELSE 'critical' END
          WHEN pk.signal IN ('ln2_column', 'ln2_autoloader') THEN
            CASE WHEN pk.value < 0 THEN 'unknown'
                 WHEN pk.value < 10 THEN 'critical'
                 WHEN pk.value < 15 THEN 'warning'
                 ELSE 'ok' END
          WHEN pk.signal = 'lens_temp' THEN
            CASE WHEN pk.value >= 95 THEN 'critical'
                 WHEN pk.value >= 80 THEN 'warning'
                 WHEN pk.value >= 75 THEN 'caution'
                 ELSE 'ok' END
          WHEN t.signal IS NOT NULL THEN
            CASE WHEN pk.value >= t.crit_max THEN 'critical'
                 WHEN pk.value >= t.warn_max OR pk.value < t.warn_min THEN 'warning'
                 WHEN pk.value >= t.caution_max THEN 'caution'
                 ELSE 'ok' END
          WHEN pk.signal IN ('sal_cls', 'sal_gate') THEN
            CASE WHEN pk.label IN ('Room', 'Cryo') THEN 'ok'
                 WHEN pk.label = 'Busy' THEN 'caution'
                 WHEN pk.label = 'Error' THEN 'critical'
                 ELSE 'unknown' END
          WHEN pk.signal IN ('ln2_cls', 'ln2_gate') THEN
            CASE WHEN comp.label IS DISTINCT FROM 'Cryo' OR pk.label IN ('OK', 'Full') THEN 'ok'
                 WHEN pk.label = 'Low' THEN 'warning'
                 WHEN pk.label IN ('Critical', 'Empty', 'Error') THEN 'critical'
                 ELSE 'unknown' END
          WHEN pk.signal IN ('falcon', 'ceta', 'ef_ccd') THEN CASE WHEN pk.value = 1 THEN 'ok' ELSE 'critical' END
          WHEN pk.signal = 'motion' THEN CASE WHEN pk.label = 'Enabled' THEN 'ok' ELSE 'critical' END
        END AS value_severity
      FROM
        picked pk
        LEFT JOIN temp_limits t
          ON t.signal = pk.signal
        -- the LN2 level of a SemiAutomatedLoader compartment is checked only while it is Cryo
        LEFT JOIN picked comp
          ON comp.instrument_id = pk.instrument_id
          AND comp.signal = CASE pk.signal WHEN 'ln2_cls' THEN 'sal_cls' WHEN 'ln2_gate' THEN 'sal_gate' END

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
        picked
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
        CASE WHEN pr.signal = 'igpcl' THEN
               CASE WHEN pr.value >= 1e-4 THEN 'warning' WHEN pr.value >= 8e-5 THEN 'caution' ELSE 'ok' END
             WHEN NOT COALESCE(lim.crit_limits, '(,)') @> pr.value::NUMERIC THEN 'critical'
             WHEN NOT COALESCE(lim.warn_limits, '(,)') @> pr.value::NUMERIC THEN 'warning'
             WHEN NOT COALESCE(lim.caution_limits, '(,)') @> pr.value::NUMERIC THEN 'caution'
             ELSE 'ok' END AS value_severity
      FROM
        pressures pr
        LEFT JOIN LATERAL (
          SELECT p.caution_limits, p.warn_limits, p.crit_limits
          FROM events.parameters p
          WHERE p.instrument_id = pr.instrument_id AND p.param_name = pr.param_name AND p.is_active
          LIMIT 1
        ) lim ON TRUE

      UNION ALL

      SELECT
        w.instrument_id,
        'ppal' AS signal,
        'PPal' AS param_name,
        w.end_time AS time,
        pp.value,
        NULL AS label,
        CASE WHEN pp.value < 1e-7 THEN 'caution'
             WHEN pp.value < 1e-4 THEN 'ok'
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
      WHEN s.signal = 'vacuum' THEN 'Vacuum'
      WHEN s.signal = 'source' THEN 'Source'
      WHEN s.signal IN ('ht', 'ht_voltage') THEN 'High Tension'
      WHEN s.signal = 'motion' THEN 'Motion'
      WHEN s.signal IN ('lens_temp', 'temp_column_dewar', 'ln2_column', 'igpco', 'igpcl', 'sal_gate', 'ln2_gate')
        THEN 'Column'
      WHEN s.signal IN ('falcon', 'ceta', 'ef_ccd') THEN 'Detectors'
      ELSE 'Autoloader'
    END AS module,
    s.signal,
    s.param_name,
    s.time,
    s.value,
    s.label,
    s.value_severity,
    CASE WHEN s.value_severity = 'ok' OR s.signal = 'ht_voltage' THEN NULL
         WHEN s.signal = 'server' THEN 'Server off'
         WHEN s.signal = 'last_data' THEN
           CASE WHEN now() - s.time < '2 days'::INTERVAL
                THEN FLOOR(EXTRACT(EPOCH FROM now() - s.time) / 3600) || ' h ago'
                ELSE FLOOR(EXTRACT(EPOCH FROM now() - s.time) / 86400) || ' days ago' END
         WHEN s.signal = 'lens_temp' THEN regexp_replace(s.param_name, '(_Chan[0-9]+)?_CoilTemperature$', '')
         WHEN s.signal = 'falcon' THEN 'Falcon down'
         WHEN s.signal = 'ceta' THEN 'Ceta down'
         WHEN s.signal = 'ef_ccd' THEN 'EF-CCD down'
         WHEN s.signal = 'ln2_column' THEN 'Column LN2'
         WHEN s.signal = 'ln2_autoloader' THEN 'Autoloader LN2'
         WHEN s.signal = 'temp_column_dewar' THEN 'Column dewar temp'
         WHEN s.signal = 'temp_autoloader_dewar' THEN 'Autoloader dewar temp'
         WHEN s.signal = 'temp_docker' THEN 'Docker temp'
         WHEN s.signal = 'temp_holder' THEN 'Holder temp'
         WHEN s.signal = 'temp_cartridge_gripper' THEN 'Cartridge gripper temp'
         WHEN s.signal = 'temp_cassette_gripper' THEN 'Cassette gripper temp'
         WHEN s.signal = 'igpco' THEN 'IGPco'
         WHEN s.signal = 'igpcl' THEN 'IGPcl'
         WHEN s.signal = 'ppal' THEN 'PPal'
         WHEN s.signal = 'sal_cls' THEN 'CLS ' || COALESCE(s.label, 'unknown')
         WHEN s.signal = 'sal_gate' THEN 'Gate ' || COALESCE(s.label, 'unknown')
         WHEN s.signal = 'ln2_cls' THEN 'CLS LN2 ' || COALESCE(s.label, 'unknown')
         WHEN s.signal = 'ln2_gate' THEN 'Gate LN2 ' || COALESCE(s.label, 'unknown')
         ELSE COALESCE(s.label, 'unknown')
    END AS detail,
    CASE WHEN s.signal = 'last_data' THEN s.value_severity
         -- no heartbeat for 2 h (or none at all): the values may be out of date
         WHEN hb.time IS NULL OR now() - hb.time >= '2 hours'::INTERVAL THEN 'unknown'
         ELSE s.value_severity END AS severity
  FROM
    signals s
    LEFT JOIN picked hb
      ON hb.instrument_id = s.instrument_id
      AND hb.signal = 'server'
