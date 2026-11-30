/* Create a view of the latest value of each TEM fleet overview signal per instrument, with its severity:
   ok, caution, warning, critical or unknown. HM logs most of these parameters only when they change
   (state parameters also every hour), so the latest value holds until the next one however old it is.
   The age of the data is judged per instrument from the server heartbeat (Server Value, every 120 s):
   when it is 2 h or older, all signals are unknown (value_severity keeps the severity of the value).
   Signals (value is in the display unit):
   - last_data: time of the last heartbeat. Under 45 min ok, under 2 h warning, older critical
   - server: Server Value. 1 ok, else critical
   - vacuum: VacuumState. All Vacuum (opened or closed) ok, else critical
   - source: FegState. Operate ok (and IGPf on for a cold FEG: it stops emission 12 h after its last flash
     until it is flashed again), else critical. Glacios and Tundra also log the extraction mode
     (Standard/Low) as FegState: only the one displayed as Feg State is used
   - ht: HTTankState. On ok, else critical
   - ht_voltage: HTTankSettingVoltage (stored in V, value in kV), no severity
   - ln2_column, ln2_autoloader: Lcldwr, Laldwr (%). 15 or more ok, under 15 warning, under 10 critical,
     negative (no reading) unknown
   - lens_temp: the hottest lens coil (*CoilTemperature, stored in K, value in C). Under 75 ok, 75 caution,
     80 warning, 95 or more critical
   - falcon, ceta, ef_ccd: detector Availability. Up ok, Down critical
*/
CREATE VIEW events.tem_fleet_signals AS
  WITH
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
          WHEN lower(component) LIKE '%falcon%' THEN 'falcon'
          WHEN lower(component) LIKE '%ceta%' THEN 'ceta'
          WHEN lower(component) = 'ef-ccd' THEN 'ef_ccd'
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
          OR lower(param_name) IN ('vacuumstate', 'httankstate', 'httanksettingvoltage', 'lcldwr', 'laldwr')
          OR lower(param_name) LIKE '%coiltemperature'
          OR (lower(param_name) = 'availability'
              AND (lower(component) LIKE '%falcon%' OR lower(component) LIKE '%ceta%' OR lower(component) = 'ef-ccd'))
          OR (lower(param_name) = 'fegstate' AND lower(display_name) = 'feg state')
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

    signals AS (
      SELECT
        instrument_id,
        signal,
        param_name,
        time,
        value,
        label,
        CASE
          WHEN signal = 'server' THEN CASE WHEN value = 1 THEN 'ok' ELSE 'critical' END
          WHEN signal = 'vacuum' THEN
            CASE WHEN label IN ('All Vacuum [Closed]', 'AllVacuumColumnValvesClosed', 'AllVacuum_LinersClosed',
                                'All Vacuum [Opened]', 'AllVacuumColumnValvesOpened', 'AllVacuum_LinersOpened')
                 THEN 'ok' ELSE 'critical' END
          WHEN signal = 'source' THEN
            CASE WHEN label = 'Operate' OR (cold_feg AND label = 'IGPf on') THEN 'ok' ELSE 'critical' END
          WHEN signal = 'ht' THEN CASE WHEN label = 'On' THEN 'ok' ELSE 'critical' END
          WHEN signal IN ('ln2_column', 'ln2_autoloader') THEN
            CASE WHEN value < 0 THEN 'unknown'
                 WHEN value < 10 THEN 'critical'
                 WHEN value < 15 THEN 'warning'
                 ELSE 'ok' END
          WHEN signal = 'lens_temp' THEN
            CASE WHEN value >= 95 THEN 'critical'
                 WHEN value >= 80 THEN 'warning'
                 WHEN value >= 75 THEN 'caution'
                 ELSE 'ok' END
          WHEN signal IN ('falcon', 'ceta', 'ef_ccd') THEN CASE WHEN value = 1 THEN 'ok' ELSE 'critical' END
        END AS value_severity
      FROM
        picked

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
    )

  SELECT
    s.instrument_id,
    s.signal,
    s.param_name,
    s.time,
    s.value,
    s.label,
    s.value_severity,
    CASE WHEN s.signal = 'last_data' THEN s.value_severity
         -- no heartbeat for 2 h (or none at all): the values may be out of date
         WHEN hb.time IS NULL OR now() - hb.time >= '2 hours'::INTERVAL THEN 'unknown'
         ELSE s.value_severity END AS severity
  FROM
    signals s
    LEFT JOIN picked hb
      ON hb.instrument_id = s.instrument_id
      AND hb.signal = 'server'
