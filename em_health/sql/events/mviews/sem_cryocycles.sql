/* Create a materialized view of SEM cryo cycles and warm-ups. param_name is the module:
   - Autoloader, Column: autoloader (Arctis) systems. Both regenerate the module; a warm-up is often run instead of
     a cryo cycle. They are read from the AutoloaderTemperatureState / ColumnTemperatureState enum. The state is
     logged only when it changes (a few hundred points), so the raw data is read directly
   - CryoStage: systems with a cryo stage thermometer (Aquilos), warm-ups only, usually every few days. A warm-up is
     a transition period of sem_temperature_states (CryoStage) from cryo to rt: it lasts until the stage is at
     room temperature. A transition back to cryo is an aborted warm-up and is left out
   Other systems have none. cycle_type is:
   - cryo cycle: a CryoCycle period (Cryo > CryoCycle > Undefined > Cooling > Cryo). It lasts until the state
     changes. A cycle is complete when the next state is logged; a cycle without one is still going on and ends now
   - warm-up: a Heating period followed by Room (Cryo > Heating > Room ... > Cooling > Cryo). It lasts until Room
     is reached (the time at room temperature and the cool-down are not part of it). Heating that ends in another
     state (e.g. Cooling) is an aborted warm-up and is left out; Heating still going on is left out until it
     reaches Room. Warm-ups are always complete
   Periods shorter than 30 min are aborted starts or glitches and are left out: cryo cycles last a few hours,
   warm-ups about 2 h (Column), 10 h (Autoloader) and 1 h (CryoStage).
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.sem_cryocycles AS
  WITH
    state_params AS (
      SELECT
        p.instrument_id,
        p.param_id,
        p.enum_id,
        REPLACE(p.param_name, 'TemperatureState', '') AS param_name
      FROM
        events.parameters p
      WHERE
        p.param_name LIKE '%TemperatureState'
        AND p.subsystem LIKE '%TemperatureControl'
        AND EXISTS (
          SELECT 1
          FROM events.enum_values e
          WHERE e.enum_id = p.enum_id AND e.member_name = 'CryoCycle'
        )
    ),

    -- LATERAL per parameter: TimescaleDB skips compressed batches of other parameters, OFFSET 0 keeps it a LATERAL
    points AS (
      SELECT
        sp.instrument_id,
        sp.param_id,
        sp.param_name,
        d.time,
        e.member_name AS state,
        LAG(e.member_name) OVER (PARTITION BY sp.instrument_id, sp.param_id ORDER BY d.time) AS prev_state
      FROM
        state_params sp
        CROSS JOIN LATERAL (
          SELECT
            x.time,
            x.value_num
          FROM
            events.data x
          WHERE
            x.instrument_id = sp.instrument_id
            AND x.param_id = sp.param_id
          OFFSET 0
        ) d
        LEFT JOIN events.enum_values e
          ON e.enum_id = sp.enum_id
          AND e.value = d.value_num
    ),

    -- state changes: the same state can be logged again
    changes AS (
      SELECT
        instrument_id,
        param_name,
        time,
        state,
        LEAD(time) OVER w AS next_change,
        LEAD(state) OVER w AS next_state
      FROM
        points
      WHERE
        state IS DISTINCT FROM prev_state
      WINDOW w AS (PARTITION BY instrument_id, param_id ORDER BY time)
    ),

    stage_states AS (
      SELECT
        instrument_id,
        state,
        start_time,
        end_time,
        LAG(state) OVER w AS prev_state,
        LEAD(state) OVER w AS next_state
      FROM
        events.sem_temperature_states
      WHERE
        param_name = 'CryoStage'
      WINDOW w AS (PARTITION BY instrument_id ORDER BY start_time)
    )

  SELECT
    instrument_id,
    param_name,
    CASE state WHEN 'CryoCycle' THEN 'cryo cycle' ELSE 'warm-up' END AS cycle_type,
    time AS start_time,
    COALESCE(next_change, now()) AS end_time,
    next_change IS NOT NULL AS is_complete
  FROM
    changes
  WHERE
    (
      state = 'CryoCycle'
      OR (state = 'Heating' AND next_state = 'Room')
    )
    AND COALESCE(next_change, now()) - time >= '30 minutes'::INTERVAL

  UNION ALL

  SELECT
    instrument_id,
    'CryoStage' AS param_name,
    'warm-up' AS cycle_type,
    start_time,
    end_time,
    TRUE AS is_complete
  FROM
    stage_states
  WHERE
    state = 'transition'
    AND prev_state = 'cryo'
    AND next_state = 'rt'
    AND end_time - start_time >= '30 minutes'::INTERVAL

  ORDER BY
    instrument_id,
    param_name,
    start_time
