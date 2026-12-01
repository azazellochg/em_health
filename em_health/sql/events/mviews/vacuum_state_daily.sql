-- Create a materialized view of vacuum states
CREATE MATERIALIZED VIEW IF NOT EXISTS events.vacuum_state_daily AS
  WITH
    vacuum_param AS (
      SELECT instrument_id, param_id, enum_id FROM events.parameters WHERE param_name = 'VacuumState'
    ),

    -- map enum values to open/closed/cryocycle/unknown states
    enum_states AS (
      SELECT
        vp.instrument_id,
        e.value AS enum_value,
        CASE WHEN e.member_name IN
                  ('ColumnConditioning', 'Column Conditioning', 'TMPmOnColumn', 'CryoCycle', 'Cryo Cycle',
                   'CryoCycle_Time', 'CryoCycle_Delay') THEN 'cryocycle'
             WHEN e.member_name IN ('All Vacuum [Closed]', 'AllVacuumColumnValvesClosed', 'AllVacuum_LinersClosed')
               THEN 'closed'
             WHEN e.member_name IN ('All Vacuum [Opened]', 'AllVacuumColumnValvesOpened', 'AllVacuum_LinersOpened')
               THEN 'open'
             ELSE 'unknown' END AS state
      FROM
        events.enum_values e
        JOIN vacuum_param vp
          ON e.instrument_id = vp.instrument_id
          AND e.enum_id = vp.enum_id
    ),

    -- filter all vacuum states to get durations of 3 states above
    vacuum_events AS (
      SELECT
        d.instrument_id,
        d.time AS start_time,
        LEAD(d.time) OVER ( PARTITION BY d.instrument_id ORDER BY d.time ) AS end_time,
        es.state
      FROM
        vacuum_param vp
        -- LATERAL with a constant param_id per loop skips compressed batches of other params,
        -- OFFSET 0 keeps the planner from flattening it back into a join
        CROSS JOIN LATERAL (
          SELECT
            d.instrument_id,
            d.time,
            d.value_num
          FROM
            events.data d
          WHERE
            d.instrument_id = vp.instrument_id
            AND d.param_id = vp.param_id
          OFFSET 0
        ) d
        JOIN enum_states es
          ON d.value_num = es.enum_value AND d.instrument_id = es.instrument_id
      WHERE
        es.state IN ('cryocycle', 'closed', 'open')
    ),

    -- cut the server off/down periods (em_off, both states) out of the vacuum periods: a vacuum state is logged
    -- only when it changes, so one period can last days. What remains of it outside em_off is kept.
    cleaned_vacuum AS (
      SELECT
        ve.instrument_id,
        lower(r) AS start_time,
        upper(r) AS end_time,
        ve.state
      FROM
        vacuum_events ve
        CROSS JOIN LATERAL (
          SELECT range_agg(tstzrange(o.start_time, o.end_time)) AS off_ranges
          FROM events.em_off o
          WHERE o.instrument_id = ve.instrument_id AND o.start_time < ve.end_time AND o.end_time > ve.start_time
        ) o
        CROSS JOIN LATERAL unnest(
          tstzmultirange(tstzrange(ve.start_time, ve.end_time)) - COALESCE(o.off_ranges, '{}'::tstzmultirange)
        ) r
      WHERE
        ve.end_time IS NOT NULL
    ),

    -- add the off/down periods as 'off'
    all_states AS (
      SELECT
        instrument_id,
        start_time,
        end_time,
        state
      FROM
        cleaned_vacuum
      UNION ALL
      SELECT
        instrument_id,
        start_time,
        end_time,
        'off' AS state
      FROM
        events.em_off
    ),

    -- map intervals onto days
    split_intervals AS (
      SELECT
        instrument_id,
        state,
        gs::DATE AS day,
        GREATEST(start_time, gs) AS interval_start,
        LEAST(end_time, gs + '1 day'::INTERVAL) AS interval_end
      FROM
        all_states,
        LATERAL GENERATE_SERIES(DATE_TRUNC('day', start_time), DATE_TRUNC('day', end_time), '1 day'::INTERVAL) gs
      WHERE
        start_time < end_time
    )
  SELECT
    instrument_id,
    state,
    day,
    SUM(EXTRACT('epoch' FROM interval_end - interval_start))::INT AS seconds
  FROM
    split_intervals
  GROUP BY
    instrument_id,
    state,
    day
  ORDER BY
    instrument_id,
    day,
    state
