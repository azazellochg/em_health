/* Create a materialized view of SEM beam time per day: the time the ion beam or the electron beam is unblanked or the
   FLM is running, from the daily state caggs (sem_beam_daily, fib_beam_daily, flm_beam_daily). The state at the start
   of a day comes from the previous day with data (the beam states are logged every few seconds, every day has data).
   state is ibeam, ebeam or flm. The rest of the day is not acquiring.
   The em_off periods (off and down) are cut out: during a gap in the data the last state would go on (e.g. a beam
   unblanked when the server went down).
 */
CREATE MATERIALIZED VIEW IF NOT EXISTS events.sem_beamtime_daily AS
  WITH
    off_ranges AS (
      SELECT
        instrument_id,
        range_agg(tstzrange(start_time, end_time)) AS ranges
      FROM
        events.em_off
      GROUP BY
        instrument_id
    ),

    beam_days AS (
      SELECT instrument_id, day, 'ebeam' AS state, 0::BIGINT AS on_state, agg,  -- unblanked
             LAG(agg) OVER (PARTITION BY instrument_id ORDER BY day) AS prev_agg
      FROM events.sem_beam_daily

      UNION ALL

      SELECT instrument_id, day, 'ibeam' AS state, 0::BIGINT AS on_state, agg,  -- unblanked
             LAG(agg) OVER (PARTITION BY instrument_id ORDER BY day) AS prev_agg
      FROM events.fib_beam_daily

      UNION ALL

      SELECT instrument_id, day, 'flm' AS state, 1::BIGINT AS on_state, agg,  -- boolean = 1 where value = Running
             LAG(agg) OVER (PARTITION BY instrument_id ORDER BY day) AS prev_agg
      FROM events.flm_beam_daily
    ),

    -- the last day ends now
    days AS (
      SELECT
        b.*,
        LEAST(INTERVAL '1 day', now() - b.day) AS length,
        o.ranges && tstzmultirange(tstzrange(b.day, b.day + LEAST(INTERVAL '1 day', now() - b.day))) IS TRUE
          AS has_off,
        o.ranges AS off
      FROM
        beam_days b
        LEFT JOIN off_ranges o
          ON o.instrument_id = b.instrument_id
    ),

    day_seconds AS (
      -- days without an off period: the time in the state from the aggregate
      SELECT
        instrument_id,
        day,
        state,
        EXTRACT('EPOCH' FROM interpolated_duration_in(agg, on_state, day, length, prev_agg)) AS seconds
      FROM
        days
      WHERE
        NOT has_off

      UNION ALL

      -- days with an off period: the state periods with the off periods cut out
      SELECT
        d.instrument_id,
        d.day,
        d.state,
        (
          SELECT EXTRACT('EPOCH' FROM SUM(upper(r) - lower(r)))
          FROM unnest(
            (
              SELECT range_agg(tstzrange(s.start_time, s.end_time))
              FROM interpolated_state_periods(d.agg, d.on_state, d.day, d.length, d.prev_agg) s
            ) - d.off
          ) r
        )
      FROM
        days d
      WHERE
        d.has_off
    )

  SELECT
    instrument_id,
    day,
    state,
    seconds
  FROM
    day_seconds
  WHERE
    seconds > 0
  ORDER BY
    instrument_id,
    day,
    state