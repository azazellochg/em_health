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

    -- the periods of each beam, the last day ends now
    beam_ranges AS (
      SELECT
        b.instrument_id,
        b.state,
        range_agg(tstzrange(s.start_time, s.end_time)) AS ranges
      FROM
        beam_days b
        CROSS JOIN LATERAL interpolated_state_periods(
          b.agg, b.on_state, b.day, LEAST(INTERVAL '1 day', now() - b.day), b.prev_agg
        ) s
      GROUP BY
        b.instrument_id,
        b.state
    ),

    -- off periods cut out
    beam_periods AS (
      SELECT
        b.instrument_id,
        b.state,
        r
      FROM
        beam_ranges b
        LEFT JOIN off_ranges o
          ON o.instrument_id = b.instrument_id
        CROSS JOIN LATERAL unnest(b.ranges - COALESCE(o.ranges, '{}')) r
    )

  -- split periods into days
  SELECT
    p.instrument_id,
    d.day,
    p.state,
    EXTRACT('EPOCH' FROM SUM(LEAST(upper(p.r), d.day + INTERVAL '1 day') - GREATEST(lower(p.r), d.day))) AS seconds
  FROM
    beam_periods p
    CROSS JOIN LATERAL generate_series(time_bucket('1 day', lower(p.r)), upper(p.r), INTERVAL '1 day') AS d(day)
  WHERE
    d.day < upper(p.r)
  GROUP BY
    p.instrument_id,
    d.day,
    p.state
  ORDER BY
    p.instrument_id,
    d.day,
    p.state
