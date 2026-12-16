/* Create a materialized view of SEM acquisition periods: the e-beam or the i-beam is unblanked or the FLM is
   running (sem_beam_daily, fib_beam_daily, flm_beam_daily). The state at the start of a day comes from the
   previous day with data, the last day ends at the refresh. Beam periods of all beams less than 1 min apart are
   merged into one acquisition period. The em_off periods are not cut out (sem_ready_states only uses the periods
   while the server is on).
   The beams blank and unblank every few seconds: millions of beam periods. They are merged in one ordered pass
   (a period starts a new acquisition when it starts 1 min or more after all earlier periods ended), much faster
   than a range_agg of the beam periods.
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.sem_acquiring_periods AS
  WITH
    beam_days AS (
      SELECT instrument_id, day, 0::BIGINT AS on_state, agg,  -- unblanked
             LAG(agg) OVER (PARTITION BY instrument_id ORDER BY day) AS prev_agg
      FROM events.sem_beam_daily

      UNION ALL

      SELECT instrument_id, day, 0::BIGINT AS on_state, agg,  -- unblanked
             LAG(agg) OVER (PARTITION BY instrument_id ORDER BY day) AS prev_agg
      FROM events.fib_beam_daily

      UNION ALL

      SELECT instrument_id, day, 1::BIGINT AS on_state, agg,  -- boolean = 1 where value = Running
             LAG(agg) OVER (PARTITION BY instrument_id ORDER BY day) AS prev_agg
      FROM events.flm_beam_daily
    ),

    -- beam periods of all beams, the last day ends now
    beam_periods AS (
      SELECT
        b.instrument_id,
        s.start_time,
        s.end_time
      FROM
        beam_days b
        CROSS JOIN LATERAL interpolated_state_periods(
          b.agg, b.on_state, b.day, LEAST(INTERVAL '1 day', now() - b.day), b.prev_agg
        ) s
    ),

    -- the latest end of the earlier periods
    prev_ends AS (
      SELECT
        instrument_id,
        start_time,
        end_time,
        MAX(end_time) OVER (
          PARTITION BY instrument_id
          ORDER BY start_time, end_time
          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS prev_end
      FROM
        beam_periods
    ),

    -- a period less than 1 min after the earlier ones belongs to the same acquisition
    islands AS (
      SELECT
        instrument_id,
        start_time,
        end_time,
        COUNT(*) FILTER (WHERE prev_end IS NULL OR start_time >= prev_end + INTERVAL '1 minute') OVER (
          PARTITION BY instrument_id
          ORDER BY start_time, end_time
        ) AS island
      FROM
        prev_ends
    )

  SELECT
    instrument_id,
    MIN(start_time) AS start_time,
    MAX(end_time) AS end_time
  FROM
    islands
  GROUP BY
    instrument_id,
    island
  HAVING
    MAX(end_time) > MIN(start_time)
  ORDER BY
    instrument_id,
    start_time
