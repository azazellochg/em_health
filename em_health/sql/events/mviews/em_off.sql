/* Create a materialized view with "TEM/xT server off" periods, built from the raw server heartbeat
   (Server Value = 1, logged every 120 s on TEMs and every 60 s on SEMs). state is:
   - off: controlled shutdown. The server logs a 0 just before it stops; the period lasts until the next 1.
     Repeated zeros belong to the same period.
   - down: the heartbeat stopped without a 0 (crash or missing data). At least 2 beats are missing
     (one missing beat is a dropped point). The period starts when the first missing beat was due and ends
     at the next point.
   An off period that is still going on at the end of the data ends now. A silence at the end of the data is
   not reported as down: newer data may not have been imported yet.
   The heartbeat is read once per instrument into a state_agg (off periods: state 0 up to the next other value)
   and a heartbeat_agg that keeps the server live for 2.5 beats after each point: its dead ranges start 1.5 beats
   after the first missing beat was due. Dead ranges inside an off period are not reported.
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.em_off AS
  WITH
    beat AS (
      SELECT
        make_interval(secs => CASE current_database() WHEN 'tem' THEN 120 ELSE 60 END) AS nominal,
        '2000-01-01'::TIMESTAMPTZ AS agg_start  -- before any data
    ),

    -- data is read per parameter (LATERAL): instrument_id and param_id are then constants for the scan, so
    -- TimescaleDB skips compressed batches of other parameters
    heartbeat AS (
      SELECT
        p.instrument_id,
        h.hb,
        h.sa
      FROM
        events.parameters p
        CROSS JOIN beat b
        CROSS JOIN LATERAL (
          SELECT
            heartbeat_agg(x.time, b.agg_start, now() - b.agg_start, 2.5 * b.nominal) AS hb,
            state_agg(x.time, x.value_num::BIGINT) AS sa
          FROM
            events.data x
          WHERE
            x.instrument_id = p.instrument_id
            AND x.param_id = p.param_id
        ) h
      WHERE
        p.component = 'Server'
        AND p.param_name = 'Value'
    ),

    off AS (
      SELECT
        h.instrument_id,
        o.start_time,
        o.end_time
      FROM
        heartbeat h
        CROSS JOIN beat b
        CROSS JOIN LATERAL interpolated_state_periods(h.sa, 0::BIGINT, b.agg_start, now() - b.agg_start, NULL) o
    )

  SELECT
    instrument_id,
    start_time,
    end_time,
    'off' AS state
  FROM
    off

  UNION ALL

  SELECT
    h.instrument_id,
    g.start - 1.5 * b.nominal AS start_time,
    g.end AS end_time,
    'down' AS state
  FROM
    heartbeat h
    CROSS JOIN beat b
    CROSS JOIN LATERAL dead_ranges(h.hb) g
  WHERE
    g.start > b.agg_start  -- before the first point
    AND g.end < now()  -- after the last point
    AND NOT EXISTS (
      SELECT
      FROM off o
      WHERE o.instrument_id = h.instrument_id
        AND g.start >= o.start_time
        AND g.start < o.end_time
    )

  ORDER BY
    instrument_id,
    start_time