/* Create a materialized view of the daily autoloader base pressure (PPal) of each SEM (Arctis).
   PPal counts only while the TMPal pump is on (Autoloader.TMPal.State On) at a speed of at least 85 %
   (Autoloader.TMP), the autoloader dewar is at 85 K or colder and the server
   is on (outside em_off). The pump state, speed and dewar temperature are logged when they change: a value holds
   until the next point. In these periods the last known PPal value is taken every 10 min and the median of these
   samples per day is the base pressure.
   The periods end at the last PPal point of the instrument.
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.sem_ppal_base_daily AS
  WITH
    params AS (
      SELECT
        instrument_id,
        param_id,
        enum_id,
        lower(param_name) AS name
      FROM
        events.parameters
      WHERE
        lower(param_name) IN ('autoloader.ppal', 'autoloader.tmpal.state', 'autoloader.tmp', 'taldwr')
    ),

    -- LATERAL per parameter: TimescaleDB skips compressed batches of other parameters, OFFSET 0 keeps it a LATERAL
    points AS (
      SELECT
        p.instrument_id,
        p.name,
        d.time,
        d.value_num,
        e.member_name,
        LEAD(d.time) OVER (PARTITION BY p.instrument_id, p.name ORDER BY d.time) AS next_time
      FROM
        params p
        CROSS JOIN LATERAL (
          SELECT
            x.time,
            x.value_num
          FROM
            events.data x
          WHERE
            x.instrument_id = p.instrument_id
            AND x.param_id = p.param_id
          OFFSET 0
        ) d
        LEFT JOIN events.enum_values e
          ON e.enum_id = p.enum_id
          AND e.value = d.value_num
    ),

    last_ppal AS (
      SELECT
        instrument_id,
        MAX(time) AS last_time
      FROM
        points
      WHERE
        name = 'autoloader.ppal'
      GROUP BY
        instrument_id
    ),

    -- pump running at speed, cold dewar, server on
    base_periods AS (
      SELECT
        s.instrument_id,
        range_agg(tstzrange(s.time, LEAST(s.next_time, l.last_time)))
          FILTER (WHERE s.name = 'autoloader.tmpal.state' AND s.member_name = 'On')
        * range_agg(tstzrange(s.time, LEAST(s.next_time, l.last_time)))
          FILTER (WHERE s.name = 'autoloader.tmp' AND s.value_num >= 85)
        * range_agg(tstzrange(s.time, LEAST(s.next_time, l.last_time)))
          FILTER (WHERE s.name = 'taldwr' AND s.value_num > 0 AND s.value_num <= 85)
        - COALESCE(
          (
            SELECT range_agg(tstzrange(o.start_time, o.end_time))
            FROM events.em_off o
            WHERE o.instrument_id = s.instrument_id
          ),
          '{}'::tstzmultirange
        ) AS periods
      FROM
        points s
        JOIN last_ppal l
          ON l.instrument_id = s.instrument_id
      WHERE
        s.name <> 'autoloader.ppal'
        AND s.time <= l.last_time
      GROUP BY
        s.instrument_id
    ),

    -- the 10 min grid points inside the periods
    grid AS (
      SELECT
        b.instrument_id,
        g.time
      FROM
        base_periods b
        CROSS JOIN LATERAL unnest(b.periods) AS r(period)
        CROSS JOIN LATERAL generate_series(
          time_bucket('10 minutes', lower(r.period)), upper(r.period), '10 minutes'::INTERVAL
        ) AS g(time)
      WHERE
        r.period @> g.time
    ),

    -- grid and PPal points sorted together (a PPal point at a grid time comes first): each grid point takes the value
    -- of the last PPal point before it
    merged AS (
      SELECT
        instrument_id,
        time,
        value_num,
        is_grid,
        COUNT(value_num) OVER (PARTITION BY instrument_id ORDER BY time, is_grid) AS ppal_id
      FROM (
        SELECT instrument_id, time, NULL::DOUBLE PRECISION AS value_num, TRUE AS is_grid
        FROM grid
        UNION ALL
        SELECT instrument_id, time, value_num, FALSE
        FROM points
        WHERE name = 'autoloader.ppal'
      ) u
    ),

    samples AS (
      SELECT
        instrument_id,
        time,
        is_grid,
        FIRST_VALUE(value_num) OVER (PARTITION BY instrument_id, ppal_id ORDER BY time, is_grid) AS pressure
      FROM
        merged
    )

  SELECT
    time_bucket('1 day', time) AS day,
    instrument_id,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY pressure) AS base_pressure
  FROM
    samples
  WHERE
    is_grid
    AND pressure IS NOT NULL
  GROUP BY
    1,
    2
  ORDER BY
    instrument_id,
    day
