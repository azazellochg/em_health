/* Create a materialized view of FIB/SEM source replacements: one row per replacement of the FIB (LMIS/PFIB) or
   FEG source. The source age counter (s: SourceAgeParameter or OperatingTimeFIBParameter on the FIB,
   OperateTimeFEGParameter on the FEG) is reset when the source is replaced. A replacement is a drop from a non-zero
   value to 0 or below half: after a restart the counter can come back a little lower (a restored value), which is
   not a replacement. age_at_replacement (s) is the last value before the drop: the age of the replaced source.
   heats_at_replacement: the number of heatings of the replaced LMIS. The heat counter (TotalLifetimeHeatsParameter)
   restarts at 0 with each source, within hours of the age counter: its last value before the drop closest to the
   replacement (within 1 day). Instruments without it log a Heat step in the FIB Internal State: the heatings since
   the previous replacement, a Heat less than 30 min after the previous one is part of the same heating. NULL for
   the FEG, the plasma FIB (no heat counter or Heat state) and a first replacement without a heat counter (the
   source was installed before the data starts).
   A cagg can't do this: it does not see the value before the first point of a day.
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.fibsem_source_replacements AS
  WITH
    counter_params AS (
      SELECT
        instrument_id,
        param_id,
        component
      FROM
        events.parameters
      WHERE
        (component = 'FIB' AND param_name IN ('SourceAgeParameter', 'OperatingTimeFIBParameter'))
        OR (component = 'FEG' AND param_name = 'OperateTimeFEGParameter')
    ),

    -- LATERAL per parameter: TimescaleDB skips compressed batches of other parameters. The window runs per
    -- parameter inside it, newest first like the compressed data: LEAD over time DESC is the previous value
    points AS (
      SELECT
        cp.instrument_id,
        cp.component,
        d.time,
        d.value_num,
        d.prev_value
      FROM
        counter_params cp
        CROSS JOIN LATERAL (
          SELECT
            x.time,
            x.value_num,
            LEAD(x.value_num) OVER (ORDER BY x.time DESC) AS prev_value
          FROM
            events.data x
          WHERE
            x.instrument_id = cp.instrument_id
            AND x.param_id = cp.param_id
        ) d
    ),

    replacements AS (
      SELECT
        instrument_id,
        component,
        time AS replaced_at,
        prev_value AS age_at_replacement,
        LAG(time) OVER (PARTITION BY instrument_id, component ORDER BY time) AS prev_replaced_at
      FROM
        points
      WHERE
        prev_value > 0
        AND value_num < prev_value / 2
    ),

    heat_counter_drops AS (
      SELECT
        instrument_id,
        time,
        prev_value
      FROM (
        SELECT
          p.instrument_id,
          d.time,
          d.value_num,
          LAG(d.value_num) OVER (PARTITION BY p.instrument_id ORDER BY d.time) AS prev_value
        FROM
          events.parameters p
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
        WHERE
          p.component = 'FIB'
          AND p.param_name = 'TotalLifetimeHeatsParameter'
      ) c
      WHERE
        value_num < prev_value
    ),

    -- the Internal State Heat value on instruments without a heat counter
    heat_states AS (
      SELECT
        p.instrument_id,
        p.param_id,
        ev.value
      FROM
        events.parameters p
        JOIN events.enum_values ev ON ev.enum_id = p.enum_id
      WHERE
        p.component = 'FIB'
        AND p.param_name = 'SteadfastInternalStateFIBParameter'
        AND ev.member_name = 'Heat'
        AND NOT EXISTS (
          SELECT
            1
          FROM
            events.parameters c
          WHERE
            c.instrument_id = p.instrument_id
            AND c.component = 'FIB'
            AND c.param_name = 'TotalLifetimeHeatsParameter'
        )
    ),

    heat_entries AS (
      SELECT
        instrument_id,
        time,
        LAG(time) OVER (PARTITION BY instrument_id ORDER BY time) AS prev_time
      FROM (
        SELECT
          hs.instrument_id,
          d.time,
          d.value_num = hs.value AS is_heat,
          LAG(d.value_num = hs.value) OVER (PARTITION BY hs.instrument_id ORDER BY d.time) AS was_heat
        FROM
          heat_states hs
          CROSS JOIN LATERAL (
            SELECT
              x.time,
              x.value_num
            FROM
              events.data x
            WHERE
              x.instrument_id = hs.instrument_id
              AND x.param_id = hs.param_id
            OFFSET 0
          ) d
      ) s
      WHERE
        is_heat
        AND was_heat IS DISTINCT FROM TRUE
    ),

    heatings AS (
      SELECT
        instrument_id,
        time
      FROM
        heat_entries
      WHERE
        prev_time IS NULL
        OR time >= prev_time + INTERVAL '30 minutes'
    )

  SELECT
    r.instrument_id,
    r.component,
    r.replaced_at,
    r.age_at_replacement,
    CASE
      WHEN r.component = 'FIB' THEN
        COALESCE(
          (
            SELECT
              h.prev_value
            FROM
              heat_counter_drops h
            WHERE
              h.instrument_id = r.instrument_id
              AND h.time BETWEEN r.replaced_at - INTERVAL '1 day' AND r.replaced_at + INTERVAL '1 day'
            ORDER BY
              ABS(EXTRACT(EPOCH FROM h.time - r.replaced_at))
            LIMIT 1
          ),
          (
            SELECT
              COUNT(*)
            FROM
              heatings h
            WHERE
              h.instrument_id = r.instrument_id
              AND h.time > r.prev_replaced_at
              AND h.time <= r.replaced_at
            HAVING
              r.prev_replaced_at IS NOT NULL
              AND EXISTS (SELECT 1 FROM heat_states hs WHERE hs.instrument_id = r.instrument_id)
          )
        )
    END AS heats_at_replacement
  FROM
    replacements r
  ORDER BY
    r.instrument_id,
    r.component,
    r.replaced_at