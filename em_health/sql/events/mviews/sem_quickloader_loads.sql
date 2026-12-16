/* Create a materialized view of Quickloader loads (Aquilos): one row per sample load. The Quickloader logs no valve
   or action parameters, only its pressure gauge (Quickloader.QLG, Pa). A Quickloader action shows as a chamber
   vacuum interlock BAD period (Interlocks.VacChamberInterlock), less than 1 h. It is a load when:
   - the Quickloader was vented before (the last QLG value >= 50 kPa): it is pumped from atmosphere
   - the gate valve opens for more than 5 s: QLG below 1 Pa (the Quickloader alone stays at ~240 Pa until the
     gate opens to the chamber) more than 5 s before the interlock is OK again
   - the Quickloader is not vented right after (no QLG >= 50 kPa from 30 s before to 60 s after the interlock is
     OK): that is an unload
   Actions where the gate does not open (the empty Quickloader pumped after an unload) and unloads are not counted.
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.sem_quickloader_loads AS
  WITH
    params AS (
      SELECT
        q.instrument_id,
        q.param_id AS qlg_id,
        il.param_id AS interlock_id,
        ev.value AS bad
      FROM
        events.parameters q
        JOIN events.parameters il ON il.instrument_id = q.instrument_id
          AND il.param_name = 'Interlocks.VacChamberInterlock'
        JOIN events.enum_values ev ON ev.enum_id = il.enum_id
          AND ev.member_name = 'Interlock BAD'
      WHERE
        q.param_name = 'Quickloader.QLG'
    ),

    -- LATERAL per parameter: TimescaleDB skips compressed batches of other parameters, OFFSET 0 keeps it a LATERAL
    interlock AS (
      SELECT
        p.instrument_id,
        p.qlg_id,
        d.time,
        d.value_num = p.bad AS is_bad,
        LAG(d.value_num = p.bad) OVER w AS was_bad,
        LEAD(d.value_num = p.bad) OVER w AS next_bad,
        LEAD(d.time) OVER w AS next_time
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
            AND x.param_id = p.interlock_id
          OFFSET 0
        ) d
      WINDOW w AS (PARTITION BY p.instrument_id ORDER BY d.time)
    ),

    actions AS (
      SELECT
        instrument_id,
        qlg_id,
        time AS start_time,
        next_time AS end_time
      FROM
        interlock
      WHERE
        is_bad
        AND was_bad IS DISTINCT FROM TRUE
        AND NOT next_bad
        AND next_time < time + INTERVAL '1 hour'
    )

  SELECT
    a.instrument_id,
    a.start_time AS time
  FROM
    actions a
    CROSS JOIN LATERAL (
      SELECT
        x.value_num AS before
      FROM
        events.data x
      WHERE
        x.instrument_id = a.instrument_id
        AND x.param_id = a.qlg_id
        AND x.time <= a.start_time
      ORDER BY
        x.time DESC
      LIMIT 1
    ) b
    CROSS JOIN LATERAL (
      SELECT
        MIN(x.time) FILTER (WHERE x.value_num < 1) AS gate_open,
        BOOL_OR(x.value_num >= 50000 AND x.time >= a.end_time - INTERVAL '30 seconds') AS vented
      FROM
        events.data x
      WHERE
        x.instrument_id = a.instrument_id
        AND x.param_id = a.qlg_id
        AND x.time > a.start_time
        AND x.time <= a.end_time + INTERVAL '60 seconds'
    ) s
  WHERE
    b.before >= 50000
    AND s.gate_open < a.end_time - INTERVAL '5 seconds'
    AND s.vented IS NOT TRUE
  ORDER BY
    a.instrument_id,
    a.start_time
