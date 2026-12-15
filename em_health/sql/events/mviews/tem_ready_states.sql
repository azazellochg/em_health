/* Create a materialized view of TEM ready periods for the fleet overview. An instrument is ready when its
   server is on (outside em_off), FegState is Operate (or IGPf on for a cold FEG), HTTankState is On and
   VacuumState is All Vacuum (opened or closed). The states are logged when they change (and on most instruments
   hourly): a value holds until the next point. state is:
   - acquiring: an EPU or Tomo session while the server is on, whatever the states: the instrument is working
     (Krios 4 logs VacuumState Busy for hours after a buffer pump-out while it acquires). Sessions are
     refreshed every 12 h, so the last hours can show another state instead
   - ready
   - cryo cycle: not ready during a column cryo cycle (tem_cryocycles Column, Microscope on the Tundra
     SemiAutomatedLoader): planned, not a fault
   - not ready: the server is on but a state fails. Ignored:
     - VacuumState failures under 10 s (Busy around valve operations, hundreds of times a month)
     - FegState Stopping Emission, Flashing and Ramping under 3 min: the cold FEG flash cycle (up to about
       2.5 min) and the emission ramping of other FEGs (Operate, Ramping, Operate, under a minute)
     - all states for 5 min after a server start (end of an em_off period): HT goes Off, Ready, On
     - VacuumState for 2 min after a column cryo cycle: it is Busy for about 1-2 min after the cycle ends
     Not ready periods under 30 s count as ready. reason lists the failing states in the period, e.g.
     'Source: Off, HT: Off'
   - off, no data: the em_off periods (off and down)
   The periods run from the first to the last server heartbeat of each instrument. An em_off period still
   going on at the refresh ends at the refresh time.
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.tem_ready_states AS
  WITH
    state_params AS (
      SELECT
        instrument_id,
        param_id,
        enum_id,
        CASE lower(param_name)
          WHEN 'vacuumstate' THEN 'Vacuum'
          WHEN 'fegstate' THEN 'Source'
          WHEN 'httankstate' THEN 'HT'
          ELSE 'Server'
        END AS signal,
        -- a cold FEG (FegState has a Flashing member) stops emission 12 h after its last flash and waits in
        -- IGPf on until it is flashed again: not a fault, it counts as Operate
        EXISTS (
          SELECT 1
          FROM events.enum_values e
          WHERE e.enum_id = p.enum_id AND e.member_name = 'Flashing'
        ) AS cold_feg
      FROM
        events.parameters p
      WHERE
        is_active
        AND (
          (lower(component) = 'server' AND lower(param_name) = 'value')
          OR lower(param_name) IN ('vacuumstate', 'httankstate')
          -- Glacios and Tundra also log the extraction mode (Standard/Low) as FegState
          OR (lower(param_name) = 'fegstate' AND lower(display_name) = 'feg state')
        )
    ),

    -- first to last server heartbeat
    spans AS (
      SELECT
        sp.instrument_id,
        tstzrange(f.time, l.time) AS span
      FROM
        state_params sp
        CROSS JOIN LATERAL (
          SELECT time FROM events.data d
          WHERE d.instrument_id = sp.instrument_id AND d.param_id = sp.param_id
          ORDER BY time LIMIT 1
        ) f
        CROSS JOIN LATERAL (
          SELECT time FROM events.data d
          WHERE d.instrument_id = sp.instrument_id AND d.param_id = sp.param_id
          ORDER BY time DESC LIMIT 1
        ) l
      WHERE
        sp.signal = 'Server'
    ),

    -- each state value holds until the next point, the last one until the last heartbeat
    points AS (
      SELECT
        sp.instrument_id,
        sp.signal,
        e.member_name AS label,
        tstzrange(
          d.time,
          COALESCE(LEAD(d.time) OVER (PARTITION BY sp.instrument_id, sp.signal ORDER BY d.time), upper(s.span))
        ) AS r,
        CASE sp.signal
          WHEN 'Vacuum' THEN e.member_name IN ('All Vacuum [Closed]', 'AllVacuumColumnValvesClosed',
                                               'AllVacuum_LinersClosed', 'All Vacuum [Opened]',
                                               'AllVacuumColumnValvesOpened', 'AllVacuum_LinersOpened')
          WHEN 'Source' THEN e.member_name = 'Operate' OR (sp.cold_feg AND e.member_name = 'IGPf on')
          WHEN 'HT' THEN e.member_name = 'On'
        END IS TRUE AS ok
      FROM
        state_params sp
        JOIN spans s
          ON s.instrument_id = sp.instrument_id
        -- LATERAL with a constant param_id per loop skips compressed batches of other params,
        -- OFFSET 0 keeps the planner from flattening it back into a join
        CROSS JOIN LATERAL (
          SELECT d.time, d.value_num
          FROM events.data d
          WHERE d.instrument_id = sp.instrument_id
            AND d.param_id = sp.param_id
            AND d.time <= upper(s.span)
          OFFSET 0
        ) d
        LEFT JOIN events.enum_values e
          ON e.enum_id = sp.enum_id
          AND e.value = d.value_num
      WHERE
        sp.signal <> 'Server'
    ),

    -- ignored: all states 5 min after a server start (end of an em_off period), VacuumState 2 min after a
    -- column cryo cycle
    ignored AS (
      SELECT
        instrument_id,
        signal,
        range_agg(r) AS ranges
      FROM (
        SELECT o.instrument_id, s.signal, tstzrange(o.end_time, o.end_time + '5 minutes'::INTERVAL) AS r
        FROM events.em_off o
          CROSS JOIN (VALUES ('Vacuum'), ('Source'), ('HT')) s(signal)
        UNION ALL
        SELECT instrument_id, 'Vacuum', tstzrange(end_time, end_time + '2 minutes'::INTERVAL)
        FROM events.tem_cryocycles
        WHERE param_name IN ('Column', 'Microscope')
      ) x
      GROUP BY
        instrument_id,
        signal
    ),

    -- failures of each state (any failing value)
    stretches AS (
      SELECT
        instrument_id,
        signal,
        unnest(range_agg(r)) AS f
      FROM
        points
      WHERE
        NOT ok
      GROUP BY
        instrument_id,
        signal
    ),

    -- cold FEG flash cycle and emission ramping
    flash AS (
      SELECT
        instrument_id,
        range_agg(r) AS ranges
      FROM
        points
      WHERE
        signal = 'Source'
        AND label IN ('Stopping Emission', 'Flashing', 'Ramping')
      GROUP BY
        instrument_id
    ),

    -- counted failures: without Vacuum failures under 10 s, Source flash/ramping under 3 min and the ignored ranges
    failures AS (
      SELECT
        s.instrument_id,
        s.signal,
        range_agg(s.f) - COALESCE(i.ranges, '{}') AS ranges
      FROM
        stretches s
        LEFT JOIN ignored i
          ON i.instrument_id = s.instrument_id
          AND i.signal = s.signal
        LEFT JOIN flash fl
          ON fl.instrument_id = s.instrument_id
      WHERE
        NOT (s.signal = 'Vacuum' AND upper(s.f) - lower(s.f) < '10 seconds'::INTERVAL)
        AND NOT (s.signal = 'Source' AND upper(s.f) - lower(s.f) < '3 minutes'::INTERVAL
                 AND COALESCE(fl.ranges @> s.f, FALSE))
      GROUP BY
        s.instrument_id,
        s.signal,
        i.ranges
    ),

    -- failing values inside the counted failures, for the reason of the not ready periods. MATERIALIZED: the
    -- LATERAL below would recompute it for each period
    failing AS MATERIALIZED (
      SELECT
        p.instrument_id,
        p.signal || ': ' || COALESCE(p.label, 'unknown') AS reason,
        range_agg(p.r) * f.ranges AS ranges
      FROM
        points p
        JOIN failures f
          ON f.instrument_id = p.instrument_id
          AND f.signal = p.signal
          AND f.ranges && p.r
      WHERE
        NOT p.ok
      GROUP BY
        p.instrument_id,
        p.signal,
        p.label,
        f.ranges
    ),

    off_ranges AS (
      SELECT
        instrument_id,
        range_agg(tstzrange(start_time, end_time)) AS ranges
      FROM
        events.em_off
      GROUP BY
        instrument_id
    ),

    session_ranges AS (
      SELECT
        instrument_id,
        range_agg(tstzrange(start_time, end_time)) AS ranges
      FROM (
        SELECT instrument_id, start_time, end_time FROM events.epu_sessions
        UNION ALL
        SELECT instrument_id, start_time, end_time FROM events.tomo_sessions
      ) s
      GROUP BY
        instrument_id
    ),

    cryo_ranges AS (
      SELECT
        instrument_id,
        range_agg(tstzrange(start_time, end_time)) AS ranges
      FROM
        events.tem_cryocycles
      WHERE
        param_name IN ('Column', 'Microscope')
      GROUP BY
        instrument_id
    ),

    all_ok AS (
      SELECT
        s.instrument_id,
        tstzmultirange(s.span) - COALESCE(o.ranges, '{}') AS server_on,
        tstzmultirange(s.span) - COALESCE(fr.ranges, '{}') - COALESCE(o.ranges, '{}') AS ok,
        COALESCE(ss.ranges, '{}') AS sessions,
        COALESCE(c.ranges, '{}') AS cryo
      FROM
        spans s
        LEFT JOIN off_ranges o
          ON o.instrument_id = s.instrument_id
        LEFT JOIN (
          SELECT instrument_id, range_agg(ranges) AS ranges
          FROM failures
          GROUP BY instrument_id
        ) fr
          ON fr.instrument_id = s.instrument_id
        LEFT JOIN session_ranges ss
          ON ss.instrument_id = s.instrument_id
        LEFT JOIN cryo_ranges c
          ON c.instrument_id = s.instrument_id
    ),

    -- not ready periods under 30 s (outside sessions and cryo cycles) count as ready
    ready AS (
      SELECT
        a.instrument_id,
        a.server_on,
        a.ok + COALESCE(short.ranges, '{}') AS ready,
        a.sessions,
        a.cryo
      FROM
        all_ok a
        LEFT JOIN LATERAL (
          SELECT range_agg(r) AS ranges
          FROM unnest(a.server_on - a.ok - a.sessions - a.cryo) r
          WHERE upper(r) - lower(r) < '30 seconds'::INTERVAL
        ) short ON TRUE
    ),

    -- acquiring first, then ready, cryo cycle and not ready
    periods AS (
      SELECT instrument_id, 'acquiring' AS state, unnest(server_on * sessions) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'ready' AS state, unnest(ready - sessions) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'cryo cycle' AS state, unnest((server_on - ready - sessions) * cryo) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'not ready' AS state, unnest(server_on - ready - sessions - cryo) AS r FROM ready
    )

  SELECT
    p.instrument_id,
    lower(p.r) AS start_time,
    upper(p.r) AS end_time,
    p.state,
    x.reason
  FROM
    periods p
    LEFT JOIN LATERAL (
      SELECT string_agg(f.reason, ', ' ORDER BY f.reason) AS reason
      FROM failing f
      WHERE p.state = 'not ready'
        AND f.instrument_id = p.instrument_id
        AND f.ranges && p.r
    ) x ON TRUE

  UNION ALL

  SELECT
    instrument_id,
    start_time,
    end_time,
    CASE state WHEN 'off' THEN 'off' ELSE 'no data' END AS state,
    NULL AS reason
  FROM
    events.em_off

  ORDER BY
    instrument_id,
    start_time
