/* Create a materialized view of SEM ready periods for the fleet overview. An instrument is ready when its
   server is on (outside em_off) and:
   - Chamber.StateSC is Pumped (Uninitialized points, logged at each xT start, are skipped)
   - FEG ExternalStateParameter is OPERATE
   - the FIB source is on: PlasmaSourceStateParameter On (plasma FIB), ExternalStateFIBParameter Idle, Acquiring,
     Maintain or Heatingonrequest (Ga FIB). A disabled Ga source has to be heated first: not ready
   - autoloader systems: ColumnTemperatureState is Cryo or Room. Undefined points are skipped: xT logs Undefined
     at each start and often does not log the state again, the column stays in its previous state
   The states are logged when they change: a value holds until the next point. state is:
   - acquiring: the e-beam or the i-beam is unblanked or the FLM is running (sem_beam_daily, fib_beam_daily,
     flm_beam_daily) while the server is on, whatever the states. Gaps under 1 min between beam periods are merged.
     The caggs are refreshed daily, so the last hours can show another state instead
   - cryo cycle: a column cryo cycle, warm-up or cool-down (autoloader systems), or a cryo stage warm-up or
     cool-down (Aquilos) from sem_cryocycles: planned, not a fault. It comes before ready: the stage temperature is
     no ready condition
   - ready
   - not ready: the server is on but a condition fails. A failure shorter than 3 min is ignored (outside
     acquiring and cryo cycles). reason lists the failing states that lasted at least 3 min, e.g. 'FIB: Disabled'.
     It is empty before the first point of a state parameter and for a short restart (each state under 3 min)
   - off, no data: the em_off periods (off and down)
   The periods run from the first to the last server heartbeat of each instrument. An em_off period still
   going on at the refresh ends at the refresh time.
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.sem_ready_states AS
  WITH
    state_params AS (
      SELECT
        instrument_id,
        param_id,
        enum_id,
        CASE
          WHEN lower(param_name) = 'chamber.statesc' THEN 'Chamber'
          WHEN lower(param_name) = 'externalstateparameter' THEN 'FEG'
          WHEN lower(param_name) IN ('plasmasourcestateparameter', 'externalstatefibparameter') THEN 'FIB'
          WHEN lower(param_name) = 'columntemperaturestate' THEN 'Column'
          ELSE 'server'
        END AS signal
      FROM
        events.parameters p
      WHERE
        is_active
        AND (
          (lower(component) = 'server' AND lower(param_name) = 'value')
          OR lower(param_name) IN ('chamber.statesc', 'externalstateparameter', 'plasmasourcestateparameter',
                                   'externalstatefibparameter', 'columntemperaturestate')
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
        sp.signal = 'server'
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
          WHEN 'Chamber' THEN e.member_name = 'Pumped'
          WHEN 'FEG' THEN e.member_name = 'OPERATE'
          WHEN 'FIB' THEN e.member_name IN ('On', 'Idle', 'Acquiring', 'Maintain', 'Heatingonrequest')
          WHEN 'Column' THEN e.member_name IN ('Cryo', 'Room')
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
            AND (sp.signal NOT IN ('Chamber', 'Column') OR d.value_num <> 0)  -- Uninitialized, Undefined
          OFFSET 0
        ) d
        LEFT JOIN events.enum_values e
          ON e.enum_id = sp.enum_id
          AND e.value = d.value_num
      WHERE
        sp.signal <> 'server'
    ),

    -- the Column condition applies only to instruments that log ColumnTemperatureState
    ok_ranges AS (
      SELECT
        instrument_id,
        COALESCE(range_agg(r) FILTER (WHERE signal = 'Chamber' AND ok), '{}')
          * COALESCE(range_agg(r) FILTER (WHERE signal = 'FEG' AND ok), '{}')
          * COALESCE(range_agg(r) FILTER (WHERE signal = 'FIB' AND ok), '{}')
          * CASE
              WHEN bool_or(signal = 'Column') THEN COALESCE(range_agg(r) FILTER (WHERE signal = 'Column' AND ok), '{}')
              ELSE '{(,)}'::tstzmultirange
            END AS ok
      FROM
        points
      GROUP BY
        instrument_id
    ),

    -- failures of each state (any failing value) lasting at least 3 min
    long_failures AS (
      SELECT
        instrument_id,
        signal,
        range_agg(f) AS ranges
      FROM (
        SELECT instrument_id, signal, unnest(range_agg(r)) AS f
        FROM points
        WHERE NOT ok
        GROUP BY instrument_id, signal
      ) x
      WHERE
        upper(f) - lower(f) >= '3 minutes'::INTERVAL
      GROUP BY
        instrument_id,
        signal
    ),

    -- failing states lasting at least 3 min inside the long failures, for the reason of the not ready
    -- periods. MATERIALIZED: the LATERAL below would recompute it for each period
    failing AS MATERIALIZED (
      SELECT
        instrument_id,
        reason,
        range_agg(stretch) AS ranges
      FROM (
        SELECT
          p.instrument_id,
          p.signal || ': ' || COALESCE(p.label, 'unknown') AS reason,
          unnest(range_agg(p.r)) AS stretch
        FROM
          points p
          JOIN long_failures l
            ON l.instrument_id = p.instrument_id
            AND l.signal = p.signal
            AND l.ranges @> p.r
        WHERE
          NOT p.ok
        GROUP BY
          p.instrument_id,
          p.signal,
          p.label
      ) x
      WHERE
        upper(stretch) - lower(stretch) >= '3 minutes'::INTERVAL
      GROUP BY
        instrument_id,
        reason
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
    beam_ranges AS (
      SELECT
        b.instrument_id,
        range_agg(tstzrange(s.start_time, s.end_time)) AS ranges
      FROM
        beam_days b
        CROSS JOIN LATERAL interpolated_state_periods(
          b.agg, b.on_state, b.day, LEAST(INTERVAL '1 day', now() - b.day), b.prev_agg
        ) s
      GROUP BY
        b.instrument_id
    ),

    -- gaps under 1 min between beam periods are part of the acquisition
    acquiring_ranges AS (
      SELECT
        b.instrument_id,
        b.ranges + COALESCE(g.ranges, '{}') AS ranges
      FROM
        beam_ranges b
        LEFT JOIN LATERAL (
          SELECT range_agg(r) AS ranges
          FROM unnest(tstzmultirange(range_merge(b.ranges)) - b.ranges) r
          WHERE upper(r) - lower(r) < '1 minute'::INTERVAL
        ) g ON TRUE
    ),

    cryo_ranges AS (
      SELECT
        instrument_id,
        range_agg(tstzrange(start_time, end_time)) AS ranges
      FROM
        events.sem_cryocycles
      WHERE
        param_name IN ('Column', 'CryoStage')
      GROUP BY
        instrument_id
    ),

    all_ok AS (
      SELECT
        s.instrument_id,
        tstzmultirange(s.span) - COALESCE(f.ranges, '{}') AS server_on,
        (tstzmultirange(s.span) * COALESCE(o.ok, '{}')) - COALESCE(f.ranges, '{}') AS ok,
        COALESCE(a.ranges, '{}') AS acquiring,
        COALESCE(c.ranges, '{}') AS cryo
      FROM
        spans s
        LEFT JOIN ok_ranges o
          ON o.instrument_id = s.instrument_id
        LEFT JOIN off_ranges f
          ON f.instrument_id = s.instrument_id
        LEFT JOIN acquiring_ranges a
          ON a.instrument_id = s.instrument_id
        LEFT JOIN cryo_ranges c
          ON c.instrument_id = s.instrument_id
    ),

    -- failures shorter than 3 min (outside acquiring and cryo cycles) count as ready
    ready AS (
      SELECT
        a.instrument_id,
        a.server_on,
        a.ok + COALESCE(short.ranges, '{}') AS ready,
        a.acquiring,
        a.cryo
      FROM
        all_ok a
        LEFT JOIN LATERAL (
          SELECT range_agg(r) AS ranges
          FROM unnest(a.server_on - a.ok - a.acquiring - a.cryo) r
          WHERE upper(r) - lower(r) < '3 minutes'::INTERVAL
        ) short ON TRUE
    ),

    -- acquiring first, then cryo cycle, ready and not ready
    periods AS (
      SELECT instrument_id, 'acquiring' AS state, unnest(server_on * acquiring) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'cryo cycle' AS state, unnest((server_on - acquiring) * cryo) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'ready' AS state, unnest(server_on * ready - acquiring - cryo) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'not ready' AS state, unnest(server_on - ready - acquiring - cryo) AS r FROM ready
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
