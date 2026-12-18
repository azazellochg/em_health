/* Create a materialized view of SEM ready periods for the fleet overview. An instrument is ready when its
   server is on (outside em_off) and:
   - Chamber.StateSC is Pumped (Uninitialized points, logged at each xT start, are skipped)
   - FEG ExternalStateParameter is OPERATE
   - the FIB source is on: PlasmaSourceStateParameter On (plasma FIB), ExternalStateFIBParameter Maintain, Idle,
     Acquiring (heating up) or Heatingonrequest (Ga FIB). A disabled Ga source is not ready
   - autoloader systems: ColumnTemperatureState is Cryo or Room. Undefined points are skipped: xT logs Undefined
     at each start and often does not log the state again, the column stays in its previous state
   The states are logged when they change: a value holds until the next point. state is:
   - acquiring: an acquisition period (sem_acquiring_periods: a beam in use) while the server is on, whatever the
     states. The refresh job refreshes sem_acquiring_periods (from the real-time beam caggs), em_off and
     sem_cryocycles first
   - cryo cycle: a column cryo cycle, warm-up or cool-down (autoloader systems), or a cryo stage warm-up or
     cool-down (Aquilos) from sem_cryocycles: planned, not a fault. It comes before ready: the stage temperature is
     no ready condition
   - ready
   - not ready: the server is on but a state fails. Ignored:
     - all states for 5 min after a server start (end of an em_off period)
     - plasma FIB: 5 min from the start of each purge (gas change), WaitingForHtEnable followed by On (HM often
       logs the On only at the hourly re-log)
     - Chamber: 2 min from each Quickloader transfer (Interlocks.VacChamberInterlock goes BAD with Quickloader.QLG
       logging within 2 min, Busy or Unknown for about 1 min), Busy, Unknown or Pumping under 3 min starting
       within 60 s after a Chamber.Mode switch (Hivac <-> Lovac, sputtering)
     Not ready periods under 30 s count as ready. reason lists the failing states in the period, e.g.
     'FIB: Disabled, FEG: OFF'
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
        END AS signal,
        lower(param_name) = 'externalstatefibparameter' AS ga_fib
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
          WHEN 'FIB' THEN
            CASE
              WHEN sp.ga_fib THEN e.member_name IN ('Maintain', 'Idle', 'Acquiring', 'Heatingonrequest')
              ELSE e.member_name = 'On'
            END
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

    -- FIB states in runs of the same value, with the value of the next run
    fib_runs AS (
      SELECT
        instrument_id,
        label,
        r,
        LEAD(label) OVER (PARTITION BY instrument_id ORDER BY lower(r)) AS next_label
      FROM (
        SELECT
          instrument_id,
          label,
          tstzrange(MIN(lower(r)), MAX(upper(r))) AS r
        FROM (
          SELECT
            instrument_id,
            label,
            r,
            COUNT(*) FILTER (WHERE new_run) OVER (PARTITION BY instrument_id ORDER BY lower(r)) AS run
          FROM (
            SELECT
              instrument_id,
              label,
              r,
              label IS DISTINCT FROM LAG(label) OVER (PARTITION BY instrument_id ORDER BY lower(r)) AS new_run
            FROM points
            WHERE signal = 'FIB'
          ) x
        ) y
        GROUP BY
          instrument_id,
          label,
          run
      ) z
    ),

    -- Chamber.Mode switches (Hivac <-> Lovac, during sputtering)
    mode_switches AS (
      SELECT
        instrument_id,
        time
      FROM (
        SELECT
          p.instrument_id,
          d.time,
          d.value_num,
          LAG(d.value_num) OVER (PARTITION BY p.instrument_id ORDER BY d.time) AS prev
        FROM
          events.parameters p
          CROSS JOIN LATERAL (
            SELECT d.time, d.value_num
            FROM events.data d
            WHERE d.instrument_id = p.instrument_id
              AND d.param_id = p.param_id
            OFFSET 0
          ) d
        WHERE
          p.is_active
          AND lower(p.param_name) = 'chamber.mode'
      ) x
      WHERE
        value_num <> prev
    ),

    -- Quickloader transfers: the chamber vacuum interlock goes BAD and the Quickloader gauge logs within 2 min
    ql_transfers AS (
      SELECT
        i.instrument_id,
        i.time
      FROM (
        SELECT
          p.instrument_id,
          d.time,
          e.member_name,
          LAG(e.member_name) OVER (PARTITION BY p.instrument_id ORDER BY d.time) AS prev
        FROM
          events.parameters p
          CROSS JOIN LATERAL (
            SELECT d.time, d.value_num
            FROM events.data d
            WHERE d.instrument_id = p.instrument_id
              AND d.param_id = p.param_id
            OFFSET 0
          ) d
          LEFT JOIN events.enum_values e
            ON e.enum_id = p.enum_id
            AND e.value = d.value_num
        WHERE
          p.is_active
          AND lower(p.param_name) = 'interlocks.vacchamberinterlock'
      ) i
      WHERE
        i.member_name = 'Interlock BAD'
        AND i.prev IS DISTINCT FROM 'Interlock BAD'
        AND EXISTS (
          SELECT 1
          FROM
            events.parameters q
            CROSS JOIN LATERAL (
              SELECT 1
              FROM events.data d
              WHERE d.instrument_id = q.instrument_id
                AND d.param_id = q.param_id
                AND d.time BETWEEN i.time AND i.time + INTERVAL '2 minutes'
              LIMIT 1
            ) x
          WHERE
            q.instrument_id = i.instrument_id
            AND q.is_active
            AND lower(q.param_name) = 'quickloader.qlg'
        )
    ),

    -- Busy, Unknown or Pumping chamber stretches
    chamber_blips AS (
      SELECT
        instrument_id,
        unnest(range_agg(r)) AS r
      FROM
        points
      WHERE
        signal = 'Chamber'
        AND label IN ('Busy', 'Unknown', 'Pumping')
      GROUP BY
        instrument_id
    ),

    ignored AS (
      SELECT
        instrument_id,
        signal,
        range_agg(r) AS ranges
      FROM (
        -- all states 5 min after a server start
        SELECT o.instrument_id, s.signal, tstzrange(o.end_time, o.end_time + INTERVAL '5 minutes') AS r
        FROM events.em_off o
          CROSS JOIN (VALUES ('Chamber'), ('FEG'), ('FIB'), ('Column')) s(signal)

        UNION ALL

        -- plasma FIB gas change: 5 min from the start of each purge
        SELECT instrument_id, 'FIB', tstzrange(lower(r), lower(r) + INTERVAL '5 minutes')
        FROM points
        WHERE signal = 'FIB' AND label = 'Purging'

        UNION ALL

        -- plasma FIB WaitingForHtEnable followed by On
        SELECT instrument_id, 'FIB', r
        FROM fib_runs
        WHERE label = 'WaitingForHtEnable' AND next_label = 'On'

        UNION ALL

        -- 2 min from each Quickloader transfer
        SELECT instrument_id, 'Chamber', tstzrange(time, time + INTERVAL '2 minutes')
        FROM ql_transfers

        UNION ALL

        -- short chamber blips at a vacuum mode switch
        SELECT b.instrument_id, 'Chamber', b.r
        FROM chamber_blips b
        WHERE upper(b.r) - lower(b.r) < INTERVAL '3 minutes'
          AND EXISTS (
            SELECT 1
            FROM mode_switches m
            WHERE m.instrument_id = b.instrument_id
              AND m.time BETWEEN lower(b.r) - INTERVAL '60 seconds' AND lower(b.r) + INTERVAL '15 seconds'
          )
      ) x
      GROUP BY
        instrument_id,
        signal
    ),

    -- counted failures of each state: any failing value outside the ignored ranges
    failures AS (
      SELECT
        p.instrument_id,
        p.signal,
        range_agg(p.r) - COALESCE(i.ranges, '{}') AS ranges
      FROM
        points p
        LEFT JOIN ignored i
          ON i.instrument_id = p.instrument_id
          AND i.signal = p.signal
      WHERE
        NOT p.ok
      GROUP BY
        p.instrument_id,
        p.signal,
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

    acquiring_ranges AS (
      SELECT
        instrument_id,
        range_agg(tstzrange(start_time, end_time)) AS ranges
      FROM
        events.sem_acquiring_periods
      GROUP BY
        instrument_id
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
        tstzmultirange(s.span) - COALESCE(o.ranges, '{}') AS server_on,
        tstzmultirange(s.span) - COALESCE(fr.ranges, '{}') - COALESCE(o.ranges, '{}') AS ok,
        COALESCE(a.ranges, '{}') AS acquiring,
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
        LEFT JOIN acquiring_ranges a
          ON a.instrument_id = s.instrument_id
        LEFT JOIN cryo_ranges c
          ON c.instrument_id = s.instrument_id
    ),

    -- not ready periods under 30 s (outside acquiring and cryo cycles) count as ready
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
          WHERE upper(r) - lower(r) < INTERVAL '30 seconds'
        ) short ON TRUE
    ),

    -- acquiring first, then cryo cycle, ready and not ready
    periods AS (
      SELECT instrument_id, 'acquiring' AS state, unnest(server_on * acquiring) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'cryo cycle' AS state, unnest((server_on - acquiring) * cryo) AS r FROM ready
      UNION ALL
      SELECT instrument_id, 'ready' AS state, unnest(ready - acquiring - cryo) AS r FROM ready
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
