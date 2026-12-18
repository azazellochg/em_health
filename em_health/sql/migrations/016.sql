DO
$$
  DECLARE
    current_version INTEGER;
  BEGIN
    -- Get current schema version
    SELECT MAX(version) INTO current_version FROM public.schema_info;

    IF current_version = 15 THEN
      -- 1. Drop sem_pressure_monthly and sem_pressure_daily caggs (and their refresh policies): the SEM IGP panels
      -- roll their daily medians up from sem_pressure_hourly and the QuickLoader pressure panel reads the raw data
      DROP MATERIALIZED VIEW IF EXISTS events.sem_pressure_monthly;
      DROP MATERIALIZED VIEW IF EXISTS events.sem_pressure_daily;

      -- 2. Drop tem_pressure_monthly and tem_pressure_daily caggs (and their refresh policies): the TEM pressure panels
      -- roll their daily medians up from tem_pressure_hourly
      DROP MATERIALIZED VIEW IF EXISTS events.tem_pressure_monthly;
      DROP MATERIALIZED VIEW IF EXISTS events.tem_pressure_daily;

      -- 3. Allow parameters without an EventName in the HM config XML
      ALTER TABLE events.parameters ALTER COLUMN event_name DROP NOT NULL;
      ALTER TABLE events.parameters_history ALTER COLUMN event_name DROP NOT NULL;

      -- 4. Drop instruments.template: queries tell instruments apart by the parameters they log. The import no longer
      -- reads "template" from instruments.json (an old key is ignored)
      ALTER TABLE events.instruments DROP COLUMN IF EXISTS template;

      EXECUTE $sql$
CREATE OR REPLACE FUNCTION events.import_instrument(
  p_instr_dict JSONB,
  p_config_hash BYTEA,
  p_config_dict JSONB,
  OUT v_instrument_id BIGINT
)
  RETURNS BIGINT
  LANGUAGE plpgsql
AS $func$
DECLARE
  v_current_config_hash BYTEA;
  v_config_id BIGINT;
  v_renamed RECORD;
BEGIN
  -- Find the instrument and lock it so concurrent imports for the same instrument cannot race
  SELECT i.id, c.config_hash
  INTO v_instrument_id, v_current_config_hash
  FROM events.instruments AS i
       LEFT JOIN events.configurations AS c
      ON c.id = i.current_config_id
  WHERE i.instrument = p_instr_dict ->> 'instrument'
    FOR UPDATE OF i;

  -- Instrument does not exist
  IF NOT FOUND THEN
    RAISE NOTICE '[%] Instrument not found, creating a new entry', p_instr_dict ->> 'name';

    INSERT INTO events.instruments (
      serial,
      server,
      instrument,
      model,
      name
    )
    VALUES (
      (p_instr_dict ->> 'serial')::INTEGER,
      (p_instr_dict ->> 'server')::INET,
      p_instr_dict ->> 'instrument',
      p_instr_dict ->> 'model',
      p_instr_dict ->> 'name'
    )
    RETURNING id INTO v_instrument_id;

    INSERT INTO events.configurations (
      instrument_id,
      config_hash,
      config_dict
    )
    VALUES (
      v_instrument_id,
      p_config_hash,
      p_config_dict
    )
    RETURNING id INTO v_config_id;

    UPDATE events.instruments
    SET current_config_id = v_config_id
    WHERE id = v_instrument_id;

  ELSE
    RAISE NOTICE '[%] Instrument already exists', p_instr_dict ->> 'name';

    IF v_current_config_hash IS DISTINCT FROM p_config_hash THEN
      -- Configuration changed: create a new config
      RAISE NOTICE '[%] Configuration has changed, updating', p_instr_dict ->> 'name';
      INSERT INTO events.configurations (
        instrument_id,
        config_hash,
        config_dict
      )
      VALUES (
        v_instrument_id,
        p_config_hash,
        p_config_dict
      )
      RETURNING id INTO v_config_id;

      -- Make the new configuration current
      UPDATE events.instruments
      SET current_config_id = v_config_id
      WHERE id = v_instrument_id;
    END IF;

  END IF;

  -- Insert enum types, on conflict explicitly set is_active=TRUE
  INSERT INTO events.enum_types (
    instrument_id,
    name
  )
  SELECT
    v_instrument_id,
    key
  FROM jsonb_each(p_config_dict->'enums')
  ON CONFLICT (instrument_id, name)
    DO UPDATE SET
    is_active = TRUE
  WHERE events.enum_types.is_active IS DISTINCT FROM TRUE;

  -- Deactivate enum types no longer present in the config
  UPDATE events.enum_types et
  SET is_active = FALSE
  WHERE et.instrument_id = v_instrument_id
    AND et.is_active = TRUE
    AND NOT EXISTS (
      SELECT 1
      FROM jsonb_object_keys(p_config_dict->'enums') AS e(name)
      WHERE e.name = et.name
    );

  -- Report enum members renamed in place: the value is the member identity
  -- (it is what events.data stores), the name is only a label that HM can change
  FOR v_renamed IN
    SELECT
      et.name AS enum_name,
      existing.value,
      existing.member_name AS old_name,
      ev.key AS new_name
    FROM jsonb_each(p_config_dict->'enums') AS e(key, value)
         JOIN events.enum_types AS et
        ON et.instrument_id = v_instrument_id
        AND et.name = e.key
         CROSS JOIN LATERAL jsonb_each_text(e.value) AS ev(key, value)
         JOIN events.enum_values AS existing
        ON existing.instrument_id = v_instrument_id
        AND existing.enum_id = et.enum_id
        AND existing.value = ev.value::INTEGER
    WHERE existing.member_name <> ev.key
  LOOP
    RAISE NOTICE '[%] Enum % value % renamed: % -> %',
      p_instr_dict ->> 'name',
      v_renamed.enum_name,
      v_renamed.value,
      v_renamed.old_name,
      v_renamed.new_name;
  END LOOP;

  -- Insert new enum values, rename existing ones
  INSERT INTO events.enum_values (
    instrument_id,
    enum_id,
    value,
    member_name
  )
  SELECT
    v_instrument_id,
    et.enum_id,
    ev.value::INTEGER,
    ev.key
  FROM jsonb_each(p_config_dict->'enums') AS e(key, value)
       JOIN events.enum_types AS et
      ON et.instrument_id = v_instrument_id
      AND et.name = e.key
       CROSS JOIN LATERAL jsonb_each_text(e.value) AS ev(key, value)
  ON CONFLICT (instrument_id, enum_id, value)
    DO UPDATE SET
    member_name = EXCLUDED.member_name
  WHERE events.enum_values.member_name IS DISTINCT FROM EXCLUDED.member_name;

  -- Insert parameters
  INSERT INTO events.parameters (
    instrument_id,
    param_id,
    config_id,
    enum_id,
    event_id,
    abs_limits,
    subsystem,
    component,
    param_name,
    display_name,
    display_unit,
    storage_unit,
    value_type,
    event_name
  )
  SELECT
    i.id,
    (p.param_id)::BIGINT,
    i.current_config_id,
    et.enum_id,
    (p.data ->> 'event_id')::INTEGER,
    numrange(
            CASE
                WHEN (p.data ->> 'abs_min')::numeric = '-1.7976931348623157e308'::numeric
                    THEN NULL
                ELSE (p.data ->> 'abs_min')::numeric
                END,
            CASE
                WHEN (p.data ->> 'abs_max')::numeric = '1.7976931348623157e308'::numeric
                    THEN NULL
                ELSE (p.data ->> 'abs_max')::numeric
                END,
            '[]'
    ),
    p.data ->> 'subsystem',
    p.data ->> 'component',
    p.data ->> 'param_name',
    p.data ->> 'display_name',
    p.data ->> 'display_unit',
    p.data ->> 'storage_unit',
    p.data ->> 'value_type',
    p.data ->> 'event_name'
  FROM events.instruments AS i
       CROSS JOIN jsonb_each(p_config_dict->'params') AS p(param_id, data)
       LEFT JOIN events.enum_types AS et
      ON et.instrument_id = v_instrument_id
      AND et.name = p.data ->> 'enum_name'
  WHERE i.id = v_instrument_id

  ON CONFLICT (instrument_id, param_id)
    DO UPDATE SET
    config_id = EXCLUDED.config_id,
    enum_id = EXCLUDED.enum_id,
    event_id = EXCLUDED.event_id,
    abs_limits = EXCLUDED.abs_limits,
    subsystem = EXCLUDED.subsystem,
    component = EXCLUDED.component,
    param_name = EXCLUDED.param_name,
    display_name = EXCLUDED.display_name,
    display_unit = EXCLUDED.display_unit,
    storage_unit = EXCLUDED.storage_unit,
    value_type = EXCLUDED.value_type,
    event_name = EXCLUDED.event_name,
    is_active = TRUE

  WHERE ROW(
    events.parameters.enum_id,
    events.parameters.event_id,
    events.parameters.abs_limits,
    events.parameters.subsystem,
    events.parameters.component,
    events.parameters.param_name,
    events.parameters.display_name,
    events.parameters.display_unit,
    events.parameters.storage_unit,
    events.parameters.value_type,
    events.parameters.event_name,
    events.parameters.is_active
    ) IS DISTINCT FROM ROW(
    EXCLUDED.enum_id,
    EXCLUDED.event_id,
    EXCLUDED.abs_limits,
    EXCLUDED.subsystem,
    EXCLUDED.component,
    EXCLUDED.param_name,
    EXCLUDED.display_name,
    EXCLUDED.display_unit,
    EXCLUDED.storage_unit,
    EXCLUDED.value_type,
    EXCLUDED.event_name,
    TRUE
    );

  -- Deactivate params no longer present in the config
  UPDATE events.parameters p
  SET is_active = FALSE
  WHERE p.instrument_id = v_instrument_id
    AND p.is_active = TRUE
    AND NOT EXISTS (
      SELECT 1
      FROM jsonb_object_keys(p_config_dict->'params') AS param(param_id)
      WHERE param.param_id::BIGINT = p.param_id
    );

  RETURN;
END;
$func$;
$sql$;

      -- 5. Hourly caggs re-materialize the last 3 days instead of 6 hours: an import that arrives late (microscope
      -- PC offline) was never materialized
      PERFORM alter_job(j.job_id, config => jsonb_set(j.config, '{start_offset}', '"3 days"'))
      FROM timescaledb_information.jobs j
      WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
        AND j.hypertable_schema = 'events'
        AND j.hypertable_name IN ('tem_pressure_hourly', 'sem_pressure_hourly');

      -- 6. public.refresh_mview also refreshes an optional "upstream" list of mviews first, each in its own
      -- transaction: the *_ready_states jobs refresh their inputs (sessions, cryo cycles...) before they run
      EXECUTE $sql$
CREATE OR REPLACE PROCEDURE public.refresh_mview(job_id INT, config JSONB)
  LANGUAGE plpgsql AS
$func$
DECLARE
  v_views TEXT[] := ARRAY(SELECT jsonb_array_elements_text(COALESCE(config -> 'upstream', '[]'::JSONB)))
                    || (config ->> 'view');
  v_name TEXT;
  v_view REGCLASS;
BEGIN
  FOREACH v_name IN ARRAY v_views LOOP
    v_view := v_name::REGCLASS;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE oid = v_view AND relkind = 'm') THEN
      RAISE EXCEPTION 'public.refresh_mview: % is not a materialized view', v_name;
    END IF;
    EXECUTE format('REFRESH MATERIALIZED VIEW %s', v_view);
    -- release the lock on this view before refreshing the next one: dashboards read it meanwhile
    COMMIT;
  END LOOP;
END;
$func$;
$sql$;

      -- 7. Update schema version
      UPDATE public.schema_info SET version = 16, updated = NOW();
    END IF;
  END
$$
