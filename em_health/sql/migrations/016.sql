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

      -- 4. Update schema version
      UPDATE public.schema_info SET version = 16, updated = NOW();
    END IF;
  END
$$
