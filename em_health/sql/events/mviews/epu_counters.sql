/* Create a materialized view of EPU session counters:
   completed and skipped images. Sessions with 0 images are removed.
   CompletedExposuresCount counts the images of a session (1, 2, 3...), or continues the count of the previous
   session. Zeros are skipped: EPU also logs 0 while a session is stopped (the count comes back on resume).
   MAX - MIN misses the first image of the session, hence + 1.
   Depends on epu_sessions view
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.epu_counters AS
  WITH
    image_counter_param AS (
      SELECT
        instrument_id,
        param_id AS image_counter_param_id
      FROM
        events.parameters
      WHERE
        param_name = 'CompletedExposuresCount'
        AND subsystem = 'EPU'
    ),
    skip_counter_param AS (
      SELECT
        instrument_id,
        param_id AS skip_counter_param_id
      FROM
        events.parameters
      WHERE
        param_name = 'SkippedExposuresCount'
        AND subsystem = 'EPU'
    )
  SELECT
    seg.instrument_id,
    seg.session_id,
    seg.start_time,
    agg.total_image_counter::INT,
    skip.skip_image_counter::INT
  FROM
    events.epu_sessions seg
    JOIN image_counter_param ic
      ON ic.instrument_id = seg.instrument_id
    JOIN skip_counter_param sc
      ON sc.instrument_id = seg.instrument_id
    -- one LATERAL per counter: a constant param_id lets TimescaleDB skip compressed batches of other parameters
    CROSS JOIN LATERAL (
      SELECT
        MAX(d.value_num) - MIN(d.value_num) + 1 AS total_image_counter
      FROM
        events.data d
      WHERE
        d.instrument_id = seg.instrument_id
        AND d.param_id = ic.image_counter_param_id
        AND d.time >= seg.start_time
        AND d.time < seg.end_time
        AND d.value_num <> 0
    ) agg
    CROSS JOIN LATERAL (
      SELECT
        COALESCE(MAX(d.value_num), 0) AS skip_image_counter
      FROM
        events.data d
      WHERE
        d.instrument_id = seg.instrument_id
        AND d.param_id = sc.skip_counter_param_id
        AND d.time >= seg.start_time
        AND d.time < seg.end_time
        AND d.value_num <> 0
    ) skip
  WHERE
    agg.total_image_counter > 0
  ORDER BY
    seg.instrument_id,
    seg.session_id