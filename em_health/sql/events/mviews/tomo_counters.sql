/* Create a materialized view of Tomo session counters:
   images, tilt series and search maps. Sessions with 0 images are removed.
   TemImageCount counts the images of a stage position (all its tilt series) and starts at 1 again for the next one.
   SearchMapsPerJob counts up and goes back to 0 when the job is done, sometimes the next one starts without a 0.
   Images and search maps are the sum of the counter increments: value - previous value, or the value itself after
   a drop (a new position or job).
   Tilt series: each TiltSeriesNumberOfPositions point starts a stage position, each TiltAngle point a tilt step.
   With beam-shift targets every tilt step of a position has one image per target, so the targets of a position
   are its most images in a tilt step. A position with images at a single tilt angle has no tilt series.

      Depends on tomo_sessions view
*/
CREATE MATERIALIZED VIEW IF NOT EXISTS events.tomo_counters AS
  WITH
    counter_params AS MATERIALIZED (
      SELECT
        instrument_id,
        param_id,
        CASE param_name
          WHEN 'TemImageCount' THEN 'image'
          WHEN 'TiltAngle' THEN 'tilt'
          WHEN 'TiltSeriesNumberOfPositions' THEN 'position'
          ELSE 'search map'
        END AS kind
      FROM
        events.parameters
      WHERE
        param_name IN ('TemImageCount', 'TiltAngle', 'TiltSeriesNumberOfPositions', 'SearchMapsPerJob')
        AND subsystem = 'Tomography'
    )
  SELECT
    seg.instrument_id,
    seg.session_id,
    seg.start_time,
    agg.total_image_counter::INT,
    agg.total_ts_counter::INT,
    agg.total_sm_counter::INT
  FROM
    events.tomo_sessions seg
    JOIN LATERAL ( SELECT
                     SUM(pos.images) AS total_image_counter,
                     COALESCE(SUM(pos.targets) FILTER (WHERE pos.tilts > 1), 0) AS total_ts_counter,
                     COALESCE(SUM(pos.search_maps), 0) AS total_sm_counter
                   FROM
                     -- per position: images, targets (most images in a tilt step) and tilt steps with images
                     ( SELECT
                         SUM(step.images) AS images,
                         MAX(step.images) AS targets,
                         COUNT(*) FILTER (WHERE step.images > 0) AS tilts,
                         SUM(step.search_maps) AS search_maps
                       FROM
                         ( SELECT
                             i.position_no,
                             SUM(i.increment) FILTER (WHERE i.kind = 'image') AS images,
                             SUM(i.increment) FILTER (WHERE i.kind = 'search map') AS search_maps
                           FROM
                             ( SELECT
                                 p.kind,
                                 p.increment,
                                 COUNT(*) FILTER (WHERE p.kind = 'position') OVER (ORDER BY p.time) AS position_no,
                                 COUNT(*) FILTER (WHERE p.kind = 'tilt') OVER (ORDER BY p.time) AS tilt_no
                               FROM
                                 counter_params cp
                                 -- LATERAL per parameter: TimescaleDB skips compressed batches of other parameters
                                 CROSS JOIN LATERAL ( SELECT
                                                        cp.kind,
                                                        d.time,
                                                        CASE WHEN d.value_num >= LAG(d.value_num) OVER w
                                                               THEN d.value_num - LAG(d.value_num) OVER w
                                                             ELSE d.value_num END AS increment
                                                      FROM
                                                        events.data d
                                                      WHERE
                                                        d.instrument_id = cp.instrument_id
                                                        AND d.param_id = cp.param_id
                                                        AND d.time >= seg.start_time
                                                        AND d.time < seg.end_time
                                                      WINDOW w AS (ORDER BY d.time) ) p
                               WHERE
                                 cp.instrument_id = seg.instrument_id ) i
                           GROUP BY
                             i.position_no,
                             i.tilt_no ) step
                       GROUP BY
                         step.position_no ) pos ) agg
      ON TRUE
  WHERE
    agg.total_image_counter > 0
  ORDER BY
    seg.instrument_id,
    seg.session_id
