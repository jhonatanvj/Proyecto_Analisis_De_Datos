-- volcano_earthquake becomes a true many-to-many link. Idempotent, applied by the db-migrate service.
--
-- Until now the loader linked each earthquake only to its nearest volcano (Silver nearest_vnum), so a
-- quake between Kilauea and Mauna Loa, or between two Aleutian volcanoes, counted for one of them only.
-- The loader now links a quake to every volcano within spatial.volcano_radius_km (30 km in
-- config/sources.yaml). This file brings the rows loaded before that change in line with the rule.
-- Keep the 30000 m below equal to the configured radius.

DELETE FROM volcano_earthquake ve
USING event e, volcano v
WHERE e.event_id = ve.event_id AND v.volcano_number = ve.volcano_number
  AND NOT ST_DWithin(e.geom, v.geom, 30000);

INSERT INTO volcano_earthquake (volcano_number, event_id, distance_km)
SELECT v.volcano_number, e.event_id, round((ST_Distance(e.geom, v.geom) / 1000)::numeric, 2)
FROM event e JOIN volcano v ON ST_DWithin(e.geom, v.geom, 30000)
WHERE e.event_type = 'earthquake'
ON CONFLICT (volcano_number, event_id) DO UPDATE SET distance_km = EXCLUDED.distance_km;

COMMENT ON TABLE volcano_earthquake IS
    'Many-to-many: every earthquake within spatial.volcano_radius_km (30 km) of each volcano, '
    'distance_km is the geodesic distance (PostGIS geography)';
