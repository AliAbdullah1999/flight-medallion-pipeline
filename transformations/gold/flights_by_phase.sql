-- reports per flight phase and each phase's share of the total
-- schema names come from the pipeline configuration in databricks.yml
CREATE OR REFRESH MATERIALIZED VIEW ${flights.gold_schema}.gold_flights_by_phase
COMMENT 'Position reports per flight phase'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH by_phase AS (
  SELECT
    flight_phase,
    COUNT(*) AS total_reports,
    COUNT(DISTINCT aircraft_id) AS unique_aircraft,
    AVG(velocity) AS avg_velocity_mps,
    AVG(geo_altitude) AS avg_altitude_m
  FROM ${flights.silver_schema}.silver_flight_events
  GROUP BY flight_phase
)
SELECT
  *,
  ROUND(100 * total_reports / SUM(total_reports) OVER (), 1) AS pct_of_reports
FROM by_phase;
