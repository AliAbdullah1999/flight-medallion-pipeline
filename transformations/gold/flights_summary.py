from pyspark import pipelines as dp
from pyspark.sql.functions import count, countDistinct, max, min, avg, sum, when, col

# schema names come from the pipeline configuration in databricks.yml
SILVER = spark.conf.get("flights.silver_schema")
GOLD = spark.conf.get("flights.gold_schema")


@dp.materialized_view(
    name=f"{GOLD}.gold_flights_summary",
    comment="Overall totals, one row",
    table_properties={"quality": "gold"}
)
def gold_flights_summary():
    df = spark.read.table(f"{SILVER}.silver_flight_events")

    return df.agg(
        count("*").alias("total_events"),
        countDistinct("aircraft_id").alias("unique_aircraft"),
        countDistinct("origin_country").alias("countries_covered"),

        min("velocity").alias("min_velocity_mps"),
        max("velocity").alias("max_velocity_mps"),
        avg("velocity").alias("avg_velocity_mps"),

        # geo = GPS altitude, baro = pressure altitude
        min("geo_altitude").alias("min_altitude_m"),
        max("geo_altitude").alias("max_altitude_m"),
        avg("geo_altitude").alias("avg_altitude_m"),
        min("baro_altitude").alias("min_baro_altitude_m"),
        max("baro_altitude").alias("max_baro_altitude_m"),
        avg("baro_altitude").alias("avg_baro_altitude_m"),

        sum(when(col("on_ground") == True, 1).otherwise(0)).alias("reports_on_ground"),
        sum(when(col("flight_phase") == "climbing", 1).otherwise(0)).alias("reports_climbing"),
        sum(when(col("flight_phase") == "descending", 1).otherwise(0)).alias("reports_descending"),
        sum(when(col("flight_phase") == "cruising", 1).otherwise(0)).alias("reports_cruising")
    )
