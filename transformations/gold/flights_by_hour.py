from pyspark import pipelines as dp
from pyspark.sql.functions import count, countDistinct, avg, sum, when, col

# schema names come from the pipeline configuration in databricks.yml
SILVER = spark.conf.get("flights.silver_schema")
GOLD = spark.conf.get("flights.gold_schema")


@dp.materialized_view(
    name=f"{GOLD}.gold_flights_by_hour",
    comment="Flight stats per hour of day (UTC)",
    table_properties={"quality": "gold"}
)
def gold_flights_by_hour():
    df = spark.read.table(f"{SILVER}.silver_flight_events")

    return df.groupBy("hour_of_day").agg(
        count("*").alias("total_flights"),
        countDistinct("aircraft_id").alias("unique_aircraft"),
        countDistinct("origin_country").alias("countries_active"),

        avg("velocity").alias("avg_velocity_mps"),
        avg("geo_altitude").alias("avg_altitude_m"),

        sum(when(col("on_ground") == True, 1).otherwise(0)).alias("on_ground_count"),
        sum(when(col("on_ground") == False, 1).otherwise(0)).alias("airborne_count"),

        sum(when(col("flight_phase") == "climbing", 1).otherwise(0)).alias("climbing_count"),
        sum(when(col("flight_phase") == "descending", 1).otherwise(0)).alias("descending_count"),
        sum(when(col("flight_phase") == "cruising", 1).otherwise(0)).alias("cruising_count")
    ).orderBy("hour_of_day")
