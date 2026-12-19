from pyspark import pipelines as dp
from pyspark.sql.functions import count, countDistinct, avg, sum, when, col

@dp.materialized_view(
    comment="Gold layer: Flight statistics grouped by hour of day",
    table_properties={"quality": "gold"}
)
def gold_flights_by_hour():
    """
    Time-based patterns showing hourly metrics:
    - Traffic volume by hour
    - Average flight characteristics
    - Peak activity identification
    """
    df = spark.read.table("silver_flight_events")
    
    return df.groupBy("hour_of_day").agg(
        count("*").alias("total_flights"),
        countDistinct("aircraft_id").alias("unique_aircraft"),
        countDistinct("origin_country").alias("countries_active"),
        
        # Performance metrics
        avg("velocity").alias("avg_velocity_mps"),
        avg("geo_altitude").alias("avg_altitude_m"),
        
        # Flight states
        sum(when(col("on_ground") == True, 1).otherwise(0)).alias("on_ground_count"),
        sum(when(col("on_ground") == False, 1).otherwise(0)).alias("airborne_count"),
        
        # Flight phases
        sum(when(col("flight_phase") == "climbing", 1).otherwise(0)).alias("climbing_count"),
        sum(when(col("flight_phase") == "descending", 1).otherwise(0)).alias("descending_count"),
        sum(when(col("flight_phase") == "cruising", 1).otherwise(0)).alias("cruising_count")
    ).orderBy("hour_of_day")
