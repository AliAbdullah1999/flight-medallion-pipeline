from pyspark import pipelines as dp
from pyspark.sql.functions import count, countDistinct, max, min, avg, sum, when, col

@dp.materialized_view(
    comment="Gold layer: Overall flight statistics and summary metrics",
    table_properties={"quality": "gold"}
)
def gold_flights_summary():
    """
    Overall flight statistics including:
    - Total events and unique aircraft
    - Velocity statistics (min/max/avg)
    - Altitude statistics (min/max/avg)
    - Flight phase distribution
    - Geographic coverage
    """
    df = spark.read.table("silver_flight_events")
    
    return df.agg(
        count("*").alias("total_events"),
        countDistinct("aircraft_id").alias("unique_aircraft"),
        countDistinct("origin_country").alias("countries_covered"),
        
        # Velocity metrics
        min("velocity").alias("min_velocity_mps"),
        max("velocity").alias("max_velocity_mps"),
        avg("velocity").alias("avg_velocity_mps"),
        
        # Altitude metrics
        min("geo_altitude").alias("min_altitude_m"),
        max("geo_altitude").alias("max_altitude_m"),
        avg("geo_altitude").alias("avg_altitude_m"),
        min("baro_altitude").alias("min_baro_altitude_m"),
        max("baro_altitude").alias("max_baro_altitude_m"),
        avg("baro_altitude").alias("avg_baro_altitude_m"),
        
        # Flight phase counts
        sum(when(col("on_ground") == True, 1).otherwise(0)).alias("flights_on_ground"),
        sum(when(col("flight_phase") == "climbing", 1).otherwise(0)).alias("flights_climbing"),
        sum(when(col("flight_phase") == "descending", 1).otherwise(0)).alias("flights_descending"),
        sum(when(col("flight_phase") == "cruising", 1).otherwise(0)).alias("flights_cruising")
    )
