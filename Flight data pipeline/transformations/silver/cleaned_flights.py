from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, hour

@dp.table(
    comment="Silver layer: Cleaned and validated flight data with quality checks",
    table_properties={"quality": "silver"}
)
@dp.expect_all_or_drop({
    "valid_coordinates": "latitude IS NOT NULL AND longitude IS NOT NULL",
    "valid_latitude": "latitude BETWEEN -90 AND 90",
    "valid_longitude": "longitude BETWEEN -180 AND 180",
    "valid_velocity": "velocity IS NULL OR velocity >= 0",
    "valid_altitude": "geo_altitude IS NULL OR geo_altitude >= -500",
    "required_aircraft_id": "aircraft_id IS NOT NULL",
    "valid_country": "origin_country IS NOT NULL"
})
@dp.expect_all({
    "has_callsign": "callsign IS NOT NULL",
    "recent_contact": "last_contact IS NOT NULL",
    "has_position_time": "time_position IS NOT NULL"
})
def silver_flights():
    """
    Cleaned flight data with:
    - Invalid coordinates removed
    - Negative velocities/altitudes filtered
    - Required fields validated
    - Enriched with derived columns
    """
    df = spark.readStream.table("bronze_flights")
    
    return df.select(
        col("time_ingest"),
        col("icao24").alias("aircraft_id"),
        col("callsign"),
        col("origin_country"),
        col("time_position"),
        col("last_contact"),
        col("longitude"),
        col("latitude"),
        col("geo_altitude"),
        col("baro_altitude"),
        col("on_ground"),
        col("velocity"),
        col("true_track"),
        col("vertical_rate"),
        col("category"),
        col("squawk"),
        col("spi"),
        # Derived columns
        when(col("on_ground") == True, "ground")
            .when(col("vertical_rate") > 1, "climbing")
            .when(col("vertical_rate") < -1, "descending")
            .otherwise("cruising").alias("flight_phase"),
        hour(col("time_position")).alias("hour_of_day")
    )
