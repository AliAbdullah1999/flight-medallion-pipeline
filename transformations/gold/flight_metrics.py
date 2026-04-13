from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, avg, window

@dp.table(
    comment="Gold layer: Hourly flight metrics and status aggregations",
    table_properties={"quality": "gold"}
)
def hourly_flight_stats():
    """
    Aggregates flight data to show:
    - Total flight count per hour
    - Average altitude per flight phase
    - Regional distribution
    """
    return (
        dp.read("silver_flights")
        .withWatermark("time_position", "2 hours")
        .groupBy(
            window(col("time_position"), "1 hour"),
            col("flight_phase"),
            col("origin_country")
        )
        .agg(
            count("aircraft_id").alias("flight_count"),
            avg("geo_altitude").alias("avg_altitude")
        )
    )