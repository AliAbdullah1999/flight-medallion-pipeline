from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, avg, window

# schema names come from the pipeline configuration in databricks.yml
SILVER = spark.conf.get("flights.silver_schema")
GOLD = spark.conf.get("flights.gold_schema")


@dp.table(
    name=f"{GOLD}.hourly_flight_stats",
    comment="Reports and average altitude per hour, phase and country",
    table_properties={"quality": "gold"}
)
def hourly_flight_stats():
    # late data older than 2h is ignored, and a window only shows up
    # once the watermark has passed it
    return (
        spark.readStream.table(f"{SILVER}.silver_flight_events")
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
