from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, hour, current_timestamp


# ── Bronze: CSV ingestion via Auto Loader ──────────────────────────────
# Reads CSV flight data files from a UC volume. Auto Loader handles
# file discovery, schema inference, and exactly-once processing.

@dp.table(
    comment="Bronze layer: Raw flight data ingestion from CSV files via Auto Loader",
    table_properties={"quality": "bronze"}
)
def bronze_flights_csv():
    """Bronze layer CSV ingestion using Auto Loader."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints",
                "icao24 STRING, callsign STRING, origin_country STRING, "
                "time_position TIMESTAMP, last_contact TIMESTAMP, "
                "longitude DOUBLE, latitude DOUBLE, "
                "geo_altitude DOUBLE, baro_altitude DOUBLE, "
                "on_ground BOOLEAN, velocity DOUBLE, "
                "true_track DOUBLE, vertical_rate DOUBLE, "
                "category INT, squawk STRING, spi BOOLEAN")
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .load("/Volumes/workspace/default/flight_csv/")
    )


# ── Preprocessing temporary view (Auto CDC source) ────────────────────
# Transforms raw CSV data to match the same schema as the API path's
# flight_changes view, so both sources can MERGE into silver_flights.

@dp.temporary_view(
    comment="Preprocessed CSV flight data with derived columns, serving as Auto CDC source"
)
def flight_changes_csv():
    """
    Transforms raw CSV flight data:
    - Adds time_ingest (current timestamp at processing time)
    - Renames icao24 to aircraft_id
    - Adds derived columns (flight_phase, hour_of_day)
    Feeds into Auto CDC flow for MERGE-by-aircraft_id deduplication.
    """
    df = spark.readStream.table("bronze_flights_csv")

    return df.select(
        current_timestamp().alias("time_ingest"),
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
        # Derived columns (same logic as API path)
        when(col("on_ground") == True, "ground")
            .when(col("vertical_rate") > 1, "climbing")
            .when(col("vertical_rate") < -1, "descending")
            .otherwise("cruising").alias("flight_phase"),
        hour(col("time_position")).alias("hour_of_day")
    )