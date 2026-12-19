from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, hour, current_timestamp

# schema names come from the pipeline configuration in databricks.yml
BRONZE = spark.conf.get("flights.bronze_schema")


# csv files dropped in the volume, picked up by auto loader
@dp.table(
    name=f"{BRONZE}.bronze_flights_csv",
    comment="Raw flight data from CSV files (Auto Loader)",
    table_properties={"quality": "bronze"}
)
def bronze_flights_csv():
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


# same columns as flight_changes in silver/cleaned_flights.py so both
# can be merged into the same silver tables
@dp.temporary_view(
    comment="CSV flights reshaped to match flight_changes"
)
def flight_changes_csv():
    df = spark.readStream.table(f"{BRONZE}.bronze_flights_csv")

    return df.select(
        # the csv has no ingest time so use now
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
        when(col("on_ground") == True, "ground")
            .when(col("vertical_rate") > 1, "climbing")
            .when(col("vertical_rate") < -1, "descending")
            .otherwise("cruising").alias("flight_phase"),
        hour(col("time_position")).alias("hour_of_day")
    )
