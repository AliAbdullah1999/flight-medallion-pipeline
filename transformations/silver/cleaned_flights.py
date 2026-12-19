from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, hour

# schema names come from the pipeline configuration in databricks.yml
BRONZE = spark.conf.get("flights.bronze_schema")
SILVER = spark.conf.get("flights.silver_schema")


@dp.temporary_view(
    comment="API flights with renamed and derived columns"
)
def flight_changes():
    df = spark.readStream.table(f"{BRONZE}.bronze_flights")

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
        # vertical_rate is m/s, anything within +-1 counts as level flight
        when(col("on_ground") == True, "ground")
            .when(col("vertical_rate") > 1, "climbing")
            .when(col("vertical_rate") < -1, "descending")
            .otherwise("cruising").alias("flight_phase"),
        hour(col("time_position")).alias("hour_of_day")
    )


# rows failing these get dropped
DROP_RULES = {
    "valid_coordinates": "latitude IS NOT NULL AND longitude IS NOT NULL",
    "valid_latitude": "latitude BETWEEN -90 AND 90",
    "valid_longitude": "longitude BETWEEN -180 AND 180",
    "valid_velocity": "velocity IS NULL OR velocity >= 0",
    "valid_altitude": "geo_altitude IS NULL OR geo_altitude >= -500",
    "required_aircraft_id": "aircraft_id IS NOT NULL",
    "valid_country": "origin_country IS NOT NULL"
}
# these only show up in the pipeline's data quality tab, rows are kept
WARN_RULES = {
    "has_callsign": "callsign IS NOT NULL",
    "has_last_contact": "last_contact IS NOT NULL",
    "has_position_time": "time_position IS NOT NULL"
}


# latest state per aircraft. SCD type 1, so an aircraft we've already seen
# gets its row updated when a newer time_position comes in
dp.create_streaming_table(
    name=f"{SILVER}.silver_flights",
    comment="Current state of each aircraft, merged by aircraft_id",
    table_properties={"quality": "silver"},
    expect_all_or_drop=DROP_RULES,
    expect_all=WARN_RULES
)

dp.create_auto_cdc_flow(
    target=f"{SILVER}.silver_flights",
    source="flight_changes",
    keys=["aircraft_id"],
    sequence_by="time_position",
    stored_as_scd_type=1,
    name="api_cdc_flow"
)

dp.create_auto_cdc_flow(
    target=f"{SILVER}.silver_flights",
    source="flight_changes_csv",
    keys=["aircraft_id"],
    sequence_by="time_position",
    stored_as_scd_type=1,
    name="csv_cdc_flow"
)


# full history, nothing overwritten. gold reads from here because
# silver_flights only has one row per aircraft and the counts come out wrong
dp.create_streaming_table(
    name=f"{SILVER}.silver_flight_events",
    comment="Every cleaned position report, append only",
    table_properties={"quality": "silver"},
    expect_all_or_drop=DROP_RULES,
    expect_all=WARN_RULES
)


@dp.append_flow(target=f"{SILVER}.silver_flight_events", name="api_events_flow")
def api_events_flow():
    return spark.readStream.table("flight_changes")


@dp.append_flow(target=f"{SILVER}.silver_flight_events", name="csv_events_flow")
def csv_events_flow():
    return spark.readStream.table("flight_changes_csv")
