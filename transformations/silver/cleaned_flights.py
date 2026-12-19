from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, hour


# Step 1: Temporary view that preprocesses bronze data with derived columns.
# This serves as the Auto CDC source — the preferred approach for source preprocessing.
@dp.temporary_view(
    comment="Preprocessed flight data with derived columns, serving as Auto CDC source"
)
def flight_changes():
    """
    Transforms raw bronze flight data:
    - Selects and renames columns (icao24 → aircraft_id)
    - Adds derived columns (flight_phase, hour_of_day)
    Feeds into Auto CDC flow for MERGE-by-aircraft_id deduplication.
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


# Data quality rules shared by both silver tables.
# Failing a DROP rule removes the record; failing a WARN rule only logs it.
DROP_RULES = {
    "valid_coordinates": "latitude IS NOT NULL AND longitude IS NOT NULL",
    "valid_latitude": "latitude BETWEEN -90 AND 90",
    "valid_longitude": "longitude BETWEEN -180 AND 180",
    "valid_velocity": "velocity IS NULL OR velocity >= 0",
    "valid_altitude": "geo_altitude IS NULL OR geo_altitude >= -500",
    "required_aircraft_id": "aircraft_id IS NOT NULL",
    "valid_country": "origin_country IS NOT NULL"
}
WARN_RULES = {
    "has_callsign": "callsign IS NOT NULL",
    "recent_contact": "last_contact IS NOT NULL",
    "has_position_time": "time_position IS NOT NULL"
}


# Step 2: Create the target streaming table for cleaned, deduplicated flight data.
# Expectations enforce data quality: invalid records are dropped before MERGE.
dp.create_streaming_table(
    name="silver_flights",
    comment="Silver layer: Cleaned flight data deduplicated by aircraft_id via Auto CDC MERGE",
    table_properties={"quality": "silver"},
    expect_all_or_drop=DROP_RULES,
    expect_all=WARN_RULES
)


# Step 3: Auto CDC flows — MERGE flight updates by aircraft_id, keeping latest state.
# This implements Delta Lake MERGE operations and deduplication in one step:
#   - New aircraft_id → INSERT into silver_flights
#   - Existing aircraft_id with newer time_position → UPDATE (MERGE) in silver_flights
# SCD Type 1: only current/latest state per aircraft is kept (no history rows).
# Two flows feed the same target: one from the API source, one from CSV files.

# Flow 1: API streaming source (OpenSky data source)
dp.create_auto_cdc_flow(
    target="silver_flights",
    source="flight_changes",
    keys=["aircraft_id"],
    sequence_by="time_position",
    stored_as_scd_type=1,
    name="api_cdc_flow"
)

# Flow 2: CSV file source (Auto Loader)
dp.create_auto_cdc_flow(
    target="silver_flights",
    source="flight_changes_csv",
    keys=["aircraft_id"],
    sequence_by="time_position",
    stored_as_scd_type=1,
    name="csv_cdc_flow"
)


# Step 4: Append-only history of every cleaned position report.
# silver_flights keeps only the latest row per aircraft, so it cannot answer
# "how many reports per hour / per country". The gold layer aggregates this
# table instead. Same sources and quality rules as silver_flights, no MERGE.
dp.create_streaming_table(
    name="silver_flight_events",
    comment="Silver layer: Every cleaned flight position report, append-only (no deduplication)",
    table_properties={"quality": "silver"},
    expect_all_or_drop=DROP_RULES,
    expect_all=WARN_RULES
)


@dp.append_flow(target="silver_flight_events", name="api_events_flow")
def api_events_flow():
    return spark.readStream.table("flight_changes")


@dp.append_flow(target="silver_flight_events", name="csv_events_flow")
def csv_events_flow():
    return spark.readStream.table("flight_changes_csv")
