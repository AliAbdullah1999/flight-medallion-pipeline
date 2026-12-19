# Flight Data Pipeline

Databricks pipeline that pulls live aircraft positions from the
[OpenSky Network](https://opensky-network.org/) API (plus CSV files from a
volume), cleans them up and builds a few aggregate tables for a dashboard.
Medallion layout, deployed with a Databricks Asset Bundle.

I built this to practise Lakeflow pipelines, Auto CDC and bundles on the
Databricks Free Edition.

## How it fits together

```mermaid
flowchart LR
    api[OpenSky API] --> bf[bronze_flights]
    csv[CSV files in volume] --> bc[bronze_flights_csv]

    bf --> fc([flight_changes])
    bc --> fcc([flight_changes_csv])

    fc --> sf[silver_flights]
    fcc --> sf
    fc --> se[silver_flight_events]
    fcc --> se

    se --> g1[gold_flights_summary]
    se --> g2[gold_flights_by_country]
    se --> g3[gold_flights_by_hour]
    se --> g4[hourly_flight_stats]

    g1 --> d[Dashboard]
    g2 --> d
    g3 --> d
```

Each layer gets its own schema: `flights_bronze`, `flights_silver`, `flights_gold`.

**Bronze** is the raw data.

- `bronze_flights` comes from a small custom PySpark data source that calls
  OpenSky's `/states/all` endpoint. One pipeline run = one snapshot, roughly
  12k aircraft.
- `bronze_flights_csv` is Auto Loader reading `/Volumes/workspace/default/flight_csv/`.

**Silver** is where the cleaning happens. Both bronze tables go through a view
that renames `icao24` to `aircraft_id` and adds `flight_phase`
(ground / climbing / descending / cruising) and `hour_of_day`. From there:

- `silver_flights` keeps only the latest row per aircraft. This is Auto CDC
  (a Delta MERGE under the hood, SCD type 1) keyed on `aircraft_id` and
  ordered by `time_position`.
- `silver_flight_events` keeps every report, append only.

Expectations drop rows with missing or impossible coordinates, negative
velocity, altitude under -500 m, or no aircraft id / country. Missing callsign
or timestamps are only flagged.

**Gold** reads from `silver_flight_events`, so the numbers are position
reports and not distinct aircraft.

- `gold_flights_summary` - one row of overall totals
- `gold_flights_by_country` - per origin country
- `gold_flights_by_hour` - per hour of day (UTC)
- `hourly_flight_stats` - streaming, 1 hour windows by phase and country

The first three are materialized views and feed the dashboard.

## Job

`Daily flight refresh` runs at 7am Asia/Karachi. It runs the pipeline, then
refreshes the dashboard if the pipeline succeeded. Failures send an email to
whoever deployed the bundle.

## Layout

```
databricks.yml              pipeline, job, dashboard, schemas, targets
transformations/bronze/     the OpenSky source and the CSV loader
transformations/silver/     cleaning, quality rules, both silver tables
transformations/gold/       one file per gold table
dashboards/                 dashboard definition
Exploration/                scratch notebook for poking at the tables
```

## Running it

Needs the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
and a workspace with Unity Catalog and serverless.

```bash
databricks auth login --host <your-workspace-url>

databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run daily_flight_refresh -t dev
```

If you're using your own workspace, change `host` under `targets` and the
`warehouse_id` / `catalog` defaults in `databricks.yml` first.

There are two targets. `dev` is the default: everything gets a `[dev <user>]`
prefix, schemas become `dev_<user>_flights_bronze` etc, and the schedule is
paused. `prod` uses the plain schema names and the schedule is live.

The schema names are passed to the pipeline as configuration
(`flights.bronze_schema`, ...), which is how the same code works in both.

## Things to know

- A daily run means one snapshot a day, so `gold_flights_by_hour` is mostly a
  single hour. Schedule it more often if you want that chart to be useful.
- OpenSky rate limits anonymous users. The source won't call it more than
  once a minute and the run fails on a 429.
- If a batch gets replayed after a failure it loads the current snapshot, not
  the one it originally had. OpenSky doesn't give out history without an account.
- No tests yet.
