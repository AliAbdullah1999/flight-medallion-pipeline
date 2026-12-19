# Flight Data Pipeline

An end to end data pipeline on Databricks that ingests live aircraft positions
from the [OpenSky Network](https://opensky-network.org/) API, cleans and
deduplicates them, and serves aggregate tables to a dashboard. It runs on a
daily schedule and is deployed from this repo with a Databricks Asset Bundle.

**Stack:** Databricks (Free Edition), PySpark, Spark SQL, Delta Lake, Lakeflow
Declarative Pipelines, Auto Loader, Auto CDC, Lakeflow Jobs, Unity Catalog,
AI/BI dashboards.

## What it does

- Pulls a snapshot of every aircraft OpenSky is tracking (around 12k per run)
  through a custom PySpark streaming data source
- Loads CSV flight files from a Unity Catalog volume with Auto Loader
- Merges both sources into one table holding the latest state of each
  aircraft, using Auto CDC (Delta MERGE, SCD type 1)
- Keeps the full history of position reports in a second, append only table
- Enforces data quality with pipeline expectations
- Builds gold tables for the dashboard, in PySpark and in SQL
- Runs every morning as a Lakeflow Job, with an email if anything fails

## Architecture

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
    se --> g4[gold_flights_by_phase]
    se --> g5[hourly_flight_stats]

    g1 --> d[Dashboard]
    g2 --> d
    g3 --> d
    g4 --> d
```

Each layer has its own schema: `flights_bronze`, `flights_silver` and `flights_gold`.

### Bronze

Raw data. No filtering or business logic here, the API source only converts
types (epoch seconds to timestamps) and stamps the ingest time.

| Table | Source |
|---|---|
| `bronze_flights` | OpenSky `/states/all`, one snapshot per pipeline run |
| `bronze_flights_csv` | CSV files in `/Volumes/workspace/default/flight_csv/` |

OpenSky limits anonymous callers, so the data source never calls the API more
than once a minute and fails the run cleanly if the limit is hit.

### Silver

Both bronze tables pass through a view that renames `icao24` to `aircraft_id`
and adds two columns: `flight_phase` (ground, climbing, descending or cruising,
worked out from `on_ground` and `vertical_rate`) and `hour_of_day`.

| Table | What it holds |
|---|---|
| `silver_flights` | Latest known state of each aircraft. Auto CDC keyed on `aircraft_id`, ordered by `time_position`. |
| `silver_flight_events` | Every position report, append only. |

Quality rules on both tables:

- dropped: missing or out of range coordinates, negative velocity, altitude
  below -500 m, missing aircraft id or country
- flagged but kept: missing callsign, `last_contact` or `time_position`

### Gold

Built from `silver_flight_events`. Counts are position reports, not flights:
an aircraft seen in three snapshots counts three times, and `unique_aircraft`
is there when you want it counted once.

| Table | Type | What it holds |
|---|---|---|
| `gold_flights_summary` | materialized view | overall totals, velocity and altitude stats |
| `gold_flights_by_country` | materialized view | the same per origin country |
| `gold_flights_by_hour` | materialized view | the same per hour of day (UTC) |
| `gold_flights_by_phase` | materialized view (SQL) | reports per flight phase and each phase's share of the total |
| `hourly_flight_stats` | streaming table | reports and average altitude in 1 hour windows, by phase and country |

`hourly_flight_stats` uses a 2 hour watermark and only writes a window once it
has closed, so on a daily schedule it trails the other tables by a run or two.

## Orchestration

The `Daily flight refresh` job runs at 7am Asia/Karachi with two tasks:

1. `refresh_pipeline` runs a pipeline update
2. `refresh_dashboard` refreshes the dashboard, only if the first task succeeded

## Project structure

```
databricks.yml              pipeline, job, dashboard, schemas and targets
transformations/
  bronze/                   OpenSky data source, CSV loader
  silver/                   cleaning, quality rules, both silver tables
  gold/                     one file per gold table (four PySpark, one SQL)
dashboards/                 dashboard definition
Exploration/                notebook for looking at the tables
```

## Running it

You need the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
and a workspace with Unity Catalog and serverless compute.

```bash
databricks auth login --host <your-workspace-url>

databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run daily_flight_refresh -t dev
```

Change `host` under `targets` and the `warehouse_id` and `catalog` defaults in
`databricks.yml` to match your workspace first.

| Target | Schemas | Schedule |
|---|---|---|
| `dev` (default) | `dev_<user>_flights_bronze`, `_silver`, `_gold` | paused |
| `prod` | `flights_bronze`, `flights_silver`, `flights_gold` | active |

The schema names are passed to the pipeline as configuration, so the same code
runs in both targets and the dashboard always reads its own target's gold schema.
