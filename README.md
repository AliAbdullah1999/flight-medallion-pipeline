# Flight Data Pipeline

A Databricks pipeline that ingests live aircraft positions from the
[OpenSky Network](https://opensky-network.org/) API and from CSV files, cleans
them, and builds aggregate tables for a dashboard. It follows the medallion
architecture (bronze, silver, gold) and is deployed as a Databricks Asset Bundle.

## Architecture

```mermaid
flowchart LR
    api[OpenSky REST API] --> bf[bronze_flights]
    csv[CSV files in a UC volume] --> bc[bronze_flights_csv]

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

### Bronze: raw data, no transformations

| Table | Source | How |
|---|---|---|
| `bronze_flights` | OpenSky `/api/states/all` | A custom PySpark streaming data source. Each pipeline run loads one snapshot of every aircraft currently tracked (about 12,000 rows). |
| `bronze_flights_csv` | `/Volumes/workspace/default/flight_csv/` | Auto Loader. Each file is ingested once. |

### Silver: cleaned data

Each bronze table passes through a view (`flight_changes`, `flight_changes_csv`)
that renames `icao24` to `aircraft_id` and derives two columns:

- `flight_phase`: `ground`, `climbing`, `descending` or `cruising`, from `on_ground` and `vertical_rate`
- `hour_of_day`: from `time_position`

Both views feed two tables:

| Table | Contents | Built with |
|---|---|---|
| `silver_flights` | The latest known state of each aircraft, one row per `aircraft_id` | Auto CDC (Delta MERGE, SCD Type 1), sequenced by `time_position` |
| `silver_flight_events` | Every position report, append-only | Append flows |

Both tables apply the same data quality rules:

- **Rows are dropped** if coordinates are missing or out of range, velocity is
  negative, altitude is below -500 m, or the aircraft ID or country is missing.
- **Rows are kept but counted** if the callsign, `last_contact` or
  `time_position` is missing.

### Gold: aggregates

All four read `silver_flight_events`, so counts are position reports, not aircraft.

| Table | Type | Contents |
|---|---|---|
| `gold_flights_summary` | Materialized view | One row of overall totals and velocity/altitude statistics |
| `gold_flights_by_country` | Materialized view | The same metrics per origin country |
| `gold_flights_by_hour` | Materialized view | The same metrics per hour of day (UTC) |
| `hourly_flight_stats` | Streaming table | Report count and average altitude per 1-hour window, flight phase and country |

### Job

`Daily flight refresh` runs every day at 07:00 Asia/Karachi:

1. `refresh_pipeline` runs one pipeline update.
2. `refresh_dashboard` re-runs the dashboard queries, only if step 1 succeeded.

A failed run emails the user who deployed the bundle.

## Repository layout

```
databricks.yml                  Bundle: pipeline, job, dashboard, targets
transformations/
  bronze/bronze_flights.py      OpenSky data source and bronze table
  bronze/bronze_flights_csv.py  Auto Loader bronze table and its view
  silver/cleaned_flights.py     Views, quality rules, both silver tables
  gold/                         One file per gold table
dashboards/flight_ops.lvdash.json   AI/BI dashboard definition
Exploration/                    Ad hoc notebook for inspecting the tables
```

## Deploying

You need the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
and a workspace with Unity Catalog and serverless compute.

```bash
databricks auth login --host <your-workspace-url>

databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run daily_flight_refresh -t dev
```

Before deploying to your own workspace, change `host` under `targets` and the
`warehouse_id` default in `databricks.yml`.

### Targets

| Target | Schema | Notes |
|---|---|---|
| `dev` (default) | `workspace.flights_dev` | Resources are prefixed with `[dev <user>]` and the job schedule is paused. |
| `prod` | `workspace.default` | The schedule is active. |

The dashboard reads from its own target's schema.

## Limitations

- **One snapshot per run.** A daily schedule gives one snapshot a day, so the
  by-hour table is concentrated in a single hour. Run the job more often for a
  fuller picture.
- **Anonymous API access.** OpenSky rate-limits anonymous callers. The reader
  never calls the API more than once a minute and fails the run on HTTP 429.
- **Replays are approximate.** OpenSky does not serve past snapshots to
  anonymous callers, so a batch replayed after a failure loads the current
  snapshot instead of the original one.
- **No automated tests yet.**
