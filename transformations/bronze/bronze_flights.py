import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

from pyspark import pipelines as dp
from pyspark.sql.datasource import DataSource, SimpleDataSourceStreamReader


# all aircraft currently tracked by OpenSky. extended=1 gives us category too
# https://openskynetwork.github.io/opensky-api/rest.html
OPENSKY_URL = "https://opensky-network.org/api/states/all?extended=1"

# anonymous access is rate limited, don't hit it more than once a minute
MIN_SECONDS_BETWEEN_CALLS = 60

_REQUEST_TIMEOUT_SECONDS = 30
_MAX_ATTEMPTS = 3


def _to_timestamp(epoch_seconds):
    if epoch_seconds is None:
        return None
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)


def _to_float(value):
    # API returns 0 instead of 0.0 sometimes and the columns are DOUBLE
    return None if value is None else float(value)


def _fetch_flight_rows():
    """Calls OpenSky once. Returns (rows, snapshot_time).

    Rows come back as a list of tuples in schema order. Has to be a list,
    the stream reader pickles the result and a generator breaks that.
    """
    request = urllib.request.Request(
        OPENSKY_URL, headers={"User-Agent": "flight-pipeline/1.0"}
    )

    last_error = None
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
                payload = json.loads(response.read().decode("utf-8"))
            break
        except urllib.error.HTTPError as error:
            # out of credits for the day, no point retrying
            if error.code == 429:
                raise RuntimeError(
                    "OpenSky API rate limit reached (HTTP 429). "
                    "Run the pipeline less often or use an OpenSky account."
                ) from error
            last_error = error
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as error:
            last_error = error
        if attempt < _MAX_ATTEMPTS:
            time.sleep(5 * attempt)
    else:
        # fail the update, better than quietly loading nothing
        raise RuntimeError(
            f"OpenSky API call failed after {_MAX_ATTEMPTS} attempts: {last_error}"
        ) from last_error

    snapshot_time = payload.get("time") or int(time.time())
    time_ingest = datetime.now(timezone.utc)
    rows = []

    # each state is a plain list, positions are:
    #  0 icao24          6 latitude        12 sensors
    #  1 callsign        7 baro_altitude   13 geo_altitude
    #  2 origin_country  8 on_ground       14 squawk
    #  3 time_position   9 velocity        15 spi
    #  4 last_contact   10 true_track      16 position_source
    #  5 longitude      11 vertical_rate   17 category
    # "states" is null when nothing matches
    for s in payload.get("states") or []:
        callsign = s[1].strip() if s[1] else None
        rows.append((
            time_ingest,
            s[0],
            callsign or None,
            s[2],
            _to_timestamp(s[3]),
            _to_timestamp(s[4]),
            _to_float(s[5]),
            _to_float(s[6]),
            _to_float(s[13]),
            _to_float(s[7]),
            s[8],
            _to_float(s[9]),
            _to_float(s[10]),
            _to_float(s[11]),
            s[17] if len(s) > 17 else None,
            s[14],
            s[15],
        ))

    return rows, snapshot_time


class OpenSkyStreamReader(SimpleDataSourceStreamReader):
    """One OpenSky snapshot per microbatch.

    Offset = snapshot time from the API plus when we fetched it. If read()
    hands back the same offset Spark treats it as no new data, so a triggered
    run stops after one snapshot.
    """

    def initialOffset(self):
        return {"snapshot_time": 0, "fetched_at": 0}

    def read(self, start):
        # compare against our own clock, not OpenSky's
        if time.time() - start.get("fetched_at", 0) < MIN_SECONDS_BETWEEN_CALLS:
            return iter([]), start

        rows, snapshot_time = _fetch_flight_rows()
        if snapshot_time <= start.get("snapshot_time", 0):
            return iter([]), start
        return iter(rows), {"snapshot_time": snapshot_time, "fetched_at": int(time.time())}

    def readBetweenOffsets(self, start, end):
        # only used when a batch gets replayed after a failure. OpenSky won't
        # give us old snapshots without an account so we just take the current one
        rows, _ = _fetch_flight_rows()
        return iter(rows)


class OpenSkyDataSource(DataSource):

    @classmethod
    def name(cls):
        return "opensky"

    def schema(self):
        return (
            "time_ingest TIMESTAMP, "
            "icao24 STRING, "
            "callsign STRING, "
            "origin_country STRING, "
            "time_position TIMESTAMP, "
            "last_contact TIMESTAMP, "
            "longitude DOUBLE, "
            "latitude DOUBLE, "
            "geo_altitude DOUBLE, "
            "baro_altitude DOUBLE, "
            "on_ground BOOLEAN, "
            "velocity DOUBLE, "
            "true_track DOUBLE, "
            "vertical_rate DOUBLE, "
            "category INT, "
            "squawk STRING, "
            "spi BOOLEAN"
        )

    def simpleStreamReader(self, schema):
        return OpenSkyStreamReader()


# schema names come from the pipeline configuration in databricks.yml
BRONZE = spark.conf.get("flights.bronze_schema")

spark.dataSource.register(OpenSkyDataSource)


@dp.table(
    name=f"{BRONZE}.bronze_flights",
    comment="Raw flight states from the OpenSky API",
    table_properties={"quality": "bronze"}
)
def bronze_flights():
    return spark.readStream.format("opensky").load()
