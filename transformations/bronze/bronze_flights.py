import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

from pyspark import pipelines as dp
from pyspark.sql.datasource import DataSource, SimpleDataSourceStreamReader


# Live aircraft state vectors from the OpenSky Network, whole world.
# extended=1 adds the aircraft category as the last field of every state.
# Docs: https://openskynetwork.github.io/opensky-api/rest.html
OPENSKY_URL = "https://opensky-network.org/api/states/all?extended=1"

# Anonymous callers get a small daily credit budget and data that only changes
# every 10 seconds, so never call the API more often than this.
MIN_SECONDS_BETWEEN_CALLS = 60

_REQUEST_TIMEOUT_SECONDS = 30
_MAX_ATTEMPTS = 3


def _to_timestamp(epoch_seconds):
    """Unix seconds -> timezone-aware datetime, keeping nulls as nulls."""
    if epoch_seconds is None:
        return None
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)


def _to_float(value):
    # The API sends whole numbers as JSON ints (e.g. velocity 0); the columns are DOUBLE.
    return None if value is None else float(value)


def _fetch_flight_rows():
    """Call the OpenSky API once and return (rows, snapshot_time).

    rows is a list of tuples in the order of OpenSkyDataSource.schema().
    It is a list (not a generator) because SimpleDataSourceStreamReader
    caches and copies results, and generators cannot be pickled.

    Raises if the API cannot be reached after a few attempts, so a broken
    source fails the pipeline update instead of silently loading nothing.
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
            # 429 means the daily credit budget is used up; retrying will not help.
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
        raise RuntimeError(
            f"OpenSky API call failed after {_MAX_ATTEMPTS} attempts: {last_error}"
        ) from last_error

    snapshot_time = payload.get("time") or int(time.time())
    time_ingest = datetime.now(timezone.utc)
    rows = []

    # "states" is null when no aircraft match. Each state is a positional list:
    #  0 icao24          6 latitude        12 sensors (unused)
    #  1 callsign        7 baro_altitude   13 geo_altitude
    #  2 origin_country  8 on_ground       14 squawk
    #  3 time_position   9 velocity        15 spi
    #  4 last_contact   10 true_track      16 position_source (unused)
    #  5 longitude      11 vertical_rate   17 category (only with extended=1)
    for s in payload.get("states") or []:
        callsign = s[1].strip() if s[1] else None
        rows.append((
            time_ingest,                        # time_ingest
            s[0],                               # icao24
            callsign or None,                   # callsign (blank -> null)
            s[2],                               # origin_country
            _to_timestamp(s[3]),                # time_position
            _to_timestamp(s[4]),                # last_contact
            _to_float(s[5]),                    # longitude
            _to_float(s[6]),                    # latitude
            _to_float(s[13]),                   # geo_altitude
            _to_float(s[7]),                    # baro_altitude
            s[8],                               # on_ground
            _to_float(s[9]),                    # velocity
            _to_float(s[10]),                   # true_track
            _to_float(s[11]),                   # vertical_rate
            s[17] if len(s) > 17 else None,     # category
            s[14],                              # squawk
            s[15],                              # spi
        ))

    return rows, snapshot_time


class OpenSkyStreamReader(SimpleDataSourceStreamReader):
    """Streaming reader that loads one OpenSky snapshot per microbatch.

    The offset holds the API's snapshot time and when we fetched it.
    Returning the same offset tells Spark there is nothing new, which is how
    a triggered pipeline update knows to stop after one snapshot instead of
    polling forever.
    """

    def initialOffset(self):
        return {"snapshot_time": 0, "fetched_at": 0}

    def read(self, start):
        # Throttle on our own clock, so it still works if it differs from OpenSky's.
        if time.time() - start.get("fetched_at", 0) < MIN_SECONDS_BETWEEN_CALLS:
            return iter([]), start

        rows, snapshot_time = _fetch_flight_rows()
        if snapshot_time <= start.get("snapshot_time", 0):
            return iter([]), start
        return iter(rows), {"snapshot_time": snapshot_time, "fetched_at": int(time.time())}

    def readBetweenOffsets(self, start, end):
        # Called after a failure to replay a batch that was planned but not
        # committed. OpenSky does not serve past snapshots to anonymous
        # callers, so the closest substitute is the current one.
        rows, _ = _fetch_flight_rows()
        return iter(rows)


class OpenSkyDataSource(DataSource):
    """PySpark Python Data Source for live OpenSky flight tracking data."""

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


# Register the custom data source so spark.readStream.format("opensky") works
spark.dataSource.register(OpenSkyDataSource)


@dp.table(
    comment="Bronze layer: Raw flight tracking data ingestion from OpenSky API",
    table_properties={"quality": "bronze"}
)
def bronze_flights():
    """Bronze layer ingestion - raw flight states with no transformations."""
    return spark.readStream.format("opensky").load()
