from pyspark import pipelines as dp
from pyspark_datasources import OpenSkyDataSource

# Register the data source (already part of the pipeline dependencies)
spark.dataSource.register(OpenSkyDataSource)

@dp.table(
    comment="Bronze layer: Raw flight tracking data ingestion",
    table_properties={"quality": "bronze"}
)
def bronze_flights():
    """Bronze layer ingestion - raw data with no transformations."""
    return spark.readStream.format("opensky").load()
