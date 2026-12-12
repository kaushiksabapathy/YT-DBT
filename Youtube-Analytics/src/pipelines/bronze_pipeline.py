from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("project.catalog")

landing_path = f"/Volumes/{catalog}/landing/raw"


def read_raw_json(entity):

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option(
            "cloudFiles.inferColumnTypes",
            "true"
        )
        .option(
            "cloudFiles.schemaEvolutionMode",
            "addNewColumns"
        )
        .load(f"{landing_path}/{entity}/")
        .withColumn(
            "raw_ingestion_datetime",
            F.current_timestamp()
        )
        .withColumn(
            "source_file",
            F.col("_metadata.file_path")
        )
    )


@dp.table(
    name="channels",
    comment="Raw YouTube channel observations"
)
@dp.expect(
    "valid_channel_id",
    "id IS NOT NULL"
)
def bronze_channels():

    return read_raw_json("channels")


@dp.table(
    name="playlist_items",
    comment="Raw YouTube uploaded playlist items"
)
@dp.expect(
    "valid_playlist_item_id",
    "id IS NOT NULL"
)
def bronze_playlist_items():

    return read_raw_json("playlist_items")


@dp.table(
    name="videos",
    comment="Raw YouTube video observations"
)
@dp.expect(
    "valid_video_id",
    "id IS NOT NULL"
)
def bronze_videos():

    return read_raw_json("videos")