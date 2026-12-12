# Databricks notebook source

import sys
import os
import json
import uuid

from pathlib import Path
from datetime import datetime, timezone

sys.path.insert(
    0,
    str(Path(os.getcwd()).parent)
)

from utils.api_client import YouTubeAPIClient

# COMMAND ----------

dbutils.widgets.text("environment", "")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("secret_scope", "")
dbutils.widgets.text("channel_handle", "@MrBeast")

environment = dbutils.widgets.get("environment")
catalog = dbutils.widgets.get("catalog")
secret_scope = dbutils.widgets.get("secret_scope")
channel_handle = dbutils.widgets.get("channel_handle")

api_key = dbutils.secrets.get(
    scope=secret_scope,
    key="youtube-api-key"
)

client = YouTubeAPIClient(
    api_key=api_key,
    max_retries=3
)

batch_id = str(uuid.uuid4())

extracted_at = datetime.now(timezone.utc)
snapshot_date = extracted_at.date().isoformat()

landing_path = f"/Volumes/{catalog}/landing/raw"

# COMMAND ----------

def write_json(entity, records):

    folder = f"{landing_path}/{entity}/{snapshot_date}"

    os.makedirs(folder, exist_ok=True)

    file_path = f"{folder}/{batch_id}.json"

    with open(file_path, "w", encoding="utf-8") as file:

        for record in records:

            enriched_record = {
                **record,
                "batch_id": batch_id,
                "snapshot_date": snapshot_date,
                "extracted_at": extracted_at.isoformat(),
                "source_endpoint": entity
            }

            file.write(
                json.dumps(
                    enriched_record,
                    ensure_ascii=False
                ) + "\n"
            )

    print(f"{entity}: {len(records)} records written")


def chunks(items, size=50):

    for i in range(0, len(items), size):
        yield items[i:i + size]

# COMMAND ----------

try:

    # 1. Extract channel information

    channels = client.get(
        "channels",
        {
            "part": "snippet,statistics,contentDetails",
            "forHandle": channel_handle
        }
    ).get("items", [])

    if not channels:
        raise RuntimeError("Channel not found")

    channel = channels[0]

    channel_id = channel["id"]

    uploads_playlist = (
        channel["contentDetails"]
        ["relatedPlaylists"]
        ["uploads"]
    )

    print(f"Channel ID: {channel_id}")

    # 2. Extract uploaded video IDs

    playlist_items = list(
        client.paginate(
            "playlistItems",
            {
                "part": "snippet,contentDetails",
                "playlistId": uploads_playlist,
                "maxResults": 50
            }
        )
    )

    video_ids = list(dict.fromkeys(
        item["contentDetails"]["videoId"]
        for item in playlist_items
    ))

    print(f"Videos discovered: {len(video_ids)}")

    # 3. Extract video statistics in batches

    videos = []

    for video_batch in chunks(video_ids, 50):

        response = client.get(
            "videos",
            {
                "part": "snippet,statistics,contentDetails",
                "id": ",".join(video_batch)
            }
        )

        videos.extend(response.get("items", []))

    # 4. Write raw JSON after extraction succeeds

    write_json("channels", channels)

    write_json("playlist_items", playlist_items)

    write_json("videos", videos)

    print(f"Batch completed: {batch_id}")

finally:

    client.close()