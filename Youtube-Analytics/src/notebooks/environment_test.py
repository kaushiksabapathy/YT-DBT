# Databricks notebook source

import requests

# COMMAND ----------

dbutils.widgets.text("environment", "")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("secret_scope", "")

environment = dbutils.widgets.get("environment")
catalog = dbutils.widgets.get("catalog")
secret_scope = dbutils.widgets.get("secret_scope")

print(f"Environment: {environment}")
print(f"Catalog: {catalog}")
print(f"Secret scope: {secret_scope}")

# COMMAND ----------

api_key = dbutils.secrets.get(
    scope=secret_scope,
    key="youtube-api-key"
)

print("API secret retrieved successfully")

# COMMAND ----------

response = requests.get(
    "https://www.googleapis.com/youtube/v3/channels",
    params={
        "part": "snippet,statistics",
        "forHandle": "@MrBeast",
        "key": api_key
    },
    timeout=30
)

if response.status_code != 200:
    raise RuntimeError(
        f"YouTube API failed: HTTP {response.status_code}"
    )

data = response.json()

channel = data["items"][0]

print(f"Channel ID: {channel['id']}")
print(f"Channel Name: {channel['snippet']['title']}")

# COMMAND ----------

spark.sql(f"USE CATALOG `{catalog}`")

display(
    spark.sql("SELECT current_catalog() AS catalog")
)

print("Environment validation completed successfully")