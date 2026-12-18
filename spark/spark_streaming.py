import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    from_unixtime,
    to_timestamp,
    window,
    count,
    row_number
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    BooleanType
)
from pyspark.sql.window import Window

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS


# =====================================================
# 1. CREATE SPARK SESSION
# =====================================================

spark = SparkSession.builder \
    .appName("WikimediaStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# =====================================================
# 2. INFLUXDB CONFIGURATION
# =====================================================

INFLUXDB_URL = os.getenv("INFLUXDB_URL")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET")

if not all([
    INFLUXDB_URL,
    INFLUXDB_TOKEN,
    INFLUXDB_ORG,
    INFLUXDB_BUCKET
]):
    raise ValueError("InfluxDB environment variables are missing!")

influx_client = InfluxDBClient(
    url=INFLUXDB_URL,
    token=INFLUXDB_TOKEN,
    org=INFLUXDB_ORG
)

write_api = influx_client.write_api(
    write_options=SYNCHRONOUS
)


# =====================================================
# 3. HELPER FUNCTION: WRITE TO INFLUXDB
# =====================================================

def write_points(points):

    if points:
        write_api.write(
            bucket=INFLUXDB_BUCKET,
            org=INFLUXDB_ORG,
            record=points
        )


# =====================================================
# 4. DEFINE JSON SCHEMA
# =====================================================

schema = StructType([
    StructField("title", StringType(), True),
    StructField("server_name", StringType(), True),
    StructField("type", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("bot", BooleanType(), True),
    StructField("user", StringType(), True)
])


# =====================================================
# 5. READ DATA FROM KAFKA
# =====================================================

kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "wiki-kafka:19092") \
    .option("subscribe", "wiki-recent-changes") \
    .option("startingOffsets", "latest") \
    .load()


# =====================================================
# 6. PARSE JSON
# =====================================================

events = kafka_stream.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
)


# =====================================================
# 7. EXTRACT FIELDS
# =====================================================

clean_events = events.select(
    col("data.title").alias("title"),
    col("data.server_name").alias("server_name"),
    col("data.type").alias("event_type"),
    col("data.timestamp").alias("event_timestamp"),
    col("data.bot").alias("bot"),
    col("data.user").alias("user")
)


# =====================================================
# 8. CONVERT TIMESTAMP
# =====================================================

events_with_time = clean_events.withColumn(
    "event_time",
    to_timestamp(from_unixtime(col("event_timestamp")))
).filter(
    col("event_time").isNotNull()
)


# =====================================================
# COMMON CONFIGURATION
# =====================================================

WINDOW_DURATION = "10 seconds"
WATERMARK_DURATION = "30 seconds"
TRIGGER_INTERVAL = "5 seconds"


# =====================================================
# AGGREGATION 1: EVENTS PER WEBSITE
# MEASUREMENT: EventsPerWebsite
# =====================================================

website_counts = events_with_time \
    .withWatermark("event_time", WATERMARK_DURATION) \
    .groupBy(
        window(col("event_time"), WINDOW_DURATION),
        col("server_name")
    ) \
    .agg(
        count("*").alias("events_count")
    )


def write_website_counts(batch_df, batch_id):

    points = []

    for row in batch_df.collect():

        points.append(
            Point("EventsPerWebsite")
            .tag("server_name", row["server_name"] or "unknown")
            .field("events_count", int(row["events_count"]))
            .time(row["window"]["start"], WritePrecision.S)
        )

    write_points(points)


query1 = website_counts.writeStream \
    .queryName("EventsPerWebsite") \
    .outputMode("update") \
    .foreachBatch(write_website_counts) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()


# =====================================================
# AGGREGATION 2: EVENTS PER EVENT TYPE
# MEASUREMENT: EventsPerEventType
# =====================================================

event_type_counts = events_with_time \
    .withWatermark("event_time", WATERMARK_DURATION) \
    .groupBy(
        window(col("event_time"), WINDOW_DURATION),
        col("event_type")
    ) \
    .agg(
        count("*").alias("events_count")
    )


def write_event_type_counts(batch_df, batch_id):

    points = []

    for row in batch_df.collect():

        points.append(
            Point("EventsPerEventType")
            .tag("event_type", row["event_type"] or "unknown")
            .field("events_count", int(row["events_count"]))
            .time(row["window"]["start"], WritePrecision.S)
        )

    write_points(points)


query2 = event_type_counts.writeStream \
    .queryName("EventsPerEventType") \
    .outputMode("update") \
    .foreachBatch(write_event_type_counts) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()


# =====================================================
# AGGREGATION 3: TOP 10 MOST ACTIVE WEBSITES
# MEASUREMENT: Top10Websites
# =====================================================

def top_websites(batch_df, batch_id):

    result = batch_df.groupBy("server_name") \
        .agg(
            count("*").alias("events_count")
        )

    ranking = Window.orderBy(
        col("events_count").desc()
    )

    result = result.withColumn(
        "rank",
        row_number().over(ranking)
    ).filter(
        col("rank") <= 10
    )

    points = []

    for row in result.collect():

        points.append(
            Point("Top10Websites")
            .tag("server_name", row["server_name"] or "unknown")
            .field("events_count", int(row["events_count"]))
            .field("rank", int(row["rank"]))
        )

    write_points(points)


query3 = events_with_time.writeStream \
    .queryName("Top10Websites") \
    .foreachBatch(top_websites) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()


# =====================================================
# AGGREGATION 4: BOT VS HUMAN
# MEASUREMENT: BotVsHuman
# =====================================================

bot_counts = events_with_time \
    .withWatermark("event_time", WATERMARK_DURATION) \
    .groupBy(
        window(col("event_time"), WINDOW_DURATION),
        col("bot")
    ) \
    .agg(
        count("*").alias("events_count")
    )


def write_bot_counts(batch_df, batch_id):

    points = []

    for row in batch_df.collect():

        points.append(
            Point("BotVsHuman")
            .tag("bot", str(row["bot"]).lower())
            .field("events_count", int(row["events_count"]))
            .time(row["window"]["start"], WritePrecision.S)
        )

    write_points(points)


query4 = bot_counts.writeStream \
    .queryName("BotVsHuman") \
    .outputMode("update") \
    .foreachBatch(write_bot_counts) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()


# =====================================================
# AGGREGATION 5: TOP 10 EDITED PAGES
# MEASUREMENT: Top10EditedPages
# =====================================================

def top_pages(batch_df, batch_id):

    result = batch_df.groupBy("title") \
        .agg(
            count("*").alias("edits_count")
        )

    ranking = Window.orderBy(
        col("edits_count").desc()
    )

    result = result.withColumn(
        "rank",
        row_number().over(ranking)
    ).filter(
        col("rank") <= 10
    )

    points = []

    for row in result.collect():

        points.append(
            Point("Top10EditedPages")
            .tag("title", row["title"] or "unknown")
            .field("edits_count", int(row["edits_count"]))
            .field("rank", int(row["rank"]))
        )

    write_points(points)


query5 = events_with_time.writeStream \
    .queryName("Top10EditedPages") \
    .foreachBatch(top_pages) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()


# =====================================================
# AGGREGATION 6: TOTAL EVENTS
# MEASUREMENT: TotalEvents
# =====================================================

total_events = events_with_time \
    .withWatermark("event_time", WATERMARK_DURATION) \
    .groupBy(
        window(col("event_time"), WINDOW_DURATION)
    ) \
    .agg(
        count("*").alias("total_events")
    )


def write_total_events(batch_df, batch_id):

    points = []

    for row in batch_df.collect():

        points.append(
            Point("TotalEvents")
            .field("total_events", int(row["total_events"]))
            .time(row["window"]["start"], WritePrecision.S)
        )

    write_points(points)


query6 = total_events.writeStream \
    .queryName("TotalEvents") \
    .outputMode("update") \
    .foreachBatch(write_total_events) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()


# =====================================================
# KEEP ALL QUERIES RUNNING
# =====================================================

spark.streams.awaitAnyTermination()