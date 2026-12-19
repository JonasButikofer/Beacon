# ingest/stream_finnhub_autoloader.py
# Databricks notebook / job task — `spark` is pre-injected.
#
# Structured Streaming job: Auto Loader incrementally ingests JSON files landed
# by stream_finnhub_consumer.py into Bronze.
#
# Two modes, same checkpoint and same table:
#   default                    trigger(availableNow=True): process whatever has landed,
#                              then stop. Right for the scheduled batch-style loader.
#   --interval-seconds N       keep pace with the consumer: run an availableNow batch, wait
#                              N seconds, repeat. Used by beacon_stream_demo. (A real
#                              trigger(processingTime=...) is rejected on serverless compute:
#                              INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED.)
#   --max-runtime-seconds M    in that mode, stop after M seconds (0 = run until cancelled).
# Never run two modes at once: they would fight over the checkpoint.
import argparse
import json
import time

from databricks.sdk.runtime import spark
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, ArrayType,
)

parser = argparse.ArgumentParser()
parser.add_argument("--interval-seconds", type=int, default=0)
parser.add_argument("--max-runtime-seconds", type=int, default=0)
# Overrides for load tests (loadtest/): point the same code at a scratch volume and table.
parser.add_argument("--landing", default="/Volumes/beacon/bronze/quote_landing")
parser.add_argument("--checkpoint", default="/Volumes/beacon/bronze/checkpoints/quotes_raw")
parser.add_argument("--table", default="beacon.bronze.quotes_raw")
args, _ = parser.parse_known_args()  # tolerate notebook-kernel argv

LANDING_PATH, CHECKPOINT_PATH, TABLE = args.landing, args.checkpoint, args.table

SCHEMA = StructType(
    [
        StructField("symbol", StringType()),
        StructField("price", DoubleType()),
        StructField("volume", DoubleType()),
        StructField("trade_time", LongType()),
        StructField("conditions", ArrayType(StringType())),
    ]
)

df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(SCHEMA)
    .load(LANDING_PATH)
    .withColumn("trade_ts", F.to_timestamp(F.col("trade_time") / 1000))
    .withColumn("_ingested_at", F.current_timestamp())
)

def run_batch():
    """One availableNow pass: ingest every file that has landed since the last pass."""
    q = (
        df.writeStream.format("delta")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .outputMode("append")
        .trigger(availableNow=True)
        .toTable(TABLE)
    )
    q.awaitTermination()
    progress = q.lastProgress or {}
    if progress.get("numInputRows"):
        print("PROGRESS " + json.dumps({k: progress.get(k) for k in ("numInputRows", "durationMs", "inputRowsPerSecond",
                                                                   "processedRowsPerSecond")}), flush=True)
    return progress


if args.interval_seconds <= 0:
    run_batch()
else:
    deadline = time.time() + args.max_runtime_seconds if args.max_runtime_seconds else None
    while True:
        started = time.time()
        rows = run_batch().get("numInputRows", 0)
        print(f"[{time.strftime('%H:%M:%S')}] pass took {time.time() - started:.1f}s, {rows} rows", flush=True)
        if deadline and time.time() >= deadline:
            print(f"Reached --max-runtime-seconds={args.max_runtime_seconds}; stopping.")
            break
        time.sleep(args.interval_seconds)
