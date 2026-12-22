"""ex11 bars stream (Step K.5a, DESIGN §7.3): Kafka trades -> 1-minute bars.

Two queries in one application, each with its own S3 checkpoint:

  bars_1m     Kafka ex11.markets.trades.v1 -> from_json (DECIMAL(18,4) prices)
              -> watermark on event_time (simulated time) -> dropDuplicatesWithinWatermark(event_id)
              -> 1-minute OHLCV + VWAP + count, append mode
              -> Iceberg lakehouse.ex11_markets.bars_1m (identity partition sim_date).
              Exactly-once: Iceberg's streaming writer records the query id and epoch in
              each snapshot's summary and skips an epoch it already committed.
  bars_kafka  the Iceberg table, read incrementally -> ex11.markets.bars.1m.v1 (key
              security_id, CloudEvents headers). At-least-once: Iceberg is the source of truth.

Spark's Kafka source keeps its offsets in the checkpoint and never commits them to a
group, so Kafka shows no lag for it. The driver serves its own progress instead (port
EX11_PROGRESS_PORT, read by the console's BFF):

  GET /progress   per query: the last progress, totals since this driver started (input
                  rows, rows dropped by the watermark, the largest batch), recent batches
  GET /table      the Iceberg table: rows, distinct (security_id, window_start) keys and so
                  duplicates, per simulated date the minutes without a bar, recent snapshots

Environment (the console's SparkApplication sets it; secrets come from Secret
kafka-client-spark, never from the CR):
  KAFKA_BOOTSTRAP_SERVERS, KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD (OAuth-over-PLAIN: the
  broker exchanges the Keycloak client id/secret for a token), KAFKA_CA_PEM,
  EX11_CHECKPOINTS (s3a://ex-11-kafka-markets/checkpoints), EX11_PROGRESS_PORT (8090).
  Polaris: spark.sql.catalog.lakehouse.credential (SPARK_SUBMIT_OPTS).

Usage:
  bars_stream.py [--max-offsets-per-trigger 20000] [--trigger-s 10] [--watermark-s 120]
                 [--starting-offsets earliest|latest] [--checkpoint main]
"""
import argparse
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

TRADES = "ex11.markets.trades.v1"
BARS_TOPIC = "ex11.markets.bars.1m.v1"
NAMESPACE = "lakehouse.ex11_markets"
TABLE = f"{NAMESPACE}.bars_1m"
PRODUCER_ID = "spark-bars"
TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"

TRADE_SCHEMA = T.StructType([
    T.StructField("producer_id", T.StringType()),
    T.StructField("seq", T.LongType()),
    T.StructField("sim_date", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("event_id", T.StringType()),
    T.StructField("security_id", T.StringType()),
    T.StructField("ticker", T.StringType()),
    T.StructField("price", T.DecimalType(18, 4)),
    T.StructField("size", T.LongType()),
])

TABLE_DDL = (
    "security_id STRING, ticker STRING, sim_date DATE, window_start TIMESTAMP, window_end TIMESTAMP, "
    "open DECIMAL(18,4), high DECIMAL(18,4), low DECIMAL(18,4), close DECIMAL(18,4), "
    "volume BIGINT, vwap DOUBLE, trade_count BIGINT, computed_at TIMESTAMP"
)


def kafka_options(env=os.environ):
    jaas = ('org.apache.kafka.common.security.plain.PlainLoginModule required '
            f'username="{env["KAFKA_SASL_USERNAME"]}" password="{env["KAFKA_SASL_PASSWORD"]}";')
    return {
        "kafka.bootstrap.servers": env["KAFKA_BOOTSTRAP_SERVERS"],
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas,
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.location": env["KAFKA_CA_PEM"],
    }


def parse_trades(raw):
    """Kafka records (a binary or string `value`) -> valid trades with an event-time timestamp.

    A record that isn't a trade (a poison record, DESIGN §3.1) parses to nulls and is
    dropped here; lake-sink's DLQ keeps its bytes.
    """
    t = F.from_json(F.col("value").cast("string"), TRADE_SCHEMA).alias("t")
    return (raw.select(t)
            .select("t.*")
            .withColumn("event_ts", F.to_timestamp("event_time", TIME_FORMAT))
            .withColumn("sim_date", F.to_date("sim_date"))
            .where(F.col("event_ts").isNotNull() & F.col("event_id").isNotNull()
                   & F.col("security_id").isNotNull() & F.col("sim_date").isNotNull()
                   & F.col("seq").isNotNull() & (F.col("price") > 0) & (F.col("size") >= 1)))


def bars(trades, watermark_s):
    """Valid trades -> 1-minute bars (append mode: a window is final once the watermark passes it).

    open/close are the first/last trade by (event_time, seq); VWAP is exact in DECIMAL and
    rounded once, to a double.
    """
    order = F.struct("event_ts", "seq")
    return (trades
            .withWatermark("event_ts", f"{watermark_s} seconds")
            .dropDuplicatesWithinWatermark(["event_id"])
            .groupBy(F.window("event_ts", "1 minute"), "sim_date", "security_id")
            .agg(F.max("ticker").alias("ticker"),
                 F.min_by("price", order).alias("open"),
                 F.max("price").alias("high"),
                 F.min("price").alias("low"),
                 F.max_by("price", order).alias("close"),
                 F.sum("size").alias("volume"),
                 F.sum(F.col("price") * F.col("size")).alias("notional"),
                 F.count(F.lit(1)).alias("trade_count"))
            .select("security_id", "ticker", "sim_date",
                    F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "open", "high", "low", "close", "volume",
                    (F.col("notional") / F.col("volume")).cast("double").alias("vwap"),
                    "trade_count",
                    F.current_timestamp().alias("computed_at")))


def bar_records(table_rows):
    """Bar rows -> Kafka records (key, value = bar-1m.v1 JSON, CloudEvents binary-mode headers)."""
    def ts(c):
        return F.date_format(c, TIME_FORMAT)

    window_start = ts("window_start")
    value = F.to_json(F.struct(
        F.lit(PRODUCER_ID).alias("producer_id"),
        "security_id", "ticker",
        F.date_format("sim_date", "yyyy-MM-dd").alias("sim_date"),
        window_start.alias("window_start"),
        ts("window_end").alias("window_end"),
        ts("computed_at").alias("ingest_time"),
        "open", "high", "low", "close", "volume", "vwap", "trade_count"))

    def header(key, v):
        return F.struct(F.lit(key).alias("key"), v.cast("binary").alias("value"))

    headers = F.array(
        header("ce_specversion", F.lit("1.0")),
        header("ce_id", F.concat_ws(":", F.lit(PRODUCER_ID), F.lit("bar"), "security_id", window_start)),
        header("ce_source", F.lit(f"/ex-11-kafka-markets/spark/{PRODUCER_ID}")),
        header("ce_type", F.lit("dev.archistrate.ex11.markets.bar-1m.v1")),
        header("ce_time", ts("window_end")),
        header("ce_dataschema", F.lit("examples/11-kafka-markets/schemas/bar-1m.v1.json")),
        header("content-type", F.lit("application/json")),
    )
    return table_rows.select(F.col("security_id").alias("key"), value.alias("value"), headers.alias("headers"))


# ---------------------------------------------------------------- progress


def _stateful(progress):
    ops = progress.get("stateOperators") or []
    return {
        "rows_dropped_by_watermark": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),
        "state_rows": sum(o.get("numRowsTotal", 0) for o in ops),
        "state_bytes": sum(o.get("memoryUsedBytes", 0) for o in ops),
    }


class Progress(StreamingQueryListener):
    """Every query's progress since this driver started (a restart starts the totals at 0)."""

    HISTORY = 60

    def __init__(self):
        self.lock = threading.Lock()
        self.queries = {}

    def _q(self, name):
        return self.queries.setdefault(name, {
            "name": name, "id": None, "run_id": None, "started_at": None, "terminated": None,
            "batches": 0, "input_rows": 0, "rows_dropped_by_watermark": 0, "max_batch_rows": 0,
            "last": None, "recent": [],
        })

    def onQueryStarted(self, event):
        with self.lock:
            q = self._q(event.name or str(event.id))
            q.update(id=str(event.id), run_id=str(event.runId), started_at=event.timestamp, terminated=None)

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        s = _stateful(p)
        rows = p.get("numInputRows", 0)
        with self.lock:
            q = self._q(p.get("name") or p.get("id"))
            q["batches"] += 1
            q["input_rows"] += rows
            q["rows_dropped_by_watermark"] += s["rows_dropped_by_watermark"]
            q["max_batch_rows"] = max(q["max_batch_rows"], rows)
            q["last"] = {
                "batch_id": p.get("batchId"),
                "timestamp": p.get("timestamp"),
                "input_rows": rows,
                "input_rows_per_s": p.get("inputRowsPerSecond"),
                "processed_rows_per_s": p.get("processedRowsPerSecond"),
                "trigger_ms": (p.get("durationMs") or {}).get("triggerExecution"),
                "watermark": (p.get("eventTime") or {}).get("watermark"),
                "sources": [{"description": src.get("description"), "end_offset": src.get("endOffset"),
                             "latest_offset": src.get("latestOffset")} for src in p.get("sources") or []],
                "sink_rows": (p.get("sink") or {}).get("numOutputRows"),
                **s,
            }
            q["recent"] = (q["recent"] + [{
                "batch_id": p.get("batchId"), "timestamp": p.get("timestamp"), "input_rows": rows,
                "trigger_ms": q["last"]["trigger_ms"],
                "rows_dropped_by_watermark": s["rows_dropped_by_watermark"],
            }])[-self.HISTORY:]

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        with self.lock:
            for q in self.queries.values():
                if q["id"] == str(event.id):
                    q["terminated"] = {"exception": event.exception}

    def snapshot(self):
        with self.lock:
            return json.loads(json.dumps(self.queries))


def table_check(spark, table=TABLE):
    """Rows, duplicate bars, the minutes without a bar per simulated date, recent snapshots."""
    spark.sql(f"REFRESH TABLE {table}")
    total = spark.sql(
        f"SELECT count(*) AS rows, count(DISTINCT security_id, window_start) AS keys, "
        f"max(window_end) AS latest_window_end, max(computed_at) AS latest_computed_at FROM {table}"
    ).first()
    # A trading minute without a single bar (every name trades every minute at the
    # default rate) is a gap: R2's restart from `latest` without a checkpoint.
    dates = spark.sql(
        f"SELECT sim_date, count(*) AS rows, count(DISTINCT window_start) AS minutes, "
        f"min(window_start) AS first, max(window_start) AS last, "
        f"CAST((unix_timestamp(max(window_start)) - unix_timestamp(min(window_start))) / 60 + 1 AS BIGINT) "
        f"- count(DISTINCT window_start) AS missing_minutes "
        f"FROM {table} GROUP BY sim_date ORDER BY sim_date"
    ).collect()
    snapshots = spark.sql(
        f"SELECT committed_at, snapshot_id, operation, summary['added-records'] AS added_records, "
        f"summary['total-records'] AS total_records, summary['spark.sql.streaming.queryId'] AS query_id, "
        f"summary['spark.sql.streaming.epochId'] AS epoch_id FROM {table}.snapshots ORDER BY committed_at DESC"
    ).collect()

    def iso(v):
        return v.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if v is not None else None

    return {
        "table": table,
        "rows": total["rows"],
        "keys": total["keys"],
        "duplicates": total["rows"] - total["keys"],
        "latest_window_end": iso(total["latest_window_end"]),
        "latest_computed_at": iso(total["latest_computed_at"]),
        "dates": [{"sim_date": str(r["sim_date"]), "rows": r["rows"], "minutes": r["minutes"],
                   "first": iso(r["first"]), "last": iso(r["last"]), "missing_minutes": r["missing_minutes"]}
                  for r in dates],
        "snapshot_count": len(snapshots),
        "snapshots": [{"committed_at": iso(r["committed_at"]), "snapshot_id": str(r["snapshot_id"]),
                       "operation": r["operation"],
                       "added_records": int(r["added_records"]) if r["added_records"] else None,
                       "total_records": int(r["total_records"]) if r["total_records"] else None,
                       "query_id": r["query_id"], "epoch_id": r["epoch_id"]}
                      for r in snapshots[:10]],
    }


def serve(port, progress, spark, settings):
    """The driver's progress endpoint (HTTP, read by the BFF; NetworkPolicy spark-driver-progress)."""
    started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    lock = threading.Lock()
    cache = {"at": 0.0, "body": None}

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802 (http.server's name)
            if self.path == "/progress":
                self._send(200, {"app_id": spark.sparkContext.applicationId, "driver_started_at": started,
                                 "settings": settings, "queries": progress.snapshot()})
            elif self.path == "/table":
                # One check at a time, reused for 5 s: each is a Spark job on the shared executor.
                with lock:
                    try:
                        if cache["body"] is None or time.monotonic() - cache["at"] > 5:
                            cache["body"] = table_check(spark)
                            cache["at"] = time.monotonic()
                        self._send(200, cache["body"])
                    except Exception as e:  # noqa: BLE001 (reported to the caller)
                        self._send(503, {"error": str(e).splitlines()[0][:500]})
            else:
                self._send(404, {"error": "not found"})

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="ex11-progress", daemon=True).start()
    return server


# ---------------------------------------------------------------- main


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--max-offsets-per-trigger", type=int, default=20000)
    p.add_argument("--trigger-s", type=int, default=10)
    p.add_argument("--watermark-s", type=int, default=120)
    p.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    p.add_argument("--checkpoint", default="main")
    args = p.parse_args()
    settings = vars(args)

    checkpoints = os.environ["EX11_CHECKPOINTS"].rstrip("/")
    trigger = f"{args.trigger_s} seconds"

    spark = SparkSession.builder.appName("ex11-bars-stream").getOrCreate()
    progress = Progress()
    spark.streams.addListener(progress)
    serve(int(os.environ.get("EX11_PROGRESS_PORT", "8090")), progress, spark, settings)

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    # Identity partition on sim_date: transform partitions fail on the streaming write
    # path through the Polaris catalog (platforms/spark README, "Streaming").
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({TABLE_DDL}) USING iceberg PARTITIONED BY (sim_date) "
              "TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', "
              "'write.metadata.previous-versions-max'='50')")

    kafka = kafka_options()
    raw = (spark.readStream.format("kafka")
           .options(**kafka)
           .option("subscribe", TRADES)
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
           .option("groupIdPrefix", "ex11.spark")
           .option("kafka.isolation.level", "read_committed")
           # Retention and the Lab's DeleteRecords remove offsets a checkpoint may still point at.
           .option("failOnDataLoss", "false")
           .load())
    (bars(parse_trades(raw), args.watermark_s)
     .writeStream.format("iceberg")
     .queryName("bars_1m")
     .outputMode("append")
     .option("fanout-enabled", "true")
     .option("checkpointLocation", f"{checkpoints}/bars_1m/{args.checkpoint}")
     .trigger(processingTime=trigger)
     .toTable(TABLE))

    (bar_records(spark.readStream.format("iceberg")
                 .option("streaming-skip-delete-snapshots", "true")
                 .option("streaming-skip-overwrite-snapshots", "true")
                 .load(TABLE))
     .writeStream.format("kafka")
     .queryName("bars_kafka")
     .options(**kafka)
     .option("topic", BARS_TOPIC)
     .option("kafka.acks", "all")
     .option("checkpointLocation", f"{checkpoints}/bars_kafka/{args.checkpoint}")
     .trigger(processingTime=trigger)
     .start())

    print(f"EX11 bars stream started: {json.dumps(settings)}", flush=True)
    # A failed query raises here: the driver exits non-zero and the operator restarts the
    # application, which resumes from the checkpoints.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
