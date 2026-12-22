"""ex11 bars stream (Steps K.5a and K.5b, DESIGN §7.3): Kafka trades -> 1-minute bars, and
trades joined with quotes -> the effective spread.

Three queries in one application, each with its own S3 checkpoint:

  bars_1m     Kafka ex11.markets.trades.v1 -> from_json (DECIMAL(18,4) prices)
              -> watermark on event_time (simulated time) -> dropDuplicatesWithinWatermark(event_id)
              -> 1-minute OHLCV + VWAP + count, append mode
              -> Iceberg lakehouse.ex11_markets.bars_1m (identity partition sim_date).
              Exactly-once: Iceberg's streaming writer records the query id and epoch in
              each snapshot's summary and skips an epoch it already committed.
  bars_kafka  the Iceberg table, read incrementally -> ex11.markets.bars.1m.v1 (key
              security_id, CloudEvents headers). At-least-once: Iceberg is the source of truth.
  spread      trades as-of quotes: each trade with its security's latest quote at or before it,
              at most --quote-lookback-s older (nulls if none), over sliding windows
              -> Iceberg lakehouse.ex11_markets.trade_spreads. Off with --spread off.

Every micro-batch of bars_1m is also recorded in a ledger next to the checkpoints (offsets,
watermark, rows dropped by the watermark): reconcile.py explains a difference with it, after
this driver and its totals are gone.

Spark's Kafka source keeps its offsets in the checkpoint and never commits them to a
group, so Kafka shows no lag for it. The driver serves its own progress instead (port
EX11_PROGRESS_PORT, read by the console's BFF):

  GET /progress   per query: the last progress, totals since this driver started (input
                  rows, rows dropped by the watermark, the largest batch), recent batches
  GET /table      the Iceberg table: rows, distinct (security_id, window_start) keys and so
                  duplicates, per simulated date the minutes without a bar, recent snapshots
  GET /spreads    this checkpoint's spreads, against the trades in its bars

Environment (the console's SparkApplication sets it; secrets come from Secret
kafka-client-spark, never from the CR):
  KAFKA_BOOTSTRAP_SERVERS, KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD (OAuth-over-PLAIN: the
  broker exchanges the Keycloak client id/secret for a token), KAFKA_CA_PEM,
  EX11_CHECKPOINTS (s3a://ex-11-kafka-markets/checkpoints), EX11_PROGRESS_PORT (8090).
  Polaris: spark.sql.catalog.lakehouse.credential (SPARK_SUBMIT_OPTS).

Usage:
  bars_stream.py [--max-offsets-per-trigger 20000] [--trigger-s 10] [--watermark-s 120]
                 [--starting-offsets earliest|latest] [--starting-timestamp 2026-12-22T09:15:00.000000Z]
                 [--checkpoint main]
                 [--spread on|off] [--quote-lookback-s 120]
"""
import argparse
import json
import os
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

TRADES = "ex11.markets.trades.v1"
QUOTES = "ex11.markets.quotes.v1"
BARS_TOPIC = "ex11.markets.bars.1m.v1"
NAMESPACE = "lakehouse.ex11_markets"
TABLE = f"{NAMESPACE}.bars_1m"
SPREADS = f"{NAMESPACE}.trade_spreads"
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
    T.StructField("side", T.StringType()),
])

QUOTE_SCHEMA = T.StructType([
    T.StructField("seq", T.LongType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("security_id", T.StringType()),
    T.StructField("bid_px", T.DecimalType(18, 4)),
    T.StructField("ask_px", T.DecimalType(18, 4)),
])

# `checkpoint` names the checkpoint a bar was written with: a restart without its checkpoint
# writes the same minutes again (R2), and a reconciliation compares one run of the stream.
TABLE_DDL = (
    "security_id STRING, ticker STRING, sim_date DATE, window_start TIMESTAMP, window_end TIMESTAMP, "
    "open DECIMAL(18,4), high DECIMAL(18,4), low DECIMAL(18,4), close DECIMAL(18,4), "
    "volume BIGINT, vwap DOUBLE, trade_count BIGINT, computed_at TIMESTAMP, checkpoint STRING"
)

SPREADS_DDL = (
    "event_id STRING, security_id STRING, ticker STRING, sim_date DATE, trade_ts TIMESTAMP, side STRING, "
    "price DECIMAL(18,4), size BIGINT, bid DECIMAL(18,4), ask DECIMAL(18,4), quote_ts TIMESTAMP, "
    "quote_age_ms BIGINT, effective_spread DECIMAL(18,4), effective_spread_bps DOUBLE, checkpoint STRING"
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


def parse_quotes(raw):
    """Kafka records -> valid quotes (a poison record parses to nulls and is dropped)."""
    q = F.from_json(F.col("value").cast("string"), QUOTE_SCHEMA).alias("q")
    return (raw.select(q)
            .select(F.col("q.security_id").alias("quote_security_id"),
                    F.to_timestamp("q.event_time", TIME_FORMAT).alias("quote_ts"),
                    F.col("q.seq").alias("quote_seq"),
                    F.col("q.bid_px").alias("bid"), F.col("q.ask_px").alias("ask"))
            .where(F.col("quote_security_id").isNotNull() & F.col("quote_ts").isNotNull()
                   & F.col("quote_seq").isNotNull() & (F.col("bid") > 0) & (F.col("ask") > 0)))


def aggregate(trades):
    """De-duplicated trades -> 1-minute bars: one definition for the stream and the batch job.

    open/close are the first/last trade by (event_time, seq); VWAP is exact in DECIMAL and
    rounded once, to a double.
    """
    order = F.struct("event_ts", "seq")
    return (trades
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


def bars(trades, watermark_s):
    """Valid trades -> bars, append mode: a window is final once the watermark passes it."""
    return aggregate(trades
                     .withWatermark("event_ts", f"{watermark_s} seconds")
                     .dropDuplicatesWithinWatermark(["event_id"]))


def spreads(trades, quotes, watermark_s, lookback_s):
    """Each trade with the latest quote at or before it, at most lookback_s older (nulls if none).

    An as-of join over sliding windows: per security, a window holds one minute of trades and
    the quotes of that minute and the lookback_s before it. The watermark closes it once, so
    each trade gets one row, and a replayed trade or quote changes nothing (sets).

    Every event goes to 1 + lookback_s / 60 windows, whatever the rate. A stream-stream
    interval join followed by max_by gives the same rows but reads its state once per
    (trade, quote) pair: 38-78 s instead of 6-12 s per 20,000 trades near the open (DESIGN
    §7.3). transformWithState would keep one quote per security, but its Python API needs
    pandas and pyarrow, which the platform image doesn't have.
    """
    delay = f"{watermark_s} seconds"
    trade = F.struct("event_ts", "event_id", "ticker", "sim_date", "side", "price", "size")
    quote = F.struct("quote_ts", "quote_seq", "bid", "ask")
    # A watermark per topic: the query's is the lower one, so neither topic makes the other late.
    t = trades.withWatermark("event_ts", delay).select("event_ts", "security_id", trade.alias("t"))
    q = quotes.withWatermark("quote_ts", delay).select(
        F.col("quote_ts").alias("event_ts"), F.col("quote_security_id").alias("security_id"), quote.alias("q"))
    latest = F.expr("array_max(filter(quotes, x -> x.quote_ts <= t.event_ts "
                    f"AND x.quote_ts >= t.event_ts - INTERVAL {int(lookback_s)} SECONDS))")
    # Exact in DECIMAL: 2 * |price - (bid + ask) / 2|.
    effective = F.abs(2 * F.col("price") - F.col("q.bid") - F.col("q.ask")).cast("decimal(18,4)")
    mid = (F.col("q.bid") + F.col("q.ask")) / 2
    return (t.unionByName(q, allowMissingColumns=True)
            .groupBy(F.window("event_ts", f"{60 + int(lookback_s)} seconds", "60 seconds"), "security_id")
            .agg(F.collect_set("t").alias("trades"), F.collect_set("q").alias("quotes"))
            .select("security_id", "quotes", F.explode(
                F.expr("filter(trades, x -> x.event_ts >= window.end - INTERVAL 60 SECONDS)")).alias("t"))
            .select("security_id", "t.*", latest.alias("q"))
            .select("event_id", "security_id", "ticker", "sim_date", F.col("event_ts").alias("trade_ts"), "side",
                    "price", "size", "q.bid", "q.ask", "q.quote_ts",
                    F.expr("(unix_micros(event_ts) - unix_micros(q.quote_ts)) DIV 1000").alias("quote_age_ms"),
                    effective.alias("effective_spread"),
                    (effective / mid * 10000).cast("double").alias("effective_spread_bps")))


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


def ledger_root(checkpoints, checkpoint):
    return f"{checkpoints}/ledger/bars_1m/{checkpoint}"


def ledger_entry(p, topic=TRADES):
    """A micro-batch for the ledger. Offsets are [start, end) per partition.

    The first batch has no start: Spark keeps a query's first offsets in its checkpoint only
    (sources/0/0, which reconcile.py reads).
    """
    source = p["sources"][0]
    return {
        "batch_id": p["batchId"],
        "query_id": p["id"],
        "run_id": p["runId"],
        "timestamp": p["timestamp"],
        "input_rows": p["numInputRows"],
        "rows_dropped_by_watermark": _stateful(p)["rows_dropped_by_watermark"],
        "watermark": (p.get("eventTime") or {}).get("watermark"),
        "start_offsets": (source.get("startOffset") or {}).get(topic),
        "end_offsets": (source.get("endOffset") or {}).get(topic),
    }


class Ledger:
    """The bars query's micro-batches, kept on S3 per checkpoint name.

    Spark's counters restart at 0 with every driver and its checkpoint keeps the last 100
    batches, so neither can explain a day. JSON lines, CHUNK batches per object, each
    rewritten as its batches complete (S3 has no append). A batch that runs again after a
    crash has the same id, offsets and watermark, and replaces its own line. A driver that
    dies between a batch's commit and its progress event leaves a hole in the ids, which
    reconcile.py reports.
    """

    CHUNK = 100

    def __init__(self, spark, root):
        self.jvm = spark._jvm
        self.conf = spark._jsc.hadoopConfiguration()
        self.root = root.rstrip("/")
        self.chunk = None
        self.entries = {}

    def _read(self, fs, path):
        if not fs.exists(path):
            return {}
        stream = fs.open(path)
        try:
            text = bytes(self.jvm.org.apache.commons.io.IOUtils.toByteArray(stream)).decode()
        finally:
            stream.close()
        return {e["batch_id"]: e for e in map(json.loads, text.splitlines())}

    def record(self, entry):
        chunk = entry["batch_id"] // self.CHUNK
        path = self.jvm.org.apache.hadoop.fs.Path(f"{self.root}/{chunk:06d}.json")
        fs = path.getFileSystem(self.conf)
        if chunk != self.chunk:
            self.entries = self._read(fs, path)
            self.chunk = chunk
        self.entries[entry["batch_id"]] = entry
        text = "".join(json.dumps(self.entries[i]) + "\n" for i in sorted(self.entries))
        out = fs.create(path, True)
        try:
            out.write(bytearray(text.encode()))
        finally:
            out.close()


class Progress(StreamingQueryListener):
    """Every query's progress since this driver started (a restart starts the totals at 0)."""

    HISTORY = 60

    def __init__(self, ledger=None):
        self.lock = threading.Lock()
        self.queries = {}
        self.ledger = ledger
        self.ledger_error = None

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

        if self.ledger is not None and p.get("name") == "bars_1m":
            try:
                self.ledger.record(ledger_entry(p))
                self.ledger_error = None
            except Exception as e:  # noqa: BLE001 (a listener must not fail the query)
                self.ledger_error = f"batch {p.get('batchId')}: {str(e).splitlines()[0][:300]}"
                print(f"EX11 ledger: {self.ledger_error}", flush=True)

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


def spread_check(spark, checkpoint, table=TABLE, spreads_table=SPREADS):
    """One checkpoint's spreads, and that every trade of the bars has a row.

    Compared up to the last minute both tables have closed. Without late trades the two
    counts are equal; with them the bars drop every trade behind the watermark, the spread
    only those of closed minutes.
    """
    spark.sql(f"REFRESH TABLE {spreads_table}")
    rows = spark.table(spreads_table).where(F.col("checkpoint") == checkpoint)
    bars_rows = spark.table(table).where(F.col("checkpoint") == checkpoint)
    s = rows.agg(
        F.count(F.lit(1)).alias("trades"),
        F.count("bid").alias("with_quote"),
        F.count_if(F.col("quote_ts") > F.col("trade_ts")).alias("quote_after_trade"),
        F.max("quote_age_ms").alias("max_quote_age_ms"),
        F.expr("percentile_approx(effective_spread_bps, 0.5)").alias("median_bps"),
        F.date_trunc("minute", F.max("trade_ts")).alias("closed")).first()
    # On its own: next to percentile_approx it would keep one digest per event_id.
    ids = rows.select(F.count_distinct("event_id")).first()[0]
    until = [t for t in (s["closed"], bars_rows.agg(F.max("window_end")).first()[0]) if t is not None]
    until = min(until) if len(until) == 2 else None
    return {
        "table": spreads_table,
        "checkpoint": checkpoint,
        "trades": s["trades"],
        "duplicates": s["trades"] - ids,
        "with_quote": s["with_quote"],
        "without_quote": s["trades"] - s["with_quote"],
        "quote_after_trade": s["quote_after_trade"],
        "max_quote_age_ms": s["max_quote_age_ms"],
        "median_effective_spread_bps": s["median_bps"],
        "compared_until": until.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if until else None,
        "compared_trades": rows.where(F.col("trade_ts") < until).count() if until else 0,
        "trades_in_bars": bars_rows.where(F.col("window_end") <= until).agg(F.sum("trade_count")).first()[0]
        if until else 0,
    }


def serve(port, progress, spark, settings):
    """The driver's progress endpoint (HTTP, read by the BFF; NetworkPolicy spark-driver-progress)."""
    started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    lock = threading.Lock()
    cache = {}
    checks = {"/table": lambda: table_check(spark), "/spreads": lambda: spread_check(spark, settings["checkpoint"])}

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
                                 "settings": settings, "ledger_error": progress.ledger_error,
                                 "queries": progress.snapshot()})
            elif self.path in checks:
                # One check at a time, reused for 5 s: each is Spark jobs on the shared executor.
                spark.sparkContext.setLocalProperty("spark.scheduler.pool", "checks")
                with lock:
                    try:
                        at, body = cache.get(self.path, (0.0, None))
                        if body is None or time.monotonic() - at > 5:
                            body = checks[self.path]()
                            cache[self.path] = (time.monotonic(), body)
                        self._send(200, body)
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


def timestamp_ms(text):
    """RFC 3339 -> epoch milliseconds, Spark's startingTimestamp."""
    return round(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--max-offsets-per-trigger", type=int, default=20000)
    p.add_argument("--trigger-s", type=int, default=10)
    p.add_argument("--watermark-s", type=int, default=120)
    p.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    p.add_argument("--starting-timestamp", help="instead of --starting-offsets: record time, RFC 3339 UTC (R1)")
    p.add_argument("--checkpoint", default="main")
    p.add_argument("--spread", choices=["on", "off"], default="on")
    p.add_argument("--quote-lookback-s", type=int, default=120)
    args = p.parse_args()
    settings = vars(args)

    checkpoints = os.environ["EX11_CHECKPOINTS"].rstrip("/")
    trigger = f"{args.trigger_s} seconds"

    spark = SparkSession.builder.appName("ex11-bars-stream").getOrCreate()
    progress = Progress(Ledger(spark, ledger_root(checkpoints, args.checkpoint)))
    spark.streams.addListener(progress)
    serve(int(os.environ.get("EX11_PROGRESS_PORT", "8090")), progress, spark, settings)

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    # Identity partition on sim_date: transform partitions fail on the streaming write
    # path through the Polaris catalog (platforms/spark README, "Streaming").
    for table, ddl in ((TABLE, TABLE_DDL), (SPREADS, SPREADS_DDL)):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({ddl}) USING iceberg PARTITIONED BY (sim_date) "
                  "TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', "
                  "'write.metadata.previous-versions-max'='50')")

    kafka = kafka_options()

    # A partition with nothing at or after the timestamp starts at its end.
    start = ({"startingTimestamp": str(timestamp_ms(args.starting_timestamp)),
              "startingOffsetsByTimestampStrategy": "latest"} if args.starting_timestamp
             else {"startingOffsets": args.starting_offsets})

    def source(topic, max_offsets):
        return (spark.readStream.format("kafka")
                .options(**kafka)
                .option("subscribe", topic)
                .options(**start)
                .option("maxOffsetsPerTrigger", str(max_offsets))
                .option("groupIdPrefix", "ex11.spark")
                .option("kafka.isolation.level", "read_committed")
                # Retention and the Lab's DeleteRecords remove offsets a checkpoint may still point at.
                .option("failOnDataLoss", "false")
                .load())

    def pool(name):
        # A FAIR scheduler pool per query (and one for the checks), so a large batch of one
        # doesn't hold every task slot. A query keeps the pool of the thread that starts it.
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", name)

    def to_iceberg(rows, name, table):
        pool(name)
        (rows.withColumn("checkpoint", F.lit(args.checkpoint))
         .writeStream.format("iceberg")
         .queryName(name)
         .outputMode("append")
         .option("fanout-enabled", "true")
         .option("checkpointLocation", f"{checkpoints}/{name}/{args.checkpoint}")
         .trigger(processingTime=trigger)
         .toTable(table))

    to_iceberg(bars(parse_trades(source(TRADES, args.max_offsets_per_trigger)), args.watermark_s), "bars_1m", TABLE)

    pool("bars_kafka")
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

    if args.spread == "on":
        # The market has about 3 quotes per trade: the same share of each topic per batch.
        to_iceberg(spreads(parse_trades(source(TRADES, args.max_offsets_per_trigger)),
                           parse_quotes(source(QUOTES, 3 * args.max_offsets_per_trigger)),
                           args.watermark_s, args.quote_lookback_s), "spread", SPREADS)

    print(f"EX11 bars stream started: {json.dumps(settings)}", flush=True)
    # A failed query raises here: the driver exits non-zero and the operator restarts the
    # application, which resumes from the checkpoints.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
