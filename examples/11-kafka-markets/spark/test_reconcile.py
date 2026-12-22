"""Local test of reconcile.py and bars_batch.py (no Kafka, no Polaris, no S3): run it in the platform image.

  docker run --rm -v "$PWD/examples/11-kafka-markets/spark:/jobs:ro" \
    ghcr.io/archistrate/images/spark:4.0.4-1 /opt/spark/bin/spark-submit /jobs/test_reconcile.py

The stream is the real bars query with the real ledger, so the watermarks and the numbers of
dropped rows are Spark's. Trades arrive as text files; a line's Kafka partition and offset are
its position (line i of all files goes to partition i % 2), and the ledger's file offsets are
translated to those. The raw lake is Parquet with lake-sink's names.
"""
import glob
import json
import os
import shutil
import sys
import tempfile
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F  # noqa: E402

import bars_batch as bb  # noqa: E402
import bars_stream as bs  # noqa: E402
import reconcile as rc  # noqa: E402

ROOT = tempfile.mkdtemp(prefix="ex11-reconcile-")
INBOX, LAKE, CHECKPOINTS = (os.path.join(ROOT, d) for d in ("inbox", "lake", "checkpoints"))
TABLE, BATCH = "local.ex11_markets.bars_1m", "local.ex11_markets.bars_1m_batch"
D1, D2 = "2026-01-05", "2026-01-06"
A, B, C = "BBG00000000A", "BBG00000000B", "BBG00000000C"
os.makedirs(INBOX)

spark = (SparkSession.builder.master("local[2]").appName("ex11-reconcile-test")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.local.type", "hadoop")
         .config("spark.sql.catalog.local.warehouse", os.path.join(ROOT, "warehouse"))
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sql("CREATE NAMESPACE local.ex11_markets")
spark.sql(f"CREATE TABLE {TABLE} ({bs.TABLE_DDL}) USING iceberg PARTITIONED BY (sim_date)")

files = []  # the lines of each published file


def trade(seq, date, t, price, size=100, sid=A):
    return json.dumps({"producer_id": "market-sim-0", "seq": seq, "sim_date": date, "event_time": f"{date}T{t}.000000Z",
                       "event_id": f"market-sim-0:trade:{sid}:{date}:{seq}", "security_id": sid, "ticker": sid[-1],
                       "price": price, "size": size, "side": "B", "venue": "XNAS"})


def ends(n_files):
    """Per partition, the offset after the first n files."""
    lines = sum(len(f) for f in files[:n_files])
    return {"0": (lines + 1) // 2, "1": lines // 2}


def publish(*lines):
    files.append(lines)
    path = os.path.join(INBOX, f"{len(files):04d}.json")
    with open(path + ".tmp", "w") as f:
        f.write("\n".join(lines) + "\n")
    os.rename(path + ".tmp", path)
    q.processAllAvailable()


spark_entry = bs.ledger_entry


def kafka_like(p):
    e = spark_entry(p)
    src = p["sources"][0]
    e["start_offsets"] = ends(src["startOffset"]["logOffset"] + 1 if src.get("startOffset") else 0)
    e["end_offsets"] = ends(src["endOffset"]["logOffset"] + 1)
    return e


bs.ledger_entry = kafka_like
bs.Ledger.CHUNK = 4  # several ledger objects, and one that a restarted driver reads back


def start(checkpoint):
    global listener
    listener = bs.Progress(bs.Ledger(spark, bs.ledger_root(CHECKPOINTS, checkpoint)))
    spark.streams.addListener(listener)
    raw = spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(INBOX)
    return (bs.bars(bs.parse_trades(raw), 120).withColumn("checkpoint", F.lit(checkpoint))
            .writeStream.format("iceberg").queryName("bars_1m").outputMode("append")
            .option("fanout-enabled", "true")
            .option("checkpointLocation", os.path.join(CHECKPOINTS, "bars_1m", checkpoint))
            .toTable(TABLE))


def stop():
    q.stop()
    # Progress events are asynchronous: the ledger is complete once the bus has delivered them.
    spark._jsc.sc().listenerBus().waitUntilEmpty()
    spark.streams.removeListener(listener)
    assert listener.ledger_error is None, listener.ledger_error


def lake_sink(first_file, last_file):
    """Files first..last (from 1) as one batch per partition: an object per date and hour."""
    lo, hi = ends(first_file - 1), ends(last_file)
    lines = [(i, line) for i, line in enumerate(line for f in files[:last_file] for line in f)]
    for p in ("0", "1"):
        if hi[p] == lo[p]:
            continue
        rows = [(line, int(p), i // 2) for i, line in lines if i % 2 == int(p) and i // 2 >= lo[p]]
        df = spark.createDataFrame(rows, "value STRING, kafka_partition INT, kafka_offset BIGINT")
        # As lake-sink's schema: event_time is a timestamp, and poison records aren't there.
        t = F.from_json("value", bs.TRADE_SCHEMA)
        valid = (df.select("kafka_partition", "kafka_offset", t.alias("t")).where("t.event_id IS NOT NULL")
                 .select("t.event_id", "t.seq", "t.security_id", "t.ticker", F.to_date("t.sim_date").alias("sim_date"),
                         "t.price", "t.size", F.to_timestamp("t.event_time", bs.TIME_FORMAT).alias("event_time"),
                         "kafka_partition", "kafka_offset").cache())
        for r in valid.select("sim_date", F.hour("event_time").alias("h")).distinct().collect():
            d = f"{LAKE}/{bb.RAW}/date={r.sim_date}/hour={r.h:02d}"
            tmp = os.path.join(ROOT, "tmp")
            valid.where((F.col("sim_date") == r.sim_date) & (F.hour("event_time") == r.h)) \
                .coalesce(1).write.mode("overwrite").parquet(tmp)
            os.makedirs(d, exist_ok=True)
            shutil.move(glob.glob(f"{tmp}/part-*.parquet")[0], f"{d}/{p}-{lo[p]}-{hi[p] - 1}.parquet")


def run(date, checkpoint="s1"):
    r = rc.reconcile(spark, date, checkpoint, LAKE, CHECKPOINTS, TABLE, BATCH)
    json.dumps(r)
    d = r["dropped"]
    assert r["trades"]["difference"] == (d["dropped_by_watermark"] - d["in_open_minutes"] - d["other_dates"]
                                         - d["late_duplicates"]) or r["verdict"] == "unexplained", r
    return r


def incomplete(date, why, checkpoint="s1"):
    try:
        r = run(date, checkpoint)
    except rc.Incomplete as e:
        assert why in str(e), e
    else:
        raise AssertionError(r)


# ---- On time: the batch job's bars are the stream's.
q = start("s1")
publish(trade(1, D1, "14:30:05", 10.0), trade(2, D1, "14:30:30", 11.5, 50), trade(1, D1, "14:30:40", 20.0, sid=B),
        "not a trade {", trade(2, D1, "14:30:30", 11.5, 50),  # a retry: the same event_id
        trade(3, D1, "14:31:10", 11.0))
publish(trade(4, D1, "14:36:00", 12.0))  # the watermark moves to 14:34:00
lake_sink(1, 2)
stop()
r = run(D1)
assert r["verdict"] == "equal" and r["scope"]["limited_by"] is None, r
assert r["scope"]["closed_until"] == f"{D1}T14:34:00.000000Z", r
assert r["bars"] == {"compared": 3, "batch": 3, "stream": 3, "equal": 3, "explained": 0, "unexplained": 0,
                     "duplicates": 0}, r
assert r["trades"] == {"batch": 4, "stream": 4, "difference": 0}, r
assert r["input"] == {"not_in_lake": 1, "batches_with_lost_records": []}, r  # the poison record
assert r["batch_table"]["rows"] == 4, r  # the whole day in the lake, the open 14:36 minute too
incomplete(D2, "the lake has no trades")
incomplete(D1, "no ledger", "never-ran")

# ---- Late trades, after a restart from the checkpoint: the difference is what Spark dropped.
q = start("s1")
publish(trade(5, D1, "14:36:10", 12.5),
        trade(6, D1, "14:30:50", 99.0),            # late: a new high and close for a closed bar
        trade(1, D1, "14:32:00", 5.0, sid=C),      # late: the only trade of its bar
        trade(1, D1, "14:32:00", 5.0, sid=C),      # and its retry, which Spark drops and counts too
        trade(7, D1, "14:35:30", 12.1))            # out of order but within the watermark
publish(trade(8, D1, "14:40:30", 13.0))            # the watermark moves to 14:38:30
publish(trade(9, D1, "14:38:20", 13.5), trade(10, D1, "14:38:40", 13.6))  # late, in the open minute 14:38; on time
publish(trade(11, D1, "14:40:40", 13.1))
lake_sink(3, 6)
stop()
r = run(D1)
assert r["verdict"] == "explained", r
assert r["dropped"] == {"dropped_by_watermark": 4, "in_open_minutes": 1, "other_dates": 0, "late_duplicates": 1,
                        "batches_that_disagree": []}, r
assert r["trades"]["difference"] == 2 and r["bars"]["explained"] == 2 and r["bars"]["unexplained"] == 0, r
high, only = sorted(r["samples"], key=lambda x: x["security_id"])
assert (high["batch"]["high"], high["stream"]["high"]) == ("99.0000", "11.5000"), high
assert only["security_id"] == C and only["stream"] is None and only["batch"]["trade_count"] == 1, only

# ---- The next day closes the first one: every drop is now in a compared minute.
q = start("s1")
publish(trade(1, D2, "14:30:00", 14.0), trade(12, D1, "14:41:00", 13.2))
publish(trade(13, D1, "14:41:01", 13.3), trade(2, D2, "14:30:01", 14.1))  # one of yesterday's: late
publish(trade(3, D2, "14:35:00", 14.2))
lake_sink(7, 9)
stop()
r = run(D1)
assert r["verdict"] == "explained" and r["trades"]["difference"] == 4, r
assert r["dropped"]["dropped_by_watermark"] == 5 and r["dropped"]["in_open_minutes"] == 0, r
r = run(D2)  # batches that read both dates: Spark's count has yesterday's late trade
assert r["verdict"] == "equal" and r["dropped"]["other_dates"] == r["dropped"]["dropped_by_watermark"] == 1, r

# ---- What the ledger can't explain is unexplained.
entries = rc.load_ledger(spark, CHECKPOINTS, "s1")
spark.sql(f"UPDATE {TABLE} SET high = high + 1 WHERE security_id = '{B}'")
r = run(D1)
assert r["verdict"] == "unexplained" and r["bars"]["unexplained"] == 1, r
assert r["samples"][0]["security_id"] == B and Decimal(r["samples"][0]["stream"]["high"]) == 21, r
spark.sql(f"UPDATE {TABLE} SET high = high - 1 WHERE security_id = '{B}'")
wrong = next(e for e in entries if e["rows_dropped_by_watermark"])
ledger = bs.Ledger(spark, bs.ledger_root(CHECKPOINTS, "s1"))
ledger.record({**wrong, "rows_dropped_by_watermark": 9})
r = run(D1)
assert r["verdict"] == "unexplained" and r["dropped"]["batches_that_disagree"] == [
    {"batch_id": wrong["batch_id"], "spark_dropped": 9, "late": wrong["rows_dropped_by_watermark"]}], r
ledger.record(wrong)
assert run(D1)["verdict"] == "explained"

# ---- A hole in the ledger, or a lake that is behind, ends the comparison there.
hole = wrong["batch_id"]
path = f"{bs.ledger_root(CHECKPOINTS, 's1')}/{hole // bs.Ledger.CHUNK:06d}.json"
os.remove(os.path.join(os.path.dirname(path), f".{os.path.basename(path)}.crc"))
with open(path) as f:
    kept = [line for line in f if json.loads(line)["batch_id"] != hole]
with open(path, "w") as f:
    f.writelines(kept)
r = run(D1)
assert r["verdict"] == "equal" and r["scope"]["last_usable_batch"] == hole - 1, r
assert f"batch {hole} has no ledger entry" in r["scope"]["limited_by"] and r["scope"]["not_read_after_end"] > 0, r
ledger = bs.Ledger(spark, bs.ledger_root(CHECKPOINTS, "s1"))
ledger.record(wrong)
for name in glob.glob(f"{LAKE}/{bb.RAW}/date={D2}/hour=14/0-*.parquet") + \
        glob.glob(f"{LAKE}/{bb.RAW}/date={D1}/hour=14/0-{ends(6)['0']}-*.parquet"):
    os.remove(name)
r = run(D1)
assert r["verdict"] == "explained" and "lake" in r["scope"]["limited_by"], r
incomplete(D2, "no micro-batch")

print("ok: equal, explained by the watermark, open minutes, two dates in a batch, tampering, ledger holes, lake behind")
spark.stop()
shutil.rmtree(ROOT, ignore_errors=True)
