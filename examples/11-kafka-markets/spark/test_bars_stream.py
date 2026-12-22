"""Local test of bars_stream.py's pipeline (no Kafka, no Polaris): run it in the platform image.

  docker run --rm -v "$PWD/examples/11-kafka-markets/spark:/jobs:ro" \
    ghcr.io/archistrate/images/spark:4.0.4-1 /opt/spark/bin/spark-submit /jobs/test_bars_stream.py

Trades arrive as text files (the Kafka `value`), the bars go to an Iceberg table in a local
Hadoop catalog, and the second query's Kafka records are collected by foreachBatch.
"""
import json
import os
import shutil
import sys
import tempfile
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession  # noqa: E402

import bars_stream as bs  # noqa: E402

ROOT = tempfile.mkdtemp(prefix="ex11-bars-")
INBOX = os.path.join(ROOT, "inbox")
TABLE = "local.ex11_markets.bars_1m"
os.makedirs(INBOX)

spark = (SparkSession.builder.master("local[2]").appName("ex11-bars-test")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.local.type", "hadoop")
         .config("spark.sql.catalog.local.warehouse", os.path.join(ROOT, "warehouse"))
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
progress = bs.Progress()
spark.streams.addListener(progress)
spark.sql("CREATE NAMESPACE IF NOT EXISTS local.ex11_markets")
spark.sql(f"CREATE TABLE {TABLE} ({bs.TABLE_DDL}) USING iceberg PARTITIONED BY (sim_date)")

n = 0
KAFKA = []  # the second query's records


def trade(seq, t, price, size, sid="BBG000000001", ticker="AAA"):
    return json.dumps({
        "producer_id": "market-sim-0", "seq": seq, "sim_date": "2026-01-05",
        "event_time": f"2026-01-05T{t}Z", "ingest_time": "2026-12-22T02:00:00.000000Z",
        "event_id": f"market-sim-0:trade:{sid}:2026-01-05:{seq}", "security_id": sid,
        "ticker": ticker, "price": price, "size": size, "side": "B", "venue": "XNAS",
    })


def publish(*lines):
    global n
    n += 1
    path = os.path.join(INBOX, f"{n:04d}.json")
    with open(path + ".tmp", "w") as f:
        f.write("\n".join(lines) + "\n")
    os.rename(path + ".tmp", path)


def start(checkpoint):
    raw = spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(INBOX)
    bars_q = (bs.bars(bs.parse_trades(raw), 120)
              .writeStream.format("iceberg").queryName("bars_1m").outputMode("append")
              .option("fanout-enabled", "true")
              .option("checkpointLocation", os.path.join(ROOT, "checkpoints", "bars_1m", checkpoint))
              .toTable(TABLE))
    kafka_q = (bs.bar_records(spark.readStream.format("iceberg").load(TABLE))
               .writeStream.queryName("bars_kafka")
               .foreachBatch(lambda df, _: KAFKA.extend(df.collect()))
               .option("checkpointLocation", os.path.join(ROOT, "checkpoints", "bars_kafka", checkpoint))
               .start())
    return bars_q, kafka_q


def drain(*queries):
    for q in queries:
        q.processAllAvailable()


bars_q, kafka_q = start("main")
# Window 10:00 of one name: three trades, a duplicate (same event_id) and a poison record.
publish(trade(1, "10:00:05.000000", 10.0, 100), trade(2, "10:00:30.000000", 11.5, 50),
        trade(2, "10:00:30.000000", 11.5, 50), "not a trade {", trade(3, "10:00:59.999999", 9.5, 10))
drain(bars_q)
# Event time moves to 10:05: the watermark (120 s) passes 10:01, so window 10:00 closes.
publish(trade(4, "10:05:00.000000", 12.0, 1))
drain(bars_q)
publish(trade(5, "10:05:01.000000", 12.0, 1))
drain(bars_q)
# 10:00:10 is behind the watermark (10:03:00): dropped and counted.
publish(trade(6, "10:00:10.000000", 99.0, 1))
drain(bars_q)
drain(kafka_q)

rows = spark.table(TABLE).collect()
assert len(rows) == 1, rows
b = rows[0]
assert (b.open, b.high, b.low, b.close) == (Decimal("10.0000"), Decimal("11.5000"), Decimal("9.5000"),
                                            Decimal("9.5000")), b
assert (b.volume, b.trade_count) == (160, 3), b
assert abs(b.vwap - 10.4375) < 1e-12, b.vwap
assert str(b.window_start) == "2026-01-05 10:00:00" and str(b.sim_date) == "2026-01-05", b

p = progress.snapshot()["bars_1m"]
assert p["rows_dropped_by_watermark"] >= 1, p
assert p["input_rows"] == 8, p  # every text line, the poison record included

records = KAFKA
assert len(records) == 1, records
value = json.loads(records[0].value)
assert value["window_start"] == "2026-01-05T10:00:00.000000Z", value
assert value["window_end"] == "2026-01-05T10:01:00.000000Z", value
assert value["open"] == 10.0 and value["close"] == 9.5 and value["trade_count"] == 3, value
assert value["producer_id"] == bs.PRODUCER_ID and value["sim_date"] == "2026-01-05", value
headers = {h.key: bytes(h.value).decode() for h in records[0].headers}
assert headers["ce_id"] == "spark-bars:bar:BBG000000001:2026-01-05T10:00:00.000000Z", headers
assert records[0].key == "BBG000000001"

# A restart with its checkpoint: the closed window isn't written again.
bars_q.stop()
kafka_q.stop()
bars_q, kafka_q = start("main")
publish(trade(7, "10:08:00.000000", 13.0, 1))
drain(bars_q, kafka_q)
check = bs.table_check(spark, TABLE)
assert check["duplicates"] == 0, check
assert check["rows"] == 2, check  # window 10:05 closed at 10:08 - 120 s
assert check["dates"][0]["missing_minutes"] == 4, check  # 10:01-10:04 have no trade
assert check["snapshots"][0]["query_id"], check

# Without it, from the start: the same windows again (R2's `earliest`).
bars_q.stop()
kafka_q.stop()
bars_q, kafka_q = start("again")
drain(bars_q)
check = bs.table_check(spark, TABLE)
assert check["duplicates"] == 2, check

bars_q.stop()
kafka_q.stop()
print("ok: bars, dedup, watermark drops, Kafka records, checkpoint restart, table check")
spark.stop()
shutil.rmtree(ROOT, ignore_errors=True)
