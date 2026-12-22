"""Local test of bars_stream.py's pipelines (no Kafka, no Polaris): run it in the platform image.

  docker run --rm -v "$PWD/examples/11-kafka-markets/spark:/jobs:ro" \
    ghcr.io/archistrate/images/spark:4.0.4-1 /opt/spark/bin/spark-submit /jobs/test_bars_stream.py

Trades arrive as text files (the Kafka `value`), the bars go to an Iceberg table in a local
Hadoop catalog, and the second query's Kafka records are collected by foreachBatch. The
spread query reads trades and quotes the same way.
"""
import json
import os
import shutil
import sys
import tempfile
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F  # noqa: E402

import bars_stream as bs  # noqa: E402

ROOT = tempfile.mkdtemp(prefix="ex11-bars-")
INBOX = os.path.join(ROOT, "inbox")
TABLE = "local.ex11_markets.bars_1m"
SPREADS = "local.ex11_markets.trade_spreads"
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
spark.sql(f"CREATE TABLE {SPREADS} ({bs.SPREADS_DDL}) USING iceberg PARTITIONED BY (sim_date)")

n = 0
KAFKA = []  # the second query's records


def trade(seq, t, price, size, sid="BBG000000001", ticker="AAA"):
    return json.dumps({
        "producer_id": "market-sim-0", "seq": seq, "sim_date": "2026-01-05",
        "event_time": f"2026-01-05T{t}Z", "ingest_time": "2026-12-22T02:00:00.000000Z",
        "event_id": f"market-sim-0:trade:{sid}:2026-01-05:{seq}", "security_id": sid,
        "ticker": ticker, "price": price, "size": size, "side": "B", "venue": "XNAS",
    })


def publish(*lines, inbox=INBOX):
    global n
    n += 1
    path = os.path.join(inbox, f"{n:04d}.json")
    with open(path + ".tmp", "w") as f:
        f.write("\n".join(lines) + "\n")
    os.rename(path + ".tmp", path)


def start(checkpoint):
    raw = spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(INBOX)
    bars_q = (bs.bars(bs.parse_trades(raw), 120).withColumn("checkpoint", F.lit(checkpoint))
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

# The spread: the latest quote at or before the trade, at most 60 s older.
T_IN, Q_IN = os.path.join(ROOT, "trades"), os.path.join(ROOT, "quotes")
os.makedirs(T_IN)
os.makedirs(Q_IN)


def quote(seq, t, bid, ask, sid="BBG000000001"):
    return json.dumps({"producer_id": "market-sim-0", "seq": seq, "sim_date": "2026-01-05",
                       "event_time": f"2026-01-05T{t}Z", "security_id": sid, "ticker": "AAA",
                       "bid_px": bid, "bid_sz": 100, "ask_px": ask, "ask_sz": 100})


def text(inbox):
    return spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(inbox)


spread_q = (bs.spreads(bs.parse_trades(text(T_IN)), bs.parse_quotes(text(Q_IN)), 120, 60)
            .withColumn("checkpoint", F.lit("main"))
            .writeStream.format("iceberg").queryName("spread").outputMode("append")
            .option("fanout-enabled", "true")
            .option("checkpointLocation", os.path.join(ROOT, "checkpoints", "spread"))
            .toTable(SPREADS))
publish(quote(1, "10:00:01.000000", 9.0, 9.2), quote(2, "10:00:10.000000", 9.9, 10.1),
        quote(3, "10:00:20.000001", 10.9, 11.1), "not a quote {",
        quote(1, "10:00:15.000000", 1.0, 1.1, sid="BBG000000002"), inbox=Q_IN)
publish(trade(1, "10:00:20.000000", 10.1, 100),  # quote 2; quote 3 is a microsecond later
        trade(1, "10:00:20.000000", 10.1, 100),  # the same trade again (a producer retry)
        trade(2, "10:00:20.000001", 11.0, 100),  # quote 3 at the same instant
        trade(3, "10:02:00.000000", 11.0, 100),  # only quotes older than 60 s
        trade(1, "10:00:30.000000", 5.0, 100, sid="BBG000000003"),  # no quote at all
        inbox=T_IN)
drain(spread_q)
# A quote can arrive after its trade: the trade waits for the watermark.
publish(quote(4, "10:00:19.000000", 10.0, 10.2), quote(5, "10:20:00.000000", 10.0, 10.2), inbox=Q_IN)
publish(trade(4, "10:20:00.000000", 10.2, 100), inbox=T_IN)
drain(spread_q)
publish(quote(6, "10:40:00.000000", 10.0, 10.2), inbox=Q_IN)
publish(trade(5, "10:40:00.000000", 10.2, 100), inbox=T_IN)
drain(spread_q)
got = {(r.security_id, r.event_id.rsplit(":", 1)[-1]): r for r in spark.table(SPREADS).collect()}
assert len(got) == spark.table(SPREADS).count() == 5, got  # trade 5 is still open
one = got["BBG000000001", "1"]
assert (one.bid, one.ask, one.quote_age_ms) == (Decimal("10.0000"), Decimal("10.2000"), 1000), one
assert one.effective_spread == Decimal("0.0000") and one.side == "B", one
two = got["BBG000000001", "2"]
assert (two.bid, two.ask, two.quote_age_ms, two.effective_spread) == (
    Decimal("10.9000"), Decimal("11.1000"), 0, Decimal("0.0000")), two
assert got["BBG000000001", "3"].bid is None and got["BBG000000001", "3"].effective_spread is None, got
assert got["BBG000000003", "1"].bid is None, got
four = got["BBG000000001", "4"]
assert four.effective_spread == Decimal("0.2000") and abs(four.effective_spread_bps - 198.0198) < 1e-3, four

# The driver's check: every trade of the closed minutes in the bars has a row. The bars of
# the same trades, here from a batch.
trades = bs.parse_trades(spark.read.text(T_IN)).dropDuplicates(["event_id"])
bs.aggregate(trades.where("event_ts < '2026-01-05 10:20:00'")).withColumn("checkpoint", F.lit("spread")) \
    .writeTo(TABLE).append()
spark.sql(f"UPDATE {SPREADS} SET checkpoint = 'spread'")
c = bs.spread_check(spark, "spread", TABLE, SPREADS)
assert (c["trades"], c["with_quote"], c["duplicates"], c["quote_after_trade"]) == (5, 3, 0, 0), c
assert c["compared_until"] == "2026-01-05T10:03:00.000000Z", c
assert c["compared_trades"] == c["trades_in_bars"] == 4, c
spread_q.stop()

assert bs.timestamp_ms("2026-12-22T09:15:00.250000Z") == 1797930900250

print("ok: bars, dedup, watermark drops, Kafka records, checkpoint restart, table check, spreads")
spark.stop()
shutil.rmtree(ROOT, ignore_errors=True)
