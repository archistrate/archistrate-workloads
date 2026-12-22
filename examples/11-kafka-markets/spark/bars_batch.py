"""A simulated day of bars from the raw lake (Step K.5b, DESIGN §7.4): the batch half of
"batch and stream". reconcile.py runs it and compares the result with the stream's bars.

lake-sink writes each valid trade once per Kafka record, with its partition and offset, to

  raw/ex11.markets.trades.v1/date=<sim_date>/hour=<HH>/<partition>-<first>-<last>.parquet

where first-last is the offset range of the sink's batch (DESIGN §7.1). The names alone say
which offsets the lake covers. The batch job de-duplicates on event_id and uses the stream's
own aggregation (bars_stream.aggregate), so a difference comes from streaming (late trades,
restarts), not from a second formula.
"""
import re
from collections import namedtuple

from pyspark.sql import functions as F

import bars_stream as bs

BATCH_TABLE = f"{bs.NAMESPACE}.bars_1m_batch"
RAW = f"raw/{bs.TRADES}"

LakeObject = namedtuple("LakeObject", "sim_date partition first last")
_NAME = re.compile(r"/date=(\d{4}-\d{2}-\d{2})/hour=\d{2}/(\d+)-(\d+)-(\d+)\.parquet$")


def lake_objects(spark, lake):
    """Every raw trades object, from its name."""
    path = spark._jvm.org.apache.hadoop.fs.Path(f"{lake}/{RAW}/date=*/hour=*/*.parquet")
    statuses = path.getFileSystem(spark._jsc.hadoopConfiguration()).globStatus(path)
    names = (_NAME.search(s.getPath().toString()) for s in statuses or [])
    return [LakeObject(m[1], int(m[2]), int(m[3]), int(m[4])) for m in names if m]


def covered_until(objects, partition, start):
    """The first offset at or after `start` that the lake doesn't cover without a gap."""
    for o in sorted((o for o in objects if o.partition == partition), key=lambda o: o.first):
        if o.first > start:
            break
        start = max(start, o.last + 1)
    return start


def read_trades(spark, lake, dates):
    """The raw trades of some simulated dates, with the columns the stream's parser gives."""
    return (spark.read.option("basePath", f"{lake}/{RAW}")
            .parquet(*[f"{lake}/{RAW}/date={d}" for d in sorted(dates)])
            .select("event_id", "seq", "security_id", "ticker", "sim_date", "price", "size",
                    F.col("event_time").alias("event_ts"), "kafka_partition", "kafka_offset"))


def write_day(spark, trades, sim_date, table=BATCH_TABLE):
    """The day's bars from every raw trade of it, replacing an earlier run's; returns their number."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({bs.TABLE_DDL}) USING iceberg PARTITIONED BY (sim_date)")
    day = trades.where(F.col("sim_date") == F.lit(sim_date).cast("date")).dropDuplicates(["event_id"])
    (bs.aggregate(day).withColumn("checkpoint", F.lit("batch"))
     .writeTo(table).overwritePartitions())
    return spark.table(table).where(F.col("sim_date") == F.lit(sim_date).cast("date")).count()
