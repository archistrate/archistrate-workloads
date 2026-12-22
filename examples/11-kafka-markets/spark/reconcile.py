"""Batch against stream for one simulated date (Step K.5b, DESIGN §7.4, experiment S1).

The batch job keeps a trade that arrived behind the watermark, the stream drops it. This job
shows that late trades are the only difference, trade by trade:

  1. Which micro-batch read each raw trade: the stream's ledger has every batch's offsets.
  2. Which trades were late: Spark drops a trade whose event time is at or before the
     watermark of the batch before the one that reads it. The number per batch must equal
     Spark's own numRowsDroppedByWatermark.
  3. The bars of all those trades (batch) against the stream's bars. A bar is `equal`, or
     `explained` when leaving its late trades out gives the stream's bar exactly, or
     `unexplained`. Prices, volume and counts compare exactly, VWAP within 1e-9 (relative).

It compares what both sides have finished: trades in batches whose offsets the lake covers,
and minutes the watermark had closed by the last of them. The report goes to
<lake>/reports/reconcile/<run-id>.json, which the console shows.

Verdicts: equal, explained, unexplained, incomplete (nothing to compare yet), error.

Usage (the console's SparkApplication runs it):
  reconcile.py --run-id 20261222-031500 --sim-date 2026-01-05 [--checkpoint main]
Environment: EX11_CHECKPOINTS, EX11_LAKE (s3a://ex-11-kafka-markets).
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

import bars_batch as bb
import bars_stream as bs

VWAP_TOLERANCE = 1e-9
EXACT = ["open", "high", "low", "close", "volume", "trade_count"]
SAMPLES = 20


class Incomplete(Exception):
    """There is nothing to compare; the message says why."""


def to_ms(watermark):
    """Spark's `2026-01-05T14:32:01.123Z` -> epoch milliseconds (0 before the first watermark)."""
    if not watermark:
        return 0
    t = datetime.fromisoformat(watermark.replace("Z", "+00:00"))
    return round((t - datetime(1970, 1, 1, tzinfo=timezone.utc)).total_seconds() * 1000)


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _lines(spark, path):
    """The text lines under a path; none if it doesn't exist."""
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    if not p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p):
        return []
    return [r.value for r in spark.read.text(path).collect()]


def load_ledger(spark, checkpoints, checkpoint, topic=bs.TRADES):
    """The checkpoint's micro-batches in order, the first one's start offsets filled in."""
    entries = sorted(map(json.loads, _lines(spark, bs.ledger_root(checkpoints, checkpoint))),
                     key=lambda e: e["batch_id"])
    if entries and entries[0]["batch_id"] == 0 and entries[0]["start_offsets"] is None:
        first = [line for line in _lines(spark, f"{checkpoints}/bars_1m/{checkpoint}/sources/0/0")
                 if line.startswith("{")]
        if first:
            entries[0]["start_offsets"] = json.loads(first[0])[topic]
    return entries


def usable_batches(ledger, objects):
    """The leading batches that can be explained, and what ends them.

    From batch 0 without a hole in the ids (a trade's fate depends on the watermark of the
    batch before), and only while the lake has every offset they read. Each gets
    `late_ms`: the watermark its late trades are measured against.
    """
    if not ledger or ledger[0]["batch_id"] != 0 or ledger[0]["start_offsets"] is None:
        return [], "the ledger doesn't start at batch 0"
    covered = {p: bb.covered_until(objects, int(p), start) for p, start in ledger[0]["start_offsets"].items()}
    batches, late_ms = [], 0
    for i, b in enumerate(ledger):
        if b["batch_id"] != i:
            return batches, f"batch {i} has no ledger entry (a driver died before it was recorded)"
        behind = [p for p, end in b["end_offsets"].items() if end > covered.get(p, 0)]
        if behind:
            return batches, (f"the lake doesn't have all of batch {i} yet "
                             f"(partition {', '.join(sorted(behind))}): lake-sink's batches are still open")
        batches.append({**b, "late_ms": late_ms})
        late_ms = to_ms(b["watermark"])
    return batches, None


def assign_batches(spark, trades, batches):
    """Each raw trade with the micro-batch that read it (null: none did) and whether it was late."""
    ranges = [(int(p), b["start_offsets"].get(p, 0), end, b["batch_id"], b["late_ms"])
              for b in batches for p, end in b["end_offsets"].items()]
    r = spark.createDataFrame(ranges, "p INT, start BIGINT, end BIGINT, batch_id BIGINT, late_ms BIGINT")
    return (trades
            .join(F.broadcast(r), (F.col("kafka_partition") == F.col("p")) & (F.col("kafka_offset") >= F.col("start"))
                  & (F.col("kafka_offset") < F.col("end")), "left")
            .withColumn("late", F.expr("unix_micros(event_ts) <= late_ms * 1000"))
            .drop("p", "start", "end", "late_ms"))


def compare(batch, kept, stream):
    """Bars side by side: `b_` from every trade, `k_` without the late ones, `s_` the stream's."""
    keys = ["security_id", "window_start"]

    def side(df, prefix):
        return df.select(*keys, *[F.col(c).alias(prefix + c) for c in EXACT + ["vwap"]])

    def same(left):
        exact = F.lit(True)
        for c in EXACT:
            exact = exact & F.col(left + c).eqNullSafe(F.col("s_" + c))
        vwap = F.abs(F.col(left + "vwap") - F.col("s_vwap")) <= VWAP_TOLERANCE * F.abs(F.col("s_vwap"))
        return exact & F.coalesce(vwap, F.col(left + "vwap").isNull() & F.col("s_vwap").isNull())

    return (side(batch, "b_").join(side(kept, "k_"), keys, "full_outer").join(side(stream, "s_"), keys, "full_outer")
            .withColumn("status", F.when(same("b_"), "equal").when(same("k_"), "explained").otherwise("unexplained")))


def _sample(row):
    def side(p):
        return None if row[p + "trade_count"] is None else {
            c: str(row[p + c]) if c in EXACT[:4] else row[p + c] for c in EXACT + ["vwap"]}
    return {"security_id": row["security_id"], "window_start": row["window_start"].strftime("%Y-%m-%dT%H:%M:%SZ"),
            "status": row["status"], "batch": side("b_"), "stream": side("s_")}


def reconcile(spark, sim_date, checkpoint, lake, checkpoints, table=bs.TABLE, batch_table=bb.BATCH_TABLE):
    ledger = load_ledger(spark, checkpoints, checkpoint)
    if not ledger:
        raise Incomplete(f"no ledger for checkpoint {checkpoint!r}: the bars stream hasn't run with it")
    objects = bb.lake_objects(spark, lake)
    of_day = [o for o in objects if o.sim_date == sim_date]
    if not of_day:
        raise Incomplete(f"the lake has no trades of {sim_date}")
    batches, limited_by = usable_batches(ledger, objects)
    if not batches:
        raise Incomplete(limited_by)

    # The batches that may have read the day, and every date they read: a catch-up batch spans
    # dates, and Spark counts its dropped rows for all of them together.
    bounds = {}
    for o in of_day:
        lo, hi = bounds.get(o.partition, (o.first, o.last))
        bounds[o.partition] = (min(lo, o.first), max(hi, o.last))
    near = [b for b in batches if any(
        b["start_offsets"].get(str(p), 0) <= hi and b["end_offsets"].get(str(p), 0) > lo
        for p, (lo, hi) in bounds.items())]
    dates = {sim_date}
    if near:
        first, last = near[0]["start_offsets"], near[-1]["end_offsets"]
        dates |= {o.sim_date for o in objects if o.last >= first.get(str(o.partition), 0)
                  and o.first < last.get(str(o.partition), 0)}
    trades = assign_batches(spark, bb.read_trades(spark, lake, dates), near).cache()
    is_day = F.col("sim_date") == F.lit(sim_date).cast("date")
    in_batch = trades.where(F.col("batch_id").isNotNull())

    # 1 and 2: per batch, the lake's rows and the late ones against Spark's counters.
    ours = {r["batch_id"]: r for r in in_batch.groupBy("batch_id").agg(
        F.count(F.lit(1)).alias("rows"), F.count_if("late").alias("late"),
        F.count_if(is_day).alias("day_rows"), F.count_if(is_day & F.col("late")).alias("day_late")).collect()}
    read_day = [b for b in near if b["batch_id"] in ours and ours[b["batch_id"]]["day_rows"] > 0]
    if not read_day:
        raise Incomplete(f"no micro-batch of checkpoint {checkpoint!r} that the lake covers read a trade of {sim_date}"
                         + (f"; {limited_by}" if limited_by else ""))
    disagree = [{"batch_id": b["batch_id"], "spark_dropped": b["rows_dropped_by_watermark"],
                 "late": ours[b["batch_id"]]["late"]}
                for b in read_day if b["rows_dropped_by_watermark"] != ours[b["batch_id"]]["late"]]
    # The lake has fewer rows than Spark read when records were poison (they go to the DLQ);
    # more means that Spark lost records (retention ran before it read them).
    not_in_lake = sum(b["input_rows"] - ours[b["batch_id"]]["rows"] for b in read_day)
    lost = [b["batch_id"] for b in read_day if b["input_rows"] < ours[b["batch_id"]]["rows"]]

    # 3: the bars of the minutes that the last usable batch had closed.
    closed_ms = to_ms(batches[-1]["watermark"])
    closed = F.expr(f"timestamp_millis({closed_ms})")
    day = in_batch.where(is_day).withColumn("minute_end", F.window("event_ts", "1 minute")["end"])
    done = day.where(F.col("minute_end") <= closed)
    batch = bs.aggregate(done.dropDuplicates(["event_id"]))
    kept = bs.aggregate(done.where(~F.col("late")).dropDuplicates(["event_id"]))
    stream = spark.table(table).where(is_day & (F.col("checkpoint") == checkpoint) & (F.col("window_end") <= closed))
    bars = compare(batch, kept, stream).cache()
    t = bars.agg(
        F.count(F.lit(1)).alias("compared"), F.count("b_trade_count").alias("batch"),
        F.count("s_trade_count").alias("stream"),
        (F.count(F.lit(1)) - F.count_distinct("security_id", "window_start")).alias("duplicates"),
        *[F.count_if(F.col("status") == s).alias(s) for s in ("equal", "explained", "unexplained")],
        F.coalesce(F.sum("b_trade_count"), F.lit(0)).alias("batch_trades"),
        F.coalesce(F.sum("k_trade_count"), F.lit(0)).alias("kept_trades"),
        F.coalesce(F.sum("s_trade_count"), F.lit(0)).alias("stream_trades")).first()
    if t["compared"] == 0:
        raise Incomplete(f"no minute of {sim_date} is closed yet: the watermark is at {iso(closed_ms)}"
                         + (f"; {limited_by}" if limited_by else ""))
    late_done = done.where("late").count()
    day_late = sum(ours[b["batch_id"]]["day_late"] for b in read_day)
    all_late = sum(ours[b["batch_id"]]["late"] for b in read_day)
    # Trades the stream never read: older than its first offsets (it started from latest, or
    # retention ran), or newer than its last usable batch.
    before = F.lit(False)
    for p, start in ledger[0]["start_offsets"].items():
        before = before | ((F.col("kafka_partition") == int(p)) & (F.col("kafka_offset") < start))
    unread = trades.where(is_day & F.col("batch_id").isNull()).agg(
        F.count_if(before).alias("before_start"), F.count_if(~before).alias("after_end")).first()

    dropped = sum(b["rows_dropped_by_watermark"] for b in read_day)
    difference = t["batch_trades"] - t["stream_trades"]
    explained = not (t["unexplained"] or t["duplicates"] or disagree or lost)
    if not explained:
        verdict = "unexplained"
    elif t["explained"]:
        verdict = "explained"
    else:
        verdict = "equal"
    samples = [_sample(r) for s in ("unexplained", "explained")
               for r in bars.where(F.col("status") == s).orderBy("window_start", "security_id").limit(SAMPLES).collect()]
    return {
        "verdict": verdict,
        "query_id": ledger[-1]["query_id"],
        "scope": {
            "first_batch": read_day[0]["batch_id"],
            "last_batch": read_day[-1]["batch_id"],
            "batches": len(read_day),
            "last_usable_batch": batches[-1]["batch_id"],
            "ledger_batches": len(ledger),
            "limited_by": limited_by,
            "closed_until": iso(closed_ms),
            "not_read_before_start": unread["before_start"],
            "not_read_after_end": unread["after_end"],
        },
        "bars": {"compared": t["compared"], "batch": t["batch"], "stream": t["stream"], "equal": t["equal"],
                 "explained": t["explained"], "unexplained": t["unexplained"], "duplicates": t["duplicates"]},
        "trades": {"batch": t["batch_trades"], "stream": t["stream_trades"], "difference": difference},
        # difference = dropped_by_watermark - in_open_minutes - other_dates - late_duplicates
        "dropped": {
            "dropped_by_watermark": dropped,
            "in_open_minutes": day_late - late_done,
            "other_dates": all_late - day_late,
            "late_duplicates": late_done - (t["batch_trades"] - t["kept_trades"]),
            "batches_that_disagree": disagree[:SAMPLES],
        },
        "input": {"not_in_lake": not_in_lake, "batches_with_lost_records": lost[:SAMPLES]},
        "batch_table": {"table": batch_table, "rows": bb.write_day(spark, trades, sim_date, batch_table)},
        "samples": samples,
    }


def write_report(spark, lake, report):
    path = spark._jvm.org.apache.hadoop.fs.Path(f"{lake}/reports/reconcile/{report['run_id']}.json")
    out = path.getFileSystem(spark._jsc.hadoopConfiguration()).create(path, True)
    try:
        out.write(bytearray(json.dumps(report, indent=1).encode()))
    finally:
        out.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--sim-date", required=True)
    p.add_argument("--checkpoint", default="main")
    args = p.parse_args()
    lake = os.environ["EX11_LAKE"].rstrip("/")
    spark = SparkSession.builder.appName("ex11-reconcile").getOrCreate()
    started = time.time()
    report = {"run_id": args.run_id, "sim_date": args.sim_date, "checkpoint": args.checkpoint,
              "app_id": spark.sparkContext.applicationId, "started_at": iso(started * 1000)}
    failed = False
    try:
        report.update(reconcile(spark, args.sim_date, args.checkpoint, lake,
                                os.environ["EX11_CHECKPOINTS"].rstrip("/")))
    except Incomplete as e:
        report.update(verdict="incomplete", error=str(e))
    except Exception as e:  # noqa: BLE001 (the console shows it; the application still fails)
        report.update(verdict="error", error=str(e)[:2000])
        failed = True
    report["finished_at"] = iso(time.time() * 1000)
    write_report(spark, lake, report)
    print(f"EX11 reconcile: {json.dumps({k: v for k, v in report.items() if k != 'samples'})}", flush=True)
    spark.stop()
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
