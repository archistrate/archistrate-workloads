-- The example's objects in ClickHouse (DESIGN §7.6), created by
-- `ch-sink schema apply` as the owner of the database (deploy.sh). The database
-- itself, its users and the Kafka collection are the platform's (its ADR 0010).
--
-- Statements end with a semicolon at the end of a line. ${KAFKA_COLLECTION} is a
-- secret name. The database engine is Replicated, so each statement runs on both
-- replicas, and ReplicatedMergeTree takes no arguments.
--
-- One table per ingestion path, all with the same columns, so experiment A3 can
-- compare them. Kafka's coordinates are the sorting key: counting duplicates and
-- holes per partition is the point of these tables, and bars_1m serves the
-- market questions. They expire by wall clock (the simulated time says nothing
-- about age), one day after the record, by whole partitions.

-- Path 1 (★): ClickHouse's Kafka engine.
CREATE TABLE IF NOT EXISTS trades_kafka_engine
(
    event_id        String CODEC(ZSTD(1)),
    producer_id     LowCardinality(String),
    seq             UInt64,
    sim_date        Date,
    event_time      DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)),
    ingest_time     DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)),
    security_id     LowCardinality(String),
    ticker          LowCardinality(String),
    price           Decimal(18, 4),
    size            UInt64,
    side            LowCardinality(String),
    venue           LowCardinality(String),
    kafka_partition Int32,
    kafka_offset    Int64 CODEC(Delta, ZSTD(1)),
    kafka_timestamp DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    -- Who inserted the row: the server for the Kafka engine, the instance for ch-sink.
    written_by      LowCardinality(String),
    inserted_at     DateTime64(3, 'UTC') DEFAULT now64(3),
    INDEX by_time kafka_timestamp TYPE minmax GRANULARITY 1
)
ENGINE = ReplicatedMergeTree
PARTITION BY toDate(kafka_timestamp)
ORDER BY (kafka_partition, kafka_offset)
TTL toDateTime(kafka_timestamp) + INTERVAL 1 DAY
SETTINGS ttl_only_drop_parts = 1;

-- Path 3: ch-sink. A batch is one INSERT with a deduplication token, and
-- ClickHouse drops a token it has seen. It has to remember them for as long as a
-- replay can come: the topic keeps 7 days, while the default window is shorter.
CREATE TABLE IF NOT EXISTS trades_consumer AS trades_kafka_engine
ENGINE = ReplicatedMergeTree
PARTITION BY toDate(kafka_timestamp)
ORDER BY (kafka_partition, kafka_offset)
TTL toDateTime(kafka_timestamp) + INTERVAL 1 DAY
SETTINGS ttl_only_drop_parts = 1,
         replicated_deduplication_window = 10000,
         replicated_deduplication_window_seconds = 604800;

-- What the Kafka engine couldn't use. Without `stream` below, one such record
-- would stop the consumption.
CREATE TABLE IF NOT EXISTS trades_kafka_errors
(
    kafka_partition Int32,
    kafka_offset    Int64,
    kafka_timestamp DateTime64(3, 'UTC'),
    error           String,
    raw_message     String,
    inserted_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedMergeTree
PARTITION BY toDate(kafka_timestamp)
ORDER BY (kafka_partition, kafka_offset)
TTL toDateTime(kafka_timestamp) + INTERVAL 1 DAY
SETTINGS ttl_only_drop_parts = 1;

-- 1-minute bars of simulated time, from path 1 as it arrives. Open and close are
-- the first and last trade by (event_time, seq), as in the Spark job. Sums and
-- counts add up per insert, so a block that the Kafka engine delivers twice counts
-- twice; open, high, low and close don't change.
CREATE TABLE IF NOT EXISTS bars_1m_state
(
    sim_date     Date,
    security_id  LowCardinality(String),
    window_start DateTime('UTC'),
    ticker       SimpleAggregateFunction(max, String),
    open         AggregateFunction(argMin, Decimal(18, 4), Tuple(DateTime64(6, 'UTC'), UInt64)),
    high         SimpleAggregateFunction(max, Decimal(18, 4)),
    low          SimpleAggregateFunction(min, Decimal(18, 4)),
    close        AggregateFunction(argMax, Decimal(18, 4), Tuple(DateTime64(6, 'UTC'), UInt64)),
    volume       SimpleAggregateFunction(sum, UInt64),
    notional     SimpleAggregateFunction(sum, Decimal(38, 4)),
    trade_count  SimpleAggregateFunction(sum, UInt64),
    updated_at   SimpleAggregateFunction(max, DateTime('UTC'))
)
ENGINE = ReplicatedAggregatingMergeTree
ORDER BY (security_id, sim_date, window_start)
TTL updated_at + INTERVAL 7 DAY;

CREATE VIEW IF NOT EXISTS bars_1m AS
SELECT sim_date, security_id, window_start,
       max(s.ticker) AS ticker,
       argMinMerge(s.open) AS open,
       max(s.high) AS high,
       min(s.low) AS low,
       argMaxMerge(s.close) AS close,
       sum(s.volume) AS volume,
       toFloat64(sum(s.notional)) / sum(s.volume) AS vwap,
       sum(s.trade_count) AS trade_count,
       max(s.updated_at) AS updated_at
FROM bars_1m_state AS s
GROUP BY sim_date, security_id, window_start;

CREATE MATERIALIZED VIEW IF NOT EXISTS bars_1m_mv TO bars_1m_state AS
SELECT sim_date, security_id,
       toStartOfMinute(toDateTime(event_time, 'UTC')) AS window_start,
       max(t.ticker) AS ticker,
       argMinState(t.price, tuple(t.event_time, t.seq)) AS open,
       max(t.price) AS high,
       min(t.price) AS low,
       argMaxState(t.price, tuple(t.event_time, t.seq)) AS close,
       sum(t.size) AS volume,
       sum(t.price * t.size) AS notional,
       count() AS trade_count,
       max(toDateTime(t.inserted_at, 'UTC')) AS updated_at
FROM trades_kafka_engine AS t
GROUP BY sim_date, security_id, window_start;

-- The consumer: one per replica, so each reads three of the six partitions. The
-- collection fixes the topic, the group and the credentials.
CREATE TABLE IF NOT EXISTS trades_queue
(
    event_id    String,
    producer_id String,
    seq         UInt64,
    sim_date    Date,
    event_time  DateTime64(6, 'UTC'),
    ingest_time DateTime64(6, 'UTC'),
    security_id String,
    ticker      String,
    price       Decimal(18, 4),
    size        UInt64,
    side        String,
    venue       String
)
ENGINE = Kafka(${KAFKA_COLLECTION}, kafka_format = 'JSONEachRow')
SETTINGS kafka_num_consumers = 1,
         kafka_flush_interval_ms = 5000,
         kafka_handle_error_mode = 'stream',
         input_format_skip_unknown_fields = 1,
         date_time_input_format = 'best_effort';

-- The two views below start the consumption, so they come last. A record that is
-- valid JSON but no trade gets zeros for the missing fields.
CREATE MATERIALIZED VIEW IF NOT EXISTS trades_queue_errors_mv TO trades_kafka_errors AS
SELECT _partition AS kafka_partition, _offset AS kafka_offset,
       assumeNotNull(_timestamp_ms) AS kafka_timestamp,
       if(_error != '', _error, 'not a trade: seq, price and size must be positive') AS error,
       _raw_message AS raw_message
FROM trades_queue
WHERE _error != '' OR seq = 0 OR price <= 0 OR size = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS trades_queue_mv TO trades_kafka_engine AS
SELECT event_id, producer_id, seq, sim_date, event_time, ingest_time, security_id, ticker, price, size, side, venue,
       _partition AS kafka_partition, _offset AS kafka_offset,
       assumeNotNull(_timestamp_ms) AS kafka_timestamp,
       hostName() AS written_by
FROM trades_queue
WHERE _error = '' AND seq > 0 AND price > 0 AND size > 0;
