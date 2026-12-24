-- What only the Kafka Connect path needs (K.7b, DESIGN §7.6): created after schema.sql by
-- `ch-sink schema apply --connect`. The server has to allow KeeperMap (platform P10).

-- Path 2: the ClickHouse sink connector. It names each INSERT too, by topic, partition and
-- offsets, so ClickHouse has to remember the names as long as for ch-sink.
CREATE TABLE IF NOT EXISTS trades_connect AS trades_kafka_engine
ENGINE = ReplicatedMergeTree
PARTITION BY toDate(kafka_timestamp)
ORDER BY (kafka_partition, kafka_offset)
TTL toDateTime(kafka_timestamp) + INTERVAL 1 DAY
SETTINGS ttl_only_drop_parts = 1,
         replicated_deduplication_window = 10000,
         replicated_deduplication_window_seconds = 604800;

-- Experiment A3's control: the same connector without `exactlyOnce`. Empty otherwise.
CREATE TABLE IF NOT EXISTS trades_connect_at_least_once AS trades_kafka_engine
ENGINE = ReplicatedMergeTree
PARTITION BY toDate(kafka_timestamp)
ORDER BY (kafka_partition, kafka_offset)
TTL toDateTime(kafka_timestamp) + INTERVAL 1 DAY
SETTINGS ttl_only_drop_parts = 1,
         replicated_deduplication_window = 10000,
         replicated_deduplication_window_seconds = 604800;

-- The connector's own offsets, one row per partition, inside ClickHouse Keeper: the range
-- of its last batch, and whether the INSERT is known to have succeeded. The columns are the
-- connector's own: it runs the same CREATE TABLE IF NOT EXISTS at every start.
CREATE TABLE IF NOT EXISTS connect_state
(
    key       String,
    minOffset Int64,
    maxOffset Int64,
    state     String
)
ENGINE = KeeperMap('/ex11_markets/connect_state')
PRIMARY KEY key;
