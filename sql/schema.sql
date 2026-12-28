-- {db} is replaced with the database name, so every test gets its own.

CREATE DATABASE IF NOT EXISTS {db};

-- Grain: one row per impression_id, once merged.
-- Copies share the whole sorting key, so ReplacingMergeTree collapses them.
-- It keeps the row with the highest `keep_first`, which is the earliest copy.
CREATE TABLE {db}.raw_impressions
(
    impression_id   String,
    auction_id      String,
    event_time      DateTime64(3, 'UTC'),
    received_at     DateTime64(3, 'UTC'),
    event_date      Date MATERIALIZED toDate(event_time, 'UTC'),
    app_id          LowCardinality(String),
    ad_unit_id      LowCardinality(String),
    placement       LowCardinality(String),
    network         LowCardinality(String),
    country         LowCardinality(String),
    device_os       LowCardinality(String),
    test_mode       UInt8,
    price_cpm_micros Int64,
    consent         UInt8,
    hashed_user_id  String,
    schema_version  UInt8,
    kafka_partition UInt16,
    kafka_offset    UInt64,
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),
    keep_first      UInt64 MATERIALIZED 18446744073709551615 - toUnixTimestamp64Milli(received_at),
    CONSTRAINT no_user_id_without_consent CHECK consent = 1 OR hashed_user_id = ''
)
ENGINE = ReplacingMergeTree(keep_first)
PARTITION BY event_date
ORDER BY (app_id, ad_unit_id, impression_id)
TTL event_date + INTERVAL 30 DAY DELETE
SETTINGS ttl_only_drop_parts = 1;

-- Messages the consumer cannot read. One bad message must not stop the stream.
CREATE TABLE {db}.rejected_events
(
    reason          LowCardinality(String),
    kafka_partition UInt16,
    kafka_offset    UInt64,
    body_bytes      UInt32,
    rejected_at     DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
ORDER BY (kafka_partition, kafka_offset)
TTL toDate(rejected_at) + INTERVAL 30 DAY DELETE;

-- The shortcut under test: a running total updated on every insert.
-- A materialized view sees each inserted block, before copies are merged away.
CREATE TABLE {db}.live_total
(
    event_date       Date,
    impressions      Int64,
    price_cpm_micros Int64
)
ENGINE = SummingMergeTree
ORDER BY event_date;

CREATE MATERIALIZED VIEW {db}.live_total_mv TO {db}.live_total AS
SELECT toDate(event_time, 'UTC') AS event_date,
       toInt64(count()) AS impressions,
       sum(price_cpm_micros) AS price_cpm_micros
FROM {db}.raw_impressions
WHERE test_mode = 0
GROUP BY event_date;
