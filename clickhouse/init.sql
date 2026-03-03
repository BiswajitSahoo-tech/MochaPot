CREATE TABLE IF NOT EXISTS code_logs
(
    timestamp  DateTime64(3),
    level      LowCardinality(String),
    service    LowCardinality(String),
    message    String,
    metadata   Map(String, String),
    trace_id   String,
    host       LowCardinality(String),
    type       LowCardinality(String)
)
ENGINE = MergeTree()
ORDER BY (level, type, timestamp)
SETTINGS index_granularity = 8192;
