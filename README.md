# CodeCrafters Kafka Broker (Zero-Dependency Rust)

Pure-Rust, zero-dependency implementation of the CodeCrafters **Build your own Kafka** challenge covering:

- **Base Stages**: TCP listener on `127.0.0.1:9092`, Request Header v2 parsing, `ApiVersions` (API key 18, v0–v4) with `UNSUPPORTED_VERSION` (35) handling.
- **Concurrent Clients**: Multi-request persistent TCP connections and multi-threaded concurrent client handling.
- **Listing Partitions (`DescribeTopicPartitions`, API key 75, v0)**: KRaft `__cluster_metadata-0` RecordBatch v2 log parsing (`TopicRecord` & `PartitionRecord`), unknown topic handling (`error_code = 3`), multi-partition & alphabetically sorted multi-topic responses.
- **Fetch (API key 1, v16)**: Unknown topic ID (`error_code = 100`), empty & populated partition log reads from disk.
- **Produce (API key 0, v11)**: Topic/partition validation, RecordBatch persistence to `<log_dir>/<topic>-<partition>/00000000000000000000.log`, and full Produce → Fetch roundtrips.
