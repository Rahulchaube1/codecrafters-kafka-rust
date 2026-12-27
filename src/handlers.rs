use crate::metadata::LogStore;
use crate::protocol::{Reader, RequestHeader, Writer};
use std::io;

pub const API_KEY_PRODUCE: i16 = 0;
pub const API_KEY_FETCH: i16 = 1;
pub const API_KEY_API_VERSIONS: i16 = 18;
pub const API_KEY_DESCRIBE_TOPIC_PARTITIONS: i16 = 75;

pub const ERR_NONE: i16 = 0;
pub const ERR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const ERR_UNSUPPORTED_VERSION: i16 = 35;
pub const ERR_UNKNOWN_TOPIC_ID: i16 = 100;

/// Dispatches a single Kafka request frame (without the 4-byte length prefix)
/// and returns the response payload (without the 4-byte length prefix).
pub fn handle_request(payload: &[u8], store: &LogStore) -> io::Result<Vec<u8>> {
    let mut reader = Reader::new(payload);
    let header = RequestHeader::parse(&mut reader)?;

    match header.api_key {
        API_KEY_API_VERSIONS => Ok(handle_api_versions(&header)),
        API_KEY_DESCRIBE_TOPIC_PARTITIONS => {
            handle_describe_topic_partitions(&header, &mut reader, store)
        }
        API_KEY_FETCH => handle_fetch(&header, &mut reader, store),
        API_KEY_PRODUCE => handle_produce(&header, &mut reader, store),
        _ => Ok(handle_unsupported_api(&header)),
    }
}

/// ApiVersions (API key 18, versions 0..=4).
/// Always uses Response Header v0 (correlation_id only, no tag buffer).
fn handle_api_versions(header: &RequestHeader) -> Vec<u8> {
    let mut w = Writer::new();
    // Response Header v0
    w.write_i32(header.correlation_id);

    let supported = (0..=4).contains(&header.api_version);
    if !supported {
        w.write_i16(ERR_UNSUPPORTED_VERSION);
        w.write_compact_array_len(0);
        w.write_i32(0); // throttle_time_ms
        w.write_empty_tag_buffer();
        return w.into_bytes();
    }

    w.write_i16(ERR_NONE);

    let apis: &[(i16, i16, i16)] = &[
        (API_KEY_PRODUCE, 0, 11),
        (API_KEY_FETCH, 0, 16),
        (API_KEY_API_VERSIONS, 0, 4),
        (API_KEY_DESCRIBE_TOPIC_PARTITIONS, 0, 0),
    ];

    w.write_compact_array_len(apis.len());
    for &(api_key, min_v, max_v) in apis {
        w.write_i16(api_key);
        w.write_i16(min_v);
        w.write_i16(max_v);
        w.write_empty_tag_buffer();
    }

    w.write_i32(0); // throttle_time_ms
    w.write_empty_tag_buffer();
    w.into_bytes()
}

/// DescribeTopicPartitions (API key 75, v0).
/// Uses Response Header v1 (correlation_id + tag buffer).
fn handle_describe_topic_partitions(
    header: &RequestHeader,
    reader: &mut Reader<'_>,
    store: &LogStore,
) -> io::Result<Vec<u8>> {
    let topic_count = reader.read_compact_array_len()?;
    let mut requested_topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let name = reader.read_compact_string()?;
        reader.skip_tagged_fields()?;
        requested_topics.push(name);
    }
    // Sort alphabetically as expected by Kafka / CodeCrafters tests.
    requested_topics.sort();

    let meta = store.load_metadata();

    let mut w = Writer::new();
    // Response Header v1
    w.write_i32(header.correlation_id);
    w.write_empty_tag_buffer();

    // Body
    w.write_i32(0); // throttle_time_ms
    w.write_compact_array_len(requested_topics.len());

    for topic_name in &requested_topics {
        if let Some(topic) = meta.topics_by_name.get(topic_name) {
            w.write_i16(ERR_NONE);
            w.write_compact_string(&topic.name);
            w.write_bytes(&topic.topic_id);
            w.write_u8(0); // is_internal = false

            w.write_compact_array_len(topic.partitions.len());
            for p in &topic.partitions {
                w.write_i16(ERR_NONE);
                w.write_i32(p.partition_id);
                w.write_i32(p.leader);
                w.write_i32(p.leader_epoch);

                write_compact_i32_array(&mut w, &p.replicas);
                write_compact_i32_array(&mut w, &p.isr);
                w.write_compact_array_len(0); // eligible_leader_replicas
                w.write_compact_array_len(0); // last_known_elr
                w.write_compact_array_len(0); // offline_replicas
                w.write_empty_tag_buffer();
            }

            w.write_i32(0x0000_0df8); // topic_authorized_operations
            w.write_empty_tag_buffer();
        } else {
            w.write_i16(ERR_UNKNOWN_TOPIC_OR_PARTITION);
            w.write_compact_string(topic_name);
            w.write_bytes(&[0u8; 16]); // null UUID
            w.write_u8(0); // is_internal = false
            w.write_compact_array_len(0); // empty partitions
            w.write_i32(0x0000_0df8); // topic_authorized_operations
            w.write_empty_tag_buffer();
        }
    }

    w.write_u8(0xff); // next_cursor = null
    w.write_empty_tag_buffer();
    Ok(w.into_bytes())
}

/// Fetch (API key 1, v16).
/// Uses Response Header v1 (correlation_id + tag buffer).
fn handle_fetch(
    header: &RequestHeader,
    reader: &mut Reader<'_>,
    store: &LogStore,
) -> io::Result<Vec<u8>> {
    let _max_wait_ms = reader.read_i32()?;
    let _min_bytes = reader.read_i32()?;
    let _max_bytes = reader.read_i32()?;
    let _isolation_level = reader.read_i8()?;
    let _session_id = reader.read_i32()?;
    let _session_epoch = reader.read_i32()?;

    let topic_count = reader.read_compact_array_len()?;
    let mut topics: Vec<([u8; 16], Vec<i32>)> = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic_id = reader.read_uuid()?;
        let part_count = reader.read_compact_array_len()?;
        let mut parts = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let partition = reader.read_i32()?;
            let _current_leader_epoch = reader.read_i32()?;
            let _fetch_offset = reader.read_i64()?;
            let _last_fetched_epoch = reader.read_i32()?;
            let _log_start_offset = reader.read_i64()?;
            let _partition_max_bytes = reader.read_i32()?;
            reader.skip_tagged_fields()?;
            parts.push(partition);
        }
        reader.skip_tagged_fields()?;
        topics.push((topic_id, parts));
    }

    let meta = store.load_metadata();

    let mut w = Writer::new();
    // Response Header v1
    w.write_i32(header.correlation_id);
    w.write_empty_tag_buffer();

    // Body
    w.write_i32(0); // throttle_time_ms
    w.write_i16(ERR_NONE); // error_code
    w.write_i32(0); // session_id

    w.write_compact_array_len(topics.len());
    for (topic_id, partitions) in topics {
        w.write_bytes(&topic_id);
        let topic_name = meta.topic_name_by_id.get(&topic_id);

        w.write_compact_array_len(partitions.len());
        for partition_index in partitions {
            w.write_i32(partition_index);
            if let Some(name) = topic_name {
                let records = store.read_partition_log(name, partition_index);
                w.write_i16(ERR_NONE);
                w.write_i64(0); // high_watermark
                w.write_i64(0); // last_stable_offset
                w.write_i64(0); // log_start_offset
                w.write_compact_array_len(0); // aborted_transactions
                w.write_i32(0); // preferred_read_replica
                w.write_compact_bytes(&records);
            } else {
                w.write_i16(ERR_UNKNOWN_TOPIC_ID);
                w.write_i64(0); // high_watermark
                w.write_i64(0); // last_stable_offset
                w.write_i64(0); // log_start_offset
                w.write_compact_array_len(0); // aborted_transactions
                w.write_i32(0); // preferred_read_replica
                w.write_compact_bytes(&[]);
            }
            w.write_empty_tag_buffer();
        }
        w.write_empty_tag_buffer();
    }

    w.write_empty_tag_buffer();
    Ok(w.into_bytes())
}

/// Produce (API key 0, v11).
/// Uses Response Header v1 (correlation_id + tag buffer).
fn handle_produce(
    header: &RequestHeader,
    reader: &mut Reader<'_>,
    store: &LogStore,
) -> io::Result<Vec<u8>> {
    let _transactional_id = reader.read_compact_nullable_string()?;
    let _acks = reader.read_i16()?;
    let _timeout_ms = reader.read_i32()?;

    let topic_count = reader.read_compact_array_len()?;
    let mut topic_data: Vec<(String, Vec<(i32, Option<Vec<u8>>)>)> = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let name = reader.read_compact_string()?;
        let part_count = reader.read_compact_array_len()?;
        let mut parts = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let index = reader.read_i32()?;
            let records = reader.read_compact_bytes()?;
            reader.skip_tagged_fields()?;
            parts.push((index, records));
        }
        reader.skip_tagged_fields()?;
        topic_data.push((name, parts));
    }

    let meta = store.load_metadata();

    let mut w = Writer::new();
    // Response Header v1
    w.write_i32(header.correlation_id);
    w.write_empty_tag_buffer();

    // Body
    w.write_compact_array_len(topic_data.len());
    for (topic_name, parts) in topic_data {
        w.write_compact_string(&topic_name);
        let topic_meta = meta.topics_by_name.get(&topic_name);

        w.write_compact_array_len(parts.len());
        for (part_index, records) in parts {
            let valid_partition = topic_meta
                .map(|t| t.partitions.iter().any(|p| p.partition_id == part_index))
                .unwrap_or(false);

            w.write_i32(part_index);
            if valid_partition {
                if let Some(rec_bytes) = records {
                    if !rec_bytes.is_empty() {
                        let _ = store.append_partition_log(&topic_name, part_index, &rec_bytes);
                    }
                }
                w.write_i16(ERR_NONE);
                w.write_i64(0); // base_offset
                w.write_i64(-1); // log_append_time_ms
                w.write_i64(0); // log_start_offset
            } else {
                w.write_i16(ERR_UNKNOWN_TOPIC_OR_PARTITION);
                w.write_i64(-1); // base_offset
                w.write_i64(-1); // log_append_time_ms
                w.write_i64(-1); // log_start_offset
            }
            w.write_compact_array_len(0); // record_errors
            w.write_compact_nullable_string(None); // error_message
            w.write_empty_tag_buffer();
        }
        w.write_empty_tag_buffer();
    }

    w.write_i32(0); // throttle_time_ms
    w.write_empty_tag_buffer();
    Ok(w.into_bytes())
}

fn handle_unsupported_api(header: &RequestHeader) -> Vec<u8> {
    let mut w = Writer::new();
    w.write_i32(header.correlation_id);
    w.write_i16(ERR_UNSUPPORTED_VERSION);
    w.into_bytes()
}

fn write_compact_i32_array(w: &mut Writer, items: &[i32]) {
    w.write_compact_array_len(items.len());
    for &item in items {
        w.write_i32(item);
    }
}
