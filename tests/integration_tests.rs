use codecrafters_kafka::metadata::LogStore;
use codecrafters_kafka::protocol::{Reader, Writer};
use codecrafters_kafka::server;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_log_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("kafka_test_{}_{}", label, nanos));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_varint(buf: &mut Vec<u8>, v: i64) {
    let mut u = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let mut b = (u & 0x7F) as u8;
        u >>= 7;
        if u != 0 {
            b |= 0x80;
        }
        buf.push(b);
        if u == 0 {
            break;
        }
    }
}

fn build_record_batch(values: &[Vec<u8>]) -> Vec<u8> {
    let mut records_bytes = Vec::new();
    for (idx, val) in values.iter().enumerate() {
        let mut rec = Vec::new();
        rec.push(0u8); // attributes
        write_varint(&mut rec, 0); // timestamp_delta
        write_varint(&mut rec, idx as i64); // offset_delta
        write_varint(&mut rec, -1); // key_len = null
        write_varint(&mut rec, val.len() as i64);
        rec.extend_from_slice(val);
        write_varint(&mut rec, 0); // headers_count

        write_varint(&mut records_bytes, rec.len() as i64);
        records_bytes.extend_from_slice(&rec);
    }

    let mut batch_body = Vec::new();
    batch_body.extend_from_slice(&0i32.to_be_bytes()); // partition_leader_epoch
    batch_body.push(2u8); // magic = 2
    batch_body.extend_from_slice(&0u32.to_be_bytes()); // crc
    batch_body.extend_from_slice(&0i16.to_be_bytes()); // attributes
    batch_body.extend_from_slice(&((values.len().saturating_sub(1)) as i32).to_be_bytes());
    batch_body.extend_from_slice(&0i64.to_be_bytes()); // base_timestamp
    batch_body.extend_from_slice(&0i64.to_be_bytes()); // max_timestamp
    batch_body.extend_from_slice(&(-1i64).to_be_bytes()); // producer_id
    batch_body.extend_from_slice(&(-1i16).to_be_bytes()); // producer_epoch
    batch_body.extend_from_slice(&(-1i32).to_be_bytes()); // base_sequence
    batch_body.extend_from_slice(&(values.len() as i32).to_be_bytes());
    batch_body.extend_from_slice(&records_bytes);

    let mut full = Vec::new();
    full.extend_from_slice(&0i64.to_be_bytes()); // base_offset
    full.extend_from_slice(&(batch_body.len() as i32).to_be_bytes());
    full.extend_from_slice(&batch_body);
    full
}

fn topic_record_value(name: &str, topic_id: [u8; 16]) -> Vec<u8> {
    let mut w = Writer::new();
    w.write_u8(1); // frame_version
    w.write_u8(2); // TopicRecord
    w.write_u8(0); // version
    w.write_compact_string(name);
    w.write_bytes(&topic_id);
    w.write_empty_tag_buffer();
    w.into_bytes()
}

fn partition_record_value(partition_id: i32, topic_id: [u8; 16], leader: i32) -> Vec<u8> {
    let mut w = Writer::new();
    w.write_u8(1); // frame_version
    w.write_u8(3); // PartitionRecord
    w.write_u8(0); // version
    w.write_i32(partition_id);
    w.write_bytes(&topic_id);
    w.write_compact_array_len(1);
    w.write_i32(leader); // replicas
    w.write_compact_array_len(1);
    w.write_i32(leader); // isr
    w.write_compact_array_len(0); // removing
    w.write_compact_array_len(0); // adding
    w.write_i32(leader); // leader
    w.write_i32(0); // leader_epoch
    w.write_i32(0); // partition_epoch
    w.write_empty_tag_buffer();
    w.into_bytes()
}

fn send_frame(stream: &mut TcpStream, body: &[u8]) -> Vec<u8> {
    stream
        .write_all(&(body.len() as i32).to_be_bytes())
        .unwrap();
    stream.write_all(body).unwrap();
    stream.flush().unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let len = i32::from_be_bytes(len_buf) as usize;
    let mut resp = vec![0u8; len];
    stream.read_exact(&mut resp).unwrap();
    resp
}

fn write_req_header(w: &mut Writer, api_key: i16, api_version: i16, corr_id: i32) {
    w.write_i16(api_key);
    w.write_i16(api_version);
    w.write_i32(corr_id);
    w.write_i16(-1); // null client_id
    w.write_empty_tag_buffer();
}

#[test]
fn full_kafka_broker_roundtrip() {
    let log_dir = temp_log_dir("full");
    let topic_a_id = [0x11u8; 16];
    let topic_b_id = [0x22u8; 16];

    let meta_batch = build_record_batch(&[
        topic_record_value("beta", topic_b_id),
        partition_record_value(0, topic_b_id, 1),
        topic_record_value("alpha", topic_a_id),
        partition_record_value(0, topic_a_id, 1),
        partition_record_value(1, topic_a_id, 1),
    ]);
    let meta_dir = log_dir.join("__cluster_metadata-0");
    fs::create_dir_all(&meta_dir).unwrap();
    fs::write(meta_dir.join("00000000000000000000.log"), &meta_batch).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let store = Arc::new(LogStore::new(log_dir.clone()));

    thread::spawn(move || {
        let _ = server::serve_listener(listener, store);
    });

    // 1. ApiVersions v4 & unsupported v99 on same connection (serial requests)
    let mut client = TcpStream::connect(addr).unwrap();
    let mut req = Writer::new();
    write_req_header(&mut req, 18, 4, 101);
    let resp = send_frame(&mut client, &req.into_bytes());
    let mut r = Reader::new(&resp);
    assert_eq!(r.read_i32().unwrap(), 101);
    assert_eq!(r.read_i16().unwrap(), 0);
    let api_count = r.read_compact_array_len().unwrap();
    assert!(api_count >= 4);

    let mut req_bad = Writer::new();
    write_req_header(&mut req_bad, 18, 99, 102);
    let resp_bad = send_frame(&mut client, &req_bad.into_bytes());
    let mut rb = Reader::new(&resp_bad);
    assert_eq!(rb.read_i32().unwrap(), 102);
    assert_eq!(rb.read_i16().unwrap(), 35);

    // 2. Concurrent client DescribeTopicPartitions (beta, alpha, unknown -> sorted alpha, beta, unknown)
    let mut client2 = TcpStream::connect(addr).unwrap();
    let mut req_desc = Writer::new();
    write_req_header(&mut req_desc, 75, 0, 201);
    req_desc.write_compact_array_len(3);
    for name in &["beta", "unknown", "alpha"] {
        req_desc.write_compact_string(name);
        req_desc.write_empty_tag_buffer();
    }
    req_desc.write_i32(100);
    req_desc.write_u8(0xff);
    req_desc.write_empty_tag_buffer();

    let resp_desc = send_frame(&mut client2, &req_desc.into_bytes());
    let mut rd = Reader::new(&resp_desc);
    assert_eq!(rd.read_i32().unwrap(), 201);
    rd.skip_tagged_fields().unwrap();
    assert_eq!(rd.read_i32().unwrap(), 0); // throttle
    assert_eq!(rd.read_compact_array_len().unwrap(), 3);

    // First topic: alpha (2 partitions)
    assert_eq!(rd.read_i16().unwrap(), 0);
    assert_eq!(rd.read_compact_string().unwrap(), "alpha");
    assert_eq!(rd.read_uuid().unwrap(), topic_a_id);
    assert_eq!(rd.read_u8().unwrap(), 0);
    assert_eq!(rd.read_compact_array_len().unwrap(), 2);

    // 3. Produce valid + invalid, then Fetch back
    let sample_records = b"KAFKA_RECORD_BATCH_PAYLOAD".to_vec();
    let mut req_prod = Writer::new();
    write_req_header(&mut req_prod, 0, 11, 301);
    req_prod.write_compact_nullable_string(None); // transactional_id
    req_prod.write_i16(-1); // acks
    req_prod.write_i32(1000); // timeout_ms
    req_prod.write_compact_array_len(2);
    // Valid topic alpha, partition 1
    req_prod.write_compact_string("alpha");
    req_prod.write_compact_array_len(1);
    req_prod.write_i32(1);
    req_prod.write_compact_bytes(&sample_records);
    req_prod.write_empty_tag_buffer();
    req_prod.write_empty_tag_buffer();
    // Invalid topic nope, partition 0
    req_prod.write_compact_string("nope");
    req_prod.write_compact_array_len(1);
    req_prod.write_i32(0);
    req_prod.write_compact_bytes(&sample_records);
    req_prod.write_empty_tag_buffer();
    req_prod.write_empty_tag_buffer();
    req_prod.write_empty_tag_buffer();

    let resp_prod = send_frame(&mut client, &req_prod.into_bytes());
    let mut rp = Reader::new(&resp_prod);
    assert_eq!(rp.read_i32().unwrap(), 301);
    rp.skip_tagged_fields().unwrap();
    assert_eq!(rp.read_compact_array_len().unwrap(), 2);
    assert_eq!(rp.read_compact_string().unwrap(), "alpha");
    assert_eq!(rp.read_compact_array_len().unwrap(), 1);
    assert_eq!(rp.read_i32().unwrap(), 1);
    assert_eq!(rp.read_i16().unwrap(), 0); // ERR_NONE
    assert_eq!(rp.read_i64().unwrap(), 0); // base_offset

    // 4. Fetch alpha partition 1 + unknown topic_id
    let mut req_fetch = Writer::new();
    write_req_header(&mut req_fetch, 1, 16, 401);
    req_fetch.write_i32(500); // max_wait_ms
    req_fetch.write_i32(1); // min_bytes
    req_fetch.write_i32(1024); // max_bytes
    req_fetch.write_u8(0); // isolation_level
    req_fetch.write_i32(0); // session_id
    req_fetch.write_i32(0); // session_epoch
    req_fetch.write_compact_array_len(2);
    // Topic 1: alpha
    req_fetch.write_bytes(&topic_a_id);
    req_fetch.write_compact_array_len(1);
    req_fetch.write_i32(1); // partition 1
    req_fetch.write_i32(0);
    req_fetch.write_i64(0);
    req_fetch.write_i32(0);
    req_fetch.write_i64(0);
    req_fetch.write_i32(1024);
    req_fetch.write_empty_tag_buffer();
    req_fetch.write_empty_tag_buffer();
    // Topic 2: unknown UUID
    req_fetch.write_bytes(&[0x99u8; 16]);
    req_fetch.write_compact_array_len(1);
    req_fetch.write_i32(0);
    req_fetch.write_i32(0);
    req_fetch.write_i64(0);
    req_fetch.write_i32(0);
    req_fetch.write_i64(0);
    req_fetch.write_i32(1024);
    req_fetch.write_empty_tag_buffer();
    req_fetch.write_empty_tag_buffer();
    req_fetch.write_compact_array_len(0); // forgotten_topics
    req_fetch.write_compact_string(""); // rack_id
    req_fetch.write_empty_tag_buffer();

    let resp_fetch = send_frame(&mut client2, &req_fetch.into_bytes());
    let mut rf = Reader::new(&resp_fetch);
    assert_eq!(rf.read_i32().unwrap(), 401);
    rf.skip_tagged_fields().unwrap();
    assert_eq!(rf.read_i32().unwrap(), 0); // throttle
    assert_eq!(rf.read_i16().unwrap(), 0); // error_code
    assert_eq!(rf.read_i32().unwrap(), 0); // session_id
    assert_eq!(rf.read_compact_array_len().unwrap(), 2);

    // Topic 1: alpha partition 1 has our produced bytes
    assert_eq!(rf.read_uuid().unwrap(), topic_a_id);
    assert_eq!(rf.read_compact_array_len().unwrap(), 1);
    assert_eq!(rf.read_i32().unwrap(), 1);
    assert_eq!(rf.read_i16().unwrap(), 0);
    let _hwm = rf.read_i64().unwrap();
    let _lso = rf.read_i64().unwrap();
    let _start = rf.read_i64().unwrap();
    assert_eq!(rf.read_compact_array_len().unwrap(), 0);
    let _pref = rf.read_i32().unwrap();
    let fetched = rf.read_compact_bytes().unwrap().unwrap();
    assert_eq!(fetched, sample_records);
    rf.skip_tagged_fields().unwrap();
    rf.skip_tagged_fields().unwrap();

    // Topic 2: unknown UUID -> error_code 100
    assert_eq!(rf.read_uuid().unwrap(), [0x99u8; 16]);
    assert_eq!(rf.read_compact_array_len().unwrap(), 1);
    assert_eq!(rf.read_i32().unwrap(), 0);
    assert_eq!(rf.read_i16().unwrap(), 100);

    let _ = fs::remove_dir_all(log_dir);
}
