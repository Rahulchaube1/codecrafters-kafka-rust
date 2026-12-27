use crate::protocol::Reader;
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub const DEFAULT_LOG_DIR: &str = "/tmp/kraft-combined-logs";

#[derive(Debug, Clone)]
pub struct PartitionMeta {
    pub partition_id: i32,
    pub topic_id: [u8; 16],
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub leader: i32,
    pub leader_epoch: i32,
}

#[derive(Debug, Clone)]
pub struct TopicMeta {
    pub name: String,
    pub topic_id: [u8; 16],
    pub partitions: Vec<PartitionMeta>,
}

#[derive(Debug, Default)]
pub struct ClusterMetadata {
    pub topics_by_name: HashMap<String, TopicMeta>,
    pub topic_name_by_id: HashMap<[u8; 16], String>,
}

/// Broker storage manager backed by the KRaft log directory.
pub struct LogStore {
    log_dir: PathBuf,
    write_lock: Mutex<()>,
}

impl LogStore {
    pub fn new(log_dir: PathBuf) -> Self {
        Self {
            log_dir,
            write_lock: Mutex::new(()),
        }
    }

    pub fn from_properties_file(path: Option<&str>) -> Self {
        let mut log_dir = PathBuf::from(DEFAULT_LOG_DIR);
        if let Some(p) = path {
            if let Ok(contents) = fs::read_to_string(p) {
                for line in contents.lines() {
                    let trimmed = line.trim();
                    if trimmed.starts_with('#') || trimmed.is_empty() {
                        continue;
                    }
                    if let Some((k, v)) = trimmed.split_once('=') {
                        if k.trim() == "log.dirs" {
                            if let Some(first) = v.trim().split(',').next() {
                                if !first.is_empty() {
                                    log_dir = PathBuf::from(first.trim());
                                }
                            }
                        }
                    }
                }
            }
        }
        Self::new(log_dir)
    }

    pub fn log_dir(&self) -> &Path {
        &self.log_dir
    }

    /// Loads cluster metadata from `__cluster_metadata-0/00000000000000000000.log`.
    pub fn load_metadata(&self) -> ClusterMetadata {
        let path = self
            .log_dir
            .join("__cluster_metadata-0")
            .join("00000000000000000000.log");
        let Ok(bytes) = fs::read(&path) else {
            return ClusterMetadata::default();
        };
        parse_cluster_metadata_log(&bytes)
    }

    /// Reads raw RecordBatch bytes from a topic-partition log file.
    pub fn read_partition_log(&self, topic_name: &str, partition: i32) -> Vec<u8> {
        let path = self
            .log_dir
            .join(format!("{}-{}", topic_name, partition))
            .join("00000000000000000000.log");
        fs::read(path).unwrap_or_default()
    }

    /// Appends raw RecordBatch bytes to a topic-partition log file.
    pub fn append_partition_log(
        &self,
        topic_name: &str,
        partition: i32,
        records: &[u8],
    ) -> io::Result<()> {
        let _guard = self.write_lock.lock().unwrap();
        let dir = self.log_dir.join(format!("{}-{}", topic_name, partition));
        fs::create_dir_all(&dir)?;
        let path = dir.join("00000000000000000000.log");
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(records)?;
        file.flush()
    }
}

/// Parses KRaft `__cluster_metadata-0` RecordBatch v2 log bytes into topics and partitions.
pub fn parse_cluster_metadata_log(data: &[u8]) -> ClusterMetadata {
    let mut meta = ClusterMetadata::default();
    let mut reader = Reader::new(data);
    let mut pending_partitions: Vec<PartitionMeta> = Vec::new();

    while reader.remaining() >= 12 {
        let Ok(_base_offset) = reader.read_i64() else {
            break;
        };
        let Ok(batch_length) = reader.read_i32() else {
            break;
        };
        if batch_length <= 0 || reader.remaining() < batch_length as usize {
            break;
        }
        let Ok(batch_bytes) = reader.read_bytes(batch_length as usize) else {
            break;
        };
        let mut br = Reader::new(batch_bytes);
        // RecordBatch v2 header after batch_length:
        // partition_leader_epoch(4) + magic(1) + crc(4) + attributes(2) +
        // last_offset_delta(4) + base_timestamp(8) + max_timestamp(8) +
        // producer_id(8) + producer_epoch(2) + base_sequence(4) = 45 bytes
        if br.skip(45).is_err() {
            continue;
        }
        let Ok(records_count) = br.read_i32() else {
            continue;
        };
        for _ in 0..records_count.max(0) {
            let Ok(record_len) = br.read_varint() else {
                break;
            };
            if record_len <= 0 || br.remaining() < record_len as usize {
                break;
            }
            let Ok(rec_bytes) = br.read_bytes(record_len as usize) else {
                break;
            };
            let mut rr = Reader::new(rec_bytes);
            if rr.read_i8().is_err() {
                continue;
            }
            if rr.read_varint().is_err() || rr.read_varint().is_err() {
                continue;
            }
            let Ok(key_len) = rr.read_varint() else {
                continue;
            };
            if key_len > 0 && rr.skip(key_len as usize).is_err() {
                continue;
            }
            let Ok(val_len) = rr.read_varint() else {
                continue;
            };
            if val_len <= 0 {
                continue;
            }
            let Ok(val_bytes) = rr.read_bytes(val_len as usize) else {
                continue;
            };
            parse_metadata_value(val_bytes, &mut meta, &mut pending_partitions);
        }
    }

    for part in pending_partitions {
        if let Some(topic_name) = meta.topic_name_by_id.get(&part.topic_id).cloned() {
            if let Some(topic) = meta.topics_by_name.get_mut(&topic_name) {
                topic.partitions.push(part);
            }
        }
    }

    for topic in meta.topics_by_name.values_mut() {
        topic.partitions.sort_by_key(|p| p.partition_id);
    }

    meta
}

fn parse_metadata_value(
    val_bytes: &[u8],
    meta: &mut ClusterMetadata,
    pending_partitions: &mut Vec<PartitionMeta>,
) {
    let mut vr = Reader::new(val_bytes);
    let Ok(_frame_version) = vr.read_u8() else {
        return;
    };
    let Ok(record_type) = vr.read_u8() else {
        return;
    };
    let Ok(_version) = vr.read_u8() else {
        return;
    };

    match record_type {
        // TopicRecord
        2 => {
            let Ok(name) = vr.read_compact_string() else {
                return;
            };
            let Ok(topic_id) = vr.read_uuid() else {
                return;
            };
            meta.topic_name_by_id.insert(topic_id, name.clone());
            meta.topics_by_name
                .entry(name.clone())
                .or_insert_with(|| TopicMeta {
                    name,
                    topic_id,
                    partitions: Vec::new(),
                });
        }
        // PartitionRecord
        3 => {
            let Ok(partition_id) = vr.read_i32() else {
                return;
            };
            let Ok(topic_id) = vr.read_uuid() else {
                return;
            };
            let Ok(replicas) = read_compact_i32_array(&mut vr) else {
                return;
            };
            let Ok(isr) = read_compact_i32_array(&mut vr) else {
                return;
            };
            let Ok(_removing) = read_compact_i32_array(&mut vr) else {
                return;
            };
            let Ok(_adding) = read_compact_i32_array(&mut vr) else {
                return;
            };
            let Ok(leader) = vr.read_i32() else {
                return;
            };
            let Ok(leader_epoch) = vr.read_i32() else {
                return;
            };
            pending_partitions.push(PartitionMeta {
                partition_id,
                topic_id,
                replicas,
                isr,
                leader,
                leader_epoch,
            });
        }
        _ => {}
    }
}

fn read_compact_i32_array(reader: &mut Reader<'_>) -> io::Result<Vec<i32>> {
    let len = reader.read_compact_array_len()?;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        out.push(reader.read_i32()?);
    }
    Ok(out)
}
