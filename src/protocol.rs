use std::io;

/// Cursor-based big-endian binary reader for Kafka wire protocol.
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub fn position(&self) -> usize {
        self.pos
    }

    pub fn skip(&mut self, n: usize) -> io::Result<()> {
        if self.remaining() < n {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "skip past EOF"));
        }
        self.pos += n;
        Ok(())
    }

    pub fn read_bytes(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.remaining() < n {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read_bytes past EOF",
            ));
        }
        let slice = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    pub fn read_u8(&mut self) -> io::Result<u8> {
        Ok(self.read_bytes(1)?[0])
    }

    pub fn read_i8(&mut self) -> io::Result<i8> {
        Ok(self.read_u8()? as i8)
    }

    pub fn read_i16(&mut self) -> io::Result<i16> {
        let b = self.read_bytes(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    pub fn read_i32(&mut self) -> io::Result<i32> {
        let b = self.read_bytes(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_u32(&mut self) -> io::Result<u32> {
        let b = self.read_bytes(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_i64(&mut self) -> io::Result<i64> {
        let b = self.read_bytes(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn read_uuid(&mut self) -> io::Result<[u8; 16]> {
        let b = self.read_bytes(16)?;
        let mut uuid = [0u8; 16];
        uuid.copy_from_slice(b);
        Ok(uuid)
    }

    /// Reads an unsigned LEB128 varint (used by Kafka compact arrays/strings & tag buffers).
    pub fn read_uvarint(&mut self) -> io::Result<u64> {
        let mut result: u64 = 0;
        let mut shift = 0u32;
        loop {
            let byte = self.read_u8()?;
            result |= ((byte & 0x7F) as u64) << shift;
            if (byte & 0x80) == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift >= 64 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "uvarint overflow",
                ));
            }
        }
    }

    /// Reads a zigzag-encoded signed varint (used inside Kafka RecordBatch v2 records).
    pub fn read_varint(&mut self) -> io::Result<i64> {
        let u = self.read_uvarint()?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }

    /// Reads a Kafka NULLABLE_STRING (i16 length; -1 means null).
    pub fn read_nullable_string(&mut self) -> io::Result<Option<String>> {
        let len = self.read_i16()?;
        if len < 0 {
            return Ok(None);
        }
        let bytes = self.read_bytes(len as usize)?;
        String::from_utf8(bytes.to_vec())
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Reads a Kafka COMPACT_STRING (uvarint len + 1).
    pub fn read_compact_string(&mut self) -> io::Result<String> {
        let len = self.read_uvarint()? as usize;
        if len == 0 {
            return Ok(String::new());
        }
        let bytes = self.read_bytes(len - 1)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Reads a Kafka COMPACT_NULLABLE_STRING (0 = null, else len - 1 bytes).
    pub fn read_compact_nullable_string(&mut self) -> io::Result<Option<String>> {
        let len = self.read_uvarint()? as usize;
        if len == 0 {
            return Ok(None);
        }
        let bytes = self.read_bytes(len - 1)?;
        String::from_utf8(bytes.to_vec())
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Reads a Kafka COMPACT_BYTES / COMPACT_RECORDS (0 = null, else len - 1 bytes).
    pub fn read_compact_bytes(&mut self) -> io::Result<Option<Vec<u8>>> {
        let len = self.read_uvarint()? as usize;
        if len == 0 {
            return Ok(None);
        }
        let bytes = self.read_bytes(len - 1)?;
        Ok(Some(bytes.to_vec()))
    }

    /// Reads a Kafka COMPACT_ARRAY length (0 = null -> 0 items, else len - 1 items).
    pub fn read_compact_array_len(&mut self) -> io::Result<usize> {
        let len = self.read_uvarint()? as usize;
        Ok(len.saturating_sub(1))
    }

    /// Skips a Kafka TAG_BUFFER.
    pub fn skip_tagged_fields(&mut self) -> io::Result<()> {
        let count = self.read_uvarint()?;
        for _ in 0..count {
            let _tag = self.read_uvarint()?;
            let size = self.read_uvarint()? as usize;
            self.skip(size)?;
        }
        Ok(())
    }
}

/// Big-endian binary writer for Kafka wire protocol responses.
pub struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(256),
        }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    pub fn write_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub fn write_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_bytes(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn write_uvarint(&mut self, mut v: u64) {
        loop {
            let mut byte = (v & 0x7F) as u8;
            v >>= 7;
            if v != 0 {
                byte |= 0x80;
            }
            self.buf.push(byte);
            if v == 0 {
                break;
            }
        }
    }

    pub fn write_compact_string(&mut self, s: &str) {
        self.write_uvarint((s.len() + 1) as u64);
        self.write_bytes(s.as_bytes());
    }

    pub fn write_compact_nullable_string(&mut self, s: Option<&str>) {
        match s {
            None => self.write_u8(0),
            Some(s) => self.write_compact_string(s),
        }
    }

    pub fn write_compact_bytes(&mut self, bytes: &[u8]) {
        self.write_uvarint((bytes.len() + 1) as u64);
        self.write_bytes(bytes);
    }

    pub fn write_compact_array_len(&mut self, len: usize) {
        self.write_uvarint((len + 1) as u64);
    }

    pub fn write_empty_tag_buffer(&mut self) {
        self.write_u8(0);
    }
}

/// Kafka Request Header v2.
#[derive(Debug, Clone)]
pub struct RequestHeader {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

impl RequestHeader {
    pub fn parse(reader: &mut Reader<'_>) -> io::Result<Self> {
        let api_key = reader.read_i16()?;
        let api_version = reader.read_i16()?;
        let correlation_id = reader.read_i32()?;
        let client_id = if reader.remaining() >= 2 {
            reader.read_nullable_string()?
        } else {
            None
        };
        if reader.remaining() >= 1 {
            reader.skip_tagged_fields()?;
        }
        Ok(Self {
            api_key,
            api_version,
            correlation_id,
            client_id,
        })
    }
}
