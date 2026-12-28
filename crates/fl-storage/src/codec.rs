//! Binary encoding of log entries.
//!
//! A frame on disk looks like this, with every integer little-endian:
//!
//! ```text
//! u32  payload length
//! u32  CRC-32C of the payload
//! payload:
//!   u64  term
//!   u64  index
//!   u8   command kind
//!   ...  command body
//! ```
//!
//! Command bodies:
//!
//! ```text
//! Noop         (empty)
//! Append       u32 topic id, u32 record count, then per record:
//!                u8 flags (bit 0 = has key), u64 timestamp,
//!                [u32 key length, key bytes] if has key,
//!                u32 value length, value bytes
//! CreateTopic  u16 name length, name bytes
//! Reconfigure  u32 voter count, then a u64 node id per voter
//! InitProducer u16 name length, name bytes
//! StampedAppend
//!              u32 producer id, u32 producer epoch, u64 sequence,
//!              then the body of an Append
//! ```
//!
//! An append is written as `StampedAppend` only when its batch carries a
//! producer stamp. An ordinary append is encoded exactly as it always was.
//!
//! `InitProducer` and `StampedAppend` were added after the first release.
//! A build from before then cannot decode them, so the log only ever
//! stores them in a segment that such a build refuses to open. See
//! [`needs_producer_format`] and the segment header version.

use std::fmt;

use fl_types::{
    Command, LogEntry, LogIndex, Membership, NodeId, ProducerEpoch, ProducerId, ProducerName,
    ProducerStamp, Record, RecordBatch, Sequence, Term, Timestamp, TopicId, TopicName,
};

use crate::crc::crc32c;
use crate::error::{Error, Result};

/// Bytes in a frame before the payload: the length and the checksum.
pub const FRAME_HEADER_LEN: usize = 8;

/// Largest payload a frame may carry.
pub const MAX_PAYLOAD_BYTES: usize = 8 << 20;

/// Smallest possible payload: term, index, and kind.
const MIN_PAYLOAD_BYTES: usize = 17;

const KIND_NOOP: u8 = 0;
const KIND_APPEND: u8 = 1;
const KIND_CREATE_TOPIC: u8 = 2;
const KIND_RECONFIGURE: u8 = 3;
const KIND_INIT_PRODUCER: u8 = 4;
const KIND_STAMPED_APPEND: u8 = 5;

const FLAG_HAS_KEY: u8 = 0x01;

/// Why a frame could not be decoded.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DecodeError(pub &'static str);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for DecodeError {}

/// True if `entry` uses an encoding that a build from before producers
/// existed cannot decode.
pub fn needs_producer_format(entry: &LogEntry) -> bool {
    match &entry.command {
        Command::InitProducer { .. } => true,
        Command::Append(batch) => batch.producer.is_some(),
        Command::Noop | Command::CreateTopic { .. } | Command::Reconfigure(_) => false,
    }
}

/// Appends one framed entry to `out` and returns the frame's total length.
///
/// On error `out` is left exactly as it was.
pub fn encode_frame(entry: &LogEntry, out: &mut Vec<u8>) -> Result<usize> {
    let start = out.len();
    out.extend_from_slice(&[0u8; FRAME_HEADER_LEN]);
    encode_payload(entry, out);

    let payload_start = start + FRAME_HEADER_LEN;
    let payload_len = out.len() - payload_start;
    if payload_len > MAX_PAYLOAD_BYTES {
        out.truncate(start);
        return Err(Error::EntryTooLarge {
            size: payload_len,
            max: MAX_PAYLOAD_BYTES,
        });
    }

    let crc = crc32c(&out[payload_start..]);
    out[start..start + 4].copy_from_slice(&(payload_len as u32).to_le_bytes());
    out[start + 4..payload_start].copy_from_slice(&crc.to_le_bytes());
    Ok(out.len() - start)
}

/// Decodes the frame at the start of `buf`.
///
/// Returns the entry and the number of bytes the frame occupied. Any failure,
/// including a buffer that ends partway through the frame, is an error.
pub fn decode_frame(buf: &[u8]) -> std::result::Result<(LogEntry, usize), DecodeError> {
    if buf.len() < FRAME_HEADER_LEN {
        return Err(DecodeError("incomplete frame header"));
    }
    let payload_len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    let crc = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);

    if !(MIN_PAYLOAD_BYTES..=MAX_PAYLOAD_BYTES).contains(&payload_len) {
        return Err(DecodeError("frame length out of range"));
    }
    let frame_len = FRAME_HEADER_LEN + payload_len;
    if buf.len() < frame_len {
        return Err(DecodeError("incomplete frame"));
    }
    let payload = &buf[FRAME_HEADER_LEN..frame_len];
    if crc32c(payload) != crc {
        return Err(DecodeError("checksum mismatch"));
    }
    Ok((decode_payload(payload)?, frame_len))
}

fn encode_payload(entry: &LogEntry, out: &mut Vec<u8>) {
    out.extend_from_slice(&entry.term().get().to_le_bytes());
    out.extend_from_slice(&entry.index().get().to_le_bytes());
    match &entry.command {
        Command::Noop => out.push(KIND_NOOP),
        Command::Append(batch) => {
            match batch.producer {
                None => out.push(KIND_APPEND),
                Some(stamp) => {
                    out.push(KIND_STAMPED_APPEND);
                    out.extend_from_slice(&stamp.producer.get().to_le_bytes());
                    out.extend_from_slice(&stamp.epoch.get().to_le_bytes());
                    out.extend_from_slice(&stamp.sequence.get().to_le_bytes());
                }
            }
            encode_batch(batch, out);
        }
        Command::CreateTopic { name } => {
            out.push(KIND_CREATE_TOPIC);
            // TopicName caps the length at 255, so it always fits in a u16.
            out.extend_from_slice(&(name.as_str().len() as u16).to_le_bytes());
            out.extend_from_slice(name.as_str().as_bytes());
        }
        Command::Reconfigure(membership) => {
            out.push(KIND_RECONFIGURE);
            put_len(out, membership.len());
            for voter in membership.voters() {
                out.extend_from_slice(&voter.get().to_le_bytes());
            }
        }
        Command::InitProducer { name } => {
            out.push(KIND_INIT_PRODUCER);
            // ProducerName caps the length at 255, so it fits in a u16.
            out.extend_from_slice(&(name.as_str().len() as u16).to_le_bytes());
            out.extend_from_slice(name.as_str().as_bytes());
        }
    }
}

/// Writes the body shared by both kinds of append.
fn encode_batch(batch: &RecordBatch, out: &mut Vec<u8>) {
    out.extend_from_slice(&batch.topic.get().to_le_bytes());
    put_len(out, batch.records.len());
    for record in &batch.records {
        let flags = if record.key.is_some() {
            FLAG_HAS_KEY
        } else {
            0
        };
        out.push(flags);
        out.extend_from_slice(&record.timestamp.as_millis().to_le_bytes());
        if let Some(key) = &record.key {
            put_len(out, key.len());
            out.extend_from_slice(key);
        }
        put_len(out, record.value.len());
        out.extend_from_slice(&record.value);
    }
}

/// Writes a length as a u32. A length that does not fit is written as
/// `u32::MAX`, which makes the payload exceed the frame limit and fail in
/// `encode_frame` instead of wrapping silently.
fn put_len(out: &mut Vec<u8>, len: usize) {
    let len = u32::try_from(len).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_le_bytes());
}

fn decode_payload(payload: &[u8]) -> std::result::Result<LogEntry, DecodeError> {
    let mut r = Reader::new(payload);
    let term = Term::new(r.u64()?);
    let index = LogIndex::new(r.u64()?);
    let command = match r.u8()? {
        KIND_NOOP => Command::Noop,
        KIND_APPEND => Command::Append(decode_batch(&mut r)?),
        KIND_STAMPED_APPEND => {
            let stamp = ProducerStamp {
                producer: ProducerId::new(r.u32()?),
                epoch: ProducerEpoch::new(r.u32()?),
                sequence: Sequence::new(r.u64()?),
            };
            Command::Append(decode_batch(&mut r)?.with_producer(stamp))
        }
        KIND_CREATE_TOPIC => {
            let len = r.u16()? as usize;
            let raw = r.bytes(len)?;
            let name = std::str::from_utf8(raw)
                .ok()
                .and_then(|s| TopicName::new(s).ok())
                .ok_or(DecodeError("invalid topic name"))?;
            Command::CreateTopic { name }
        }
        KIND_RECONFIGURE => {
            let count = r.u32()? as usize;
            if count > r.remaining() / 8 {
                return Err(DecodeError("voter count exceeds payload"));
            }
            let mut voters = Vec::with_capacity(count);
            for _ in 0..count {
                voters.push(NodeId::new(r.u64()?));
            }
            let membership =
                Membership::new(voters).map_err(|_| DecodeError("empty membership"))?;
            Command::Reconfigure(membership)
        }
        KIND_INIT_PRODUCER => {
            let len = r.u16()? as usize;
            let raw = r.bytes(len)?;
            let name = std::str::from_utf8(raw)
                .ok()
                .and_then(|s| ProducerName::new(s).ok())
                .ok_or(DecodeError("invalid producer name"))?;
            Command::InitProducer { name }
        }
        _ => return Err(DecodeError("unknown command kind")),
    };
    if r.remaining() != 0 {
        return Err(DecodeError("trailing bytes after command"));
    }
    Ok(LogEntry::new(term, index, command))
}

/// Reads the body shared by both kinds of append.
fn decode_batch(r: &mut Reader<'_>) -> std::result::Result<RecordBatch, DecodeError> {
    let topic = TopicId::new(r.u32()?);
    let count = r.u32()? as usize;
    // Every record takes at least 13 bytes, so a count larger than the
    // remaining bytes allow is malformed. Checking here stops a bad count
    // from driving a huge allocation.
    if count > r.remaining() / 13 {
        return Err(DecodeError("record count exceeds payload"));
    }
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        let flags = r.u8()?;
        if flags & !FLAG_HAS_KEY != 0 {
            return Err(DecodeError("unknown record flags"));
        }
        let timestamp = Timestamp::from_millis(r.u64()?);
        let key = if flags & FLAG_HAS_KEY != 0 {
            let len = r.u32()? as usize;
            Some(r.bytes(len)?.to_vec())
        } else {
            None
        };
        let len = r.u32()? as usize;
        let value = r.bytes(len)?.to_vec();
        records.push(Record {
            key,
            value,
            timestamp,
        });
    }
    Ok(RecordBatch::new(topic, records))
}

/// A bounds-checked cursor over a payload.
struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Reader { buf }
    }

    fn remaining(&self) -> usize {
        self.buf.len()
    }

    fn bytes(&mut self, len: usize) -> std::result::Result<&'a [u8], DecodeError> {
        if self.buf.len() < len {
            return Err(DecodeError("payload ends early"));
        }
        let (head, tail) = self.buf.split_at(len);
        self.buf = tail;
        Ok(head)
    }

    fn u8(&mut self) -> std::result::Result<u8, DecodeError> {
        Ok(self.bytes(1)?[0])
    }

    fn u16(&mut self) -> std::result::Result<u16, DecodeError> {
        let b = self.bytes(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> std::result::Result<u32, DecodeError> {
        let b = self.bytes(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> std::result::Result<u64, DecodeError> {
        let b = self.bytes(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_entries() -> Vec<LogEntry> {
        let batch = RecordBatch::new(
            TopicId::new(7),
            vec![
                Record::new("px=99.5")
                    .with_key("UST10Y")
                    .with_timestamp(Timestamp::from_millis(1_700_000_000_000)),
                Record::new(""),
                Record::new(vec![0xAB; 300]).with_key(""),
            ],
        );
        let members = Membership::new([1, 2, 3].map(NodeId::new)).unwrap();
        let stamped = RecordBatch::new(
            TopicId::new(7),
            vec![Record::new("fill").with_key("BTC-USD"), Record::new("")],
        )
        .with_producer(stamp());
        vec![
            LogEntry::new(Term::new(1), LogIndex::new(1), Command::Noop),
            LogEntry::new(
                Term::new(1),
                LogIndex::new(2),
                Command::CreateTopic {
                    name: TopicName::new("ust.quotes").unwrap(),
                },
            ),
            LogEntry::new(Term::new(2), LogIndex::new(3), Command::Append(batch)),
            LogEntry::new(
                Term::new(u64::MAX),
                LogIndex::new(u64::MAX),
                Command::Reconfigure(members),
            ),
            LogEntry::new(
                Term::new(3),
                LogIndex::new(4),
                Command::InitProducer {
                    name: ProducerName::new("planck-audit").unwrap(),
                },
            ),
            LogEntry::new(Term::new(3), LogIndex::new(5), Command::Append(stamped)),
        ]
    }

    fn stamp() -> ProducerStamp {
        ProducerStamp {
            producer: ProducerId::new(2),
            epoch: ProducerEpoch::new(5),
            sequence: Sequence::new(41),
        }
    }

    /// The bytes an ordinary append had before producers existed, written
    /// out by hand. Existing logs hold exactly this.
    #[test]
    fn an_ordinary_append_keeps_its_original_bytes() {
        let batch = RecordBatch::new(TopicId::new(7), vec![Record::new("ab").with_key("k")]);
        let entry = LogEntry::new(Term::new(2), LogIndex::new(3), Command::Append(batch));
        let mut buf = Vec::new();
        encode_frame(&entry, &mut buf).unwrap();

        let mut payload = Vec::new();
        payload.extend_from_slice(&2u64.to_le_bytes()); // term
        payload.extend_from_slice(&3u64.to_le_bytes()); // index
        payload.push(1); // kind: append
        payload.extend_from_slice(&7u32.to_le_bytes()); // topic
        payload.extend_from_slice(&1u32.to_le_bytes()); // record count
        payload.push(1); // flags: has key
        payload.extend_from_slice(&0u64.to_le_bytes()); // timestamp
        payload.extend_from_slice(&1u32.to_le_bytes());
        payload.extend_from_slice(b"k");
        payload.extend_from_slice(&2u32.to_le_bytes());
        payload.extend_from_slice(b"ab");
        assert_eq!(&buf[FRAME_HEADER_LEN..], payload.as_slice());
        assert!(!needs_producer_format(&entry));
    }

    #[test]
    fn a_stamp_adds_sixteen_bytes_and_a_new_kind() {
        let plain = RecordBatch::new(TopicId::new(7), vec![Record::new("ab")]);
        let stamped = plain.clone().with_producer(stamp());
        let frame = |batch: RecordBatch| {
            let entry = LogEntry::new(Term::new(1), LogIndex::new(1), Command::Append(batch));
            let mut buf = Vec::new();
            encode_frame(&entry, &mut buf).unwrap();
            buf
        };
        let (plain, stamped) = (frame(plain), frame(stamped));
        assert_eq!(stamped.len(), plain.len() + 16);

        let kind_at = FRAME_HEADER_LEN + 16;
        assert_eq!(plain[kind_at], 1);
        assert_eq!(stamped[kind_at], 5);
        let body = &stamped[kind_at + 1..];
        assert_eq!(&body[0..4], &2u32.to_le_bytes());
        assert_eq!(&body[4..8], &5u32.to_le_bytes());
        assert_eq!(&body[8..16], &41u64.to_le_bytes());
        // After the stamp, the body is the ordinary append body.
        assert_eq!(&body[16..], &plain[kind_at + 1..]);
    }

    #[test]
    fn only_producer_entries_need_the_newer_format() {
        let needs: Vec<bool> = sample_entries().iter().map(needs_producer_format).collect();
        assert_eq!(needs, [false, false, false, false, true, true]);
    }

    #[test]
    fn a_bad_producer_name_is_rejected() {
        let entry = LogEntry::new(
            Term::new(1),
            LogIndex::new(1),
            Command::InitProducer {
                name: ProducerName::new("ok").unwrap(),
            },
        );
        let mut buf = Vec::new();
        encode_frame(&entry, &mut buf).unwrap();
        // Turn "ok" into "o k" in place and fix the checksum.
        let name_at = FRAME_HEADER_LEN + 17 + 2;
        buf[name_at + 1] = b' ';
        let crc = crc32c(&buf[FRAME_HEADER_LEN..]);
        buf[4..8].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_frame(&buf),
            Err(DecodeError("invalid producer name"))
        );
    }

    #[test]
    fn round_trips_every_command() {
        for entry in sample_entries() {
            let mut buf = Vec::new();
            let len = encode_frame(&entry, &mut buf).unwrap();
            assert_eq!(len, buf.len());
            let (decoded, used) = decode_frame(&buf).unwrap();
            assert_eq!(used, len);
            assert_eq!(decoded, entry);
        }
    }

    #[test]
    fn frames_decode_back_to_back() {
        let entries = sample_entries();
        let mut buf = Vec::new();
        for entry in &entries {
            encode_frame(entry, &mut buf).unwrap();
        }
        let mut pos = 0;
        for entry in &entries {
            let (decoded, used) = decode_frame(&buf[pos..]).unwrap();
            assert_eq!(&decoded, entry);
            pos += used;
        }
        assert_eq!(pos, buf.len());
    }

    #[test]
    fn noop_frame_has_the_documented_size() {
        let mut buf = Vec::new();
        let entry = LogEntry::new(Term::new(1), LogIndex::new(1), Command::Noop);
        assert_eq!(encode_frame(&entry, &mut buf).unwrap(), 8 + 17);
    }

    #[test]
    fn every_truncation_is_rejected() {
        let mut buf = Vec::new();
        encode_frame(&sample_entries()[2], &mut buf).unwrap();
        for cut in 0..buf.len() {
            assert!(decode_frame(&buf[..cut]).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn every_single_byte_flip_is_rejected() {
        let entry = &sample_entries()[1];
        let mut buf = Vec::new();
        encode_frame(entry, &mut buf).unwrap();
        for i in 0..buf.len() {
            let mut bad = buf.clone();
            bad[i] ^= 0x40;
            match decode_frame(&bad) {
                Err(_) => {}
                Ok((decoded, _)) => panic!("flip at {i} decoded as {decoded:?}"),
            }
        }
    }

    #[test]
    fn zeroed_bytes_are_not_a_frame() {
        assert_eq!(
            decode_frame(&[0u8; 64]),
            Err(DecodeError("frame length out of range"))
        );
    }

    #[test]
    fn oversized_entry_leaves_the_buffer_untouched() {
        let records = vec![Record::new(vec![0u8; 1 << 20]); 9];
        let entry = LogEntry::new(
            Term::new(1),
            LogIndex::new(1),
            Command::Append(RecordBatch::new(TopicId::new(1), records)),
        );
        let mut buf = vec![1, 2, 3];
        let err = encode_frame(&entry, &mut buf).unwrap_err();
        assert!(matches!(err, Error::EntryTooLarge { .. }));
        assert_eq!(buf, vec![1, 2, 3]);
    }
}
