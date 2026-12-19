//! The bytes of the shared Cell log: an entry, a Cell's identity, and the footer
//! that closes a sealed segment.
//!
//! An entry is `[len u32][kind u8][cell_no u32][body][crc32 u32]`, big-endian,
//! where `len` counts kind, cell_no and body and the crc covers those same bytes.
//! A segment is preallocated with zeros, so a zero `len` is where the entries end.

/// `len` + kind + cell_no in front of the body.
pub const HEAD: usize = 9;
/// Every byte of an entry that is not its body.
pub const OVERHEAD: usize = HEAD + 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A `RecordFrame`, byte for byte as a per-Cell `.wal` held it.
    Record = 1,
    /// Binds `cell_no` to a Cell for the rest of the segment: `[lsn u64][key]`.
    Declare = 2,
    /// Records at or below `[seq i64]` are gone.
    Cut = 3,
    /// Records above `[seq i64]` written so far are gone.
    Rewind = 4,
    /// Every record of the Cell written so far is gone.
    Drop = 5,
    /// The Cell's records now belong to `[key]`, whose own are gone.
    Rename = 6,
    /// The sealed segment's groups (`encode_groups`).
    Footer = 7,
}

impl Kind {
    fn from_u8(byte: u8) -> Option<Kind> {
        Some(match byte {
            1 => Kind::Record,
            2 => Kind::Declare,
            3 => Kind::Cut,
            4 => Kind::Rewind,
            5 => Kind::Drop,
            6 => Kind::Rename,
            7 => Kind::Footer,
            _ => return None,
        })
    }
}

/// Append one entry to `out`.
pub fn encode(out: &mut Vec<u8>, kind: Kind, cell_no: u32, body: &[u8]) {
    let start = out.len();
    out.extend_from_slice(&((5 + body.len()) as u32).to_be_bytes());
    out.push(kind as u8);
    out.extend_from_slice(&cell_no.to_be_bytes());
    out.extend_from_slice(body);
    let crc = crc32fast::hash(&out[start + 4..]);
    out.extend_from_slice(&crc.to_be_bytes());
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decoded<'a> {
    Entry {
        kind: Kind,
        cell_no: u32,
        body: &'a [u8],
        size: usize,
    },
    /// No entry starts here: a zero length, or too few bytes for one.
    End,
    /// Something starts here and does not verify. `next` is where the entry its
    /// length claims would end, when that lies inside `buf`.
    Bad { next: Option<usize> },
}

/// The entry at `off` in `buf`.
pub fn decode(buf: &[u8], off: usize) -> Decoded<'_> {
    let Some(len) = read_u32(buf, off) else {
        return Decoded::End;
    };
    let len = len as usize;
    if len == 0 {
        return Decoded::End;
    }
    let end = off + 4 + len + 4;
    if len < 5 || end > buf.len() {
        return Decoded::Bad { next: None };
    }
    let covered = &buf[off + 4..off + 4 + len];
    let crc = read_u32(buf, off + 4 + len).unwrap_or(0);
    match Kind::from_u8(covered[0]) {
        Some(kind) if crc32fast::hash(covered) == crc => Decoded::Entry {
            kind,
            cell_no: read_u32(covered, 1).unwrap_or(0),
            body: &covered[5..],
            size: end - off,
        },
        _ => Decoded::Bad { next: Some(end) },
    }
}

pub fn read_u32(buf: &[u8], at: usize) -> Option<u32> {
    let bytes = buf.get(at..at + 4)?;
    Some(u32::from_be_bytes(bytes.try_into().ok()?))
}

pub fn read_u64(buf: &[u8], at: usize) -> Option<u64> {
    let bytes = buf.get(at..at + 8)?;
    Some(u64::from_be_bytes(bytes.try_into().ok()?))
}

/// The seq a `RecordFrame` starts with.
pub fn record_seq(frame: &[u8]) -> Option<i64> {
    read_u64(frame, 0).map(|seq| seq as i64)
}

/// The byte length of the `RecordFrame` at the front of `bytes`:
/// `[seq u64][len u32][len bytes][crc32 u32]`.
pub fn frame_size(bytes: &[u8]) -> Option<usize> {
    let size = 12 + read_u32(bytes, 8)? as usize + 4;
    (size <= bytes.len()).then_some(size)
}

/// A Cell's identity as the log stores it: `[u16 class][u16 tasklet][key]`,
/// each length-prefixed but the last.
pub fn encode_key(class: &[u8], tasklet: &[u8], key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + class.len() + tasklet.len() + key.len());
    for part in [class, tasklet] {
        out.extend_from_slice(&(part.len() as u16).to_be_bytes());
        out.extend_from_slice(part);
    }
    out.extend_from_slice(key);
    out
}

/// The three parts of an encoded identity.
pub fn decode_key(bytes: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let (class, rest) = take_part(bytes)?;
    let (tasklet, key) = take_part(rest)?;
    Some((class, tasklet, key))
}

fn take_part(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let len = u16::from_be_bytes(bytes.get(0..2)?.try_into().ok()?) as usize;
    Some((bytes.get(2..2 + len)?, bytes.get(2 + len..)?))
}

/// One Cell's entries in one segment, from its declare on, in log order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    pub lsn: u64,
    pub cell_no: u32,
    pub key: Vec<u8>,
    pub events: Vec<Event>,
}

/// Records of one Cell back to back in seq order, other Cells' entries between.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
    pub first_off: u64,
    pub end_off: u64,
    pub first_seq: i64,
    pub last_seq: i64,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Run(Run),
    Cut(i64),
    Rewind(i64),
    Drop,
    Rename(Vec<u8>),
}

impl Group {
    pub fn has_records(&self) -> bool {
        self.events.iter().any(|e| matches!(e, Event::Run(_)))
    }

    /// The keys whose older records this group's controls remove.
    pub fn controlled_keys(&self) -> Vec<&[u8]> {
        let mut keys = Vec::new();
        for event in &self.events {
            match event {
                Event::Run(_) => {}
                Event::Rename(to) => keys.extend([self.key.as_slice(), to.as_slice()]),
                _ => keys.push(self.key.as_slice()),
            }
        }
        keys
    }
}

pub fn encode_groups(groups: &[Group]) -> Vec<u8> {
    let mut out = Vec::new();
    put_u32(&mut out, groups.len() as u32);
    for group in groups {
        out.extend_from_slice(&group.lsn.to_be_bytes());
        put_u32(&mut out, group.cell_no);
        put_bytes(&mut out, &group.key);
        put_u32(&mut out, group.events.len() as u32);
        group
            .events
            .iter()
            .for_each(|event| encode_event(&mut out, event));
    }
    out
}

fn encode_event(out: &mut Vec<u8>, event: &Event) {
    match event {
        Event::Run(run) => {
            out.push(1);
            for n in [
                run.first_off,
                run.end_off,
                run.first_seq as u64,
                run.last_seq as u64,
            ] {
                out.extend_from_slice(&n.to_be_bytes());
            }
            out.extend_from_slice(&run.bytes.to_be_bytes());
        }
        Event::Cut(seq) => put_seq(out, 2, *seq),
        Event::Rewind(seq) => put_seq(out, 3, *seq),
        Event::Drop => out.push(4),
        Event::Rename(to) => {
            out.push(5);
            put_bytes(out, to);
        }
    }
}

fn put_u32(out: &mut Vec<u8>, n: u32) {
    out.extend_from_slice(&n.to_be_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

fn put_seq(out: &mut Vec<u8>, tag: u8, seq: i64) {
    out.push(tag);
    out.extend_from_slice(&seq.to_be_bytes());
}

/// The groups `encode_groups` wrote; `None` for bytes it did not write.
pub fn decode_groups(bytes: &[u8]) -> Option<Vec<Group>> {
    let mut at = Reader { bytes, at: 0 };
    let count = at.u32()?;
    let mut groups = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (lsn, cell_no, key) = (at.u64()?, at.u32()?, at.bytes()?);
        let events = (0..at.u32()?)
            .map(|_| at.event())
            .collect::<Option<Vec<_>>>()?;
        groups.push(Group {
            lsn,
            cell_no,
            key,
            events,
        });
    }
    (at.at == bytes.len()).then_some(groups)
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn u32(&mut self) -> Option<u32> {
        let n = read_u32(self.bytes, self.at)?;
        self.at += 4;
        Some(n)
    }

    fn u64(&mut self) -> Option<u64> {
        let n = read_u64(self.bytes, self.at)?;
        self.at += 8;
        Some(n)
    }

    fn bytes(&mut self) -> Option<Vec<u8>> {
        let len = self.u32()? as usize;
        let out = self.bytes.get(self.at..self.at + len)?.to_vec();
        self.at += len;
        Some(out)
    }

    fn event(&mut self) -> Option<Event> {
        let tag = *self.bytes.get(self.at)?;
        self.at += 1;
        Some(match tag {
            1 => Event::Run(Run {
                first_off: self.u64()?,
                end_off: self.u64()?,
                first_seq: self.u64()? as i64,
                last_seq: self.u64()? as i64,
                bytes: self.u64()?,
            }),
            2 => Event::Cut(self.u64()? as i64),
            3 => Event::Rewind(self.u64()? as i64),
            4 => Event::Drop,
            5 => Event::Rename(self.bytes()?),
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_round_trips() {
        let kinds = [
            Kind::Record,
            Kind::Declare,
            Kind::Cut,
            Kind::Rewind,
            Kind::Drop,
            Kind::Rename,
            Kind::Footer,
        ];
        let mut buf = Vec::new();
        for (n, kind) in kinds.iter().enumerate() {
            encode(&mut buf, *kind, n as u32, &vec![n as u8; n]);
        }
        let mut off = 0;
        for (n, kind) in kinds.iter().enumerate() {
            let Decoded::Entry {
                kind: got,
                cell_no,
                body,
                size,
            } = decode(&buf, off)
            else {
                panic!("entry {n} did not decode");
            };
            assert_eq!(
                (got, cell_no, body),
                (*kind, n as u32, &vec![n as u8; n][..])
            );
            off += size;
        }
        assert_eq!(decode(&buf, off), Decoded::End);
    }

    #[test]
    fn a_flipped_bit_is_bad_and_says_where_the_entry_ends() {
        let mut buf = Vec::new();
        encode(&mut buf, Kind::Record, 3, b"abc");
        buf[10] ^= 1;
        assert_eq!(
            decode(&buf, 0),
            Decoded::Bad {
                next: Some(buf.len())
            }
        );
        assert_eq!(
            decode(&buf[..buf.len() - 1], 0),
            Decoded::Bad { next: None }
        );
        assert_eq!(decode(&[0, 0, 0, 0, 9], 0), Decoded::End);
    }

    #[test]
    fn keys_and_groups_round_trip() {
        let key = encode_key(b"Relay", b"t1", b"k:1");
        assert_eq!(
            decode_key(&key),
            Some((&b"Relay"[..], &b"t1"[..], &b"k:1"[..]))
        );
        let run = Run {
            first_off: 1,
            end_off: 90,
            first_seq: 4,
            last_seq: 7,
            bytes: 60,
        };
        let groups = vec![Group {
            lsn: 9,
            cell_no: 2,
            key: key.clone(),
            events: vec![
                Event::Run(run),
                Event::Cut(5),
                Event::Rewind(-1),
                Event::Drop,
                Event::Rename(b"to".to_vec()),
            ],
        }];
        assert_eq!(decode_groups(&encode_groups(&groups)), Some(groups));
        assert_eq!(decode_groups(b"\0\0\0\x01"), None);
    }
}
