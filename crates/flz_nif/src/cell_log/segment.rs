//! One segment file of a stripe: what its entries say (`Meta`), how a file is
//! created, scanned after a crash, sealed and read back.
//!
//! A segment is `<stripe dir>/<lsn>.seg`, preallocated so appends never change
//! its size. Sealing writes the footer (its groups) after the last entry and a
//! trailer `[magic u32][footer offset u64][crc32 u32]` after that, then cuts the
//! file there, so a sealed segment is read from its footer alone.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use super::entry::{self, Decoded, Event, Group, Kind, Run};

const MAGIC: u32 = 0x464c_5a53;
const TRAILER: usize = 16;
// A scan reads the file this much at a time.
const SCAN_PIECE: usize = 4 << 20;
// The widest gap a run of one Cell's records spans: a read of the run reads
// the other Cells' entries in its gaps too, so a sparse Cell gets many short runs.
pub const RUN_GAP: u64 = 64 << 10;

/// What one segment's entries say, kept as they are appended or scanned.
#[derive(Default)]
pub struct Meta {
    pub lsn: u64,
    pub groups: Vec<Group>,
    /// Open groups: `cell_no` → index into `groups`, and key → `cell_no`.
    open: HashMap<u32, usize>,
    declared: HashMap<Vec<u8>, u32>,
    next_cell_no: u32,
    /// Where the next entry goes.
    pub cursor: u64,
    /// The end of the last entry a scan stepped over: no run reaches across it,
    /// since a reader walks entries from a run's start.
    barrier: u64,
}

/// A change `Meta::apply` made that the index follows.
pub enum Applied<'a> {
    None,
    Event { key: &'a [u8], event: &'a Event },
}

impl Meta {
    pub fn new(lsn: u64) -> Meta {
        Meta {
            lsn,
            next_cell_no: 1,
            ..Meta::default()
        }
    }

    /// The `cell_no` `key` is declared under here, if its group is open.
    pub fn cell_no(&self, key: &[u8]) -> Option<u32> {
        self.declared.get(key).copied()
    }

    /// The `cell_no` a new declare of `key` takes.
    pub fn next_cell_no(&self) -> u32 {
        self.next_cell_no
    }

    /// Close `key`'s open group: its next entry here needs a new declare.
    pub fn close(&mut self, key: &[u8]) {
        if let Some(cell_no) = self.declared.remove(key) {
            self.open.remove(&cell_no);
        }
    }

    /// Follow the entry of `size` bytes at `off`. `Err` for an entry whose
    /// `cell_no` no declare opened, or a body its kind cannot hold.
    pub fn apply(
        &mut self,
        kind: Kind,
        cell_no: u32,
        body: &[u8],
        off: u64,
        size: u64,
    ) -> Result<Applied<'_>, ()> {
        self.cursor = off + size;
        if kind == Kind::Declare {
            return self.declare(cell_no, body).map(|()| Applied::None);
        }
        let at = *self.open.get(&cell_no).ok_or(())?;
        let event = event_of(kind, body, off, size)?;
        if matches!(event, Event::Drop | Event::Rename(_)) {
            let key = self.groups[at].key.clone();
            self.close(&key);
            if let Event::Rename(to) = &event {
                self.close(to);
            }
        }
        let barrier = self.barrier;
        let group = &mut self.groups[at];
        match (&event, group.events.last_mut()) {
            (Event::Run(run), Some(Event::Run(open)))
                if run.first_seq > open.last_seq
                    && open.end_off >= barrier
                    && run.first_off - open.end_off <= RUN_GAP =>
            {
                open.end_off = run.end_off;
                open.last_seq = run.last_seq;
                open.bytes += run.bytes;
            }
            _ => group.events.push(event),
        }
        let group = &self.groups[at];
        Ok(Applied::Event {
            key: &group.key,
            event: group.events.last().ok_or(())?,
        })
    }

    fn declare(&mut self, cell_no: u32, body: &[u8]) -> Result<(), ()> {
        let lsn = entry::read_u64(body, 0).ok_or(())?;
        let key = body[8..].to_vec();
        self.close(&key);
        self.declared.insert(key.clone(), cell_no);
        self.open.insert(cell_no, self.groups.len());
        self.next_cell_no = self.next_cell_no.max(cell_no + 1);
        self.groups.push(Group {
            lsn,
            cell_no,
            key,
            events: Vec::new(),
        });
        Ok(())
    }
}

fn event_of(kind: Kind, body: &[u8], off: u64, size: u64) -> Result<Event, ()> {
    let seq = || entry::read_u64(body, 0).map(|n| n as i64).ok_or(());
    Ok(match kind {
        Kind::Record => {
            let seq = entry::record_seq(body).ok_or(())?;
            Event::Run(Run {
                first_off: off,
                end_off: off + size,
                first_seq: seq,
                last_seq: seq,
                bytes: size,
            })
        }
        Kind::Cut => Event::Cut(seq()?),
        Kind::Rewind => Event::Rewind(seq()?),
        Kind::Drop => Event::Drop,
        Kind::Rename => Event::Rename(body.to_vec()),
        Kind::Declare | Kind::Footer => return Err(()),
    })
}

pub fn path(dir: &Path, lsn: u64) -> PathBuf {
    dir.join(format!("{lsn:020}.seg"))
}

pub fn lsn_of(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    name.strip_suffix(".seg")?.parse().ok()
}

/// A new segment preallocated to `bytes`, its directory entry synced.
pub fn create(dir: &Path, lsn: u64, bytes: u64) -> io::Result<File> {
    let path = path(dir, lsn);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    if let Err(e) = preallocate(&file, bytes) {
        let _ = std::fs::remove_file(&path);
        return Err(e);
    }
    File::open(dir)?.sync_all()?;
    Ok(file)
}

/// Linux allocates the blocks now, so a full disk refuses the segment rather
/// than a later append.
#[cfg(target_os = "linux")]
fn preallocate(file: &File, bytes: u64) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    // SAFETY: a plain syscall on a descriptor the caller owns.
    match unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, bytes as libc::off_t) } {
        0 => Ok(()),
        rc => Err(io::Error::from_raw_os_error(rc)),
    }
}

/// Other systems have no posix_fallocate in libc; a sized file still reads as
/// zeros and keeps its size as appends land.
#[cfg(not(target_os = "linux"))]
fn preallocate(file: &File, bytes: u64) -> io::Result<()> {
    file.set_len(bytes)
}

/// Write `meta`'s footer and the trailer at its cursor, cut the file there and
/// sync it.
pub fn seal(file: &File, meta: &Meta) -> io::Result<()> {
    let mut out = Vec::new();
    entry::encode(
        &mut out,
        Kind::Footer,
        0,
        &entry::encode_groups(&meta.groups),
    );
    out.extend_from_slice(&MAGIC.to_be_bytes());
    out.extend_from_slice(&meta.cursor.to_be_bytes());
    let crc = crc32fast::hash(&out[out.len() - 12..]);
    out.extend_from_slice(&crc.to_be_bytes());
    file.write_all_at(&out, meta.cursor)?;
    file.set_len(meta.cursor + out.len() as u64)?;
    file.sync_data()
}

/// A sealed segment's groups, from its footer; `None` when it has no valid trailer.
pub fn footer(file: &File) -> io::Result<Option<Vec<Group>>> {
    let size = file.metadata()?.len() as usize;
    if size < TRAILER {
        return Ok(None);
    }
    let mut trailer = [0u8; TRAILER];
    file.read_exact_at(&mut trailer, (size - TRAILER) as u64)?;
    let valid = entry::read_u32(&trailer, 0) == Some(MAGIC)
        && entry::read_u32(&trailer, 12) == Some(crc32fast::hash(&trailer[..12]));
    let Some(at) = entry::read_u64(&trailer, 4).filter(|_| valid) else {
        return Ok(None);
    };
    let mut bytes = vec![0u8; (size - TRAILER).saturating_sub(at as usize)];
    file.read_exact_at(&mut bytes, at)?;
    Ok(match entry::decode(&bytes, 0) {
        Decoded::Entry {
            kind: Kind::Footer,
            body,
            ..
        } => entry::decode_groups(body),
        _ => None,
    })
}

/// How a scan of an unsealed segment ended.
pub struct Scanned {
    pub meta: Meta,
    /// Bytes after the last entry that were not zeros: a torn tail.
    pub torn: bool,
    /// Entries that failed their crc with entries behind them, left in place:
    /// `(offset, cell_no, claimed seq)`.
    pub refused: Vec<(u64, u32, i64)>,
}

/// Walk an unsealed segment's entries. A zero length, or a failure after which
/// no entry starts, ends it; a failure with an entry behind it is refused and
/// stepped over, never cut.
pub fn scan(file: &File, lsn: u64) -> io::Result<Scanned> {
    let bytes = read_written(file)?;
    let mut scanned = Scanned {
        meta: Meta::new(lsn),
        torn: false,
        refused: Vec::new(),
    };
    let mut off = 0usize;
    loop {
        match entry::decode(&bytes, off) {
            Decoded::Entry {
                kind: Kind::Footer, ..
            }
            | Decoded::End => break,
            Decoded::Entry {
                kind,
                cell_no,
                body,
                size,
            } => {
                if scanned
                    .meta
                    .apply(kind, cell_no, body, off as u64, size as u64)
                    .is_err()
                {
                    scanned.refused.push((off as u64, cell_no, -1));
                }
                off += size;
            }
            Decoded::Bad { next: Some(next) }
                if matches!(entry::decode(&bytes, next), Decoded::Entry { .. }) =>
            {
                let seq = entry::read_u64(&bytes, off + entry::HEAD).map_or(-1, |s| s as i64);
                let cell_no = entry::read_u32(&bytes, off + 5).unwrap_or(0);
                scanned.refused.push((off as u64, cell_no, seq));
                scanned.meta.cursor = next as u64;
                scanned.meta.barrier = next as u64;
                off = next;
            }
            Decoded::Bad { .. } => {
                scanned.torn = true;
                break;
            }
        }
    }
    Ok(scanned)
}

// The file as far as the scan needs: up to the first zero length, or past the
// first entry that does not verify far enough to see whether one follows it.
fn read_written(file: &File) -> io::Result<Vec<u8>> {
    let size = file.metadata()?.len() as usize;
    let mut bytes = Vec::new();
    let mut walked = 0;
    loop {
        while let Decoded::Entry { size, .. } = entry::decode(&bytes, walked) {
            walked += size;
        }
        let need = match entry::read_u32(&bytes, walked).map(|len| walked + 8 + len as usize) {
            Some(end) if end == walked + 8 => return Ok(bytes),
            Some(end) if end <= bytes.len() => end + SCAN_PIECE,
            Some(end) => end,
            None => walked + 4,
        };
        if bytes.len() >= need.min(size) {
            return Ok(bytes);
        }
        let start = bytes.len();
        bytes.resize(need.max(start + SCAN_PIECE).min(size), 0);
        file.read_exact_at(&mut bytes[start..], start as u64)?;
    }
}

/// Call `each(cell_no, body)` for every record entry in `bytes`, entries laid
/// back to back from its start to its end: `Err(offset)` names the first that
/// does not verify.
pub fn records(bytes: &[u8], mut each: impl FnMut(u32, &[u8])) -> Result<(), usize> {
    let mut off = 0;
    loop {
        match entry::decode(bytes, off) {
            Decoded::Entry {
                kind,
                cell_no,
                body,
                size,
            } => {
                if kind == Kind::Record {
                    each(cell_no, body);
                }
                off += size;
            }
            _ if off == bytes.len() => return Ok(()),
            _ => return Err(off),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declare(out: &mut Vec<u8>, cell_no: u32, lsn: u64, key: &[u8]) {
        let mut body = lsn.to_be_bytes().to_vec();
        body.extend_from_slice(key);
        entry::encode(out, Kind::Declare, cell_no, &body);
    }

    fn record(out: &mut Vec<u8>, cell_no: u32, seq: u64) {
        let mut frame = seq.to_be_bytes().to_vec();
        frame.extend_from_slice(&[0, 0, 0, 1, 7, 0, 0, 0, 0]);
        entry::encode(out, Kind::Record, cell_no, &frame);
    }

    fn segment(bytes: &[u8]) -> (tempfile::TempDir, File) {
        let dir = tempfile::tempdir().unwrap();
        let file = create(dir.path(), 1, 4096).unwrap();
        file.write_all_at(bytes, 0).unwrap();
        (dir, file)
    }

    fn three_records() -> (Vec<u8>, Vec<usize>) {
        let mut out = Vec::new();
        declare(&mut out, 1, 5, b"k");
        let mut starts = Vec::new();
        for seq in 1..=3 {
            starts.push(out.len());
            record(&mut out, 1, seq);
        }
        (out, starts)
    }

    fn run_seqs(meta: &Meta) -> Vec<(i64, i64)> {
        meta.groups[0]
            .events
            .iter()
            .map(|e| match e {
                Event::Run(run) => (run.first_seq, run.last_seq),
                other => panic!("not a run: {other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_clean_segment_scans_to_its_last_entry() {
        let (bytes, _) = three_records();
        let (_dir, file) = segment(&bytes);
        let scanned = scan(&file, 1).unwrap();
        assert!(!scanned.torn && scanned.refused.is_empty());
        assert_eq!(scanned.meta.cursor, bytes.len() as u64);
        assert_eq!(run_seqs(&scanned.meta), vec![(1, 3)]);
    }

    #[test]
    fn a_torn_last_entry_ends_the_segment_before_it() {
        let (mut bytes, starts) = three_records();
        bytes.truncate(bytes.len() - 3);
        let (_dir, file) = segment(&bytes);
        let scanned = scan(&file, 1).unwrap();
        assert!(scanned.torn);
        assert_eq!(scanned.meta.cursor, starts[2] as u64);
        assert_eq!(run_seqs(&scanned.meta), vec![(1, 2)]);
    }

    #[test]
    fn a_bad_crc_with_an_entry_behind_it_is_refused_not_cut() {
        let (mut bytes, starts) = three_records();
        bytes[starts[1] + 20] ^= 1;
        let (_dir, file) = segment(&bytes);
        let scanned = scan(&file, 1).unwrap();
        assert!(!scanned.torn);
        assert_eq!(scanned.refused, vec![(starts[1] as u64, 1, 2)]);
        assert_eq!(scanned.meta.cursor, bytes.len() as u64);
        assert_eq!(run_seqs(&scanned.meta), vec![(1, 1), (3, 3)]);
    }

    #[test]
    fn a_trailing_bad_crc_is_a_torn_tail() {
        let (mut bytes, starts) = three_records();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        let (_dir, file) = segment(&bytes);
        let scanned = scan(&file, 1).unwrap();
        assert!(scanned.torn);
        assert_eq!(scanned.meta.cursor, starts[2] as u64);
    }

    #[test]
    fn a_sealed_segment_reads_back_from_its_footer() {
        let (bytes, _) = three_records();
        let (_dir, file) = segment(&bytes);
        assert!(footer(&file).unwrap().is_none());
        let scanned = scan(&file, 1).unwrap();
        seal(&file, &scanned.meta).unwrap();
        assert_eq!(footer(&file).unwrap(), Some(scanned.meta.groups.clone()));
        assert_eq!(scan(&file, 1).unwrap().meta.groups, scanned.meta.groups);
    }

    #[test]
    fn a_control_closes_the_run_and_a_drop_closes_the_group() {
        let mut meta = Meta::new(1);
        let mut body = 9u64.to_be_bytes().to_vec();
        body.extend_from_slice(b"k");
        assert!(meta.apply(Kind::Declare, 1, &body, 0, 10).is_ok());
        let frame = |seq: u64| [seq.to_be_bytes().to_vec(), vec![0; 8]].concat();
        for (seq, off) in [(1, 10), (2, 20)] {
            assert!(meta.apply(Kind::Record, 1, &frame(seq), off, 10).is_ok());
        }
        assert!(meta
            .apply(Kind::Rewind, 1, &1u64.to_be_bytes(), 30, 10)
            .is_ok());
        assert!(meta.apply(Kind::Record, 1, &frame(2), 40, 10).is_ok());
        assert!(meta.apply(Kind::Drop, 1, &[], 50, 10).is_ok());
        assert!(meta.apply(Kind::Record, 1, &frame(3), 60, 10).is_err());
        assert_eq!(meta.cell_no(b"k"), None);
        assert_eq!(meta.groups[0].events.len(), 4);
    }
}
