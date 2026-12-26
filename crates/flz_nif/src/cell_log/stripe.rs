//! One stripe: an append buffer under a mutex and the thread that writes it.
//!
//! An append copies its entries into the buffer and returns the position after
//! them; nothing waits for the disk. A sync asks the thread to write what the
//! buffer holds, seal the segments that filled, sync, and answer how far the
//! stripe is durable. A write or sync that fails leaves the stripe refusing
//! every later append: what the failed sync held may or may not be on disk, and
//! only a restart's scan can say which.

use std::borrow::Cow;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

use rustler::env::SavedTerm;
use rustler::{LocalPid, OwnedEnv};

use super::entry::{self, Kind};
use super::index::{Index, Place};
use super::segment::{self, Applied, Meta};

/// A position in a stripe: the segment's LSN and a byte offset in it.
pub type Pos = (u64, u64);

/// What every stripe of one log shares.
pub struct Shared {
    lsn: AtomicU64,
    pub index: Index,
}

impl Shared {
    pub fn new(next_lsn: u64, index: Index) -> Shared {
        Shared {
            lsn: AtomicU64::new(next_lsn),
            index,
        }
    }

    pub fn next_lsn(&self) -> u64 {
        self.lsn.fetch_add(1, Ordering::Relaxed)
    }
}

/// What one append writes for its Cell.
pub enum Op<'a> {
    /// One or more `RecordFrame`s back to back.
    Records(&'a [u8]),
    Cut(i64),
    Rewind(i64),
    Drop,
    Rename(&'a [u8]),
}

/// Who a sync answers: an Elixir process, as `{tag, result}`, or a thread here.
pub enum Waiter {
    Pid {
        pid: LocalPid,
        env: OwnedEnv,
        tag: SavedTerm,
    },
    Local(Sender<Result<Pos, String>>),
}

struct Chunk {
    lsn: u64,
    off: u64,
    bytes: Vec<u8>,
}

struct Live {
    meta: Meta,
    file: Arc<File>,
}

#[derive(Default)]
struct Inner {
    current: Option<Live>,
    spare: Option<(u64, Arc<File>)>,
    sealing: Vec<Live>,
    pending: Vec<Arc<Chunk>>,
    writing: Vec<Arc<Chunk>>,
    waiters: Vec<Waiter>,
    dead: Option<String>,
    stop: bool,
}

pub struct Stripe {
    pub id: u32,
    /// Whether appends land here; a stripe past the configured count is only read.
    appendable: bool,
    pub dir: PathBuf,
    seg_bytes: u64,
    shared: Arc<Shared>,
    inner: Mutex<Inner>,
    wake: Condvar,
    thread: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

// A panic while the buffer was held may have left it and the index apart: the
// stripe refuses from then on, as after a disk error.
fn lock_inner(mutex: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    mutex.lock().unwrap_or_else(|poisoned| {
        let mut inner = poisoned.into_inner();
        inner.dead.get_or_insert_with(|| "panicked".to_string());
        inner
    })
}

/// An I/O error as the refusal Elixir reads: the errno's name where it has one.
pub fn reason(error: &io::Error) -> String {
    let name = match error.raw_os_error() {
        Some(libc::ENOSPC) => "enospc",
        Some(libc::EIO) => "eio",
        Some(libc::EDQUOT) => "edquot",
        Some(libc::EROFS) => "erofs",
        Some(libc::EACCES) => "eacces",
        Some(libc::ENOENT) => "enoent",
        _ => return error.to_string(),
    };
    name.to_string()
}

impl Stripe {
    pub fn start(
        id: u32,
        appendable: bool,
        dir: PathBuf,
        seg_bytes: u64,
        shared: Arc<Shared>,
    ) -> Arc<Stripe> {
        let stripe = Arc::new(Stripe {
            id,
            appendable,
            dir,
            seg_bytes,
            shared,
            inner: Mutex::new(Inner::default()),
            wake: Condvar::new(),
            thread: Mutex::new(None),
        });
        let runner = Arc::clone(&stripe);
        let handle = std::thread::Builder::new()
            .name(format!("flz-cell-log-{id}"))
            .spawn(move || runner.run())
            .expect("a stripe thread starts");
        *lock(&stripe.thread) = Some(handle);
        stripe
    }

    /// Append `op` for `key`; the position after it.
    pub fn append(&self, key: &[u8], op: Op) -> Result<Pos, String> {
        self.append_locked(&mut lock_inner(&self.inner), key, op)
    }

    /// Append the records `source` reads, read while no other append to this
    /// stripe can run: a copy of a Cell's records then lands where no entry of
    /// that Cell written meanwhile can come between the read and the copy.
    pub fn append_from(
        &self,
        key: &[u8],
        source: impl FnOnce() -> io::Result<Vec<u8>>,
    ) -> Result<Option<Pos>, String> {
        let mut inner = lock_inner(&self.inner);
        let bytes = source().map_err(|e| reason(&e))?;
        if bytes.is_empty() {
            return Ok(None);
        }
        self.append_locked(&mut inner, key, Op::Records(&bytes))
            .map(Some)
    }

    fn append_locked(&self, inner: &mut Inner, key: &[u8], op: Op) -> Result<Pos, String> {
        let entries = entries_of(&op)?;
        let need = (key.len() + 8 + entry::OVERHEAD) as u64
            + entries
                .iter()
                .map(|(_, b)| (b.len() + entry::OVERHEAD) as u64)
                .sum::<u64>();
        if let Some(refusal) = inner
            .dead
            .clone()
            .or(inner.stop.then(|| "closed".to_string()))
        {
            return Err(refusal);
        }
        self.make_room(inner, need)?;
        let live = inner.current.as_mut().expect("make_room opened a segment");
        if matches!(op, Op::Drop | Op::Rename(_)) {
            live.meta.close(key);
        }
        let start = live.meta.cursor;
        let mut buf = Vec::with_capacity(need as usize);
        let cell_no = match live.meta.cell_no(key) {
            Some(cell_no) => cell_no,
            None => {
                let cell_no = live.meta.next_cell_no();
                let body = [&self.shared.next_lsn().to_be_bytes()[..], key].concat();
                self.write_entry(
                    &mut live.meta,
                    &mut buf,
                    start,
                    (Kind::Declare, &body),
                    cell_no,
                );
                cell_no
            }
        };
        for (kind, body) in &entries {
            self.write_entry(&mut live.meta, &mut buf, start, (*kind, body), cell_no);
        }
        let pos = (live.meta.lsn, live.meta.cursor);
        queue_chunk(&mut inner.pending, pos.0, start, buf);
        Ok(pos)
    }

    fn write_entry(
        &self,
        meta: &mut Meta,
        buf: &mut Vec<u8>,
        start: u64,
        kind_body: (Kind, &[u8]),
        cell_no: u32,
    ) {
        let (kind, body) = kind_body;
        let off = start + buf.len() as u64;
        entry::encode(buf, kind, cell_no, body);
        let size = start + buf.len() as u64 - off;
        let place = Place {
            stripe: self.id,
            lsn: meta.lsn,
            cell_no,
        };
        if let Ok(Applied::Event { key, event }) = meta.apply(kind, cell_no, body, off, size) {
            self.shared.index.apply(key, place, event);
        }
    }

    // The current segment, or a new one when `need` does not fit: the spare the
    // thread made, else one made here. A segment that cannot be made refuses the
    // append and nothing else.
    fn make_room(&self, inner: &mut Inner, need: u64) -> Result<(), String> {
        let fits = |live: &Live| live.meta.cursor == 0 || live.meta.cursor + need <= self.seg_bytes;
        if inner.current.as_ref().is_some_and(fits) {
            return Ok(());
        }
        let (lsn, file) = match inner.spare.take() {
            Some(spare) => spare,
            None => {
                let lsn = self.shared.next_lsn();
                let file =
                    segment::create(&self.dir, lsn, self.seg_bytes).map_err(|e| reason(&e))?;
                (lsn, Arc::new(file))
            }
        };
        let live = Live {
            meta: Meta::new(lsn),
            file,
        };
        if let Some(full) = inner.current.replace(live) {
            inner.sealing.push(full);
            self.wake.notify_one();
        }
        Ok(())
    }

    /// Close `key`'s open group here, so its next entry declares afresh.
    pub fn close_key(&self, key: &[u8]) {
        if let Some(live) = lock_inner(&self.inner).current.as_mut() {
            live.meta.close(key);
        }
    }

    /// Ask for everything appended so far to be durable; `Err` at once when the
    /// stripe refuses.
    pub fn sync(&self, waiter: Waiter) -> Result<(), String> {
        let mut inner = lock_inner(&self.inner);
        if let Some(refusal) = inner.dead.clone() {
            return Err(refusal);
        }
        inner.waiters.push(waiter);
        self.wake.notify_one();
        Ok(())
    }

    /// Wait for a sync of everything appended so far.
    pub fn sync_wait(&self) -> Result<Pos, String> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.sync(Waiter::Local(tx))?;
        rx.recv().map_err(|_| "closed".to_string())?
    }

    /// The bytes `[from, to)` of segment `lsn`: the file, with what is
    /// appended and not yet written laid over it.
    pub fn read(&self, lsn: u64, from: u64, to: u64) -> io::Result<Vec<u8>> {
        let overlay: Vec<Arc<Chunk>> = {
            let inner = lock_inner(&self.inner);
            let held = inner.writing.iter().chain(&inner.pending);
            held.filter(|c| c.lsn == lsn && c.off < to && c.off + c.bytes.len() as u64 > from)
                .cloned()
                .collect()
        };
        let mut out = vec![0u8; (to - from) as usize];
        let file = File::open(segment::path(&self.dir, lsn))?;
        let mut at = 0;
        while at < out.len() {
            match file.read_at(&mut out[at..], from + at as u64)? {
                0 => break,
                n => at += n,
            }
        }
        for chunk in overlay {
            let start = chunk.off.max(from);
            let end = (chunk.off + chunk.bytes.len() as u64).min(to);
            let src = &chunk.bytes[(start - chunk.off) as usize..(end - chunk.off) as usize];
            out[(start - from) as usize..(end - from) as usize].copy_from_slice(src);
        }
        Ok(out)
    }

    /// LSNs of segments this stripe still writes to or seals.
    pub fn live_lsns(&self) -> Vec<u64> {
        let inner = lock_inner(&self.inner);
        let spare = inner.spare.as_ref().map(|(lsn, _)| *lsn);
        let live = inner
            .current
            .iter()
            .chain(&inner.sealing)
            .map(|l| l.meta.lsn);
        live.chain(spare).collect()
    }

    /// The groups of the segment this stripe appends to.
    pub fn current_groups(&self) -> Vec<entry::Group> {
        lock_inner(&self.inner)
            .current
            .as_ref()
            .map(|l| l.meta.groups.clone())
            .unwrap_or_default()
    }

    /// Write and seal everything, then end the thread.
    pub fn stop(&self) {
        lock_inner(&self.inner).stop = true;
        self.wake.notify_one();
        if let Some(handle) = lock(&self.thread).take() {
            let _ = handle.join();
        }
    }

    fn run(&self) {
        self.make_spare(self.appendable);
        loop {
            let mut inner = lock_inner(&self.inner);
            while !inner.stop && inner.waiters.is_empty() && inner.sealing.is_empty() {
                inner = self.wake.wait(inner).unwrap_or_else(|p| p.into_inner());
            }
            let stopping = inner.stop;
            let upto = inner
                .current
                .as_ref()
                .map_or((0, 0), |l| (l.meta.lsn, l.meta.cursor));
            if stopping {
                let current = inner.current.take();
                inner.sealing.extend(current);
            }
            let chunks = std::mem::take(&mut inner.pending);
            inner.writing = chunks.clone();
            let sealing = std::mem::take(&mut inner.sealing);
            let waiters = std::mem::take(&mut inner.waiters);
            let current = inner
                .current
                .as_ref()
                .map(|l| (l.meta.lsn, Arc::clone(&l.file)));
            let spare = if stopping { inner.spare.take() } else { None };
            drop(inner);

            let result = write(&chunks, &sealing, current.as_ref());
            let answer = result.map(|()| upto).map_err(|e| reason(&e));
            let mut inner = lock_inner(&self.inner);
            inner.writing.clear();
            if let Err(refusal) = &answer {
                inner.dead.get_or_insert_with(|| refusal.clone());
            }
            let dead = inner.dead.is_some();
            drop(inner);
            waiters.into_iter().for_each(|w| answer_waiter(w, &answer));
            if let Some((lsn, _)) = spare {
                let _ = std::fs::remove_file(segment::path(&self.dir, lsn));
            }
            if stopping {
                return;
            }
            if !dead {
                self.make_spare(upto.1 > self.seg_bytes / 2);
            }
        }
    }

    // Preallocate the next segment off the append path: at start, and once the
    // current one is half full. A failure leaves the append to try. A spare an
    // append overtook is dropped: a stripe uses its segments in LSN order.
    fn make_spare(&self, wanted: bool) {
        if !wanted || lock_inner(&self.inner).spare.is_some() {
            return;
        }
        let lsn = self.shared.next_lsn();
        if let Ok(file) = segment::create(&self.dir, lsn, self.seg_bytes) {
            let mut inner = lock_inner(&self.inner);
            let overtaken = inner.current.as_ref().is_some_and(|l| l.meta.lsn > lsn);
            if inner.spare.is_none() && !overtaken {
                inner.spare = Some((lsn, Arc::new(file)));
            } else {
                drop(inner);
                let _ = std::fs::remove_file(segment::path(&self.dir, lsn));
            }
        }
    }
}

// The entries one append writes, each a kind and its body.
type Entries<'a> = Vec<(Kind, Cow<'a, [u8]>)>;

fn entries_of<'a>(op: &Op<'a>) -> Result<Entries<'a>, String> {
    let seq = |seq: &i64| Cow::Owned(seq.to_be_bytes().to_vec());
    let (kind, body) = match op {
        Op::Records(bytes) => return split_frames(bytes),
        Op::Cut(at) => (Kind::Cut, seq(at)),
        Op::Rewind(at) => (Kind::Rewind, seq(at)),
        Op::Drop => (Kind::Drop, Cow::Borrowed(&[][..])),
        Op::Rename(to) => (Kind::Rename, Cow::Borrowed(*to)),
    };
    Ok(vec![(kind, body)])
}

fn split_frames(mut bytes: &[u8]) -> Result<Entries<'_>, String> {
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        let size = entry::frame_size(bytes).ok_or("a record frame is cut short")?;
        frames.push((Kind::Record, Cow::Borrowed(&bytes[..size])));
        bytes = &bytes[size..];
    }
    Ok(frames)
}

fn write(
    chunks: &[Arc<Chunk>],
    sealing: &[Live],
    current: Option<&(u64, Arc<File>)>,
) -> io::Result<()> {
    let file_of = |lsn: u64| {
        let sealed = sealing.iter().find(|l| l.meta.lsn == lsn).map(|l| &l.file);
        sealed.or(current.filter(|c| c.0 == lsn).map(|c| &c.1))
    };
    let mut touched_current = false;
    for chunk in chunks {
        let file =
            file_of(chunk.lsn).ok_or_else(|| io::Error::other("a chunk's segment is gone"))?;
        file.write_all_at(&chunk.bytes, chunk.off)?;
        touched_current |= current.is_some_and(|c| c.0 == chunk.lsn);
    }
    for live in sealing {
        segment::seal(&live.file, &live.meta)?;
    }
    match current {
        Some((_, file)) if touched_current => file.sync_data(),
        _ => Ok(()),
    }
}

fn answer_waiter(waiter: Waiter, answer: &Result<Pos, String>) {
    match waiter {
        Waiter::Local(tx) => {
            let _ = tx.send(answer.clone());
        }
        Waiter::Pid { pid, mut env, tag } => {
            let _ =
                env.send_and_clear(&pid, |env| super::encode_answer(env, tag.load(env), answer));
        }
    }
}

// Appends to a segment are contiguous: one chunk, one write, while no reader
// holds it.
fn queue_chunk(pending: &mut Vec<Arc<Chunk>>, lsn: u64, off: u64, bytes: Vec<u8>) {
    match pending.last_mut().and_then(Arc::get_mut) {
        Some(chunk) if chunk.lsn == lsn && chunk.off + chunk.bytes.len() as u64 == off => {
            chunk.bytes.extend_from_slice(&bytes)
        }
        _ => pending.push(Arc::new(Chunk { lsn, off, bytes })),
    }
}
