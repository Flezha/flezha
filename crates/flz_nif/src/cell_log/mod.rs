//! The node's shared Cell log: every Cell's records in a fixed number of
//! append-only stripes under `<state root>/_log/<stripe>/`, so a sync costs one
//! `fdatasync` per stripe however many Cells it covers.
//!
//! A Cell's stripe is a hash of its identity. Every entry of a Cell goes there:
//! its records, its control entries, and a reclaim's copy of its records, so a
//! Cell has one group open at a time and the order of its entries is the order
//! its groups were declared in.

mod entry;
mod index;
mod segment;
mod stripe;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use entry::Group;
use index::{Extent, Index};
use rustler::{Atom, Binary, Encoder, Env, LocalPid, NewBinary, OwnedEnv, ResourceArc, Term};
use stripe::{Op, Pos, Shared, Stripe, Waiter};

mod atoms {
    rustler::atoms! { ok, error, cut, rewind, drop, rename, refused }
}

pub struct CellLog {
    shared: Arc<Shared>,
    stripes: Vec<Arc<Stripe>>,
    appendable: usize,
}

/// What an open found that it reports: torn tails it ended, and entries it
/// refused with entries behind them, by Cell when the entry names one.
#[derive(Default)]
pub struct Found {
    pub repaired: Vec<(PathBuf, u64)>,
    pub refused: Vec<(Option<Vec<u8>>, i64, PathBuf, u64)>,
}

// Per Cell, the groups with records still on disk: `(group lsn, (stripe, segment lsn))`.
type Older = HashMap<Vec<u8>, Vec<(u64, (u32, u64))>>;

struct Sealed {
    stripe: u32,
    lsn: u64,
    path: PathBuf,
    size: u64,
    modified: SystemTime,
    groups: Vec<Group>,
}

impl CellLog {
    /// Open the log under `root`, appending to `stripes` stripes. Sealed
    /// segments are read from their footers; an unsealed one is scanned, then
    /// sealed where it ends, and nothing is appended to it again.
    pub fn open(root: &Path, appendable: usize, seg_bytes: u64) -> io::Result<(CellLog, Found)> {
        let base = root.join("_log");
        fs::create_dir_all(&base)?;
        let appendable = appendable.max(1);
        let count = existing_stripes(&base)?.max(appendable);
        let (mut groups, mut found, mut max_lsn) = (Vec::new(), Found::default(), 0);
        let mut refusals = Vec::new();
        for id in 0..count as u32 {
            let dir = base.join(id.to_string());
            fs::create_dir_all(&dir)?;
            for (lsn, path) in segments(&dir)? {
                max_lsn = max_lsn.max(lsn);
                let file = OpenOptions::new().read(true).write(true).open(&path)?;
                let loaded = match segment::footer(&file)? {
                    Some(sealed) => sealed,
                    None => recover(&file, lsn, &path, &mut found, &mut refusals)?,
                };
                for group in loaded {
                    max_lsn = max_lsn.max(group.lsn);
                    groups.push((id, lsn, group));
                }
            }
        }
        let index = Index::new();
        refusals
            .into_iter()
            .for_each(|(key, refusal)| index.refuse(key, refusal));
        index.replay(groups);
        let shared = Arc::new(Shared::new(max_lsn + 1, index));
        let stripes = (0..count as u32)
            .map(|id| {
                Stripe::start(
                    id,
                    (id as usize) < appendable,
                    base.join(id.to_string()),
                    seg_bytes,
                    Arc::clone(&shared),
                )
            })
            .collect();
        Ok((
            CellLog {
                shared,
                stripes,
                appendable,
            },
            found,
        ))
    }

    pub fn stripe_of(&self, key: &[u8]) -> usize {
        crc32fast::hash(key) as usize % self.appendable
    }

    pub fn append(&self, key: &[u8], op: Op) -> Result<Pos, String> {
        let at = self.stripe_of(key);
        let pos = self.stripes[at].append(key, op)?;
        Ok(pos)
    }

    /// Rename `key` to `to`: `to`'s group closes too, so its next entry
    /// declares after the rename.
    pub fn rename(&self, key: &[u8], to: &[u8]) -> Result<Pos, String> {
        let pos = self.append(key, Op::Rename(to))?;
        self.stripes[self.stripe_of(to)].close_key(to);
        Ok(pos)
    }

    /// `key`'s records with seqs in `[from, to]`, as the concatenated
    /// `RecordFrame`s a `.wal` would hold.
    pub fn read(&self, key: &[u8], from: i64, to: i64) -> Result<Vec<u8>, Read> {
        if let Some(refusal) = self.shared.index.refusal(key) {
            return Err(Read::Refused(refusal));
        }
        // A reclaim may delete a segment between the index lookup and the read,
        // after moving its records: the second lookup finds where they went.
        match self.read_extents(key, from, to) {
            Err(Read::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
                self.read_extents(key, from, to)
            }
            read => read,
        }
    }

    fn read_extents(&self, key: &[u8], from: i64, to: i64) -> Result<Vec<u8>, Read> {
        let mut out = Vec::new();
        for extent in self.shared.index.extents(key) {
            if extent.hi >= from && extent.lo <= to {
                let stripe = &self.stripes[extent.stripe as usize];
                let bytes = stripe.read(extent.lsn, extent.first_off, extent.end_off)?;
                pick(&bytes, &extent, from, to, &mut out).map_err(Read::Refused)?;
            }
        }
        Ok(out)
    }

    pub fn tail(&self, key: &[u8]) -> Result<Option<index::Tail>, Read> {
        match self.shared.index.refusal(key) {
            Some(refusal) => Err(Read::Refused(refusal)),
            None => Ok(self.shared.index.tail(key)),
        }
    }

    pub fn keys(&self, class: Option<&[u8]>) -> Vec<Vec<u8>> {
        let of_class =
            |key: &[u8]| class.is_none_or(|c| entry::decode_key(key).is_some_and(|k| k.0 == c));
        self.shared.index.keys(of_class)
    }

    pub fn sync(&self, stripe: usize, waiter: Waiter) -> Result<(), String> {
        let stripe = self.stripes.get(stripe).ok_or("no such stripe")?;
        stripe.sync(waiter)
    }

    /// Delete the sealed segments nothing needs any more, after copying the
    /// live records of the old and mostly dead ones forward. Answers how many
    /// segments went and how many Cells were copied.
    pub fn reclaim(&self, age: Duration) -> io::Result<(usize, usize)> {
        let (sealed, others) = self.on_disk()?;
        let live = self.shared.index.live_bytes();
        let mut touched = HashSet::new();
        let mut copied = 0;
        for seg in &sealed {
            let bytes = live.get(&(seg.stripe, seg.lsn)).copied().unwrap_or(0);
            let old = seg.modified.elapsed().is_ok_and(|elapsed| elapsed >= age);
            if bytes == 0 || !old || bytes * 4 >= seg.size {
                continue;
            }
            for key in self.shared.index.keys_in(seg.stripe, seg.lsn) {
                let at = self.stripe_of(&key);
                let source = || copy_source(&self.shared.index, &key, seg);
                if self.stripes[at]
                    .append_from(&key, source)
                    .map_err(io::Error::other)?
                    .is_some()
                {
                    copied += 1;
                    touched.insert(at);
                }
            }
        }
        for at in touched {
            self.stripes[at].sync_wait().map_err(io::Error::other)?;
        }
        Ok((self.delete_dead(&sealed, others)?, copied))
    }

    fn delete_dead(&self, sealed: &[Sealed], others: Vec<Group>) -> io::Result<usize> {
        let live = self.shared.index.live_bytes();
        let mut older = Older::new();
        let all = sealed
            .iter()
            .flat_map(|s| s.groups.iter().map(move |g| (g, (s.stripe, s.lsn))));
        let unsealed = others.iter().map(|g| (g, (u32::MAX, u64::MAX)));
        for (group, at) in all.chain(unsealed).filter(|(g, _)| g.has_records()) {
            older
                .entry(group.key.clone())
                .or_default()
                .push((group.lsn, at));
        }
        let mut deleted = 0;
        for seg in sealed {
            let at = (seg.stripe, seg.lsn);
            if live.contains_key(&at) || needed(seg, &older) {
                continue;
            }
            fs::remove_file(&seg.path)?;
            deleted += 1;
            for group in &seg.groups {
                if let Some(held) = older.get_mut(&group.key) {
                    held.retain(|(_, place)| *place != at);
                }
            }
        }
        Ok(deleted)
    }

    // The sealed segments no stripe writes to, oldest first, and the groups of
    // every other segment.
    fn on_disk(&self) -> io::Result<(Vec<Sealed>, Vec<Group>)> {
        let (mut sealed, mut others) = (Vec::new(), Vec::new());
        for stripe in &self.stripes {
            let listed = segments(&stripe.dir)?;
            let live = stripe.live_lsns();
            others.extend(stripe.current_groups());
            for (lsn, path) in listed.into_iter().filter(|(lsn, _)| !live.contains(lsn)) {
                let Ok(file) = File::open(&path) else {
                    continue;
                };
                let meta = file.metadata()?;
                match segment::footer(&file)? {
                    Some(groups) => sealed.push(Sealed {
                        stripe: stripe.id,
                        lsn,
                        path,
                        size: meta.len(),
                        modified: meta.modified()?,
                        groups,
                    }),
                    None => others.extend(segment::scan(&file, lsn)?.meta.groups),
                }
            }
        }
        sealed.sort_by_key(|s| s.lsn);
        Ok((sealed, others))
    }

    pub fn close(&self) {
        self.stripes.iter().for_each(|s| s.stop());
    }
}

impl Drop for CellLog {
    fn drop(&mut self) {
        self.close();
    }
}

#[rustler::resource_impl]
impl rustler::Resource for CellLog {}

/// Why a read failed.
pub enum Read {
    Io(io::Error),
    Refused(index::Refusal),
}

impl From<io::Error> for Read {
    fn from(error: io::Error) -> Read {
        Read::Io(error)
    }
}

fn existing_stripes(base: &Path) -> io::Result<usize> {
    let mut count = 0;
    for dir in fs::read_dir(base)? {
        if let Some(id) = dir?
            .file_name()
            .to_str()
            .and_then(|n| n.parse::<usize>().ok())
        {
            count = count.max(id + 1);
        }
    }
    Ok(count)
}

fn segments(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut found = Vec::new();
    for item in fs::read_dir(dir)? {
        let path = item?.path();
        if let Some(lsn) = segment::lsn_of(&path) {
            found.push((lsn, path));
        }
    }
    found.sort();
    Ok(found)
}

fn recover(
    file: &File,
    lsn: u64,
    path: &Path,
    found: &mut Found,
    refusals: &mut Vec<(Vec<u8>, index::Refusal)>,
) -> io::Result<Vec<Group>> {
    let scanned = segment::scan(file, lsn)?;
    if scanned.meta.cursor == 0 && scanned.refused.is_empty() {
        fs::remove_file(path)?;
        return Ok(Vec::new());
    }
    if scanned.torn {
        found
            .repaired
            .push((path.to_path_buf(), scanned.meta.cursor));
    }
    for (offset, cell_no, seq) in &scanned.refused {
        let group = scanned
            .meta
            .groups
            .iter()
            .rev()
            .find(|g| g.cell_no == *cell_no);
        let key = group.map(|g| g.key.clone());
        if let Some(key) = &key {
            let refusal = index::Refusal {
                seq: *seq,
                lsn,
                offset: *offset,
            };
            refusals.push((key.clone(), refusal));
        }
        found.refused.push((key, *seq, path.to_path_buf(), *offset));
    }
    // A segment with a refused entry stays unsealed, so every open reports it again.
    if scanned.refused.is_empty() {
        segment::seal(file, &scanned.meta)?;
    }
    Ok(scanned.meta.groups)
}

// An entry that rotted since the open's scan refuses the read from the record
// it holds, rather than ending the Cell's history before it.
fn pick(
    bytes: &[u8],
    extent: &Extent,
    from: i64,
    to: i64,
    out: &mut Vec<u8>,
) -> Result<(), index::Refusal> {
    let (lo, hi) = (extent.lo.max(from), extent.hi.min(to));
    let mut last = extent.lo.saturating_sub(1);
    segment::records(bytes, |cell_no, body| {
        let seq = entry::record_seq(body).unwrap_or(i64::MIN);
        if cell_no == extent.cell_no {
            last = seq;
            if seq >= lo && seq <= hi {
                out.extend_from_slice(body);
            }
        }
    })
    .map_err(|off| index::Refusal {
        seq: last.saturating_add(1),
        lsn: extent.lsn,
        offset: extent.first_off + off as u64,
    })
}

fn copy_source(index: &Index, key: &[u8], seg: &Sealed) -> io::Result<Vec<u8>> {
    let file = File::open(&seg.path)?;
    let mut out = Vec::new();
    for extent in index.extents_in(key, seg.stripe, seg.lsn) {
        let mut bytes = vec![0u8; (extent.end_off - extent.first_off) as usize];
        file.read_exact_at(&mut bytes, extent.first_off)?;
        pick(&bytes, &extent, i64::MIN, i64::MAX, &mut out).map_err(|refusal| {
            let at = format!("refused record at {}:{}", refusal.lsn, refusal.offset);
            io::Error::new(io::ErrorKind::InvalidData, at)
        })?;
    }
    Ok(out)
}

// A control is needed while an older group of a Cell it names, with records,
// is still on disk in another segment: without it a reopen would bring back
// what it removed.
fn needed(seg: &Sealed, older: &Older) -> bool {
    let here = (seg.stripe, seg.lsn);
    seg.groups.iter().any(|group| {
        group.controlled_keys().iter().any(|key| {
            older
                .get(*key)
                .is_some_and(|held| held.iter().any(|(lsn, at)| *lsn < group.lsn && *at != here))
        })
    })
}

// ---------- NIFs ----------

type Log = ResourceArc<CellLog>;
type CellId<'a> = (Binary<'a>, Binary<'a>, Binary<'a>);

fn key_of(cell: &CellId) -> Vec<u8> {
    entry::encode_key(cell.0.as_slice(), cell.1.as_slice(), cell.2.as_slice())
}

/// A refusal as Elixir reads it: an errno's name as an atom, anything else as text.
struct Reason(String);

impl Encoder for Reason {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        const ATOMS: [&str; 7] = [
            "enospc", "eio", "edquot", "erofs", "eacces", "enoent", "closed",
        ];
        match ATOMS.contains(&self.0.as_str()) {
            true => {
                Atom::from_str(env, &self.0).map_or_else(|_| self.0.encode(env), |a| a.encode(env))
            }
            false => self.0.encode(env),
        }
    }
}

pub(crate) fn encode_answer<'a>(
    env: Env<'a>,
    tag: Term<'a>,
    answer: &Result<Pos, String>,
) -> Term<'a> {
    match answer {
        Ok(pos) => (tag, (atoms::ok(), *pos)).encode(env),
        Err(refusal) => (tag, (atoms::error(), Reason(refusal.clone()))).encode(env),
    }
}

fn guarded<T>(run: impl FnOnce() -> Result<T, Reason>) -> Result<T, Reason> {
    panic::catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|panic| {
        let text = panic.downcast_ref::<&str>().map(|s| s.to_string());
        let text = text.or_else(|| panic.downcast_ref::<String>().cloned());
        Err(Reason(format!("panic: {}", text.unwrap_or_default())))
    })
}

fn read_error<'a>(env: Env<'a>, error: Read) -> Term<'a> {
    match error {
        Read::Io(e) => (atoms::error(), Reason(stripe::reason(&e))).encode(env),
        Read::Refused(r) => {
            (atoms::error(), (atoms::refused(), r.seq, r.lsn, r.offset)).encode(env)
        }
    }
}

fn binary<'a>(env: Env<'a>, bytes: &[u8]) -> Term<'a> {
    let mut out = NewBinary::new(env, bytes.len());
    out.as_mut_slice().copy_from_slice(bytes);
    Binary::from(out).encode(env)
}

fn cell_term<'a>(env: Env<'a>, key: &[u8]) -> Term<'a> {
    match entry::decode_key(key) {
        Some((class, tasklet, cell)) => {
            (binary(env, class), binary(env, tasklet), binary(env, cell)).encode(env)
        }
        None => rustler::types::atom::nil().encode(env),
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn cell_log_open<'a>(env: Env<'a>, root: String, stripes: usize, segment_bytes: u64) -> Term<'a> {
    let opened = guarded(|| {
        CellLog::open(Path::new(&root), stripes.clamp(1, 64), segment_bytes)
            .map_err(|e| Reason(stripe::reason(&e)))
    });
    match opened {
        Err(reason) => (atoms::error(), reason).encode(env),
        Ok((log, found)) => {
            let repaired: Vec<Term> = (found.repaired.iter())
                .map(|(path, off)| (path.to_string_lossy().to_string(), *off).encode(env))
                .collect();
            let refused: Vec<Term> = (found.refused.iter())
                .map(|(key, seq, path, off)| {
                    let cell = key
                        .as_ref()
                        .map_or(rustler::types::atom::nil().encode(env), |k| {
                            cell_term(env, k)
                        });
                    (cell, *seq, path.to_string_lossy().to_string(), *off).encode(env)
                })
                .collect();
            (atoms::ok(), ResourceArc::new(log), repaired, refused).encode(env)
        }
    }
}

#[rustler::nif]
fn cell_log_stripe_of(log: Log, cell: CellId) -> usize {
    log.stripe_of(&key_of(&cell))
}

#[rustler::nif]
fn cell_log_append(log: Log, cell: CellId, frames: Binary) -> Result<Pos, Reason> {
    guarded(|| {
        log.append(&key_of(&cell), Op::Records(frames.as_slice()))
            .map_err(Reason)
    })
}

#[rustler::nif]
fn cell_log_control(log: Log, cell: CellId, op: Term) -> Result<Pos, Reason> {
    let key = key_of(&cell);
    guarded(|| {
        let appended = match (op.decode::<(Atom, i64)>(), op.decode::<(Atom, CellId)>()) {
            (Ok((tag, seq)), _) if tag == atoms::cut() => log.append(&key, Op::Cut(seq)),
            (Ok((tag, seq)), _) if tag == atoms::rewind() => log.append(&key, Op::Rewind(seq)),
            (_, Ok((tag, to))) if tag == atoms::rename() => log.rename(&key, &key_of(&to)),
            _ if op.decode::<Atom>().is_ok_and(|tag| tag == atoms::drop()) => {
                log.append(&key, Op::Drop)
            }
            _ => Err("not a control entry".to_string()),
        };
        appended.map_err(Reason)
    })
}

#[rustler::nif]
fn cell_log_sync(log: Log, stripe: usize, pid: LocalPid, tag: Term) -> Result<(), Reason> {
    let env = OwnedEnv::new();
    let tag = env.save(tag);
    guarded(|| {
        log.sync(stripe, Waiter::Pid { pid, env, tag })
            .map_err(Reason)
    })
}

#[rustler::nif(schedule = "DirtyIo")]
fn cell_log_sync_wait(log: Log, stripe: usize) -> Result<Pos, Reason> {
    guarded(|| {
        let stripe = log
            .stripes
            .get(stripe)
            .ok_or_else(|| Reason("no such stripe".into()))?;
        stripe.sync_wait().map_err(Reason)
    })
}

#[rustler::nif(schedule = "DirtyIo")]
fn cell_log_read<'a>(env: Env<'a>, log: Log, cell: CellId, from: i64, to: i64) -> Term<'a> {
    match log.read(&key_of(&cell), from, to) {
        Ok(bytes) => (atoms::ok(), binary(env, &bytes)).encode(env),
        Err(error) => read_error(env, error),
    }
}

#[rustler::nif]
fn cell_log_tail<'a>(env: Env<'a>, log: Log, cell: CellId) -> Term<'a> {
    match log.tail(&key_of(&cell)) {
        Ok(tail) => (atoms::ok(), tail).encode(env),
        Err(error) => read_error(env, error),
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn cell_log_cells<'a>(env: Env<'a>, log: Log, class: Option<Binary>) -> Term<'a> {
    let keys = log.keys(class.as_ref().map(|c| c.as_slice()));
    keys.iter()
        .map(|key| cell_term(env, key))
        .collect::<Vec<_>>()
        .encode(env)
}

#[rustler::nif(schedule = "DirtyIo")]
fn cell_log_reclaim(log: Log, age_ms: u64) -> Result<(usize, usize), Reason> {
    guarded(|| {
        log.reclaim(Duration::from_millis(age_ms))
            .map_err(|e| Reason(stripe::reason(&e)))
    })
}

#[rustler::nif(schedule = "DirtyIo")]
fn cell_log_close(log: Log) -> Atom {
    log.close();
    atoms::ok()
}

#[cfg(test)]
mod tests;
