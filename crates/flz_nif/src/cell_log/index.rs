//! Where each Cell's live records are: a list of extents per Cell, each a run
//! of its records in one segment narrowed to the seq window still live.
//!
//! Built at open by replaying every segment's groups in LSN order, and kept up
//! to date by every append after that. Control entries move the windows; a
//! record appended with the seq of a live one supersedes it.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Mutex, MutexGuard};

use super::entry::{Event, Group, Run};

const SHARDS: usize = 64;

/// A run of one Cell's records in one segment, live from `lo` to `hi`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extent {
    pub stripe: u32,
    pub lsn: u64,
    pub cell_no: u32,
    pub first_off: u64,
    pub end_off: u64,
    pub lo: i64,
    pub hi: i64,
    pub bytes: u64,
}

/// Where an event was read: its segment, and the `cell_no` it names there.
#[derive(Clone, Copy)]
pub struct Place {
    pub stripe: u32,
    pub lsn: u64,
    pub cell_no: u32,
}

/// A record that failed its crc with records behind it: the claimed seq and
/// where it lies.
#[derive(Clone, Copy, Debug)]
pub struct Refusal {
    pub seq: i64,
    pub lsn: u64,
    pub offset: u64,
}

/// `Index::tail`'s answer: lowest seq, highest seq, bytes, newest end.
pub type Tail = (i64, i64, u64, (u64, u64));

pub struct Index {
    shards: Vec<Mutex<HashMap<Vec<u8>, Vec<Extent>>>>,
    refused: Mutex<HashMap<Vec<u8>, Refusal>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Index {
    pub fn new() -> Index {
        Index {
            shards: (0..SHARDS).map(|_| Mutex::new(HashMap::new())).collect(),
            refused: Mutex::new(HashMap::new()),
        }
    }

    fn shard(&self, key: &[u8]) -> MutexGuard<'_, HashMap<Vec<u8>, Vec<Extent>>> {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        lock(&self.shards[hasher.finish() as usize % SHARDS])
    }

    /// Replay `groups`, each with the stripe and segment it was read from, in
    /// LSN order.
    pub fn replay(&self, mut groups: Vec<(u32, u64, Group)>) {
        groups.sort_by_key(|(_, _, group)| group.lsn);
        for (stripe, lsn, group) in &groups {
            let at = Place {
                stripe: *stripe,
                lsn: *lsn,
                cell_no: group.cell_no,
            };
            for event in &group.events {
                self.apply(&group.key, at, event);
            }
        }
    }

    /// Follow one event of `key`'s group at `at`.
    pub fn apply(&self, key: &[u8], at: Place, event: &Event) {
        if let Event::Rename(to) = event {
            let moved = self.shard(key).remove(key);
            let mut shard = self.shard(to);
            match moved {
                Some(extents) => shard.insert(to.clone(), extents),
                None => shard.remove(to),
            };
            return;
        }
        let mut shard = self.shard(key);
        let extents = shard.entry(key.to_vec()).or_default();
        match event {
            Event::Run(run) => upsert(extents, at, run),
            Event::Cut(seq) => narrow(extents, |e| e.lo = e.lo.max(seq + 1)),
            Event::Rewind(seq) => narrow(extents, |e| e.hi = e.hi.min(*seq)),
            Event::Drop => extents.clear(),
            Event::Rename(_) => {}
        }
        if extents.is_empty() {
            shard.remove(key);
        }
    }

    /// `key`'s extents, in seq order.
    pub fn extents(&self, key: &[u8]) -> Vec<Extent> {
        let mut extents = self.shard(key).get(key).cloned().unwrap_or_default();
        extents.sort_by_key(|e| e.lo);
        extents
    }

    /// `key`'s lowest and highest live seq, the bytes its extents span, and
    /// where its newest extent ends (`(lsn, offset)`, which every append, cut
    /// and rewind moves), `None` with no record.
    pub fn tail(&self, key: &[u8]) -> Option<Tail> {
        let shard = self.shard(key);
        let extents = shard.get(key)?;
        let lo = extents.iter().map(|e| e.lo).min()?;
        let hi = extents.iter().map(|e| e.hi).max()?;
        let end = extents.iter().map(|e| (e.lsn, e.end_off)).max()?;
        Some((lo, hi, extents.iter().map(|e| e.bytes).sum(), end))
    }

    /// Every key with a live record, or those `keep` accepts.
    pub fn keys(&self, keep: impl Fn(&[u8]) -> bool) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        for shard in &self.shards {
            let shard = lock(shard);
            keys.extend(shard.keys().filter(|key| keep(key)).cloned());
        }
        keys
    }

    /// Live bytes per segment, `(stripe, lsn)`.
    pub fn live_bytes(&self) -> HashMap<(u32, u64), u64> {
        let mut live = HashMap::new();
        for shard in &self.shards {
            for extent in lock(shard).values().flatten() {
                *live.entry((extent.stripe, extent.lsn)).or_default() += extent.bytes;
            }
        }
        live
    }

    /// `key`'s extents in segment `(stripe, lsn)`.
    pub fn extents_in(&self, key: &[u8], stripe: u32, lsn: u64) -> Vec<Extent> {
        let in_segment = |e: &&Extent| e.stripe == stripe && e.lsn == lsn;
        self.extents(key)
            .iter()
            .filter(in_segment)
            .copied()
            .collect()
    }

    /// Keys with an extent in segment `(stripe, lsn)`.
    pub fn keys_in(&self, stripe: u32, lsn: u64) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        for shard in &self.shards {
            let shard = lock(shard);
            let holds =
                |extents: &Vec<Extent>| extents.iter().any(|e| e.stripe == stripe && e.lsn == lsn);
            keys.extend(
                shard
                    .iter()
                    .filter(|(_, e)| holds(e))
                    .map(|(k, _)| k.clone()),
            );
        }
        keys
    }

    pub fn refuse(&self, key: Vec<u8>, refusal: Refusal) {
        lock(&self.refused).insert(key, refusal);
    }

    pub fn refusal(&self, key: &[u8]) -> Option<Refusal> {
        lock(&self.refused).get(key).copied()
    }
}

// The run's extent grows in place while it is open; a new run first takes the
// seqs it carries away from any older live record.
fn upsert(extents: &mut Vec<Extent>, at: Place, run: &Run) {
    let same = |e: &Extent| {
        e.stripe == at.stripe
            && e.lsn == at.lsn
            && e.cell_no == at.cell_no
            && e.first_off == run.first_off
    };
    if let Some(at) = extents.iter().position(same) {
        let open = extents.swap_remove(at);
        supersede(extents, open.hi + 1, run.last_seq);
        extents.push(Extent {
            end_off: run.end_off,
            hi: run.last_seq,
            bytes: run.bytes,
            ..open
        });
    } else {
        supersede(extents, run.first_seq, run.last_seq);
        extents.push(Extent {
            stripe: at.stripe,
            lsn: at.lsn,
            cell_no: at.cell_no,
            first_off: run.first_off,
            end_off: run.end_off,
            lo: run.first_seq,
            hi: run.last_seq,
            bytes: run.bytes,
        });
    }
}

fn supersede(extents: &mut Vec<Extent>, lo: i64, hi: i64) {
    let mut kept = Vec::with_capacity(extents.len());
    for extent in extents.drain(..) {
        if extent.hi < lo || extent.lo > hi {
            kept.push(extent);
            continue;
        }
        if extent.lo < lo {
            kept.push(Extent {
                hi: lo - 1,
                ..extent
            });
        }
        if extent.hi > hi {
            kept.push(Extent {
                lo: hi + 1,
                ..extent
            });
        }
    }
    *extents = kept;
}

fn narrow(extents: &mut Vec<Extent>, change: impl Fn(&mut Extent)) {
    extents.iter_mut().for_each(change);
    extents.retain(|e| e.lo <= e.hi);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(first_off: u64, first_seq: i64, last_seq: i64) -> Event {
        Event::Run(Run {
            first_off,
            end_off: first_off + 10,
            first_seq,
            last_seq,
            bytes: 10,
        })
    }

    fn at(lsn: u64, cell_no: u32) -> Place {
        Place {
            stripe: 0,
            lsn,
            cell_no,
        }
    }

    fn windows(index: &Index, key: &[u8]) -> Vec<(i64, i64)> {
        index.extents(key).iter().map(|e| (e.lo, e.hi)).collect()
    }

    #[test]
    fn controls_apply_in_lsn_order_across_segments() {
        let index = Index::new();
        let group = |lsn, events| Group {
            lsn,
            cell_no: 1,
            key: b"k".to_vec(),
            events,
        };
        // Written in this order: 1-10, rewind to 6, new 7-9, cut at 3. Handed over shuffled.
        index.replay(vec![
            (0, 20, group(20, vec![Event::Cut(3)])),
            (
                1,
                10,
                group(10, vec![run(0, 1, 10), Event::Rewind(6), run(50, 7, 9)]),
            ),
        ]);
        assert_eq!(windows(&index, b"k"), vec![(4, 6), (7, 9)]);
        assert_eq!(index.tail(b"k").map(|t| (t.0, t.1, t.2)), Some((4, 9, 20)));
    }

    #[test]
    fn a_copy_supersedes_the_records_it_repeats() {
        let index = Index::new();
        index.apply(b"k", at(1, 1), &run(0, 1, 10));
        index.apply(b"k", at(5, 1), &run(0, 4, 6));
        assert_eq!(windows(&index, b"k"), vec![(1, 3), (4, 6), (7, 10)]);
    }

    #[test]
    fn rename_moves_and_drop_clears() {
        let index = Index::new();
        index.apply(b"a", at(1, 1), &run(0, 1, 2));
        index.apply(b"b", at(1, 2), &run(20, 1, 1));
        index.apply(b"a", at(1, 1), &Event::Rename(b"b".to_vec()));
        assert_eq!(windows(&index, b"b"), vec![(1, 2)]);
        assert_eq!(index.tail(b"a"), None);
        index.apply(b"b", at(2, 1), &Event::Drop);
        assert_eq!(index.keys(|_| true), Vec::<Vec<u8>>::new());
    }
}
