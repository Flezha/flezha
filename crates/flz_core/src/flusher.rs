//! The per-process drain thread and the wire frames it builds: it drains each
//! Cell whose buffer took something into `cell_state_change` /
//! `cell_effect_record` frames (layout in `docs/internal/sdk/state_persistence.md`)
//! and ships them through the state sink, woken by the change itself. The
//! invariant: a change leaves its buffer exactly once, under a seq fetched
//! from the Cell's own counter, so a background drain and an inline flush
//! never gap or duplicate.

use std::any::Any;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use dashmap::DashMap;

pub use crate::effect::*;
use crate::header::HeaderTemplate;
use crate::util::LockRecover;

/// A registered Cell's flusher entry, opaque to callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FlusherEntryId(u64);

/// Why the sink could not ship a frame.
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("transport down: {0}")]
    TransportDown(String),
    #[error("send failure: {0}")]
    Other(String),
}

/// Ship one built frame under a data-stream payload id.
pub type SendFrameFn = Arc<dyn Fn(&str, &[u8]) -> Result<(), SendError> + Send + Sync + 'static>;

/// A Cell's flush buffer as the Cell and the flusher share it. A lock taken
/// through [`Self::lock_recover`] that is released with something to drain
/// queues the Cell for the flusher, once until the drain that takes it, so
/// no change waits for a pass that would not look at it.
pub struct FlushBuffer {
    buffer: Mutex<Box<dyn FlushableBuffer>>,
    queued: AtomicBool,
    /// The entry and the flusher it is registered with.
    entry: OnceLock<(FlusherEntryId, std::sync::Weak<CellFlusher>)>,
}

impl FlushBuffer {
    pub fn new(buffer: Box<dyn FlushableBuffer>) -> Arc<Self> {
        Arc::new(FlushBuffer {
            buffer: Mutex::new(buffer),
            queued: AtomicBool::new(false),
            entry: OnceLock::new(),
        })
    }

    pub fn lock_recover(&self) -> FlushGuard<'_> {
        FlushGuard {
            owner: self,
            guard: self.buffer.lock_recover(),
        }
    }

    /// `None` while another thread holds it, or a panic poisoned it.
    pub fn try_lock(&self) -> Option<FlushGuard<'_>> {
        let guard = self.buffer.try_lock().ok()?;
        Some(FlushGuard { owner: self, guard })
    }

    /// Queue the Cell whatever its buffer holds: a drain that had to skip it
    /// may ship now.
    pub fn wake(&self) {
        let Some((id, flusher)) = self.entry.get() else {
            return;
        };
        if !self.queued.swap(true, Ordering::AcqRel) {
            if let Some(flusher) = flusher.upgrade() {
                flusher.queue(*id);
            }
        }
    }
}

/// The lock on a [`FlushBuffer`]; its release queues the Cell when a drain
/// is owed. The check runs under the lock, and the drain clears the queued
/// flag before it locks, so a change is either seen by that drain or queues
/// the Cell again.
pub struct FlushGuard<'a> {
    owner: &'a FlushBuffer,
    guard: MutexGuard<'a, Box<dyn FlushableBuffer>>,
}

impl Deref for FlushGuard<'_> {
    type Target = Box<dyn FlushableBuffer>;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl DerefMut for FlushGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl Drop for FlushGuard<'_> {
    fn drop(&mut self) {
        if self.guard.owes_drain() {
            self.owner.wake();
        }
    }
}

struct FlusherEntry {
    cell_identity: Arc<Vec<u8>>,
    /// The instance's processed prefix, reported after each drain.
    prefix: Option<Arc<crate::prefix::PrefixLedger>>,
    buffer: Arc<FlushBuffer>,
    keeps_state: bool,
    change_seq: Arc<AtomicU64>,
    header: HeaderTemplate,
    /// The Cell's `push_deferred`: while set the drain skips the buffer, or
    /// a consumed offset could be durable ahead of an undelivered edge output.
    push_deferred: Arc<AtomicBool>,
}

impl FlusherEntry {
    fn drain(&self) {
        self.buffer.queued.store(false, Ordering::Release);
        // A Cell owing an undelivered inter-tasklet push keeps its records:
        // the offset must not become durable ahead of the edge delivery it
        // derives from. Bounded — a gated Cell is handed no further work, so
        // at most one item's record waits here, and the clear wakes it.
        if self.push_deferred.load(Ordering::Acquire) {
            return;
        }
        flush_one(
            &mut **self.buffer.lock_recover(),
            &self.cell_identity,
            &self.change_seq,
            &self.header,
            self.keeps_state,
        );
        // Behind this Cell's records; the first Cell of an instance to report
        // takes the instance's move, the rest find nothing to send.
        if let Some(prefix) = &self.prefix {
            prefix.report();
        }
    }
}

/// The wire `cell_id_bytes` the controller's `decode_cell_id` reads.
pub fn encode_cell_identity(relay_class: &str, tasklet_id: &str, cell_key: &str) -> Vec<u8> {
    let rc = relay_class.as_bytes();
    let sh = tasklet_id.as_bytes();
    let pk = cell_key.as_bytes();
    assert!(
        rc.len() <= 255 && sh.len() <= 255,
        "relay_class / tasklet_id ≤ 255 bytes"
    );
    assert!(pk.len() <= 0xFFFF, "cell_key ≤ 65535 bytes");
    let mut out = Vec::with_capacity(1 + rc.len() + 1 + sh.len() + 2 + pk.len());
    out.push(rc.len() as u8);
    out.extend_from_slice(rc);
    out.push(sh.len() as u8);
    out.extend_from_slice(sh);
    out.extend_from_slice(&(pk.len() as u16).to_be_bytes());
    out.extend_from_slice(pk);
    out
}

/// One drained frame and the payload id it ships under.
pub struct FlushFrame {
    pub payload_id: &'static str,
    pub bytes: Vec<u8>,
}

/// The erased per-Cell flush buffer as the flusher sees it.
pub trait FlushableBuffer: Send + Any {
    /// Coalesce and frame everything flushable, in emission order, one
    /// `change_seq` fetch per frame; `(post_coalesce_count, frames)`.
    fn drain_to_frames(
        &mut self,
        cell_identity: &[u8],
        change_seq: &AtomicU64,
        header: &HeaderTemplate,
    ) -> (usize, Vec<FlushFrame>);

    /// Nothing flushable; an open checkpoint interval does not count.
    fn is_empty(&self) -> bool;

    /// Something a drain would ship or release: a flushable change or record,
    /// or a hold.
    fn owes_drain(&self) -> bool;

    /// Drop everything not yet shipped, an open checkpoint interval's
    /// accumulation included, for a restore.
    fn discard_unshipped(&mut self);

    /// Close an open checkpoint interval now, into the record a due close
    /// ships: what a cut (a compaction snapshot, a handover) does first, so
    /// the state it takes and the consumed offset the records carry name the
    /// same inputs.
    fn close_interval_now(&mut self);

    /// Nothing [`Self::discard_unshipped`] would drop: nothing flushable, no
    /// checkpoint interval open, no retried attempt's changes held, no hold
    /// kept.
    fn nothing_unshipped(&self) -> bool;

    /// Keep a settled input's hold on its instance's processed prefix until
    /// the record it settled into is written.
    fn keep_hold(&mut self, hold: Arc<crate::prefix::Hold>);

    /// The holds the next drain releases once its frames are written.
    fn take_holds(&mut self) -> Vec<Arc<crate::prefix::Hold>>;

    /// Re-state, above a compaction snapshot's seq, what the truncation that
    /// snapshot authorizes would delete: the pending timers, and the consumed
    /// offset of the state the snapshot holds. Whether anything is owed a
    /// drain.
    fn restate_above_snapshot(&mut self, register_ops: Vec<crate::schema::TimerOp>) -> bool;

    fn as_any_mut(&mut self) -> &mut dyn Any;
}

/// One `format_id = 3` timer-ops record, shipped under the ordinary
/// `cell_state_change` id; the controller never decodes it.
pub fn build_cell_timer_ops_frame(
    cell_identity: &[u8],
    seq: u64,
    header: &HeaderTemplate,
    ops: &[crate::schema::TimerOp],
) -> Vec<u8> {
    let body = postcard::to_allocvec(ops).expect("postcard serialization of TimerOp cannot fail");
    let timer_header = HeaderTemplate {
        format_id: crate::header::FORMAT_ID_TIMER_OPS,
        ..*header
    };
    let header_bytes = timer_header.stamp(&body);
    build_cell_frame(cell_identity, seq, &header_bytes, &body)
}

/// One frame from an already-serialized body.
pub fn build_cell_frame(cell_identity: &[u8], seq: u64, header: &[u8; 16], body: &[u8]) -> Vec<u8> {
    let crc = crc32fast::hash(body);
    let pid_len = cell_identity.len();
    let mut frame = Vec::with_capacity(2 + pid_len + 8 + 16 + 4 + body.len() + 4);
    frame.extend_from_slice(&(pid_len as u16).to_be_bytes());
    frame.extend_from_slice(cell_identity);
    frame.extend_from_slice(&seq.to_be_bytes());
    frame.extend_from_slice(header);
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(body);
    frame.extend_from_slice(&crc.to_be_bytes());
    frame
}

/// The per-process flusher; its `flezha-flusher` thread starts on the first
/// registration.
pub struct CellFlusher {
    entries: Arc<DashMap<FlusherEntryId, FlusherEntry>>,
    /// Ledgers of instances whose input is journaled, reported after each
    /// pass whether or not any of their Cells keeps a record: an input that
    /// settles into no record moves the prefix too.
    prefixes: Mutex<Vec<std::sync::Weak<crate::prefix::PrefixLedger>>>,
    /// Cells queued for the next pass, in the order they asked.
    ready: Mutex<Vec<FlusherEntryId>>,
    /// A ledger moved since the last report.
    prefixes_moved: AtomicBool,
    wake: Condvar,
    next_entry_id: AtomicU64,
    shutdown: Arc<AtomicBool>,
    linger_ms: u64,
}

static FLUSHER: OnceLock<Arc<CellFlusher>> = OnceLock::new();

const ENV_LINGER_MS: &str = "FLEZHA_FLUSH_LINGER_MS";
const DEFAULT_LINGER_MS: u64 = 0;
/// How long a marker the wire refused waits before the next try, so a wire
/// that refuses does not spin the thread.
const MARKER_RETRY: Duration = Duration::from_millis(5);

/// A ledger moved: report it after the next pass.
pub(crate) fn prefix_moved() {
    if let Some(flusher) = FLUSHER.get() {
        if !flusher.prefixes_moved.swap(true, Ordering::AcqRel) {
            let _ready = flusher.ready.lock_recover();
            flusher.wake.notify_one();
        }
    }
}

impl CellFlusher {
    pub fn instance() -> Arc<CellFlusher> {
        FLUSHER
            .get_or_init(|| {
                let flusher = Self::new(crate::util::env_parse(ENV_LINGER_MS, DEFAULT_LINGER_MS));
                let handle = Arc::clone(&flusher);
                thread::Builder::new()
                    .name("flezha-flusher".to_string())
                    .spawn(move || handle.run_loop())
                    .expect("spawning flezha-flusher thread should not fail");
                flusher
            })
            .clone()
    }

    fn new(linger_ms: u64) -> Arc<CellFlusher> {
        Arc::new(CellFlusher {
            entries: Arc::new(DashMap::new()),
            prefixes: Mutex::new(Vec::new()),
            ready: Mutex::new(Vec::new()),
            prefixes_moved: AtomicBool::new(false),
            wake: Condvar::new(),
            next_entry_id: AtomicU64::new(0),
            shutdown: Arc::new(AtomicBool::new(false)),
            linger_ms,
        })
    }

    /// Report `prefix` after every pass until its instance is removed.
    pub(crate) fn watch_prefix(&self, prefix: &Arc<crate::prefix::PrefixLedger>) {
        self.prefixes.lock_recover().push(Arc::downgrade(prefix));
    }

    /// Stop reporting a removed instance's `prefix`: a hold its late settle
    /// releases unshipped must not move it.
    pub(crate) fn forget_prefix(&self, prefix: &Arc<crate::prefix::PrefixLedger>) {
        self.prefixes
            .lock_recover()
            .retain(|watched| watched.as_ptr() != Arc::as_ptr(prefix));
    }

    /// Drop an evicted Cell's entry. Idempotent.
    pub fn deregister(&self, id: FlusherEntryId) {
        self.entries.remove(&id);
    }

    /// Drop a removed relay's Cell entry after one last drain, so a change
    /// buffered since the last pass ships. Idempotent.
    pub fn deregister_drained(&self, id: FlusherEntryId) {
        if let Some((_, entry)) = self.entries.remove(&id) {
            entry.drain();
        }
    }

    /// Register a Cell's buffer; the id deregisters it on eviction or relay
    /// removal.
    #[allow(clippy::too_many_arguments)]
    pub fn register(
        self: &Arc<Self>,
        cell_identity: Arc<Vec<u8>>,
        prefix: Option<Arc<crate::prefix::PrefixLedger>>,
        buffer: Arc<FlushBuffer>,
        keeps_state: bool,
        change_seq: Arc<AtomicU64>,
        header: HeaderTemplate,
        push_deferred: Arc<AtomicBool>,
    ) -> FlusherEntryId {
        let id = FlusherEntryId(self.next_entry_id.fetch_add(1, Ordering::Relaxed));
        let _ = buffer.entry.set((id, Arc::downgrade(self)));
        self.entries.insert(
            id,
            FlusherEntry {
                cell_identity,
                prefix,
                buffer,
                keeps_state,
                change_seq,
                header,
                push_deferred,
            },
        );
        id
    }

    /// Whether a Cell of `relay_class` is registered, for tests.
    #[cfg(test)]
    pub(crate) fn holds_class(&self, relay_class: &str) -> bool {
        self.entries.iter().any(|entry| {
            decode_cell_identity(&entry.cell_identity)
                .is_some_and(|(class, _, _)| class == relay_class)
        })
    }

    /// One synchronous drain of every registered Cell, for tests.
    #[cfg(test)]
    pub fn drain_now_for_tests(&self) {
        self.pass(self.entries.iter().map(|entry| *entry.key()).collect());
    }

    fn queue(&self, id: FlusherEntryId) {
        self.ready.lock_recover().push(id);
        self.wake.notify_one();
    }

    fn run_loop(self: Arc<Self>) {
        let mut refused = false;
        while !self.shutdown.load(Ordering::Acquire) {
            let cells = self.wait_for_work(refused);
            let began = Instant::now();
            refused = self.pass(cells);
            if self.linger_ms > 0 {
                let linger = Duration::from_millis(self.linger_ms);
                thread::sleep(linger.saturating_sub(began.elapsed()));
            }
        }
    }

    /// Drain `cells`, then report the watched ledgers; whether the wire
    /// refused a marker.
    fn pass(&self, cells: Vec<FlusherEntryId>) -> bool {
        for id in cells {
            if let Some(entry) = self.entries.get(&id) {
                entry.drain();
            }
        }
        // Cleared before the report, so a move it does not cover asks for
        // another pass.
        self.prefixes_moved.store(false, Ordering::Release);
        let mut refused = false;
        self.prefixes
            .lock_recover()
            .retain(|watched| match watched.upgrade() {
                Some(prefix) => {
                    refused |= !prefix.report();
                    true
                }
                None => false,
            });
        refused
    }

    /// The Cells queued since the last pass, once there is one or a ledger
    /// moved; after `MARKER_RETRY` with neither when a marker was refused.
    fn wait_for_work(&self, refused: bool) -> Vec<FlusherEntryId> {
        let timeout = if refused { MARKER_RETRY } else { Duration::MAX };
        let idle = |ready: &mut Vec<FlusherEntryId>| {
            ready.is_empty() && !self.prefixes_moved.load(Ordering::Acquire)
        };
        let (mut ready, _) = self
            .wake
            .wait_timeout_while(self.ready.lock_recover(), timeout, idle)
            .unwrap_or_else(|p| p.into_inner());
        std::mem::take(&mut *ready)
    }
}

/// Drain ONE cell's buffer and ship the frames, for the background pass
/// and the inline flush-before-emit alike, answering the seq of the last
/// effect record it shipped. The caller holds the buffer lock, which is what
/// makes the seqs the drain assigned the frames' own.
pub fn flush_one(
    buffer: &mut dyn FlushableBuffer,
    cell_identity: &[u8],
    change_seq: &AtomicU64,
    header: &HeaderTemplate,
    keeps_state: bool,
) -> Option<u64> {
    // Released only once this drain's frames are written: an input stops
    // holding its instance's processed prefix when its record is on the wire.
    let _holds = buffer.take_holds();
    if buffer.is_empty() {
        return None;
    }
    let first_seq = change_seq.load(Ordering::Relaxed);
    let (_count, frames) = buffer.drain_to_frames(cell_identity, change_seq, header);
    if !keeps_state {
        tracing::trace!(
            target: "flezha::flusher",
            "drain-and-discard {} frames (keeps_state = false)",
            frames.len(),
        );
        return None;
    }
    let record_seq = frames
        .iter()
        .rposition(|f| f.payload_id == crate::state_sink::CELL_EFFECT_RECORD_PAYLOAD_ID)
        .map(|index| first_seq + index as u64);
    for frame in frames {
        // Credit debit-on-send. Parks here (under the caller's buffer lock,
        // which is what keeps per-Cell seq order across the background and
        // inline drain paths) when the window is exhausted; a producer pushing
        // into this buffer then blocks on the lock — the emit-path park.
        crate::credit::global().acquire(frame.bytes.len());
        crate::state_sink::send(frame.payload_id, frame.bytes);
    }
    record_seq
}

/// One `cell_effect_record` frame from a serialized body, stamped
/// `format_id = 2`.
pub fn build_effect_record_frame(
    cell_identity: &[u8],
    seq: u64,
    header: &HeaderTemplate,
    body: &EffectRecordBody,
) -> Vec<u8> {
    let body_bytes =
        postcard::to_stdvec(body).expect("postcard serialization of EffectRecordBody cannot fail");
    let effect_header = HeaderTemplate {
        format_id: crate::header::FORMAT_ID_EFFECT_RECORD,
        ..*header
    };
    let header_bytes = effect_header.stamp(&body_bytes);
    build_cell_frame(cell_identity, seq, &header_bytes, &body_bytes)
}

/// Frame encoded change bodies plus a trailing timer-ops record — the drain
/// tail every buffer kind produces.
pub fn frame_change_bodies(
    bodies: Vec<Vec<u8>>,
    timer_ops: Vec<crate::schema::TimerOp>,
    cell_identity: &[u8],
    change_seq: &AtomicU64,
    header: &HeaderTemplate,
) -> Vec<FlushFrame> {
    let mut frames: Vec<FlushFrame> = Vec::with_capacity(bodies.len() + 1);
    for body in bodies {
        let seq = change_seq.fetch_add(1, Ordering::Relaxed);
        let header_bytes = header.stamp(&body);
        frames.push(FlushFrame {
            payload_id: crate::state_sink::CELL_STATE_CHANGE_PAYLOAD_ID,
            bytes: build_cell_frame(cell_identity, seq, &header_bytes, &body),
        });
    }
    if !timer_ops.is_empty() {
        let seq = change_seq.fetch_add(1, Ordering::Relaxed);
        frames.push(FlushFrame {
            payload_id: crate::state_sink::CELL_STATE_CHANGE_PAYLOAD_ID,
            bytes: build_cell_timer_ops_frame(cell_identity, seq, header, &timer_ops),
        });
    }
    frames
}

/// The inverse of `flusher::encode_cell_identity`.
pub(crate) fn decode_cell_identity(bytes: &[u8]) -> Option<(String, String, String)> {
    let take = |offset: &mut usize, len: usize| -> Option<String> {
        let end = offset.checked_add(len)?;
        let slice = bytes.get(*offset..end)?;
        *offset = end;
        std::str::from_utf8(slice).ok().map(str::to_owned)
    };

    let mut offset = 0usize;
    let class_len = *bytes.first()? as usize;
    offset += 1;
    let class = take(&mut offset, class_len)?;

    let tasklet_len = *bytes.get(offset)? as usize;
    offset += 1;
    let tasklet = take(&mut offset, tasklet_len)?;

    let key_len = u16::from_be_bytes([*bytes.get(offset)?, *bytes.get(offset + 1)?]) as usize;
    offset += 2;
    let key = take(&mut offset, key_len)?;

    if offset == bytes.len() {
        Some((class, tasklet, key))
    } else {
        None
    }
}

#[cfg(test)]
#[path = "flusher_tests.rs"]
mod wake_tests;

#[cfg(test)]
mod identity_tests {
    use super::{decode_cell_identity, encode_cell_identity};

    #[test]
    fn round_trips_the_identity_a_restore_names() {
        let encoded = encode_cell_identity("ohlc#p1", "candle_tasklet", "BTC-USD");

        assert_eq!(
            decode_cell_identity(&encoded),
            Some((
                "ohlc#p1".to_string(),
                "candle_tasklet".to_string(),
                "BTC-USD".to_string()
            ))
        );
    }

    #[test]
    fn refuses_a_truncated_or_over_long_identity() {
        let encoded = encode_cell_identity("class", "tasklet", "key");

        assert_eq!(decode_cell_identity(&encoded[..encoded.len() - 1]), None);

        let mut trailing = encoded.clone();
        trailing.push(0);
        assert_eq!(decode_cell_identity(&trailing), None);
    }
}
