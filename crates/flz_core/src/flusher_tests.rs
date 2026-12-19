//! The flusher wakes on a change: which Cells a pass takes, and when.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::{
    decode_cell_identity, encode_cell_identity, CellFlusher, EffectBuffer, FlushBuffer,
    FlusherEntryId, RawBodies,
};
use crate::header::HeaderTemplate;
use crate::prefix::{PrefixLedger, PROCESSED_PREFIX_PAYLOAD_ID};
use crate::util::wait_until;

const WAIT: Duration = Duration::from_secs(10);

struct Cell {
    id: FlusherEntryId,
    identity: Vec<u8>,
    buffer: Arc<FlushBuffer>,
    seq: Arc<AtomicU64>,
    deferred: Arc<AtomicBool>,
}

fn cell(flusher: &Arc<CellFlusher>, class: &str, key: usize) -> Cell {
    let identity = encode_cell_identity(class, "t", &key.to_string());
    let buffer = FlushBuffer::new(Box::<EffectBuffer<RawBodies>>::default());
    let seq = Arc::new(AtomicU64::new(0));
    let deferred = Arc::new(AtomicBool::new(false));
    let id = flusher.register(
        Arc::new(identity.clone()),
        None,
        Arc::clone(&buffer),
        true,
        Arc::clone(&seq),
        HeaderTemplate::new(1, 1),
        Arc::clone(&deferred),
    );
    Cell {
        id,
        identity,
        buffer,
        seq,
        deferred,
    }
}

/// What a settle does: one change into the buffer, under its lock.
fn push(cell: &Cell, body: Vec<u8>) {
    let mut buffer = cell.buffer.lock_recover();
    let raw = buffer
        .as_any_mut()
        .downcast_mut::<EffectBuffer<RawBodies>>();
    raw.expect("a raw buffer").changes.push(body);
}

/// `(identity, seq, body, when)` of every Cell frame of `class` the sink
/// takes; hold the sink's test guard.
type Shipped = Arc<Mutex<Vec<(Vec<u8>, u64, Vec<u8>, Instant)>>>;

fn capture(class: &'static str) -> Shipped {
    let shipped: Shipped = Arc::default();
    let seen = Arc::clone(&shipped);
    crate::state_sink::install_global_sink(Arc::new(move |_payload_id: &str, frame: &[u8]| {
        let split = crate::test_support::split_cell_frame(frame);
        if let Some(f) =
            split.filter(|f| decode_cell_identity(f.identity).is_some_and(|(c, _, _)| c == class))
        {
            let entry = (f.identity.to_vec(), f.seq, f.body.to_vec(), Instant::now());
            seen.lock().unwrap().push(entry);
        }
        Ok(())
    }));
    shipped
}

fn shipped_count(shipped: &Shipped) -> usize {
    shipped.lock().unwrap().len()
}

fn running(linger_ms: u64) -> (Arc<CellFlusher>, JoinHandle<()>) {
    let flusher = CellFlusher::new(linger_ms);
    let runner = Arc::clone(&flusher);
    (flusher, thread::spawn(move || runner.run_loop()))
}

fn stop(flusher: Arc<CellFlusher>, handle: JoinHandle<()>) {
    flusher.shutdown.store(true, Ordering::Release);
    flusher.queue(FlusherEntryId(u64::MAX));
    handle.join().expect("the flusher thread ends");
}

/// The change itself wakes an idle flusher; nothing walks the Cells.
#[test]
fn a_single_change_ships_without_waiting_for_a_linger() {
    let _sink = crate::state_sink::test_guard();
    let shipped = capture("wake_one");
    let (flusher, handle) = running(0);
    let cell = cell(&flusher, "wake_one", 0);

    push(&cell, b"a".to_vec());

    assert!(
        wait_until(WAIT, Duration::ZERO, || shipped_count(&shipped) == 1),
        "never shipped"
    );
    assert_eq!(cell.seq.load(Ordering::Acquire), 1);
    stop(flusher, handle);
    crate::state_sink::reset_for_test();
}

/// Of 100 000 registered Cells, a pass takes the three that changed, each
/// once however many changes it took.
#[test]
fn a_pass_takes_only_the_cells_that_changed() {
    let _sink = crate::state_sink::test_guard();
    let shipped = capture("wake_few");
    let flusher = CellFlusher::new(0);
    let cells: Vec<Cell> = (0..100_000)
        .map(|k| cell(&flusher, "wake_few", k))
        .collect();
    let changed = [7, 50_000, 99_999];
    for &key in &changed {
        push(&cells[key], vec![1]);
    }
    push(&cells[7], vec![2]);

    let taken = flusher.wait_for_work(false);
    assert_eq!(taken, changed.map(|key| cells[key].id).to_vec());
    flusher.pass(taken);

    assert_eq!(shipped_count(&shipped), 4);
    for (key, cell) in cells.iter().enumerate() {
        let expected = if changed.contains(&key) {
            1 + (key == 7) as u64
        } else {
            0
        };
        assert_eq!(cell.seq.load(Ordering::Acquire), expected, "cell {key}");
    }
    crate::state_sink::reset_for_test();
}

/// Many threads pushing to many Cells while the flusher drains: every change
/// ships exactly once, in its Cell's order, under that Cell's consecutive seqs.
#[test]
fn concurrent_pushes_ship_every_change_once_in_seq_order() {
    const THREADS: usize = 8;
    const CELLS: usize = 16;
    const PUSHES: u32 = 200;
    let _sink = crate::state_sink::test_guard();
    let shipped = capture("wake_storm");
    let (flusher, handle) = running(0);
    let cells: Vec<Cell> = (0..THREADS * CELLS)
        .map(|key| cell(&flusher, "wake_storm", key))
        .collect();

    thread::scope(|scope| {
        for own in cells.chunks(CELLS) {
            scope.spawn(move || {
                for n in 0..PUSHES {
                    own.iter()
                        .for_each(|cell| push(cell, n.to_be_bytes().to_vec()));
                }
            });
        }
    });

    let total = THREADS * CELLS * PUSHES as usize;
    assert!(
        wait_until(WAIT, Duration::ZERO, || shipped_count(&shipped) >= total),
        "changes left behind"
    );
    let shipped = shipped.lock().unwrap();
    assert_eq!(shipped.len(), total, "a change shipped twice");
    let expected: Vec<(u64, Vec<u8>)> = (0..PUSHES)
        .map(|n| (n as u64, n.to_be_bytes().to_vec()))
        .collect();
    for cell in &cells {
        let own: Vec<(u64, Vec<u8>)> = shipped
            .iter()
            .filter(|(identity, ..)| *identity == cell.identity)
            .map(|(_, seq, body, _)| (*seq, body.clone()))
            .collect();
        assert_eq!(own, expected);
    }
    drop(shipped);
    stop(flusher, handle);
    crate::state_sink::reset_for_test();
}

/// A linger spaces passes: the second of two changes ships no sooner than
/// the linger after the first woke the flusher.
#[test]
fn a_linger_spaces_passes() {
    let _sink = crate::state_sink::test_guard();
    let shipped = capture("wake_linger");
    let (flusher, handle) = running(20);
    let cell = cell(&flusher, "wake_linger", 0);

    let woke = Instant::now();
    push(&cell, vec![1]);
    assert!(wait_until(WAIT, Duration::ZERO, || shipped_count(&shipped) == 1));
    push(&cell, vec![2]);
    assert!(wait_until(WAIT, Duration::ZERO, || shipped_count(&shipped) == 2));

    let second = shipped.lock().unwrap()[1].3;
    assert!(
        second - woke >= Duration::from_millis(20),
        "{:?}",
        second - woke
    );
    stop(flusher, handle);
    crate::state_sink::reset_for_test();
}

/// A Cell skipped while it owes an undelivered push ships once the push
/// lands and wakes it.
#[test]
fn a_cell_skipped_for_a_deferred_push_ships_once_woken() {
    let _sink = crate::state_sink::test_guard();
    let shipped = capture("wake_deferred");
    let flusher = CellFlusher::new(0);
    let cell = cell(&flusher, "wake_deferred", 0);
    cell.deferred.store(true, Ordering::Release);

    push(&cell, vec![1]);
    let taken = flusher.wait_for_work(false);
    flusher.pass(taken);
    assert_eq!(shipped_count(&shipped), 0, "shipped ahead of its push");

    cell.deferred.store(false, Ordering::Release);
    cell.buffer.wake();
    let taken = flusher.wait_for_work(false);
    assert_eq!(taken, vec![cell.id]);
    flusher.pass(taken);
    assert_eq!(shipped_count(&shipped), 1);
    crate::state_sink::reset_for_test();
}

/// The markers of `instance` the sink takes; the first `refuse` are refused.
fn markers(instance: &str, refuse: usize) -> Arc<Mutex<Vec<u64>>> {
    let markers = Arc::new(Mutex::new(Vec::new()));
    let (seen, identity) = (Arc::clone(&markers), encode_cell_identity(instance, "", ""));
    let refused = AtomicU64::new(0);
    crate::state_sink::install_global_sink(Arc::new(move |payload_id: &str, frame: &[u8]| {
        let split = crate::test_support::split_cell_frame(frame);
        let Some(marker) = split.filter(|f| {
            payload_id == PROCESSED_PREFIX_PAYLOAD_ID && f.identity == identity.as_slice()
        }) else {
            return Ok(());
        };
        if refused.fetch_add(1, Ordering::Relaxed) < refuse as u64 {
            return Err(super::SendError::TransportDown("refused".into()));
        }
        seen.lock().unwrap().push(marker.seq);
        Ok(())
    }));
    markers
}

/// An input that settles into no record still moves its instance's prefix:
/// releasing its hold wakes the flusher, which reports it; a marker the wire
/// refuses is sent again with no further move.
#[test]
fn a_released_hold_reports_its_prefix_retrying_a_refused_marker() {
    for (instance, refuse) in [("wake_prefix", 0), ("wake_prefix_refused", 1)] {
        let _sink = crate::state_sink::test_guard();
        let markers = markers(instance, refuse);
        let flusher = CellFlusher::instance();
        let ledger = PrefixLedger::new(Arc::from(instance));
        flusher.watch_prefix(&ledger);

        drop(ledger.hold(4));

        assert!(
            wait_until(WAIT, Duration::ZERO, || markers
                .lock()
                .unwrap()
                .contains(&4)),
            "{instance}: no marker"
        );
        flusher.forget_prefix(&ledger);
        crate::state_sink::reset_for_test();
    }
}
