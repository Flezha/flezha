use std::sync::Arc;
use std::thread;
use std::time::Duration;

use super::entry::encode_key;
use super::stripe::Op;
use super::CellLog;

const SEGMENT: u64 = 64 * 1024;

fn frame(seq: u64, body: &[u8]) -> Vec<u8> {
    let mut out = seq.to_be_bytes().to_vec();
    out.extend_from_slice(&(16 + body.len() as u32).to_be_bytes());
    out.extend_from_slice(&[0; 16]);
    out.extend_from_slice(body);
    let crc = crc32fast::hash(&out[12..]);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

fn frames(seqs: impl IntoIterator<Item = u64>) -> Vec<u8> {
    seqs.into_iter()
        .flat_map(|s| frame(s, &s.to_be_bytes()))
        .collect()
}

fn key(n: usize) -> Vec<u8> {
    encode_key(b"Relay", b"t", format!("k{n}").as_bytes())
}

fn open(dir: &std::path::Path, stripes: usize) -> CellLog {
    CellLog::open(dir, stripes, SEGMENT).unwrap().0
}

fn seqs(log: &CellLog, key: &[u8]) -> Vec<u64> {
    let Ok(bytes) = log.read(key, i64::MIN, i64::MAX) else {
        panic!("read refused")
    };
    let mut out = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        out.push(u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap()));
        at += super::entry::frame_size(&bytes[at..]).unwrap();
    }
    out
}

fn sync_all(log: &CellLog) {
    for stripe in &log.stripes {
        stripe.sync_wait().unwrap();
    }
}

#[test]
fn concurrent_appends_on_one_stripe_read_back_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let log = Arc::new(open(dir.path(), 1));
    let writers: Vec<_> = (0..8)
        .map(|n| {
            let log = Arc::clone(&log);
            thread::spawn(move || {
                for seq in 0..300 {
                    log.append(&key(n), Op::Records(&frame(seq, &[n as u8; 40])))
                        .unwrap();
                }
            })
        })
        .collect();
    writers.into_iter().for_each(|w| w.join().unwrap());
    sync_all(&log);
    for n in 0..8 {
        assert_eq!(
            seqs(&log, &key(n)),
            (0..300).collect::<Vec<_>>(),
            "cell {n}"
        );
    }
    let rolled = std::fs::read_dir(dir.path().join("_log/0"))
        .unwrap()
        .count();
    assert!(rolled > 2, "the appends filled more than one segment");

    log.close();
    let reopened = open(dir.path(), 1);
    for n in 0..8 {
        assert_eq!(seqs(&reopened, &key(n)), (0..300).collect::<Vec<_>>());
    }
}

#[test]
fn a_sparse_cell_reads_back_through_short_runs() {
    let dir = tempfile::tempdir().unwrap();
    let log = open(dir.path(), 1);
    for seq in 0..40 {
        log.append(&key(1), Op::Records(&frame(seq, b"sparse")))
            .unwrap();
        for _ in 0..30 {
            log.append(&key(2), Op::Records(&frame(seq, &[7; 100])))
                .unwrap();
        }
    }
    let extents = log.shared.index.extents(&key(1));
    assert!(extents.len() > 1, "the gaps split the sparse Cell's run");
    assert!(extents
        .iter()
        .all(|e| e.end_off - e.first_off < 2 * super::segment::RUN_GAP));
    assert_eq!(seqs(&log, &key(1)), (0..40).collect::<Vec<_>>());
}

#[test]
fn a_zero_filled_record_survives_a_crash_scan() {
    let dir = tempfile::tempdir().unwrap();
    let log = CellLog::open(dir.path(), 1, 16 << 20).unwrap().0;
    let big = vec![0u8; 9 << 20];
    log.append(&key(1), Op::Records(&frame(1, &big))).unwrap();
    log.append(&key(1), Op::Records(&frame(2, b"after")))
        .unwrap();
    sync_all(&log);
    std::mem::forget(log);
    let reopened = CellLog::open(dir.path(), 1, 16 << 20).unwrap().0;
    assert_eq!(seqs(&reopened, &key(1)), vec![1, 2]);
}

#[test]
fn a_spare_made_late_is_not_used_behind_a_newer_segment() {
    // The first append at a different moment of the first spare's creation.
    for wait_us in [50, 100, 200, 400] {
        let dir = tempfile::tempdir().unwrap();
        let log = open(dir.path(), 1);
        thread::sleep(Duration::from_micros(wait_us));
        let (first, _) = log.append(&key(1), Op::Records(&frames(0..1))).unwrap();
        sync_all(&log);
        let mut last = first;
        while last == first {
            (last, _) = log
                .append(&key(1), Op::Records(&frame(1, &[0; 8192])))
                .unwrap();
        }
        assert!(last > first, "segment {last} was used after {first}");
    }
}

#[test]
fn a_record_that_rots_after_the_open_refuses_the_read_from_it() {
    let dir = tempfile::tempdir().unwrap();
    let log = open(dir.path(), 1);
    log.append(&key(1), Op::Records(&frames(0..3))).unwrap();
    // Cold behind a sealed segment, for a reclaim to copy forward.
    for seq in 0..400 {
        log.append(&key(2), Op::Records(&frame(seq, &[0; 200])))
            .unwrap();
    }
    log.append(&key(2), Op::Cut(399)).unwrap();
    sync_all(&log);

    let rotten = frame(1, &1u64.to_be_bytes());
    let mut segs: Vec<_> = std::fs::read_dir(dir.path().join("_log/0"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    segs.sort();
    let mut bytes = std::fs::read(&segs[0]).unwrap();
    let at = bytes
        .windows(rotten.len())
        .position(|w| w == rotten)
        .unwrap();
    bytes[at + rotten.len() - 1] ^= 0xFF;
    std::fs::write(&segs[0], bytes).unwrap();

    match log.read(&key(1), i64::MIN, i64::MAX) {
        Err(super::Read::Refused(refusal)) => assert_eq!(refusal.seq, 1),
        _ => panic!("a rotten record read as the end of the Cell"),
    }
    // Copying it forward would keep only the records before it.
    assert!(log.reclaim(Duration::ZERO).is_err());
    assert!(segs[0].exists());
    assert!(log.read(&key(1), i64::MIN, i64::MAX).is_err());
}

#[test]
fn a_sync_covers_exactly_what_was_appended_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let log = open(dir.path(), 1);
    let first = log.append(&key(1), Op::Records(&frames(1..=3))).unwrap();
    let upto = log.stripes[0].sync_wait().unwrap();
    assert_eq!(upto, first);
    let later = log.append(&key(1), Op::Records(&frames(4..=4))).unwrap();
    assert!(later > upto);

    // A crash: nothing seals, nothing more is written. What the sync covered is
    // on disk; the append after it never was.
    std::mem::forget(log);
    let reopened = open(dir.path(), 1);
    assert_eq!(seqs(&reopened, &key(1)), vec![1, 2, 3]);
}

#[test]
fn a_crashed_segment_scans_and_then_reads_from_its_seal() {
    let dir = tempfile::tempdir().unwrap();
    let log = open(dir.path(), 2);
    for n in 0..4 {
        log.append(&key(n), Op::Records(&frames(0..10))).unwrap();
    }
    sync_all(&log);
    std::mem::forget(log);
    let (reopened, found) = CellLog::open(dir.path(), 2, SEGMENT).unwrap();
    assert!(found.refused.is_empty());
    for n in 0..4 {
        assert_eq!(seqs(&reopened, &key(n)), (0..10).collect::<Vec<_>>());
    }
    reopened.close();
    let again = open(dir.path(), 2);
    assert_eq!(seqs(&again, &key(3)), (0..10).collect::<Vec<_>>());
}

#[test]
fn controls_hold_across_a_reopen_with_another_stripe_count() {
    let dir = tempfile::tempdir().unwrap();
    let log = open(dir.path(), 8);
    let (a, b, gone) = (key(1), key(2), key(3));
    log.append(&a, Op::Records(&frames(1..=10))).unwrap();
    log.append(&a, Op::Rewind(6)).unwrap();
    log.append(&a, Op::Records(&frames(7..=9))).unwrap();
    log.append(&a, Op::Cut(2)).unwrap();
    log.append(&gone, Op::Records(&frames(1..=2))).unwrap();
    log.append(&gone, Op::Drop).unwrap();
    log.append(&b, Op::Records(&frames(1..=1))).unwrap();
    sync_all(&log);
    log.close();

    let log = open(dir.path(), 4);
    assert_eq!(seqs(&log, &a), vec![3, 4, 5, 6, 7, 8, 9]);
    assert!(seqs(&log, &gone).is_empty());
    log.append(&a, Op::Cut(5)).unwrap();
    let renamed = key(9);
    log.rename(&b, &renamed).unwrap();
    sync_all(&log);
    log.close();

    let log = open(dir.path(), 4);
    assert_eq!(seqs(&log, &a), vec![6, 7, 8, 9]);
    assert!(seqs(&log, &b).is_empty());
    assert_eq!(seqs(&log, &renamed), vec![1]);
    assert_eq!(log.keys(None).len(), 2);
}

#[test]
fn reclaim_copies_a_cold_record_forward_before_deleting_its_segment() {
    let dir = tempfile::tempdir().unwrap();
    let log = open(dir.path(), 1);
    let (cold, busy) = (key(1), key(2));
    log.append(&cold, Op::Records(&frames(1..=1))).unwrap();
    for seq in 0..400 {
        log.append(&busy, Op::Records(&frame(seq, &[0; 200])))
            .unwrap();
    }
    log.append(&busy, Op::Cut(399)).unwrap();
    sync_all(&log);

    let (deleted, copied) = log.reclaim(Duration::ZERO).unwrap();
    assert!(
        copied >= 1 && deleted >= 1,
        "copied {copied}, deleted {deleted}"
    );
    assert_eq!(seqs(&log, &cold), vec![1]);

    log.close();
    let reopened = open(dir.path(), 1);
    assert_eq!(seqs(&reopened, &cold), vec![1]);
    assert!(seqs(&reopened, &busy).is_empty());
}

#[test]
fn a_crash_between_copy_and_delete_reads_the_record_once() {
    let dir = tempfile::tempdir().unwrap();
    let log = open(dir.path(), 1);
    let cold = key(1);
    log.append(&cold, Op::Records(&frames(1..=2))).unwrap();
    for seq in 0..400 {
        log.append(&key(2), Op::Records(&frame(seq, &[0; 200])))
            .unwrap();
    }
    sync_all(&log);
    // The oldest sealed segment: a sealed one is cut to its footer, a current
    // or spare one keeps its preallocated size.
    let first = std::fs::read_dir(dir.path().join("_log/0"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| std::fs::metadata(p).unwrap().len() < SEGMENT)
        .min()
        .unwrap();
    let kept = std::fs::read(&first).unwrap();
    log.append(&key(2), Op::Cut(399)).unwrap();
    sync_all(&log);
    log.reclaim(Duration::ZERO).unwrap();
    log.close();

    // The old segment back, as if the delete had not happened.
    std::fs::write(&first, kept).unwrap();
    let reopened = open(dir.path(), 1);
    assert_eq!(seqs(&reopened, &cold), vec![1, 2]);
}

#[test]
fn a_full_disk_refuses_the_append_that_needs_a_segment_and_recovers() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let stripe_dir = dir.path().join("_log/0");
    std::fs::create_dir_all(&stripe_dir).unwrap();
    std::fs::set_permissions(&stripe_dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    let log = open(dir.path(), 1);
    let refused = log.append(&key(1), Op::Records(&frames(1..=1)));
    std::fs::set_permissions(&stripe_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    if refused.is_ok() {
        return; // running as root: permissions do not refuse
    }
    assert_eq!(refused, Err("eacces".to_string()));
    log.append(&key(1), Op::Records(&frames(1..=1))).unwrap();
    sync_all(&log);
    assert_eq!(seqs(&log, &key(1)), vec![1]);
}
