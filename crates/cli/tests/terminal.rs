//! `flz` on a terminal: the style it asks for, the picker, the question an
//! irreversible verb asks, and the terminal it leaves behind. Each case runs
//! the binary on a pseudo-terminal against the stand-in controller and reads
//! what it sent.

mod common;

use std::io::Read;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::{Reply, Shim};
use serde_json::{json, Value};

const FLZ_BIN: &str = env!("CARGO_BIN_EXE_flz");
const ECHOING: &str = "#!/bin/sh\nexit 0\n";

/// How a run on a pseudo-terminal ended.
struct Ran {
    code: i32,
    screen: String,
    /// Whether the terminal was back in its cooked, echoing mode afterwards.
    restored: bool,
}

/// Run `cmd` with stdin, stdout and stderr on one pseudo-terminal of 100x30,
/// writing each of `keys` after its pause.
fn on_terminal(mut cmd: Command, keys: &[(u64, &[u8])]) -> Ran {
    let (mut master, mut slave): (RawFd, RawFd) = (0, 0);
    let mut size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: openpty writes the two descriptors and reads the size given.
    // macOS declares the last two pointers mutable, Linux const; both accept these.
    let opened = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut size,
        )
    };
    assert_eq!(opened, 0, "openpty");
    let stdio = || {
        // SAFETY: dup of a descriptor this test owns; the copy is handed over.
        Stdio::from(unsafe { OwnedFd::from_raw_fd(libc::dup(slave)) })
    };
    cmd.env("TERM", "xterm")
        .stdin(stdio())
        .stdout(stdio())
        .stderr(stdio());
    let mut child = cmd.spawn().expect("flz runs");
    // The command holds copies of the slave; the reader sees the end only once
    // every copy outside the child is closed.
    drop(cmd);

    // SAFETY: the master is this test's; the reader owns it from here.
    let mut reader = unsafe { std::fs::File::from_raw_fd(master) };
    let writer = reader.try_clone().expect("master");
    let screen = thread::spawn(move || {
        let mut out = Vec::new();
        let mut chunk = [0u8; 4096];
        while let Ok(n @ 1..) = reader.read(&mut chunk) {
            out.extend_from_slice(&chunk[..n]);
        }
        String::from_utf8_lossy(&out).into_owned()
    });

    let mut writer = writer;
    for (pause, bytes) in keys {
        thread::sleep(Duration::from_millis(*pause));
        std::io::Write::write_all(&mut writer, bytes).expect("type");
    }

    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait") {
            break status;
        }
        if started.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            panic!("flz did not end on the terminal");
        }
        thread::sleep(Duration::from_millis(20));
    };

    // SAFETY: tcgetattr only writes the struct it is handed.
    let restored = unsafe {
        let mut mode: libc::termios = std::mem::zeroed();
        libc::tcgetattr(slave, &mut mode) == 0
            && mode.c_lflag & libc::ICANON != 0
            && mode.c_lflag & libc::ECHO != 0
    };
    // SAFETY: closing the last slave lets the reader see the end.
    unsafe { libc::close(slave) };
    drop(writer);
    Ran {
        code: status.code().unwrap_or(-1),
        screen: screen.join().expect("reader"),
        restored,
    }
}

/// A stand-in controller holding 300 relays: `Relay.list` answers one page
/// of those holding every word of the text filter, any other door exit 0.
fn fleet() -> Shim {
    let ids: Vec<String> = ["temperature", "humidity"]
        .iter()
        .flat_map(|k| ["eu-west", "us-east", "ap-south"].map(|r| (k, r)))
        .flat_map(|(k, r)| (1..=50).map(move |n| format!("{k}-{r}-{n:02}")))
        .collect();
    Shim::new(FLZ_BIN, ECHOING).serving(move |_, request| {
        if request["name"] != "Relay.list" {
            return Reply::ok();
        }
        let page = &request["args"][1];
        let words: Vec<String> = page["filter"]["text"]
            .as_str()
            .unwrap_or_default()
            .split_whitespace()
            .map(String::from)
            .collect();
        let kept: Vec<&String> = ids
            .iter()
            .filter(|id| words.iter().all(|w| id.contains(w.as_str())))
            .collect();
        let limit = page["limit"].as_u64().unwrap_or(500) as usize;
        let rows: Vec<Value> = (kept.iter().take(limit))
            .map(|id| json!({ "id": id, "health": "healthy" }))
            .collect();
        Reply::Answer {
            stdout: json!({ "rows": rows, "total": kept.len(), "unreachable": [] }).to_string(),
            stderr: String::new(),
            code: 0,
        }
    })
}

/// The fixture's `flz` for a terminal run, with no `NO_COLOR` inherited.
fn terminal(shim: &Shim) -> Command {
    let mut cmd = shim.cmd();
    cmd.env_remove("NO_COLOR");
    cmd
}

fn named<'a>(requests: &'a [Value], name: &str) -> Vec<&'a Value> {
    requests.iter().filter(|r| r["name"] == name).collect()
}

#[test]
fn the_picker_searches_one_page_at_a_time_and_stops_the_chosen_relay() {
    let shim = fleet();
    let mut cmd = terminal(&shim);
    cmd.args(["relay", "stop", "-n", "sensors"]);
    let ran = on_terminal(cmd, &[(800, b"west temp"), (600, b"\x1b[B"), (300, b"\r")]);

    assert_eq!(ran.code, 0, "{}", ran.screen);
    assert!(ran.restored, "the terminal was left raw");
    let requests = shim.requests();
    let lists = named(&requests, "Relay.list");
    assert!(lists
        .iter()
        .all(|r| r["args"][1]["limit"].as_u64() <= Some(50)));
    // The whole burst of typing is one search after the first page.
    assert_eq!(lists.len(), 2, "{lists:#?}");
    assert_eq!(lists[1]["args"][1]["filter"]["text"], "west temp");
    let stops = named(&requests, "Relay.stop");
    assert_eq!(stops.len(), 1);
    assert_eq!(
        stops[0]["args"],
        json!(["sensors", "temperature-eu-west-02"])
    );
}

#[test]
fn esc_and_ctrl_c_cancel_with_nothing_sent_and_the_terminal_restored() {
    for key in [&b"\x1b"[..], b"\x03"] {
        let shim = fleet();
        let mut cmd = terminal(&shim);
        cmd.args(["relay", "stop"]);
        let ran = on_terminal(cmd, &[(800, key)]);
        assert_eq!(ran.code, 130, "{}", ran.screen);
        assert!(ran.restored, "the terminal was left raw after {key:?}");
        assert!(named(&shim.requests(), "Relay.stop").is_empty());
        assert!(ran.screen.contains("cancelled, nothing changed"));
    }
}

#[test]
fn an_irreversible_verb_asks_on_a_terminal_and_never_off_one() {
    let asked = |answer: &[u8], extra: &[&str]| {
        let shim = fleet();
        let mut cmd = terminal(&shim);
        cmd.args(["namespace", "delete", "ghost"]).args(extra);
        let ran = on_terminal(cmd, &[(600, answer)]);
        (ran, named(&shim.requests(), "Namespace.delete").len())
    };

    let (kept, sent) = asked(b"\r", &[]);
    assert_eq!((kept.code, sent), (130, 0), "{}", kept.screen);
    assert!(kept.screen.contains("Delete namespace ghost?"));
    assert!(kept.screen.contains("Kept, nothing changed."));

    let (yes, sent) = asked(b"y\r", &[]);
    assert_eq!((yes.code, sent), (0, 1), "{}", yes.screen);

    let (ahead, sent) = asked(b"", &["--yes"]);
    assert_eq!((ahead.code, sent), (0, 1), "{}", ahead.screen);
    assert!(!ahead.screen.contains("[y/N]"));

    let shim = fleet();
    let piped = shim.run(&["namespace", "delete", "ghost"]);
    assert_eq!(piped.status.code(), Some(0));
    assert_eq!(named(&shim.requests(), "Namespace.delete").len(), 1);
}

#[test]
fn a_terminal_asks_for_the_rich_style_and_draws_a_failure_as_a_panel() {
    let shim = Shim::new(FLZ_BIN, ECHOING).serving(|_, _| Reply::Answer {
        stdout: String::new(),
        stderr: "{\"error\":{\"code\":\"relay.not_found\",\"class\":\"not_found\",\"message\":\"relay 'x' is not running in namespace 'n'\",\"details\":{},\"hint\":\"flz relay list --namespace n\"}}\n".into(),
        code: 5,
    });
    let mut cmd = terminal(&shim);
    cmd.args(["relay", "diagnose", "x", "-n", "n"]);
    let ran = on_terminal(cmd, &[]);
    assert_eq!(ran.code, 5);
    assert!(ran.screen.contains("Error · not_found"), "{}", ran.screen);
    let opts = &shim.requests()[0]["opts"];
    assert_eq!(
        (&opts["style"], &opts["errors"]),
        (&json!("rich"), &json!("panel"))
    );
    assert!(opts["width"].as_u64().is_some());

    let piped = shim.run(&["relay", "diagnose", "x", "-n", "n"]);
    assert_eq!(piped.status.code(), Some(5));
    let opts = &shim.requests()[0]["opts"];
    assert!(
        opts.get("style").is_none() && opts.get("errors").is_none(),
        "{opts}"
    );
}

#[test]
fn no_color_on_a_terminal_asks_for_the_plain_style() {
    let shim = fleet();
    let mut cmd = terminal(&shim);
    cmd.args(["relay", "list"]).env("NO_COLOR", "1");
    assert_eq!(on_terminal(cmd, &[]).code, 0);
    let opts = &shim.requests()[0]["opts"];
    assert!(opts.get("style").is_none(), "{opts}");
}
