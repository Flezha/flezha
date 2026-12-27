//! Everything `flz` does with a terminal, and the one place it decides whether
//! a person is at one.
//!
//! Off a terminal `flz` writes what it always wrote and never waits for input,
//! so a script or a CI job reads the same bytes it read before. On one it may
//! ask for the rich style, draw a spinner and a failure's panel on stderr, ask
//! a y/N question, and run the picker in raw mode.

use std::io::{self, BufRead, IsTerminal, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use flz_transport::errors::FlezhaError;

use crate::help::wrap_lines;

/// `NO_COLOR` set to anything, or a terminal that cannot draw.
fn plain_env() -> bool {
    std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()) || dumb()
}

fn dumb() -> bool {
    std::env::var("TERM").is_ok_and(|term| term == "dumb")
}

/// Whether stdout is a person's terminal that takes the rich style.
pub(crate) fn rich_out() -> bool {
    io::stdout().is_terminal() && !plain_env()
}

/// Whether stderr is a person's terminal that takes a spinner and a panel.
pub(crate) fn rich_err() -> bool {
    io::stderr().is_terminal() && !plain_env()
}

/// Whether `flz` may ask: stdin, stdout and stderr are all terminals that can
/// move the cursor. Colour is a separate choice, so `NO_COLOR` does not stop
/// a question.
pub(crate) fn interactive() -> bool {
    io::stdin().is_terminal() && io::stdout().is_terminal() && io::stderr().is_terminal() && !dumb()
}

/// Whether a picker may open: `interactive`, on a terminal large enough for
/// its frame.
pub(crate) fn can_pick() -> bool {
    let (cols, rows) = size();
    interactive() && cols >= 80 && rows >= 20
}

/// The terminal's columns and rows, read from stderr.
pub(crate) fn size() -> (u16, u16) {
    let mut size = libc::winsize {
        ws_row: 0,
        ws_col: 0,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: TIOCGWINSZ only writes the struct it is handed.
    let read = unsafe { libc::ioctl(libc::STDERR_FILENO, libc::TIOCGWINSZ, &mut size) };
    if read == 0 && size.ws_col > 0 {
        (size.ws_col, size.ws_row)
    } else {
        (80, 24)
    }
}

pub(crate) const GREEN: &str = "32";
pub(crate) const YELLOW: &str = "33";
pub(crate) const RED: &str = "31";
pub(crate) const CYAN: &str = "36";
pub(crate) const DIM: &str = "2";
pub(crate) const BOLD: &str = "1";
pub(crate) const UNDERLINE: &str = "4";

/// `text` in the SGR style `code`, or as it is under `NO_COLOR`.
pub(crate) fn paint(text: &str, code: &str) -> String {
    if plain_env() {
        text.to_string()
    } else {
        format!("\x1b[{code}m{text}\x1b[0m")
    }
}

/// How many columns `text` takes once its escape sequences are left out.
pub(crate) fn width(text: &str) -> usize {
    let mut cols = 0;
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            cols += 1;
        }
    }
    cols
}

const SPIN: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];

/// A spinner on stderr while nothing has arrived yet. It shows only after a
/// short delay, so a quick answer never flickers, and it erases its line when
/// dropped.
pub(crate) struct Spinner {
    stop: Arc<AtomicBool>,
    drawer: Option<JoinHandle<()>>,
}

impl Spinner {
    /// A spinner labelled `label`, or `None` when stderr takes none.
    pub(crate) fn start(label: &str) -> Option<Spinner> {
        if !rich_err() {
            return None;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let label = label.trim_end_matches("...").to_string();
        let flag = stop.clone();
        let drawer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(150));
            let mut drawn = false;
            for frame in SPIN.iter().cycle() {
                if flag.load(Ordering::SeqCst) {
                    break;
                }
                eprint!("\r{} {}", paint(&frame.to_string(), CYAN), label);
                drawn = true;
                thread::sleep(Duration::from_millis(80));
            }
            if drawn {
                eprint!("\r\x1b[2K");
            }
        });
        Some(Spinner {
            stop,
            drawer: Some(drawer),
        })
    }
}

impl Drop for Spinner {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(drawer) = self.drawer.take() {
            let _ = drawer.join();
        }
    }
}

/// A failure drawn as one panel: its message, code, next command and exit code,
/// the same fields its text form carries.
pub(crate) fn panel(error: &FlezhaError) -> String {
    let (cols, _) = size();
    let room = (cols as usize).saturating_sub(8).max(40);
    let mut lines = wrap_lines(&error.message, room);
    lines.push(format!("{}  {}", paint("code", DIM), error.code));
    if let Some(hint) = &error.hint {
        // A usage line can be long; it wraps under its label like the message.
        for (i, part) in wrap_lines(hint, room.saturating_sub(6)).iter().enumerate() {
            let label = if i == 0 {
                paint("next", DIM)
            } else {
                "    ".to_string()
            };
            lines.push(format!("{label}  {}", paint(part, CYAN)));
        }
    }
    lines.push(format!("{}  {}", paint("exit", DIM), error.exit_code()));
    let title = format!("Error · {}", error.class.as_str());
    let inner = lines
        .iter()
        .map(|line| width(line) + 2)
        .chain([title.chars().count() + 3])
        .max()
        .unwrap_or(0);
    let rule = "─".repeat(inner - title.chars().count() - 3);
    let mut out = format!(
        "  {}{}{}\n",
        paint("╭─ ", RED),
        paint(&title, BOLD),
        paint(&format!(" {rule}╮"), RED)
    );
    for line in lines {
        let pad = " ".repeat(inner - 2 - width(&line));
        out.push_str(&format!(
            "  {} {line}{pad} {}\n",
            paint("│", RED),
            paint("│", RED)
        ));
    }
    out.push_str(&format!(
        "  {}",
        paint(&format!("╰{}╯", "─".repeat(inner)), RED)
    ));
    out
}

/// Ask `question` with a y/N answer on stderr, read on stdin: `true` only for
/// `y` or `yes`, in any case.
pub(crate) fn confirm(question: &str) -> bool {
    eprint!(
        "  {} {} {} ",
        paint("?", YELLOW),
        question,
        paint("[y/N]", DIM)
    );
    let _ = io::stderr().flush();
    let mut answer = String::new();
    if io::stdin().lock().read_line(&mut answer).is_err() {
        return false;
    }
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

/// One key the picker reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Key {
    Up,
    Down,
    PageUp,
    PageDown,
    Tab,
    Backspace,
    Enter,
    Esc,
    /// Ctrl-C or Ctrl-D, read as keys while the terminal is raw.
    Cancel,
    Char(char),
}

/// The keys `bytes` spell. An escape with nothing after it is Esc; a sequence
/// this reader does not know is dropped whole rather than typed.
pub(crate) fn keys(bytes: &[u8]) -> Vec<Key> {
    let mut out = Vec::new();
    let text = String::from_utf8_lossy(bytes);
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(match c {
            '\x1b' => match (chars.peek().copied(), chars.clone().nth(1)) {
                (Some('[' | 'O'), Some(code)) => {
                    chars.next();
                    chars.next();
                    match code {
                        'A' => Key::Up,
                        'B' => Key::Down,
                        '5' | '6' => {
                            if chars.peek() == Some(&'~') {
                                chars.next();
                            }
                            if code == '5' {
                                Key::PageUp
                            } else {
                                Key::PageDown
                            }
                        }
                        code if code.is_ascii_alphabetic() || code == '~' => continue,
                        _ => {
                            // Any other sequence ends at its final letter or `~`.
                            while let Some(&c) = chars.peek() {
                                chars.next();
                                if c.is_ascii_alphabetic() || c == '~' {
                                    break;
                                }
                            }
                            continue;
                        }
                    }
                }
                _ => Key::Esc,
            },
            '\r' | '\n' => Key::Enter,
            '\t' => Key::Tab,
            '\x7f' | '\x08' => Key::Backspace,
            '\x03' | '\x04' => Key::Cancel,
            c if c.is_control() => continue,
            c => Key::Char(c),
        });
    }
    out
}

/// The terminal in raw mode, with the cursor hidden, until dropped: input is
/// read key by key and unechoed, and Ctrl-C arrives as a key rather than a
/// signal, so leaving always passes through `Drop`, which puts it back.
pub(crate) struct Raw {
    saved: libc::termios,
}

impl Raw {
    pub(crate) fn enter() -> io::Result<Raw> {
        // SAFETY: tcgetattr and tcsetattr only read and write the struct
        // handed to them, for the process's own stdin.
        unsafe {
            let mut saved: libc::termios = std::mem::zeroed();
            if libc::tcgetattr(libc::STDIN_FILENO, &mut saved) != 0 {
                return Err(io::Error::last_os_error());
            }
            let mut raw = saved;
            raw.c_lflag &= !(libc::ICANON | libc::ECHO | libc::ISIG | libc::IEXTEN);
            raw.c_iflag &= !(libc::IXON | libc::ICRNL);
            raw.c_cc[libc::VMIN] = 1;
            raw.c_cc[libc::VTIME] = 0;
            if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) != 0 {
                return Err(io::Error::last_os_error());
            }
            eprint!("\x1b[?25l");
            Ok(Raw { saved })
        }
    }

    /// Every key now waiting, after blocking for the first.
    pub(crate) fn read(&self) -> Vec<Key> {
        let mut bytes = Vec::new();
        let mut chunk = [0u8; 256];
        loop {
            // SAFETY: read writes at most the chunk's length into it.
            let n =
                unsafe { libc::read(libc::STDIN_FILENO, chunk.as_mut_ptr().cast(), chunk.len()) };
            if n <= 0 {
                return vec![Key::Cancel];
            }
            bytes.extend_from_slice(&chunk[..n as usize]);
            // A lone escape waits a moment for the rest of its sequence.
            let wait = if bytes.last() == Some(&0x1b) { 30 } else { 0 };
            if !self.waiting(wait) {
                return keys(&bytes);
            }
        }
    }

    /// Whether input arrives within `ms` milliseconds.
    pub(crate) fn waiting(&self, ms: i32) -> bool {
        let mut fd = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: poll reads and writes the one pollfd it is handed.
        unsafe { libc::poll(&mut fd, 1, ms) > 0 }
    }
}

impl Drop for Raw {
    fn drop(&mut self) {
        // SAFETY: restores the settings `enter` read for this same stdin.
        unsafe {
            libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.saved);
        }
        eprint!("\x1b[?25h");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_read_arrows_pages_and_text() {
        assert_eq!(
            keys(b"\x1b[A\x1b[B\x1b[5~\x1b[6~\x1bOAab\t\x7f\r"),
            vec![
                Key::Up,
                Key::Down,
                Key::PageUp,
                Key::PageDown,
                Key::Up,
                Key::Char('a'),
                Key::Char('b'),
                Key::Tab,
                Key::Backspace,
                Key::Enter
            ]
        );
    }

    #[test]
    fn a_lone_escape_is_esc_and_an_unknown_sequence_is_dropped() {
        assert_eq!(keys(b"\x1b"), vec![Key::Esc]);
        assert_eq!(keys(b"\x1b[1;5Cx"), vec![Key::Char('x')]);
        assert_eq!(keys(b"\x1b[Cx"), vec![Key::Char('x')]);
        assert_eq!(keys(b"\x03"), vec![Key::Cancel]);
    }

    #[test]
    fn sixty_queued_arrows_are_sixty_keys() {
        assert_eq!(keys(&b"\x1b[B".repeat(60)).len(), 60);
    }

    #[test]
    fn width_leaves_escapes_out() {
        assert_eq!(width("\x1b[32m✔\x1b[0m ok"), 4);
    }

    #[test]
    fn a_panel_holds_the_same_fields_as_the_text_form() {
        let error = FlezhaError::with(
            "relay.not_found",
            [("namespace", "default".into()), ("relay", "my_ecko".into())],
        );
        let drawn = panel(&error);
        assert!(drawn.lines().all(|line| width(line) <= 80), "{drawn}");
        for field in [
            error.message.as_str(),
            error.code.as_str(),
            error.hint.as_deref().unwrap(),
            "5",
        ] {
            assert!(drawn.contains(field), "{drawn} lacks {field}");
        }
        let long = FlezhaError::with(
            "usage.missing_argument",
            [("usage", "word ".repeat(40).into())],
        );
        assert!(panel(&long).lines().all(|line| width(line) <= 80));
        let widths: Vec<usize> = drawn.lines().map(width).collect();
        assert!(
            widths.windows(2).all(|w| w[0] == w[1]),
            "ragged panel: {widths:?}"
        );
    }
}
