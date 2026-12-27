//! The search picker a verb opens on a terminal when its id is left out.
//!
//! The model is pure: a key changes its state, and its state draws one frame,
//! so it is tested without a terminal. A search is one page of the listing the
//! verb's source names, at most `PAGE` rows, so the picker never holds more
//! than that however many rows the namespace has; the total says the rest.

use serde_json::{json, Map, Value};

use crate::args::Reading;
use crate::rpc;
use crate::term::{self, paint, width, Key, BOLD, CYAN, DIM, GREEN, RED, UNDERLINE, YELLOW};

/// Where a picker's rows come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    /// One page of `flz relay list` per search.
    Relays,
    /// The packages in the plugin root, read once.
    Plugins,
}

impl Source {
    fn noun(self) -> &'static str {
        match self {
            Source::Relays => "relay",
            Source::Plugins => "plugin",
        }
    }

    /// The health filter Tab cycles through; the first shows every row.
    fn tabs(self) -> &'static [&'static str] {
        match self {
            Source::Relays => &[
                "all",
                "healthy",
                "unhealthy",
                "degraded",
                "failed",
                "suspended",
            ],
            Source::Plugins => &["all"],
        }
    }
}

/// The most rows one search asks for.
pub(crate) const PAGE: usize = 50;
/// The rows the window shows at once.
const WIN: usize = 8;
/// The frame's lines, the same for every frame so a redraw overwrites it.
pub(crate) const FRAME: usize = 17;
/// The columns inside the frame's border.
const INNER: usize = 72;
const NAME: usize = INNER - 24;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Row {
    pub(crate) name: String,
    pub(crate) state: String,
    pub(crate) detail: String,
}

/// One search's answer: its rows and how many matched in all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Page {
    pub(crate) rows: Vec<Row>,
    pub(crate) total: usize,
}

/// What a key asks the loop to do.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Moved,
    Search,
    Chosen(String),
    Cancelled,
}

pub(crate) struct Model {
    question: String,
    context: String,
    tabs: &'static [&'static str],
    pub(crate) query: String,
    pub(crate) tab: usize,
    rows: Vec<Row>,
    total: usize,
    sel: usize,
    top: usize,
    /// The search the latest answer must belong to.
    pub(crate) seq: u64,
    failed: Option<String>,
}

impl Model {
    pub(crate) fn new(question: String, context: String, tabs: &'static [&'static str]) -> Model {
        Model {
            question,
            context,
            tabs,
            query: String::new(),
            tab: 0,
            rows: Vec::new(),
            total: 0,
            sel: 0,
            top: 0,
            seq: 0,
            failed: None,
        }
    }

    /// The health word the current tab filters by; none on the first.
    pub(crate) fn health(&self) -> Option<&'static str> {
        (self.tab > 0).then(|| self.tabs[self.tab])
    }

    pub(crate) fn apply(&mut self, key: &Key) -> Step {
        let last = self.rows.len().saturating_sub(1);
        match key {
            Key::Up => self.sel = self.sel.saturating_sub(1),
            Key::Down => self.sel = (self.sel + 1).min(last),
            Key::PageUp => self.sel = self.sel.saturating_sub(WIN),
            Key::PageDown => self.sel = (self.sel + WIN).min(last),
            Key::Tab => {
                self.tab = (self.tab + 1) % self.tabs.len();
                return self.search();
            }
            Key::Backspace if self.query.pop().is_some() => return self.search(),
            Key::Char(c) => {
                self.query.push(*c);
                return self.search();
            }
            Key::Enter => {
                if let Some(row) = self.rows.get(self.sel) {
                    return Step::Chosen(row.name.clone());
                }
            }
            Key::Esc if !self.query.is_empty() => {
                self.query.clear();
                return self.search();
            }
            Key::Esc | Key::Cancel => return Step::Cancelled,
            Key::Backspace => {}
        }
        if self.sel < self.top {
            self.top = self.sel;
        }
        if self.sel >= self.top + WIN {
            self.top = self.sel + 1 - WIN;
        }
        Step::Moved
    }

    fn search(&mut self) -> Step {
        self.seq += 1;
        Step::Search
    }

    /// The answer to search `seq`; one for an older search is dropped. A failed
    /// search keeps the page shown and says so.
    pub(crate) fn answer(&mut self, seq: u64, answer: Result<Page, String>) {
        if seq != self.seq {
            return;
        }
        match answer {
            Ok(page) => {
                self.rows = page.rows;
                self.total = page.total;
                self.sel = 0;
                self.top = 0;
                self.failed = None;
            }
            Err(why) => self.failed = Some(why),
        }
    }

    /// The frame this state draws: always `FRAME` lines.
    pub(crate) fn frame(&self) -> Vec<String> {
        let mut out = self.head();
        out.extend(self.body());
        out
    }

    /// The question, the search line, the filter and the scroll mark above.
    fn head(&self) -> Vec<String> {
        let search = if self.query.is_empty() {
            format!(
                "{} {}{}",
                paint("⌕", CYAN),
                paint("type to search", DIM),
                paint("▏", CYAN)
            )
        } else {
            format!("{} {}{}", paint("⌕", CYAN), self.query, paint("▏", CYAN))
        };
        let count = match (self.query.is_empty() && self.tab == 0, self.total) {
            (true, n) => format!("{n} in all"),
            (false, 1) => "1 match".to_string(),
            (false, n) => format!("{n} matches"),
        };
        let tabs: Vec<String> = (self.tabs.iter().enumerate())
            .map(|(i, tab)| match i == self.tab {
                true => paint(&paint(tab, UNDERLINE), CYAN),
                false => paint(tab, DIM),
            })
            .collect();
        let tabs = if self.tabs.len() > 1 {
            tabs.join("  ")
        } else {
            String::new()
        };
        let above = match self.top {
            0 => String::new(),
            n => paint(&format!("  ▲ {n} more above"), DIM),
        };
        vec![
            format!(
                "  {} {}  {}",
                paint("?", CYAN),
                paint(&self.question, BOLD),
                paint(&self.context, DIM)
            ),
            rule('╭', '╮'),
            framed(search, paint(&count, DIM)),
            framed(tabs, String::new()),
            rule('├', '┤'),
            framed(above, String::new()),
        ]
    }

    /// The window of rows, the scroll mark or failure below, and the keys.
    fn body(&self) -> Vec<String> {
        let mut out: Vec<String> = (0..WIN)
            .map(|k| match self.rows.get(self.top + k) {
                Some(row) => self.row(row, self.top + k == self.sel),
                None if k == 0 && self.rows.is_empty() && self.failed.is_none() => {
                    paint("  no match: Backspace or Esc widens the search", DIM)
                }
                None => String::new(),
            })
            .map(|left| framed(left, String::new()))
            .collect();
        let below = self.total.saturating_sub(self.top + WIN);
        let mark = match &self.failed {
            Some(why) => paint(&format!("  ! {why}; the last page is shown"), YELLOW),
            None if below == 0 => String::new(),
            None if self.total > self.rows.len() => {
                paint(&format!("  ▼ {below} more · keep typing to narrow"), DIM)
            }
            None => paint(&format!("  ▼ {below} more"), DIM),
        };
        out.push(framed(mark, String::new()));
        out.push(rule('╰', '╯'));
        out.push(format!(
            "  {}",
            paint(
                "type to search · ↑↓ PgUp PgDn move · ⇥ filter · ⏎ choose · Esc cancel",
                DIM
            )
        ));
        out
    }

    fn row(&self, row: &Row, selected: bool) -> String {
        let mut name: String = row.name.chars().take(NAME).collect();
        if row.name.chars().count() > NAME {
            name.pop();
            name.push('…');
        }
        let pad = " ".repeat(NAME - name.chars().count());
        let shown = self.marked(&name, selected);
        let tone = match row.state.as_str() {
            "healthy" | "loaded" | "pending" => GREEN,
            "degraded" => YELLOW,
            "failed" | "refused" => RED,
            _ => DIM,
        };
        let pointer = if selected {
            format!("{} ", paint("❯", CYAN))
        } else {
            "  ".to_string()
        };
        format!(
            "{pointer}{shown}{pad} {} {:<9} {}",
            paint("●", tone),
            row.state,
            paint(&format!("{:>7}", row.detail), DIM)
        )
    }

    /// `name` with every word of the search underlined.
    fn marked(&self, name: &str, selected: bool) -> String {
        let lower: Vec<char> = name.to_lowercase().chars().collect();
        let mut hit = vec![false; lower.len()];
        for word in self.query.to_lowercase().split_whitespace() {
            let word: Vec<char> = word.chars().collect();
            for start in 0..lower.len().saturating_sub(word.len() - 1) {
                if lower[start..start + word.len()] == word[..] {
                    hit[start..start + word.len()]
                        .iter_mut()
                        .for_each(|h| *h = true);
                }
            }
        }
        let base = if selected { BOLD } else { "0" };
        name.chars()
            .zip(hit)
            .map(|(c, hit)| {
                let c = c.to_string();
                match (hit, selected) {
                    (true, _) => paint(&paint(&c, UNDERLINE), CYAN),
                    (false, true) => paint(&c, base),
                    (false, false) => c,
                }
            })
            .collect()
    }
}

/// Open the picker for `source` and answer the chosen id. Cancelling restores
/// the terminal and ends the run with 130, having sent nothing that acts.
pub(crate) fn pick(source: Source, read: &Reading) -> String {
    let (question, context) = heading(source, read);
    let mut model = Model::new(question.clone(), context, source.tabs());
    let installed = (source == Source::Plugins).then(plugins);
    // Each answer is handed back with the search it answers.
    let refresh = |model: &mut Model| {
        let seq = model.seq;
        let page = match (source, &installed) {
            (Source::Plugins, Some(rows)) => rows.clone().map(|rows| filtered(rows, &model.query)),
            _ => relays(read, &model.query, model.health()),
        };
        model.answer(seq, page);
    };

    let Ok(raw) = term::Raw::enter() else {
        rpc::fail(flz_transport::errors::FlezhaError::with(
            "usage.missing_argument",
            [("usage", read.usage().into())],
        ));
    };
    let step = drive(&raw, &mut model, refresh);
    erase();
    drop(raw);
    match step {
        Step::Chosen(name) => {
            eprintln!(
                "  {} {} {}",
                paint("✔", GREEN),
                question,
                paint(&name, CYAN)
            );
            name
        }
        _ => {
            eprintln!(
                "  {} {} {}",
                paint("✘", DIM),
                question,
                paint("cancelled, nothing changed", DIM)
            );
            std::process::exit(130);
        }
    }
}

/// The picker's question, named after the verb, and the scope it searches.
fn heading(source: Source, read: &Reading) -> (String, String) {
    let verb = read.verb.name;
    let question = format!(
        "{}{} which {}?",
        verb[..1].to_uppercase(),
        &verb[1..],
        source.noun()
    );
    let context = match source {
        Source::Relays => format!(
            "namespace {}",
            rpc::namespace(read).as_str().unwrap_or_default()
        ),
        Source::Plugins => "plugin root".to_string(),
    };
    (question, context)
}

/// Draw, read keys and search until a row is chosen or the picker cancelled.
/// Every key already waiting is applied before one search and one redraw.
fn drive(raw: &term::Raw, model: &mut Model, refresh: impl Fn(&mut Model)) -> Step {
    refresh(model);
    draw(model, false);
    let mut pending = false;
    loop {
        for key in raw.read() {
            // A move or a choice after typing acts on the new search's rows.
            if pending && !matches!(key, Key::Char(_) | Key::Backspace | Key::Tab | Key::Esc) {
                refresh(model);
                pending = false;
            }
            match model.apply(&key) {
                Step::Moved => {}
                Step::Search => pending = true,
                done => return done,
            }
        }
        // Typing goes on: ask once the keys stop for a moment.
        if pending && !raw.waiting(80) {
            refresh(model);
            pending = false;
        }
        draw(model, true);
    }
}

/// One line inside the frame's border: `left`, then `right` against the edge.
fn framed(left: String, right: String) -> String {
    let pad = INNER.saturating_sub(2 + width(&left) + width(&right));
    let edge = paint("│", CYAN);
    format!("  {edge} {left}{}{right} {edge}", " ".repeat(pad))
}

/// The frame's border line between the corners `left` and `right`.
fn rule(left: char, right: char) -> String {
    format!(
        "  {}",
        paint(&format!("{left}{}{right}", "─".repeat(INNER)), CYAN)
    )
}

fn draw(model: &Model, again: bool) {
    let mut out = String::new();
    if again {
        out.push_str(&format!("\x1b[{FRAME}A"));
    }
    for line in model.frame() {
        out.push_str("\x1b[2K");
        out.push_str(&line);
        out.push('\n');
    }
    eprint!("{out}");
}

fn erase() {
    eprint!("\x1b[{FRAME}A\x1b[J");
}

/// One page of the namespace's relays: those holding every word of `query`,
/// of `health` when one is chosen.
fn relays(read: &Reading, query: &str, health: Option<&str>) -> Result<Page, String> {
    let mut filter = Map::new();
    if !query.trim().is_empty() {
        filter.insert("text".into(), Value::from(query.trim()));
    }
    if let Some(health) = health {
        filter.insert("health".into(), Value::from(health));
    }
    let args = [
        rpc::namespace(read),
        json!({ "limit": PAGE, "filter": Value::Object(filter) }),
    ];
    let answer = read_json("Relay.list", &args, read)?;
    let rows = answer["rows"].as_array().cloned().unwrap_or_default();
    Ok(Page {
        total: answer["total"].as_u64().map_or(rows.len(), |n| n as usize),
        rows: rows
            .iter()
            .map(|row| Row {
                name: text_of(&row["id"]),
                state: text_of(&row["health"]),
                detail: match &row["partitions"] {
                    Value::Null => String::new(),
                    parts => text_of(parts),
                },
            })
            .collect(),
    })
}

/// The JSON answer of `name` with `args`, read rather than printed. A failure
/// is its reason in words.
fn read_json(name: &str, args: &[Value], read: &Reading) -> Result<Value, String> {
    let request = rpc::door_request(name, args, &[("output", Value::from("json"))], read);
    let mut kept = Vec::new();
    match rpc::send(&request, rpc::Out::Capture(&mut kept), None) {
        rpc::Ended::Exit(0) => serde_json::from_slice(&kept)
            .map_err(|_| "the controller's answer did not read".to_string()),
        rpc::Ended::Exit(code) => Err(format!("the controller refused the search (exit {code})")),
        rpc::Ended::Unreachable | rpc::Ended::Unaccepted => {
            Err("the controller is not answering".to_string())
        }
    }
}

/// The packages in the plugin root, read once through the installer.
fn plugins() -> Result<Vec<Row>, String> {
    let mut kept = Vec::new();
    let status = rpc::child(
        "Flezha.Plugin.Installer.Command.eval(\"list\", [], [output: \"json\"])",
        "",
        rpc::Out::Capture(&mut kept),
        None,
    );
    match status {
        Ok(status) if status.success() => {}
        _ => return Err("the plugin root could not be read".to_string()),
    }
    let rows: Value = serde_json::from_slice(&kept)
        .map_err(|_| "the plugin root answered no list".to_string())?;
    Ok((rows.as_array().cloned().unwrap_or_default().iter())
        .map(|row| Row {
            name: text_of(&row["id"]),
            state: text_of(&row["status"]),
            detail: text_of(&row["version"]),
        })
        .collect())
}

/// The rows holding every word of `query`, at most a page of them.
fn filtered(rows: Vec<Row>, query: &str) -> Page {
    let words: Vec<String> = query
        .to_lowercase()
        .split_whitespace()
        .map(String::from)
        .collect();
    let kept: Vec<Row> = (rows.into_iter())
        .filter(|row| words.iter().all(|w| row.name.to_lowercase().contains(w)))
        .collect();
    Page {
        total: kept.len(),
        rows: kept.into_iter().take(PAGE).collect(),
    }
}

fn text_of(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(n: usize) -> Page {
        Page {
            rows: (0..n.min(PAGE))
                .map(|i| Row {
                    name: format!("relay-{i:04}"),
                    state: "healthy".into(),
                    detail: "1/1".into(),
                })
                .collect(),
            total: n,
        }
    }

    fn model(page: Page) -> Model {
        let mut model = Model::new(
            "Stop which relay?".into(),
            "namespace n".into(),
            Source::Relays.tabs(),
        );
        model.answer(0, Ok(page));
        model
    }

    #[test]
    fn every_frame_has_the_same_height_and_width() {
        for page in [rows(0), rows(3), rows(10_000)] {
            let frame = model(page).frame();
            assert_eq!(frame.len(), FRAME);
            let boxed: Vec<usize> = frame[1..FRAME - 1].iter().map(|l| width(l)).collect();
            assert!(boxed.iter().all(|w| *w == INNER + 4), "{boxed:?}");
        }
    }

    #[test]
    fn sixty_downs_move_once_and_stop_at_the_page_end() {
        let mut model = model(rows(10_000));
        for _ in 0..60 {
            assert_eq!(model.apply(&Key::Down), Step::Moved);
        }
        assert_eq!(model.sel, PAGE - 1);
        assert_eq!(model.top, PAGE - WIN);
        assert_eq!(model.apply(&Key::Enter), Step::Chosen("relay-0049".into()));
    }

    #[test]
    fn typing_asks_a_new_search_and_an_older_answer_is_dropped() {
        let mut model = model(rows(10));
        assert_eq!(model.apply(&Key::Char('w')), Step::Search);
        let old = model.seq;
        assert_eq!(model.apply(&Key::Char('e')), Step::Search);
        model.answer(old, Ok(rows(1)));
        assert_eq!(model.total, 10, "the older answer replaced the page");
        model.answer(model.seq, Ok(rows(2)));
        assert_eq!(model.total, 2);
        assert_eq!(model.query, "we");
    }

    #[test]
    fn tab_cycles_the_health_filter() {
        let mut model = model(rows(3));
        assert_eq!(model.health(), None);
        assert_eq!(model.apply(&Key::Tab), Step::Search);
        assert_eq!(model.health(), Some("healthy"));
        for _ in 0..5 {
            model.apply(&Key::Tab);
        }
        assert_eq!(model.health(), None);
    }

    #[test]
    fn esc_clears_then_cancels() {
        let mut model = model(rows(3));
        model.apply(&Key::Char('x'));
        assert_eq!(model.apply(&Key::Esc), Step::Search);
        assert_eq!(model.query, "");
        assert_eq!(model.apply(&Key::Esc), Step::Cancelled);
        assert_eq!(model.apply(&Key::Cancel), Step::Cancelled);
    }

    #[test]
    fn a_failed_search_keeps_the_page_and_says_so() {
        let mut model = model(rows(5));
        model.apply(&Key::Char('a'));
        model.answer(model.seq, Err("the controller is not answering".into()));
        assert_eq!(model.rows.len(), 5);
        assert!(model.frame().iter().any(|l| l.contains("not answering")));
    }

    #[test]
    fn enter_on_no_rows_chooses_nothing() {
        let mut model = model(rows(0));
        assert_eq!(model.apply(&Key::Enter), Step::Moved);
    }

    #[test]
    fn plugins_are_filtered_by_every_word() {
        let all = vec![
            Row {
                name: "kafka".into(),
                state: "pending".into(),
                detail: "0.2.0".into(),
            },
            Row {
                name: "postgres-cdc".into(),
                state: "pending".into(),
                detail: "0.1.1".into(),
            },
        ];
        assert_eq!(filtered(all.clone(), "cdc post").rows.len(), 1);
        assert_eq!(filtered(all, "").total, 2);
    }
}
