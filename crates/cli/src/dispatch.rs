//! One dispatcher for every command table, `flz`'s own included, and the row
//! every verb is declared in.
//!
//! Sixteen verbs each hand-wrote the same three decisions — what a bare
//! invocation says, which spellings print the help screen, and how an
//! unrecognised subcommand is refused. They are fields of a table now, so the
//! decisions are made once and the wording stays each command's own.
//!
//! A verb's grammar is a field of the same row: what it takes positionally,
//! which options it reads, whether it refuses a word it does not recognise.
//! `args::read` is the only thing that reads the caller's words, and a
//! handler is given its answer and nothing else — there is no argument list to
//! fall back on, so a verb cannot read a word its row does not declare.

use flz_transport::errors::FlezhaError;
use serde_json::Value;

use crate::args::{self, Kind, Open, OptSpec, Positional, Reading};
use crate::help::{self, Help};
use crate::settings::{extract_x_flags, flags_object};
use crate::{picker, rpc, term};

/// What a verb does with the words the walk read for it.
pub(crate) enum Body {
    /// A leaf verb: it runs with its reading, and with nothing else.
    Run(fn(&Reading)),
    /// A branch: the words after this one belong to another table.
    Table(&'static Command),
}

/// One verb: what the caller may type, and what runs when they do. Every
/// reader, refusal, arity check, usage line and help screen for the verb is
/// derived from this row and written beside it nowhere.
pub(crate) struct Verb {
    pub(crate) name: &'static str,
    pub(crate) body: Body,
    pub(crate) positionals: &'static [Positional],
    pub(crate) options: &'static [OptSpec],
    /// Whether a word this row does not declare stops the run.
    pub(crate) strict: bool,
    pub(crate) open: Open,
    /// Pairs of options this verb refuses to be given together.
    pub(crate) conflicts: &'static [(&'static str, &'static str)],
    /// The catalogue operations this verb sends; the first describes it.
    pub(crate) calls: &'static [&'static str],
    /// The first operation's arguments, in order, as `send` builds them.
    pub(crate) sends: &'static [Arg],
    /// The options `send` adds to the request, each only when it has a value.
    pub(crate) carries: &'static [(&'static str, Arg)],
    /// What a verb that sends no operation does, in one line.
    pub(crate) about: Option<&'static str>,
    /// Examples and notes only the CLI has, printed after the rendered screen.
    pub(crate) notes: Option<Help>,
    /// Whether the bare word `help` after the verb asks for its screen, as in
    /// `flz controller status help`.
    pub(crate) help_word: bool,
    /// The question a verb that cannot be undone asks on a terminal before it
    /// sends anything; `{}` is its first positional. Off a terminal, or with
    /// `--yes`, nothing is asked.
    pub(crate) asks: Option<&'static str>,
}

impl Verb {
    pub(crate) const fn new(name: &'static str, run: fn(&Reading)) -> Self {
        Verb::row(name, Body::Run(run))
    }

    /// A verb that sends its row's operation and does nothing else: its
    /// positionals in order, unless `sending` says otherwise.
    pub(crate) const fn door(name: &'static str) -> Self {
        Verb::new(name, send)
    }

    /// A verb that is itself a table: `flz relay` before `stop`.
    pub(crate) const fn table(name: &'static str, table: &'static Command) -> Self {
        Verb::row(name, Body::Table(table))
    }

    const fn row(name: &'static str, body: Body) -> Self {
        Verb {
            name,
            body,
            positionals: &[],
            options: &[],
            strict: false,
            open: Open::Closed,
            conflicts: &[],
            calls: &[],
            sends: &[Arg::Positionals],
            carries: &[],
            about: None,
            notes: None,
            help_word: false,
            asks: None,
        }
    }

    pub(crate) const fn taking(mut self, positionals: &'static [Positional]) -> Self {
        self.positionals = positionals;
        self
    }

    pub(crate) const fn reading(mut self, options: &'static [OptSpec]) -> Self {
        self.options = options;
        self
    }

    /// Refuse a word this row does not declare: an option it does not read, or
    /// a plain word no positional takes. The verbs that do are those a misread
    /// word costs more than a refusal: one that blocks the caller for as long
    /// as its options say, deletes state, starts a relay without the setting
    /// meant, serves a program nobody watches (`flz mcp`), or reads an option's
    /// value as the relay whose parked entries to touch (`flz dlq`).
    pub(crate) const fn strict(mut self) -> Self {
        self.strict = true;
        self
    }

    /// This verb carries a settings document whose keys it does not own.
    pub(crate) const fn open(mut self) -> Self {
        self.open = Open::Settings;
        self
    }

    /// Options this verb refuses to be given together, because each one
    /// answers the other's question differently.
    pub(crate) const fn refusing(
        mut self,
        conflicts: &'static [(&'static str, &'static str)],
    ) -> Self {
        self.conflicts = conflicts;
        self
    }

    pub(crate) const fn calls(mut self, operations: &'static [&'static str]) -> Self {
        self.calls = operations;
        self
    }

    pub(crate) const fn sending(mut self, args: &'static [Arg]) -> Self {
        self.sends = args;
        self
    }

    pub(crate) const fn carrying(mut self, opts: &'static [(&'static str, Arg)]) -> Self {
        self.carries = opts;
        self
    }

    pub(crate) const fn about(mut self, text: &'static str) -> Self {
        self.about = Some(text);
        self
    }

    pub(crate) const fn notes(mut self, text: Help) -> Self {
        self.notes = Some(text);
        self
    }

    pub(crate) const fn help_word(mut self) -> Self {
        self.help_word = true;
        self
    }

    /// This verb cannot be undone: on a terminal it asks `question` first.
    /// Its row reads `args::ASKED_YES`.
    pub(crate) const fn asks_first(mut self, question: &'static str) -> Self {
        self.asks = Some(question);
        self
    }
}

/// Where one argument of a row's operation comes from in the caller's words.
pub(crate) enum Arg {
    /// The namespace written, `default` when none was.
    Namespace,
    /// Every positional the row declares, in order.
    Positionals,
    Pos(&'static str),
    Opt(&'static OptSpec),
    /// The `--X<key>=<value>` settings, by key.
    Settings,
    /// An object of the fields written; one not written is left out, so the
    /// controller applies its default.
    Fields(&'static [(&'static str, Arg)]),
    /// What a function of the verb makes of its words, refusing them there.
    Built(fn(&Reading) -> Option<Value>),
}

impl Arg {
    /// What the caller wrote for this argument, `None` when nothing was.
    fn value(&self, read: &Reading) -> Option<Value> {
        match self {
            Arg::Namespace => Some(rpc::namespace(read)),
            Arg::Positionals => unreachable!("expanded by `send`"),
            Arg::Pos(name) => {
                let written = read.maybe_pos(name)?;
                let slot = read
                    .verb
                    .positionals
                    .iter()
                    .find(|slot| slot.name == *name)?;
                Some(typed(&slot.kind, written))
            }
            Arg::Opt(spec) => read
                .opt(spec.long)
                .map(|written| typed(&spec.kind, written)),
            Arg::Settings => Some(flags_object(&extract_x_flags(read.rest()))),
            Arg::Fields(fields) => Some(Value::Object(
                fields
                    .iter()
                    .filter_map(|(key, arg)| Some((key.to_string(), arg.value(read)?)))
                    .collect(),
            )),
            Arg::Built(build) => build(read),
        }
    }
}

/// A written word as its kind reads it. The walk refused a `Number` that does
/// not parse; a `NumberOr` that does not is sent as written.
fn typed(kind: &Kind, written: &str) -> Value {
    match (kind, written.parse::<u64>()) {
        (Kind::Number | Kind::NumberOr, Ok(number)) => Value::from(number),
        _ => Value::from(written),
    }
}

/// Send the row's operation with the arguments and options its row declares;
/// an argument the caller did not write is `null`.
pub(crate) fn send(read: &Reading) {
    let mut args = Vec::new();
    for arg in read.verb.sends {
        match arg {
            Arg::Positionals => args.extend(
                read.verb
                    .positionals
                    .iter()
                    .map(|slot| Arg::Pos(slot.name).value(read).unwrap_or(Value::Null)),
            ),
            arg => args.push(arg.value(read).unwrap_or(Value::Null)),
        }
    }
    let opts: Vec<rpc::Opt> = (read.verb.carries.iter())
        .filter_map(|(key, arg)| Some((*key, arg.value(read)?)))
        .collect();
    rpc::door(read.operation(), &args, &opts, read);
}

pub(crate) struct Command {
    /// What a usage line calls this command — `flz relay`.
    pub(crate) path: &'static str,
    /// What the command is for, after its path on its screen.
    pub(crate) title: &'static str,
    /// Examples and notes printed after the screen's rendered verb list.
    pub(crate) notes: Option<Help>,
    pub(crate) verbs: &'static [Verb],
    /// What a bare `flz <command>` answers.
    pub(crate) missing: Missing,
    /// Whether the refusal prints the screen as well. Two commands do.
    pub(crate) unknown_prints_help: bool,
}

/// What a bare `flz <command>` answers: a refusal naming the command's own
/// help, or the screen itself. The refusal is rendered from the command's path
/// rather than written out per table, which is what kept three wordings of one
/// sentence alive across seven tables.
pub(crate) enum Missing {
    Refuse,
    Screen,
}

/// The spellings that print a command's screen, on every command.
const HELP_VERBS: &[&str] = &["help", "--help", "-h"];

/// What a command says about a word that names none of its verbs. Built from
/// the table, so a verb added to it is offered by name without a sentence
/// being edited anywhere.
fn unrecognised(cmd: &'static Command, word: &str) -> FlezhaError {
    let mut names: Vec<&str> = cmd.verbs.iter().map(|verb| verb.name).collect();
    if !names.contains(&"help") {
        names.push("help");
    }

    FlezhaError::with(
        "usage.unknown_command",
        [
            ("command", cmd.path.into()),
            ("word", word.into()),
            ("allowed", Value::from(names)),
        ],
    )
}

/// One verb: read the caller's words against its row, answer a request for
/// the screen, and otherwise run it.
fn leaf(cmd: &'static Command, verb: &'static Verb, handler: fn(&Reading), argv: &[String]) {
    let mut reading = args::or_refuse(args::read(cmd.path, verb, argv));

    if reading.help_asked() {
        return help::render(&help::verb_screen(cmd, verb));
    }

    // A positional the walk let through unwritten is one a picker answers.
    for slot in verb.positionals {
        if let (Some(source), None) = (slot.pick, reading.maybe_pos(slot.name)) {
            let chosen = picker::pick(source, &reading);
            reading.set_pos(slot.name, chosen);
        }
    }

    if let Some(question) = verb.asks {
        let subject = verb
            .positionals
            .first()
            .and_then(|slot| reading.maybe_pos(slot.name))
            .unwrap_or_default();
        if !reading.switch(args::YES.long)
            && term::interactive()
            && !term::confirm(&question.replace("{}", subject))
        {
            println!("Kept, nothing changed.");
            std::process::exit(130);
        }
    }

    handler(&reading)
}

pub(crate) fn run(cmd: &'static Command, args: &[String]) {
    let Some(word) = args.first() else {
        if let Missing::Screen = cmd.missing {
            help::render(&help::command_screen(cmd));
        }
        rpc::fail(FlezhaError::with(
            "usage.command_required",
            [("command", cmd.path.into())],
        ));
    };

    // The table wins over the help spellings, so a command that implements
    // `help` itself keeps it.
    if let Some(verb) = cmd.verbs.iter().find(|verb| verb.name == word) {
        return match &verb.body {
            Body::Table(table) => run(table, &args[1..]),
            Body::Run(handler) => leaf(cmd, verb, *handler, &args[1..]),
        };
    }

    if HELP_VERBS.contains(&word.as_str()) {
        // `flz relay help stop` asks what `--help` on `stop` answers.
        let named = args
            .get(1)
            .and_then(|name| cmd.verbs.iter().find(|v| v.name == name.as_str()));
        return match named {
            Some(verb) if matches!(verb.body, Body::Run(_)) => {
                help::render(&help::verb_screen(cmd, verb))
            }
            _ => help::render(&help::command_screen(cmd)),
        };
    }

    if cmd.unknown_prints_help {
        help::render(&help::command_screen(cmd));
    }
    rpc::fail(unrecognised(cmd, word));
}

/// Every command in the tree, `flz` itself included.
#[cfg(test)]
pub(crate) fn commands() -> Vec<&'static Command> {
    fn walk(cmd: &'static Command, out: &mut Vec<&'static Command>) {
        out.push(cmd);
        for verb in cmd.verbs {
            if let Body::Table(table) = &verb.body {
                walk(table, out);
            }
        }
    }

    let mut out = Vec::new();
    walk(&crate::FLZ, &mut out);
    out
}

/// Every leaf verb in the tree, with the command it is a row of.
#[cfg(test)]
pub(crate) fn leaf_rows() -> Vec<(&'static Command, &'static Verb)> {
    commands()
        .into_iter()
        .flat_map(|cmd| cmd.verbs.iter().map(move |verb| (cmd, verb)))
        .filter(|(_, verb)| matches!(verb.body, Body::Run(_)))
        .collect()
}

#[cfg(test)]
mod tests;
