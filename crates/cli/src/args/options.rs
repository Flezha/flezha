//! The options more than one verb carries, each spelled once.

use std::path::{Path, PathBuf};

use super::{OptSpec, Reading};

pub(crate) const TOKEN: OptSpec = OptSpec::text("--token", "--token", "<token>")
    .answered_by("FLEZHA_TOKEN")
    .doc("The caller's token (default: FLEZHA_TOKEN).");
pub(crate) const HELP: OptSpec = OptSpec::switch("--help", "-h").doc("Print this help.");
/// The answer to a verb's question given ahead: `flz reset` reads it as its
/// go-ahead, and a verb that asks first on a terminal as the question's yes.
pub(crate) const YES: OptSpec = OptSpec::switch("--yes", "--yes");
pub(crate) const ASKED_YES: OptSpec =
    YES.doc("Do not ask first on a terminal; off one nothing is asked.");

/// The options every verb carries, declared once so that no row repeats them
/// and no verb scans the argument list for them. The output format selects a
/// data answer's form where a verb has one, and a failure's form on every verb.
pub(crate) const UNIVERSAL: &[OptSpec] = &[TOKEN, HELP, OUTPUT, JSON_SWITCH];

/// The options more than one verb shares, spelled once each.
pub(crate) const NAMESPACE: OptSpec =
    OptSpec::text("--namespace", "-n", "<namespace>").doc("The namespace (default: default).");
/// The paging flags every paged listing reads (`rpc::page`).
pub(crate) const LIMIT: OptSpec = OptSpec::number("--limit", "--limit", "<n>")
    .doc("Show one page of at most n rows (at most 500), with the total and the next cursor.");
pub(crate) const AFTER: OptSpec = OptSpec::text("--after", "--after", "<cursor>")
    .doc("Show the page after the one that printed this cursor.");
pub(crate) const SEARCH: OptSpec = OptSpec::text("--search", "--search", "<text>")
    .doc("Show only rows whose name contains this text, in any case.");
/// The document a relay starts from, on a start and on every firing of a
/// schedule.
pub(crate) const INIT_VALUES: OptSpec = OptSpec::text("--init-values", "--init-values", "<json>")
    .doc("The state the relay starts with, keyed by tasklet name.");
pub(crate) const OUTPUT: OptSpec =
    OptSpec::choice("--output", "-o", "output format", &["text", "json"])
        .doc("Output format (default: text).");
/// The switch spelling of `--output json`. `Reading::output_format` is where
/// the two meet, so they cannot mean different things on different verbs.
pub(crate) const JSON_SWITCH: OptSpec =
    OptSpec::switch("--json", "--json").doc("The same as --output json.");
/// The window a bounded stream runs for, and how long it runs when the
/// caller names none. Two verbs tail; one option, one default.
pub(crate) const DURATION_MS: OptSpec =
    OptSpec::number("--duration-ms", "--duration-ms", "<milliseconds>")
        .doc("Stream for at most this long (default 30000).");
pub(crate) const DEFAULT_WINDOW_MS: u64 = 30_000;
pub(crate) const STORAGE_ROOT: OptSpec =
    OptSpec::text("--storage-root", "--storage-root", "<path>")
        .answered_by("FLEZHA_STORAGE_ROOT")
        .doc("The storage/ root (default: FLEZHA_STORAGE_ROOT or ./storage).");
/// The `storage/` root when the caller named none. One spelling: two verbs
/// read this root, and a default written twice is a default that drifts.
pub(crate) const STORAGE_ROOT_DEFAULT: &str = "./storage";

/// The `storage/` root this run was given, from the option, the variable it
/// is answered by, or the default.
pub(crate) fn storage_root(read: &Reading) -> PathBuf {
    PathBuf::from(read.opt(STORAGE_ROOT.long).unwrap_or(STORAGE_ROOT_DEFAULT))
}

/// The directory under a storage root that holds every store, beside `logs/`.
pub(crate) fn app_dir(storage_root: &Path) -> PathBuf {
    storage_root.join("app")
}
