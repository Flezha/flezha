use super::*;

/// The token and the output format ride the options, beside whatever the
/// verb carries, and the arguments travel as written.
#[test]
fn a_request_carries_its_options_beside_its_arguments() {
    let fields = json!({ "name": "d\ne", "init_values": { "a": "x\"y" } });
    let opts = Map::from_iter([("duration_ms".to_string(), Value::from(500))]);
    let built = request(
        "cli",
        json!({ "name": "Schedule.add", "args": [fields] }),
        opts,
        Some("t"),
    );
    assert_eq!(
        built,
        json!({
            "protocol": 1,
            "entry": "cli",
            "name": "Schedule.add",
            "args": [{ "name": "d\ne", "init_values": { "a": "x\"y" } }],
            "opts": { "duration_ms": 500, "token": "t" }
        })
    );
}

/// A line `flz mcp` answers is sent as written, with the token beside it.
#[test]
fn an_mcp_request_carries_its_line() {
    assert_eq!(
        mcp_request("{\"id\":1}", None),
        json!({ "protocol": 1, "entry": "mcp", "line": "{\"id\":1}", "opts": {} })
    );
}

/// A value is data in the VM, never code: `#{` stays text, and a
/// backslash before it stays a backslash.
#[test]
fn a_value_never_interpolates() {
    assert_eq!(text("a#{1+1}b"), r#""a\#{1+1}b""#);
    assert_eq!(text(r"\#{x}"), r#""\\\#{x}""#);
    assert_eq!(text("# {x} #"), r##""# {x} #""##);
}

/// Elixir refuses these raw in a string literal, so they are escaped.
#[test]
fn a_separator_or_bidi_control_is_escaped() {
    assert_eq!(
        text("a\u{2028}b\u{85}c\u{202E}d\u{2069}"),
        r#""a\u2028b\u0085c\u202Ed\u2069""#
    );
}

/// A filter is handed whole lines, however the frames split them.
#[test]
fn a_filter_sees_whole_lines_across_frames() {
    let mut seen = Vec::new();
    let mut keep = |line: &str| {
        seen.push(line.to_string());
        false
    };
    let mut sink = Sink::new(Out::Filter(&mut keep));
    sink.stdout(b"one\ntw");
    sink.stdout(b"o\nthree");
    sink.finish();
    drop(sink);
    assert_eq!(seen, ["one", "two", "three"]);
}

/// `flz reset help` quotes the default as a literal; nothing else can keep
/// the screen and the constant from drifting apart.
#[test]
fn the_reset_screen_quotes_the_default_probe_timeout() {
    let quoted = format!("(default {})", DEFAULT_PROBE_TIMEOUT_MS);
    let reset = crate::FLZ.verbs.iter().find(|verb| verb.name == "reset");
    assert!(
        crate::help::verb_screen(&crate::FLZ, reset.expect("flz reset")).contains(&quoted),
        "flz reset help must say {}",
        quoted
    );
}
