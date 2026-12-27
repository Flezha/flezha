use super::*;
use crate::args::{owned, Kind};

/// Every leaf verb in the tree, with the path its usage line names.
fn leaves() -> Vec<(&'static str, &'static Verb)> {
    leaf_rows()
        .into_iter()
        .map(|(cmd, verb)| (cmd.path, verb))
        .collect()
}

/// Everything this verb needs before a case about one option can be about
/// that option: a word for every positional, and every required option but
/// the one under test.
fn base_argv(verb: &Verb, under_test: &str) -> Vec<String> {
    let mut argv: Vec<String> = verb
        .positionals
        .iter()
        .map(|slot| match &slot.kind {
            Kind::Number => "1".to_string(),
            Kind::Choice { words, .. } => words[0].to_string(),
            _ => "x".to_string(),
        })
        .collect();

    for spec in verb.options.iter().filter(|spec| spec.required) {
        if spec.long != under_test {
            argv.push(spec.long.to_string());
            argv.push(value_for(spec).to_string());
        }
    }

    argv
}

/// A value this option will accept, carrying the three characters an
/// argument list has historically lost: a quote, a backslash and a
/// non-ASCII letter.
fn value_for(spec: &crate::args::OptSpec) -> &'static str {
    match &spec.kind {
        Kind::Number => "7",
        Kind::Choice { words, .. } => words[words.len() - 1],
        _ => "a\"b\\c\u{00e4}",
    }
}

/// fails when: an option is spelled with an underscore or anything but
/// dashed lowercase words, or carries a short spelling that is not one dash
/// and one letter. `-si` reads as `-s -i`, and one `--init_values` among
/// dashed options is the spelling a caller has to remember as the
/// exception.
#[test]
fn every_option_is_kebab_case_with_at_most_a_one_letter_short_spelling() {
    fn kebab(long: &str) -> bool {
        long.strip_prefix("--").is_some_and(|words| {
            words.split('-').all(|word| {
                !word.is_empty()
                    && word
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            })
        })
    }

    fn one_letter(short: &str) -> bool {
        let mut chars = short.chars();
        chars.next() == Some('-')
            && chars.next().is_some_and(|c| c.is_ascii_alphabetic())
            && chars.next().is_none()
    }

    let universal = crate::args::UNIVERSAL.iter().map(|spec| ("flz", "*", spec));
    let declared = leaves()
        .into_iter()
        .flat_map(|(path, verb)| verb.options.iter().map(move |spec| (path, verb.name, spec)));

    let wrong: Vec<String> = universal
        .chain(declared)
        .filter(|(_, _, spec)| {
            !kebab(spec.long) || (spec.short != spec.long && !one_letter(spec.short))
        })
        .map(|(path, verb, spec)| format!("{} {}: {} {}", path, verb, spec.long, spec.short))
        .collect();

    assert!(
        wrong.is_empty(),
        "{} options are spelled outside the rule:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// fails when: a verb reads an option by position rather than by name, or
/// reads only some of the four spellings it accepts elsewhere. Every row,
/// every declared option, written BEFORE the positionals as well as after.
#[test]
fn every_declared_option_reads_in_four_spellings_wherever_it_is_written() {
    let mut wrong: Vec<String> = Vec::new();

    for (path, verb) in leaves() {
        for spec in verb.options {
            let want = value_for(spec);
            let switch = matches!(spec.kind, Kind::Switch);

            let mut spellings: Vec<Vec<String>> = vec![vec![spec.long.to_string()]];
            if !switch {
                spellings = vec![
                    vec![spec.long.to_string(), want.to_string()],
                    vec![format!("{}={}", spec.long, want)],
                    vec![spec.short.to_string(), want.to_string()],
                    vec![format!("{}={}", spec.short, want)],
                ];
            }

            for written in spellings {
                for before in [true, false] {
                    let mut argv = base_argv(verb, spec.long);
                    if before {
                        argv.splice(0..0, written.iter().cloned());
                    } else {
                        argv.extend(written.iter().cloned());
                    }

                    let where_ = if before { "before" } else { "after" };
                    match crate::args::read(
                        path,
                        verb,
                        &owned(&argv.iter().map(String::as_str).collect::<Vec<_>>()),
                    ) {
                        Err(refusal) => wrong.push(format!(
                            "{} {}: {:?} {} the positionals -> {}",
                            path, verb.name, written, where_, refusal
                        )),
                        Ok(read) => {
                            let got = read.opt(spec.long);
                            let expected = if switch { Some("true") } else { Some(want) };
                            if got != expected {
                                wrong.push(format!(
                                    "{} {}: {:?} {} the positionals -> {:?}, want {:?}",
                                    path, verb.name, written, where_, got, expected
                                ));
                            }
                        }
                    }
                }
            }
        }
    }

    assert!(
        wrong.is_empty(),
        "{} readings answered the wrong thing:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The words a case adds to this verb's own, read. Named when the walk
/// accepted them, and when `saying` is given and the refusal does not say
/// it, so a caller collecting wrong answers collects nothing.
fn refusal_for(
    path: &'static str,
    verb: &'static Verb,
    spec: &crate::args::OptSpec,
    case: &[String],
    saying: Option<String>,
) -> Option<String> {
    let mut argv = base_argv(verb, spec.long);
    argv.extend(case.iter().cloned());
    let read = crate::args::read(
        path,
        verb,
        &owned(&argv.iter().map(String::as_str).collect::<Vec<_>>()),
    );

    match (read, saying) {
        (Ok(_), _) => Some(format!("{} {}: {:?} was accepted", path, verb.name, case)),
        (Err(refusal), Some(want)) if !refusal.message.contains(&want) => Some(format!(
            "{} {}: {:?} -> {:?}, want a refusal saying {:?}",
            path, verb.name, case, refusal, want
        )),
        (Err(_), _) => None,
    }
}

/// fails when: a verb accepts an option written with nothing after it, or
/// a number it cannot read, or a word outside a closed set, or a switch
/// written with a value, which read as present whatever was typed after the
/// `=` and so answered the opposite of the request (KB-258).
#[test]
fn every_declared_option_refuses_what_it_cannot_carry() {
    let mut wrong: Vec<String> = Vec::new();

    for (path, verb) in leaves() {
        for spec in verb.options {
            if matches!(spec.kind, Kind::Switch) {
                // The refusal a caller reads is pinned here rather than
                // per verb: one sentence, every switch in the tree.
                wrong.extend(refusal_for(
                    path,
                    verb,
                    spec,
                    &[format!("{}=no", spec.long)],
                    Some(format!("{} takes no value", spec.long)),
                ));
                continue;
            }

            let mut cases: Vec<Vec<String>> = vec![vec![spec.long.to_string()]];
            if matches!(spec.kind, Kind::Number) {
                cases.push(vec![spec.long.to_string(), "abc".to_string()]);
            }
            if matches!(spec.kind, Kind::Choice { .. }) {
                cases.push(vec![spec.long.to_string(), "nope".to_string()]);
            }

            for case in cases {
                wrong.extend(refusal_for(path, verb, spec, &case, None));
            }
        }
    }

    assert!(
        wrong.is_empty(),
        "{} unreadable values were answered wrongly:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// fails when: a verb refuses a word it does not declare although its row
/// does not say it does — or accepts one although the row says it does.
#[test]
fn only_the_rows_that_declare_strictness_refuse_an_unknown_word() {
    let mut wrong: Vec<String> = Vec::new();

    for (path, verb) in leaves() {
        let mut argv = base_argv(verb, "");
        argv.push("--nope".to_string());

        let refused = crate::args::read(
            path,
            verb,
            &owned(&argv.iter().map(String::as_str).collect::<Vec<_>>()),
        )
        .is_err();

        if refused != verb.strict {
            wrong.push(format!(
                "{} {}: strict={} but --nope was {}",
                path,
                verb.name,
                verb.strict,
                if refused { "refused" } else { "accepted" }
            ));
        }
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The option spellings a block of help text teaches. The settings
/// families are not among them: `--X<key>`, `--hook` and its
/// `--NAME.key` sub-options carry keys a provider owns, and a row declares
/// that its verb takes settings rather than which keys exist.
fn advertised_options(text: &str) -> Vec<&str> {
    text.split(|c: char| c.is_whitespace() || c == ',' || c == '|' || c == ']')
        .map(|word| word.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '-'))
        .map(|word| word.split('=').next().unwrap_or(word))
        .filter(|word| word.starts_with("--") && word.len() > 2)
        .filter(|word| {
            // `--<key>` is the shape a settings document is taught in, not
            // a spelling anyone types, and `settings::SETTING_KEYS` names
            // the plain words that document owns rather than a row.
            !word.starts_with("--X")
                && !word.contains('.')
                && !word.contains('<')
                && !crate::settings::SETTING_KEYS.contains(word)
        })
        .collect()
}

/// Every option any verb under `cmd` declares, the universal two included:
/// what a screen for that command may teach.
fn declared_under(cmd: &'static Command) -> Vec<&'static str> {
    let mut out: Vec<&'static str> = crate::args::UNIVERSAL
        .iter()
        .flat_map(|spec| [spec.long, spec.short])
        .collect();

    for verb in cmd.verbs {
        match &verb.body {
            Body::Table(table) => out.extend(declared_under(table)),
            Body::Run(_) => {
                out.extend(verb.options.iter().flat_map(|spec| [spec.long, spec.short]))
            }
        }
    }

    out
}

/// fails when: an error's hint names a `flz` command no row defines, so
/// the next step it gives cannot be typed.
#[test]
fn every_hint_that_names_flz_names_a_verb_it_has() {
    let verbs: Vec<String> = leaves()
        .iter()
        .map(|(path, verb)| format!("{} {}", path, verb.name))
        .collect();
    let named = |at: &str| {
        verbs
            .iter()
            .any(|v| at == v || at.starts_with(&format!("{v} ")))
    };

    let stale: Vec<String> = flz_transport::errors::codes()
        .filter_map(|code| Some((code, flz_transport::errors::entry(code)?.hint.as_deref()?)))
        .filter(|(_code, hint)| {
            hint.match_indices("flz ")
                .any(|(at, _)| !named(&hint[at..]))
        })
        .map(|(code, hint)| format!("{code}: {hint}"))
        .collect();

    assert!(stale.is_empty(), "hints naming no flz verb: {stale:#?}");
}

/// fails when: a screen's notes or a usage line print an option spelling
/// no row declares, so a caller types a word the verb will not read. The
/// rest of a screen is rendered from the rows, so only the notes can.
#[test]
fn every_option_a_screen_prints_is_declared_by_a_row() {
    let mut undeclared: Vec<String> = Vec::new();

    for cmd in commands() {
        let declared = declared_under(cmd);
        for token in advertised_options(cmd.notes.unwrap_or_default()) {
            if !declared.contains(&token) {
                undeclared.push(format!("{} screen prints undeclared {}", cmd.path, token));
            }
        }
    }

    for (path, verb) in leaves() {
        let declared: Vec<&str> = verb
            .options
            .iter()
            .chain(crate::args::UNIVERSAL.iter())
            .flat_map(|spec| [spec.long, spec.short])
            .collect();

        let mut texts = vec![crate::args::usage_line(path, verb)];
        if let Some(own) = verb.notes {
            texts.push(own.to_string());
        }

        for text in texts {
            for token in advertised_options(&text) {
                if !declared.contains(&token) {
                    undeclared.push(format!(
                        "{} {} prints undeclared {}",
                        path, verb.name, token
                    ));
                }
            }
        }
    }

    undeclared.sort();
    undeclared.dedup();
    assert!(
        undeclared.is_empty(),
        "{} printed option spellings are declared by no row:\n{}",
        undeclared.len(),
        undeclared.join("\n")
    );
}

/// fails when: a verb declares an option its screen does not teach, so
/// the only way to find it is to read the source.
#[test]
fn every_option_a_row_declares_appears_in_its_screen() {
    let mut untaught: Vec<String> = Vec::new();

    for (cmd, verb) in leaf_rows() {
        let taught = help::verb_screen(cmd, verb);
        for spec in verb.options {
            if !taught.contains(spec.long) {
                untaught.push(format!(
                    "{} {} declares {}, its screen does not teach it",
                    cmd.path, verb.name, spec.long
                ));
            }
        }
    }

    assert!(
        untaught.is_empty(),
        "{} declared options appear in no screen:\n{}",
        untaught.len(),
        untaught.join("\n")
    );
}

/// fails when: a verb's usage line stops naming what the verb reads — the
/// line is rendered from the row, so this pins that it says every required
/// positional and every option.
#[test]
fn a_usage_line_names_every_positional_and_option_its_row_declares() {
    let mut missing: Vec<String> = Vec::new();

    for (path, verb) in leaves() {
        let line = crate::args::usage_line(path, verb);

        for slot in verb.positionals {
            if !line.contains(slot.name) {
                missing.push(format!("{} {}: {}", path, verb.name, slot.name));
            }
        }
        for spec in verb.options {
            if !line.contains(spec.long) {
                missing.push(format!("{} {}: {}", path, verb.name, spec.long));
            }
        }
    }

    assert!(missing.is_empty(), "{}", missing.join("\n"));
}
