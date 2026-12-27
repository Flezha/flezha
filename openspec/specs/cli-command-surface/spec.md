# cli-command-surface Specification

## Purpose

The `flz` command line is a user-facing surface: how an option may be spelled, what a
subcommand list must name, and that every screen is pinned by a capture. These rules were
enforced by habit and by three goldens, and stated in no specification — which is why an
option spelling and a subcommand list could each contradict nothing.
## Requirements
### Requirement: An option's four spellings SHALL be one option

Every `flz` option SHALL be read in all four of `--long=value`, `--long value`,
`-s=value` and `-s value`, and a short alias SHALL resolve to its long key in each of
them. A reader that recognises an option in one spelling and not another SHALL NOT
exist: an option the user typed is either read or refused with the flag named,
never dropped in silence.

A bare word containing `=` and no leading `-` is a positional argument and SHALL NOT
be read as an option, except the plugin-setting form governed by the requirement
below.

#### Scenario: A short flag written with `=` reaches the request

- **WHEN** `flz plugin enable p prov -o=json` is run
- **THEN** the enable request SHALL carry the option `output` with the value `json`,
  identically to `--output=json`, `--output json` and `-o json`

#### Scenario: A positional `key=value` word is not an option

- **WHEN** an argument list contains a bare word such as `topic=t`
- **THEN** no option named `topic` SHALL be read from it

### Requirement: A subcommand list SHALL name every subcommand its command answers

A `flz` help screen carrying a `COMMANDS:` or `SUBCOMMANDS:` block SHALL list in that
block every subcommand the command answers, `help` included. A command that answers a
verb its own screen does not name leaves the user to discover it elsewhere, which
is what a help screen exists to prevent.

A screen that documents whole invocations, or options rather than subcommands, carries
no such block and is not governed by this requirement.

#### Scenario: Every command table's screen offers `help`

- **WHEN** the help screens are enumerated
- **THEN** every screen carrying a `COMMANDS:` or `SUBCOMMANDS:` block SHALL list
  `help` among its rows

### Requirement: Every help screen SHALL be pinned byte for byte by a capture

Each screen `flz` prints SHALL be captured from the binary and compared byte for byte
by the test suite, so that any change to user-visible text is deliberate and
visible in a diff. A screen is rendered from the verb rows and the catalogue, so a change to a
row, to an operation's documentation or to the renderer changes what a user sees; the capture
is what makes that change visible and reviewable.

The set of captures and the set of screens SHALL be equal, so that a screen cannot
stop being checked without the suite saying so.

#### Scenario: An edited screen fails until its capture is retaken

- **WHEN** a help screen's text changes and its capture does not
- **THEN** the suite SHALL fail, naming the screen and the first line that differs

#### Scenario: A changed operation description reaches the screen and fails its capture

- **WHEN** the first sentence of a published operation's documentation changes and
  `crates/cli/catalogue.json` is regenerated
- **THEN** the screen of the verb that calls that operation SHALL print the new sentence, and
  the suite SHALL fail until that screen's capture is retaken

#### Scenario: A screen without a capture fails

- **WHEN** a screen has no capture file, or a capture file names no screen
- **THEN** the suite SHALL fail

### Requirement: A plugin setting SHALL be read with or without its leading dashes

A repeatable plugin setting SHALL be read from `X<key>=<value>` as well as from
`--X<key>=<value>` and `--X<key> <value>`, on every surface that takes settings —
`flz plugin enable`, `flz namespace create` and `flz namespace set-quota`. The bare
spelling is what the CLI's own help screens and usage lines teach, and a setting a
user typed that reaches no request is a plugin configured with nothing and told
nothing.

A word is a setting when, and only when, it is spelled `X<key>=<value>` with a
non-empty `<key>`. The `=` is what makes the bare spelling readable: with no leading
dashes there is nothing else to separate `Xhosts` from a positional word, so a bare
`X<key>` SHALL NOT consume the argument after it as its value, and a bare word whose
key does not begin with `X` SHALL remain a positional argument.

#### Scenario: The documented invocation carries its settings

- **WHEN** `flz plugin enable kafka_producer my_provider Xhosts=kafka:9092 Xtopic=my_topic` is run
- **THEN** the enable request SHALL carry the settings `hosts` and `topic` with the
  values the user typed, identically to the `--Xhosts=` / `--Xtopic=` spelling

#### Scenario: A bare setting does not eat the next word

- **WHEN** an argument list contains a bare `Xhosts` with no `=`
- **THEN** no setting SHALL be read from it, and the argument after it SHALL NOT be
  consumed as its value

### Requirement: Every option spelling the CLI prints SHALL be one it reads

A spelling the CLI prints SHALL be one the parser reads. Every option spelling that
appears in a `flz` help screen, or in a usage line the CLI prints, is read by the
parser that answers that command. The printed text is the interface's promise; a
spelling advertised and not read is an instruction that silently does nothing, which
is worse than one that is refused.

The plugin-setting family SHALL be checked mechanically: the test suite SHALL scan the
user-visible text for every settings-shaped token it prints and assert the parser
reads each one back with the key and value the text shows, so that an example added to
a screen is covered by the check without anyone remembering to extend it.

#### Scenario: An advertised setting the parser cannot read fails the suite

- **WHEN** a help screen or usage line prints a settings-shaped token the parser does
  not read
- **THEN** the suite SHALL fail, naming the text it came from and the token

### Requirement: A verb whose effect the user's words choose SHALL refuse a word it cannot act on

`flz boot await` and `flz reset` SHALL refuse an argument they do not recognise, naming the
argument on stderr, exiting non-zero and reaching no controller call. These two verbs are
the ones where guessing is worse than stopping: one blocks the user for as long as its
option says, the other deletes state. A typed word neither can act on means the run about to
happen is not the run that was asked for.

Refusing an argument the verb **does not recognise** is a guarantee about these two verbs
and not about the whole command line: every other `flz` verb passes an unrecognised word on
and answers with its defaults. Refusing an option written with **no value** is a separate
guarantee and is given by every verb, under the requirement above; these two verbs are not
excused from it and SHALL NOT re-state it in a walk of their own.

The refusal SHALL survive any widening of how these verbs read their options — an option
read in more spellings must not be an argument list checked in fewer, because the silence
that replaces a refusal is the failure this surface's requirements exist to prevent.

Which verbs refuse SHALL be a field of the verb's declaration rather than a walk each verb
writes for itself, so that the guarantee is read from one place and extending it to a third
verb is a decision recorded in that verb's row.

#### Scenario: An argument the verb cannot act on stops the run

- **WHEN** `flz boot await --nope` is run
- **THEN** the run SHALL exit non-zero, name `--nope` on stderr, and reach no
  `CliManager` call

#### Scenario: An option written with no value stops the run

- **WHEN** `flz boot await --timeout` is run with nothing after it
- **THEN** the run SHALL exit non-zero saying the option requires a value, and SHALL NOT
  fall back to the default wait

#### Scenario: Strictness is read from the declaration

- **WHEN** the verbs that refuse an unrecognised argument are enumerated
- **THEN** they SHALL be exactly the verbs whose rows declare it, and no verb SHALL carry
  an argument walk of its own to obtain it

### Requirement: An option written with no value SHALL be refused, never defaulted

Every `flz` option that takes a value SHALL be refused when the user writes it with
nothing after it, naming the flag on stderr, exiting non-zero and reaching no controller
call. An option that is absent and an option written with no value are different requests:
the first asks for the default, the second asks for a value the user did not supply.
A reader that cannot tell them apart answers the second with the first, in silence, and the
user is told nothing, which is the failure "either read or refused with the flag named"
already forbids for a spelling and must equally forbid for a value.

The distinction SHALL be carried by the option scanner rather than re-derived by each
reader. A scanner that answers only *value* or *nothing* forces every caller to guess which
of the two it was handed, and a refusal written at each call site is the same sentence
copied once per option.

A value the user wrote and left empty is a value that was supplied, not a value that is
missing: an option given an explicitly empty argument SHALL NOT be refused by this rule, and
the reader's own rule for an empty value applies.

#### Scenario: A trailing option is refused instead of taking the default

- **WHEN** `flz token issue p ns viewer --ttl` is run with nothing after `--ttl`
- **THEN** the run SHALL exit non-zero naming `--ttl` on stderr, and SHALL reach no
  `CliManager` call issuing a token with the default lifetime

#### Scenario: An option that is absent still takes its default

- **WHEN** `flz token issue p ns viewer` is run with no `--ttl` at all
- **THEN** the token SHALL be issued with the default lifetime, exactly as before

#### Scenario: A switch spelling may not short-circuit the refusal

- **WHEN** a command is given both the `--json` switch and a trailing `--output`
- **THEN** the run SHALL be refused naming `--output`, rather than answered with the
  format the switch asked for

#### Scenario: An explicitly empty value is not a missing value

- **WHEN** an option is written with an empty argument, such as `--init-values ""`
- **THEN** the run SHALL NOT be refused, and the reader's own rule for an empty value
  applies

### Requirement: A numeric option SHALL be refused when its value is not a number

Every `flz` option whose value is a number SHALL refuse a value it cannot read, naming the
option and the value on stderr, exiting non-zero and reaching no controller call. Dropping
the value instead leaves the reader answering with its default, which is the request the
user did not make: a `--limit` that will not parse becomes every record, a `--duration-ms`
that will not parse becomes the thirty-second default, and neither is distinguishable from an
option nobody typed.

Passing the unread value on to the controller is not an answer either. A value the command
line can see is wrong is refused where the option's name is still known, rather than sent on
as a string for something further away to reject in words that name neither the option nor
the user's spelling of it.

The parse SHALL be carried by the option scanner rather than re-derived by each reader, for
the reason the neighbouring requirement gives: the refusal names the option, and the option's
name is what the scanner has and the caller does not.

A range rule is the option's own and is not this rule. An option that additionally requires
its number to be positive, or to fall in a band, SHALL refuse out-of-range values in its own
words; only "this is not a number" is shared.

#### Scenario: A non-numeric value stops the run instead of taking the default

- **WHEN** `flz audit read f --limit abc` is run
- **THEN** the run SHALL exit non-zero naming `--limit` and the value `abc` on stderr, and
  SHALL reach no `CliManager` call reading the log

#### Scenario: A non-numeric value is not passed on to the controller

- **WHEN** `flz relay scale g 2 --timeout abc` is run
- **THEN** the run SHALL be refused, and no request carrying `abc` as a timeout SHALL be
  built

#### Scenario: A numeric value is read exactly as before

- **WHEN** `flz audit read f --limit 5` is run
- **THEN** the read request SHALL carry the limit `5`

#### Scenario: An absent numeric option still takes its default

- **WHEN** `flz audit read f` is run with no `--limit` at all
- **THEN** the read request SHALL carry no limit, exactly as before

### Requirement: One invocation SHALL build one request

The same `flz` invocation SHALL build the same controller request every time it is run. The
request SHALL be one door call naming the operation, its arguments as one JSON array whose
object keys are emitted in a fixed order, and the trailing options list.

An output that differs between two runs of one binary cannot be diffed against a run of
another, so it makes every comparison of two builds cost a proof that the difference was
not the change under test.

#### Scenario: Repeated identical invocations produce identical requests

- **WHEN** `flz relay start fac --id op --partitions 4` is run
  repeatedly against the same binary
- **THEN** every run SHALL produce the same door call, byte for byte

#### Scenario: A start without an id builds one request

- **WHEN** `flz relay start fac --partitions 4` is run repeatedly against the
  same binary
- **THEN** every run SHALL produce the same door call, byte for byte, because
  the id is generated by the controller and not by the CLI

### Requirement: A numeric positional argument SHALL be refused when its value is not a number

A positional argument the CLI reads as a number SHALL be refused by the same
reader every numeric option goes through, and SHALL NOT be forwarded to the
controller unread. A verb SHALL NOT answer the same typo two ways depending on
whether the user wrote the value as an option or as a positional.

#### Scenario: A word is written where a positional number is expected

- **WHEN** a user writes a non-numeric word in a positional slot the verb
  reads as a number
- **THEN** the CLI SHALL refuse it locally, naming the argument and the value, and
  SHALL NOT reach the controller

#### Scenario: A positional and an option are refused by one sentence

- **WHEN** a non-numeric value is written in a positional slot, and the same value
  is written behind a numeric option
- **THEN** both SHALL be refused by one sentence naming the argument and the
  value, differing only in what the argument is called — the flag for an option,
  and the name the verb's own usage line gives for a positional

#### Scenario: One verb refuses both spellings in one invocation

- **WHEN** a user writes an unreadable number as a positional and as an
  option in the same invocation
- **THEN** the verb SHALL refuse rather than refuse the option and forward the
  positional

### Requirement: Every verb SHALL carry its options and the caller's credential as one trailing list

Every request `flz` builds SHALL end with one options keyword list, whatever else the
verb carries, and the caller's credential SHALL ride that list and nothing else. The output
format the caller asked for SHALL ride the same list as `output`, set when `--json` or
`--output json` is written and absent otherwise, and no verb SHALL take the format as a
positional argument. A verb
whose optional flags were spelled as positional arguments with defaults SHALL carry
them in that list instead, so that the credential is always the last slot and a new
optional flag has somewhere to go. A verb whose only free argument is a JSON document
SHALL keep the document and gain the list beside it. This rule governs the request the
CLI builds, not the spelling of the user-facing flags. `flz relay start` SHALL
read a first message as `send` spells it, `--text`/`-t` with an optional `--channel`/`-c`,
for both relay kinds, and SHALL carry `text` and `channel` in the options list as text;
the controller SHALL deliver that message as the instance's first input on the mechanism a
tasklet's spawn uses, and an instance started without `--text` SHALL wait for `send`.
`--channel` without `--text` SHALL be refused by the verb. `--init-values` SHALL mean initial
state per tasklet for both kinds. `flz relay start` and `flz schedule add` SHALL declare
no `kind` option: the kind is the factory's, announced by its runner, and a written `--kind`
SHALL be refused as an unknown option by the same rule that refuses any option a verb does not
declare. The help screens of both verbs, pinned by their captures, SHALL NOT mention `--kind`.

#### Scenario: A verb with no options still ends with the list

- **WHEN** `flz boot status` or `flz plugin list` is run
- **THEN** the request SHALL end with an options list, empty when no token, request
  id or output format is given, and the controller SHALL apply the defaults it applies today

#### Scenario: The format rides the list

- **WHEN** `flz relay list --json` or `flz namespace delete ghost --json` is run
- **THEN** the request SHALL carry `output: "json"` in the options list and no positional
  format argument

#### Scenario: `relay start` carries its trailing flags in the list

- **WHEN** `flz relay start <factory> --id <op> --plugins '[…]'` is run
- **THEN** the request SHALL carry `id` and `plugins` in the options list, as text
  where the controller reads text, SHALL carry no `kind` entry, and SHALL carry no
  positional placeholder for an absent flag

#### Scenario: `relay start` carries a first message

- **WHEN** `flz relay start paper_order --text '{"symbol":"AAPL"}' --channel order` is run
  for a factory its runner announced as a steps relay
- **THEN** the options list SHALL carry `text` and `channel` as text, the instance SHALL
  receive that message as its first input on `order`, and a `once` steps relay SHALL run its
  pass over it

#### Scenario: `relay start` without a message starts an instance that waits

- **WHEN** `flz relay start paper_order` is run and
  `flz relay send <id> --text '{"symbol":"AAPL"}'` follows
- **THEN** the options list SHALL carry no `text` entry, the instance SHALL wait for its
  first message, and the send SHALL be that message

#### Scenario: `relay start` without an id carries none

- **WHEN** `flz relay start <factory>` is run with no `--id`
- **THEN** the options list SHALL carry no `id` entry, and the request SHALL carry no
  positional placeholder for it

#### Scenario: A written kind is an unknown option on both verbs

- **WHEN** `flz relay start echo --kind stream` or
  `flz schedule add n --cron "* * * * *" --tz UTC --factory f --kind steps` is run
- **THEN** the CLI SHALL refuse `--kind` as an option the verb does not declare, SHALL build
  no request, and `flz relay start --help` and `flz schedule --help` SHALL match their
  captures with no `--kind` line

#### Scenario: One rule, one test

- **WHEN** the CLI's request-shape test runs over every verb the wire contract exports
- **THEN** it SHALL assert the trailing list for every verb from one table, so that a
  verb added without the list fails the test rather than the user

### Requirement: Every verb SHALL declare its positional arguments and its options once

Every `flz` verb SHALL declare, in one row beside the verb's own name, the positional
arguments it takes and every option it reads — the long spelling, the short alias, the
kind of value and whether it is required — and every reader, refusal, arity check and
usage line for that verb SHALL be derived from that row rather than written beside it. A
verb that reads a word the row does not declare, or prints a word the row does not
declare, is a grammar the user cannot discover from the surface that teaches it.

The row is the only place a verb's grammar is written down, and a help screen SHALL be
rendered from it: the usage line, the list of a command's verbs and the list of a verb's
options SHALL each come from the rows, so a screen cannot print an option the row does not
declare nor leave out one it does. Hand-written text on a screen SHALL be limited to examples
and notes that only the CLI has.

#### Scenario: A verb with no declaration does not ship

- **WHEN** a command table gains a verb row that declares no positionals and no options
- **THEN** the build or the test suite SHALL fail naming the verb, rather than the verb
  reading its arguments by hand

#### Scenario: An option printed and not declared fails the suite

- **WHEN** a help screen's hand text or a usage line prints an option spelling that the
  printing verb's row does not declare
- **THEN** the suite SHALL fail naming the verb, the text it came from and the spelling

#### Scenario: An option added to a row appears on its screen

- **WHEN** a verb's row gains an option
- **THEN** the verb's help screen SHALL list it with no edit to the screen's hand text, and the
  screen's capture SHALL fail until it is retaken

#### Scenario: A usage line is the row rendered

- **WHEN** a verb is invoked with too few positional arguments
- **THEN** the usage line it prints SHALL be rendered from its row, naming exactly the
  positionals and options the row declares, and SHALL be the same text the verb's help
  screen shows

### Requirement: An option SHALL be read wherever the user writes it

Every `flz` option SHALL be read wherever it appears in the argument list, and the
positional arguments SHALL be the words that remain once the declared options and their
values are taken out. A verb SHALL NOT decide which words are options by their position,
because a user who writes a flag before the subject of the command then has the flag
itself taken as the subject: the request that reaches the controller is one nobody asked
for, and the refusal that comes back names the wrong thing.

A word that matches no declared option is a positional argument, whatever it begins with,
except where the verb's row declares that it refuses unrecognised words.

#### Scenario: A credential written before the subject still authenticates

- **WHEN** `flz relay stop --token <token> op1` is run
- **THEN** the request SHALL name `op1` as the relay and carry `<token>` in its
  options list, identically to `flz relay stop op1 --token <token>`

#### Scenario: A namespace written before the subject reaches the request

- **WHEN** a verb that takes `--namespace` is invoked with the flag written before its
  positional arguments
- **THEN** the request SHALL carry the namespace, and the positional arguments SHALL be
  the words that remain

### Requirement: A refusal or a rendered error SHALL be written to stderr

Every refusal and every error a `flz` verb renders SHALL be written to the stderr of the process the user ran, whatever the verb's family and whatever the output format, and the stream SHALL NOT be a per-call argument. A user who pipes a verb's output into a file or another program is collecting the answer, not the failure; a failure written to stdout is a failure inside the data, and a failure written to the controller's own stderr is a failure the user never sees at all.

A verb body evaluated on the controller SHALL write its failures to the stderr device bound to its request, which sends them to the stderr of the `flz` that sent it, and SHALL NOT name a local stream. A named stream selects the device registered under that name on the node the body is running on, which for every controller-side verb is the controller's log rather than the user's terminal.

A failure SHALL be rendered by the error model's one renderer: in text, the line `error: <message> (<code>)` and, when the code has a hint, the line `hint: <hint>`; under `--json` or `--output json`, the one-line object `{"error": {"code", "class", "message", "details", "hint"}}`. A failure SHALL be rendered once: `flz` SHALL add no line of its own after a failure the controller rendered. `flz`'s own refusals, of the command line, of a controller it cannot reach or that does not accept its request, and of an `flzvm` it cannot start, SHALL be rendered in the same two forms by the same catalogue. Under the rich style, and only when its stderr is a terminal, `flz` SHALL draw the same message, code and hint as one panel with the exit code, from the failure's JSON form, by one function for the controller's failures and its own; whenever stderr is not a terminal the text form above SHALL be written unchanged.

A refused verb SHALL exit with the exit code of its error's class: 1 internal, 2 invalid, 3 unreachable, 4 denied, 5 not_found, 6 conflict, 7 unavailable. It SHALL halt the calling process without printing a language-level exit trace over the rendering. The verb's success output stays on stdout, and an acting verb's success output is text whatever the format.

#### Scenario: A relay failure is not in the data

- **WHEN** a `flz relay` verb fails and its stdout is captured separately from its
  stderr, with and without `--json`
- **THEN** the error SHALL appear on stderr and stdout SHALL carry none of it

#### Scenario: One device, declared nowhere per verb

- **WHEN** the controller-side verb bodies are enumerated
- **THEN** none SHALL name the stream it prints its failure to, and none SHALL render a
  reason as text itself

#### Scenario: A verb evaluated on the controller renders on the caller's stderr

- **WHEN** a `flz` verb is evaluated on the controller node through its socket request and
  refuses
- **THEN** the refusal SHALL appear on the stderr of the process that ran `flz`,
  and SHALL NOT appear only in the controller's own log

#### Scenario: The rendering is not buried under an exit trace

- **WHEN** a `flz` verb refuses
- **THEN** the caller's stderr SHALL carry the rendering and no language-level exit
  banner, and no second line from `flz`

#### Scenario: The text form names the code and the next command

- **WHEN** `flz namespace delete ghost` is run and `ghost` does not exist
- **THEN** stderr SHALL carry `error: ` followed by a sentence naming `ghost` and ending
  `(namespace.not_found)`, then `hint: flz namespace list`, and the exit code SHALL be 5

#### Scenario: The JSON form is one parseable object

- **WHEN** `flz namespace delete ghost --json` is run and `ghost` does not exist
- **THEN** stderr SHALL carry exactly one line that parses as JSON, whose `error.code` is
  `namespace.not_found`, `error.class` is `not_found`, `error.details.namespace` is `ghost`
  and `error.hint` is `flz namespace list`, and stdout SHALL be empty

#### Scenario: A refusal per class exits with its code

- **WHEN** a verb is refused once for each class: a malformed command line, a token-less
  gated verb under enforcement, an unknown namespace, a duplicate schedule name, a quota
  reached, a controller that is not running, a verb whose controller answers not ready, and
  an uncatalogued reason injected in a test
- **THEN** they SHALL exit 2, 4, 5, 6, 6, 3, 7 and 1 in that order

#### Scenario: A terminal draws the same fields as a panel

- **WHEN** `flz namespace delete ghost --yes` is run with stdout and stderr on a terminal and `ghost` does not exist
- **THEN** stderr SHALL carry one panel holding the same message, `namespace.not_found`, `flz namespace list` and exit code 5, and the same command with stderr redirected to a file SHALL write exactly the two text lines

### Requirement: `flz namespace list` SHALL answer from the namespace catalog

`flz namespace list` SHALL answer from the durable namespace catalog, the same store `flz namespace create`, `delete`, `show` and `set-quota` write, and SHALL report for each namespace whether a hub for it is running on any controller of the cluster, and on which controllers. A namespace created a moment earlier SHALL therefore appear, whether or not anything is running in it. The answer SHALL be the same whichever controller answers it.

The verb's declared row SHALL be unchanged: the same verb name, the same action and the same scope it binds today. Only the data the body reads changes, so no user gains or loses the ability to run it.

A caller that is not an admin in the system namespace SHALL see only the namespace it is bound to, through the same filter the other catalog-reading verbs use.

The command's help text SHALL describe what it now answers, rather than naming running namespaces only.

#### Scenario: A created namespace is listed

- **WHEN** a user runs `flz namespace create billing` and then `flz namespace list`
- **THEN** `billing` SHALL appear in the output

#### Scenario: The output says what is running

- **GIVEN** a catalog holding two namespaces, one of which has a live hub on some controller of the cluster
- **WHEN** a user runs `flz namespace list`
- **THEN** both SHALL appear, and the output SHALL distinguish the one with a live hub from the one without, naming the controllers that run the live one

#### Scenario: A hub that runs only on another controller

- **GIVEN** controllers A and B, and namespace `trader` whose hub runs on B only
- **WHEN** a user connected to A runs `flz namespace list`
- **THEN** `trader` SHALL be shown as running, on B

#### Scenario: A namespace-scoped caller sees its own namespace only

- **GIVEN** a caller bound to `team-orders` and a catalog holding several namespaces
- **WHEN** it runs `flz namespace list`
- **THEN** the output SHALL name `team-orders` and no other namespace

#### Scenario: The verb's authorization is unchanged

- **WHEN** the declared verb row for `flz namespace list` is read after this change
- **THEN** its verb name, action and scope SHALL be the ones it bound before, so a caller authorized for it before is authorized for it after

### Requirement: Every option SHALL be spelled in kebab-case with at most a one-letter short spelling

Every option a `flz` verb row declares SHALL have a long spelling of two dashes followed by
lowercase words joined by single dashes, and SHALL have either no short spelling (the row
repeats the long spelling) or a short spelling of one dash and one letter. An option spelled
with an underscore, and a short spelling of two or more letters, SHALL NOT be declared. A
two-letter short spelling reads as two one-letter flags run together, and an underscore in one
long spelling among dashed ones is a spelling the user has to remember as the exception.

The rule SHALL be enforced by a CLI test that walks every option every verb row declares,
so that an option added with a non-conforming spelling fails the test rather than reaching a
user.

#### Scenario: The initial values option is kebab-case

- **WHEN** `flz relay start echo --init-values '{"count": 1}'` or
  `flz schedule add n --cron "* * * * *" --tz UTC --factory f --init-values '{}'` is run
- **THEN** the request SHALL carry the initial values, and `--init_values` and `-iv` SHALL
  NOT be read as that option

#### Scenario: A two-letter short spelling fails the test

- **WHEN** a verb row declares an option whose short spelling is `-si`
- **THEN** the CLI test SHALL fail naming the verb and the spelling

#### Scenario: An underscore in a long spelling fails the test

- **WHEN** a verb row declares an option whose long spelling contains `_`
- **THEN** the CLI test SHALL fail naming the verb and the spelling

#### Scenario: An option may have no short spelling

- **WHEN** `flz relay rewind my_loop --to-iteration 3` or
  `flz relay start echo --partitions 4` is run
- **THEN** the option SHALL be read, and neither option SHALL have a short spelling

#### Scenario: `-i` names the id on start

- **WHEN** `flz relay start echo -i my_echo` is run
- **THEN** the request SHALL carry the id `my_echo`, identically to `--id my_echo`

### Requirement: Every verb SHALL accept the output format

`--json` and `--output <text|json>` SHALL be options every `flz` verb carries, declared once
beside `--token` and `--help`, so that no verb refuses them as unknown. On every verb that
reaches a controller, they SHALL select the form of the answer, whether the verb reads or
acts: under `--json` a success SHALL be printed on stdout as the JSON the controller's door
answers for the same operation, the same JSON an SDK or HTTP caller receives. On every verb,
they SHALL select the form of a failure. When `flz` refuses the command line itself, it SHALL
honour a `--json` or `--output json` written anywhere in it.

#### Scenario: An acting verb takes --json

- **WHEN** `flz relay start echo --json` is run against a controller whose namespace
  quota is reached
- **THEN** the verb SHALL NOT refuse `--json` as an unknown option, and stderr SHALL carry the
  JSON error with code `quota.exceeded`

#### Scenario: An acting verb's success is JSON

- **WHEN** `flz relay start echo --json` succeeds
- **THEN** stdout SHALL carry one JSON value naming the started relay's id, and the exit
  code SHALL be 0

#### Scenario: A listing that had no JSON form has one

- **WHEN** `flz dlq list --json` is run
- **THEN** stdout SHALL carry the parked entries as one JSON array, and an empty queue SHALL
  print `[]`

#### Scenario: A command-line refusal honours --json

- **WHEN** `flz relay start echo --nope --json` is run
- **THEN** stderr SHALL carry the JSON error with code `usage.unknown_option`, details naming
  `--nope`, and the exit code SHALL be 2

### Requirement: `flz relay call` SHALL print the answer and exit by the failure's class

`flz relay call <relay_id>` SHALL read `--text` / `-t` (required, the input's payload),
`--channel` / `-c` (the entry channel, optional), `--answer-channel` (the channel whose output
answers, optional, no short spelling), `--key` (a partition group's key, optional), `--timeout`
(the deadline in milliseconds, no short spelling; when absent the controller's
`call_channel_deadline_ms`, 30 000 unless set) and `--namespace`, declared in
its verb row like every verb's. It SHALL call the relay through the published
`Flezha.Service.Relay.call/6`, print the answer's payload on stdout followed by one newline,
and exit 0. A failure SHALL be rendered on stderr in the error model of `give-every-error-a-code`
and SHALL exit with the code of its class: `call.timeout` 7, a denied act 4,
`relay.not_found` 5, `call.target_unkeyed` 2. Its help screen SHALL be pinned by a capture.

#### Scenario: An answer is printed

- **WHEN** `flz relay call echo --text hello` is run against a relay that emits its input on an output
- **THEN** stdout SHALL be `hello` and one newline, stderr SHALL be empty, and the exit code SHALL be 0

#### Scenario: The answer channel picks the answer

- **WHEN** `flz relay call quoter --text EUR/USD --answer-channel quotes` is run against a relay that emits on `audit` and then on `quotes`
- **THEN** stdout SHALL be the `quotes` output and one newline

#### Scenario: A timeout exits 7

- **WHEN** `flz relay call slow --text x --timeout 100` is run against a relay whose turn takes longer
- **THEN** stderr SHALL carry `call.timeout`, stdout SHALL be empty, and the exit code SHALL be 7

#### Scenario: The timeout has no short spelling

- **WHEN** `flz relay call echo -t hello` is run
- **THEN** `-t` SHALL be read as `--text`, and the deadline SHALL be the default

#### Scenario: The default deadline is the controller's

- **WHEN** the controller runs with `call_channel_deadline_ms` set to 200 and `flz relay call slow --text x` is run without `--timeout` against a relay whose turn takes longer
- **THEN** stderr SHALL carry `call.timeout` after about 200 ms and the exit code SHALL be 7

### Requirement: `flz relay send` and `flz relay call` SHALL reach a partition group's member by key

`flz relay send` SHALL read `--key`, and both verbs SHALL resolve a partition group id and a key
to the member whose key-group range owns the key, by the one resolution `flz state get` uses. A
group named with no key SHALL fail naming the group's members, and SHALL NOT answer that the
relay was not found.

#### Scenario: `send` to a group reaches the owner

- **WHEN** `flz relay send prices --key EURUSD --channel trades --text '{"pair":"EURUSD"}'` is run against a group of two members
- **THEN** the member owning `EURUSD` SHALL receive the input, and the verb SHALL report the delivery

#### Scenario: `send` to a group without a key names the members

- **WHEN** `flz relay send prices --text x` is run against a partition group
- **THEN** it SHALL fail naming `prices#p0` and `prices#p1`, and SHALL NOT print `relay 'prices' not found`

### Requirement: `flz relay start` SHALL take no option that changes the class's behaviour

`flz relay start` SHALL take `--id`, `--partitions`, `--init-values`, the first
message (`--text` with `--channel`), the plugins attached at start (`--plugins`), the
namespace and the caller's credential, and the output format, and no other option: each
names what makes an instance this instance, never how its class behaves.
`--snapshot-interval` SHALL not exist. The help capture of the verb SHALL be re-pinned.

#### Scenario: The retired option is unknown

- **WHEN** `flz relay start echo --snapshot-interval 5000` runs
- **THEN** the CLI SHALL refuse the option as unknown on stderr and exit non-zero, and the pinned help capture SHALL list no such option

#### Scenario: A start names how it runs nowhere

- **WHEN** `flz relay start --help` is read
- **THEN** its help SHALL say that how the relay runs is the factory's, announced by its runner, and SHALL list no option that sets it

### Requirement: `flz relay info` SHALL show the relay's API

`flz relay info <id>` SHALL print an `API` section listing each entry channel of the
relay's factory with its format, whether it answers, its description, its input schema on one
line, and one example `flz relay call` command, and SHALL say when connected runners announce
different APIs or a channel's tool name is taken. With `--json` the section SHALL be the entries
as data.

#### Scenario: Info shows how to call

- **WHEN** `flz relay info orders-eu` is run for an `orders` relay whose `place` channel is
  described
- **THEN** the output holds an `API` section naming `place`, `json → answer`, its description, its
  schema and a line `flz relay call orders-eu --channel place --arg pair=... --arg amount=...`

### Requirement: `flz relay call` SHALL take typed arguments

`flz relay call <id> --channel <ch>` SHALL accept repeated `--arg name=value`, read the
channel's schema once through the door, coerce each value by its property type (`string`,
`number`, `integer`, `boolean`) and call `Relay.call_channel`. It SHALL refuse with
`api.input_invalid`, naming `--text` in its hint, `--arg` on a channel that is not `json`, has no
schema, or names a property typed `object` or `array`, or a value that does not coerce. A name
the schema does not declare SHALL be kept as one field of that name, never nested, and is
refused when the schema forbids additional properties. `--key` SHALL reach the partition member
it owns, and a partition group's API SHALL be its members' factory's. `--text` SHALL send its
payload as the value unchanged, also to a relay whose runners announced no API, and a channel
without an answer SHALL print `accepted`.

#### Scenario: Numbers are numbers

- **WHEN** `flz relay call orders-eu --channel place --arg pair=EUR/USD --arg amount=1000` is run
- **THEN** the relay receives `{"pair":"EUR/USD","amount":1000}` with `amount` a number

#### Scenario: A value that does not coerce

- **WHEN** `--arg amount=lots` is given for a number property
- **THEN** the command exits with the class's code and prints `api.input_invalid` naming `amount`

### Requirement: `flz runner` SHALL drop, list and readmit runner processes

`flz runner drop <runner_id>`, `flz runner dropped` and `flz runner readmit <stable_id>` SHALL
call `Fleet.drop_runner`, `Fleet.dropped_runners` and `Fleet.readmit_runner` for the namespace
`--namespace` names, `default` when none is written, carrying the caller's token like every
other verb. `flz runner help` SHALL list the three verbs.

#### Scenario: A runner is dropped from the CLI

- **WHEN** `flz runner drop <runner_id> -n <namespace>` is run with an ops token
- **THEN** it sends `Fleet.drop_runner` with the namespace and the runner id and prints the mark

#### Scenario: The standing drops are listed

- **WHEN** `flz runner dropped -n <namespace>` is run
- **THEN** it prints one row per mark with its stable id, pid, node, time and principal

#### Scenario: A drop is lifted from the CLI

- **WHEN** `flz runner readmit <stable_id> -n <namespace>` is run with an ops token
- **THEN** it sends `Fleet.readmit_runner` with the namespace and the stable id

### Requirement: A verb's description and argument help SHALL come from the operation it calls

A verb that sends a published operation SHALL name that operation in its row, and its help
SHALL describe it with the first sentence of the operation's documentation in the catalogue
`flz` embeds, and each option that carries one of the operation's arguments with that
argument's documentation. Only a verb that calls no operation, and an option that is the CLI's
own (output format, credential, duration of a stream, a namespace the CLI defaults), SHALL
carry its own one-line text in its row. A test SHALL fail when a row names an operation the embedded catalogue does not
declare, or when a verb that sends an operation does not name it in its row.

#### Scenario: A row naming an unknown operation fails

- **WHEN** a verb row names `Relay.strat`
- **THEN** the Rust test suite SHALL fail naming the verb and the name

#### Scenario: The screen and the MCP tool describe a verb alike

- **WHEN** `flz relay start --help` is printed and the MCP tool list is read
- **THEN** the one-line description on the screen SHALL be the first sentence of the
  `Relay.start` tool's description

### Requirement: The command reference SHALL be rendered from the verb tables

`docs/public/topics/cli/command_reference.md` SHALL list every `flz` verb by command, each with
its usage line and one-line description, rendered by the same code that renders the help
screens, between `flz-reference` markers, one block per command. A test SHALL fail when a block
differs from its rendering, printing the block to paste. The topic pages of the CLI SHALL link
the reference for the list of verbs and keep their examples.

#### Scenario: A verb added to a table reaches the reference

- **WHEN** a command table gains a verb and the reference page is not re-rendered
- **THEN** the reference test SHALL fail naming the command and printing its block

#### Scenario: The reference and the screen agree

- **WHEN** the reference line of a verb and that verb's help screen are read
- **THEN** both SHALL carry the same usage line and the same one-line description

### Requirement: `flz` SHALL refuse a token that does not verify, and SHALL NOT restate a server check

A token given to `flz` that does not verify SHALL refuse the verb with the token store's own error
and exit by its class, as `flz mcp` and the HTTP API do, through the door's one rule
(`Flezha.Service.Admin.context/2`), for which only an absent token (`nil`) is no token: an empty
token is a token that does not verify. `flz` reads an empty `--token` as no token at its own edge,
and only a run with no token SHALL proceed unbound. `flz`
SHALL NOT validate a value the operation it calls validates: `--plugins` and `--ttl` SHALL be sent
as written and refused, when they are wrong, with the codes the controller answers
(`plugin.spec_invalid_json`, `plugin.fields_unknown`, `authz.invalid_ttl`). A verb whose handler
only maps its options to the operation's arguments SHALL be a row of its command table naming the
catalogue operation, with no handler of its own.

#### Scenario: A mistyped token refuses

- **WHEN** `flz dlq list --token wrong` is run against a controller whose authorization is open
- **THEN** the run SHALL exit non-zero with the token store's refusal on stderr and SHALL NOT list the queue

#### Scenario: An empty bearer is a malformed token, not none

- **WHEN** an HTTP request carries `Authorization: Bearer ` with nothing after the scheme
- **THEN** it SHALL be refused `authz.token_malformed`, as before this change, and SHALL NOT run unbound

#### Scenario: A plugin spec the controller cannot read is refused by the controller

- **WHEN** `flz relay start f --plugins '[{"name":"k","bogus":1}]'` is run
- **THEN** the run SHALL exit non-zero with `plugin.fields_unknown` naming `bogus`, and the CLI SHALL have sent the request

### Requirement: `flz` SHALL use the rich style only for a person at a terminal

`flz` SHALL ask for the rich style only when its stdout is a terminal, `NO_COLOR` is unset or empty, `TERM` is not `dumb` and the output format is text, and SHALL send nothing about style otherwise. Under the rich style an answer MAY be drawn with colour, a ✔ or ✘ line per finished step or item, a panel summing up an acting verb, a next-step hint line, a listing as a bordered table sized to its content and to the terminal's width under a title line, health in its colour, and a spinner on stderr while a request is in flight with nothing yet received. An answer that already lists per-item outcomes, such as a partition group's started and already-running members or `plugin sync`'s placed, kept and removed packages, SHALL be drawn one line per item. In every other case the bytes `flz` writes SHALL be exactly those it writes without this requirement, and `--json` SHALL be unaffected. Every renderer SHALL have one body for both styles.

#### Scenario: Piped output is unchanged

- **WHEN** `flz relay list -n sensors` is run with stdout piped, against the same controller state, before and after this change
- **THEN** the two outputs SHALL be byte-identical, and no help capture SHALL change

#### Scenario: NO_COLOR and a dumb terminal select plain

- **WHEN** `flz relay list -n sensors` is run on a terminal once with `NO_COLOR=1` and once with `TERM=dumb`
- **THEN** both outputs SHALL carry no escape sequence and SHALL equal the piped output

#### Scenario: A terminal sees the rich style

- **WHEN** `flz relay start temperature-rollup -n sensors --partitions 4` succeeds on a terminal
- **THEN** stdout SHALL carry one ✔ line per member and a panel naming the group, and the request SHALL have carried `style: "rich"`

#### Scenario: A listing is a table on a terminal

- **WHEN** `flz relay list -n sensors` is run on a terminal
- **THEN** stdout SHALL carry a title line and one bordered table holding the same columns and rows as the piped output, each column as wide as its widest cell, with each health word in its colour

#### Scenario: A wide table fits the terminal

- **WHEN** a listing's rich table would be wider than the terminal `flz` reports
- **THEN** its widest columns SHALL narrow until the table fits, a cut cell SHALL end in `…`, and the plain drawing of the same rows SHALL keep every cell whole

#### Scenario: One body per renderer

- **WHEN** each changed renderer is called with and without `style: "rich"`
- **THEN** the call without it SHALL print the bytes the renderer printed before this change

### Requirement: A verb SHALL offer a search picker for a missing id on a terminal

`flz relay stop`, `relay diagnose` and `plugin uninstall`, run without their id while stdin and stdout are terminals of at least 80 columns and 20 rows, SHALL open a search picker instead of refusing. The verb SHALL declare the picker's source on its positional in its verb table. Typed words SHALL narrow the list to names containing every word in any case; Tab SHALL cycle a health filter; arrow keys and PgUp/PgDn SHALL move within a fixed window; Enter SHALL choose the selected id and run the verb with it; Esc SHALL clear the search, or cancel when it is empty. A relay search SHALL fetch one page of the paged relay listing (`limit` at most 50, the words as its text filter, the health as its health filter), and the picker SHALL never hold more than one page; it SHALL show the filter's total and how many rows are not shown. Keys already waiting SHALL be applied together before one fetch and one redraw, and an answer to an older search SHALL be dropped. A fetch that fails SHALL keep the last page shown with a line saying so, and nothing SHALL act until Enter. Cancelling or Ctrl-C SHALL restore the terminal, send no acting request and exit 130. Off a terminal, or on a smaller one, a missing id SHALL be refused with the usage line and exit 2, as before.

#### Scenario: A missing relay id opens the picker

- **WHEN** `flz relay stop -n sensors` is run on a terminal in a namespace of 10,000 relays
- **THEN** a picker SHALL open showing the total, and every listing request it sends SHALL carry a `limit` of at most 50

#### Scenario: Words narrow and Enter acts

- **WHEN** `west temp` is typed and Enter is pressed on a row
- **THEN** every shown name SHALL contain `west` and `temp`, and `Relay.stop` SHALL be sent for the chosen id only

#### Scenario: A held key stops at release

- **WHEN** sixty down-arrow keys arrive before the picker has redrawn once
- **THEN** the picker SHALL redraw once with the selection moved by sixty rows, clamped to the page, and SHALL process no key after the last one

#### Scenario: Cancelling changes nothing

- **WHEN** Esc is pressed on an empty search, or Ctrl-C at any time
- **THEN** the terminal SHALL be back in its original mode, no acting request SHALL have been sent, and the exit code SHALL be 130

#### Scenario: A lost controller keeps the page

- **WHEN** a search's fetch fails because the controller stopped answering
- **THEN** the last page SHALL stay shown with a line saying the controller is not answering, and the next key SHALL retry the fetch

#### Scenario: No terminal, no picker

- **WHEN** `flz relay stop -n sensors` is run with stdin or stdout not a terminal
- **THEN** it SHALL be refused with the usage line and exit 2, and SHALL wait for no input

### Requirement: An irreversible verb SHALL ask first on a terminal and never off one

`flz plugin uninstall`, `namespace delete`, `state delete` and `dlq drop` SHALL declare a question in their verb table. When stdin and stdout are terminals and `--yes` is not given, `flz` SHALL ask the question with a y/N answer before sending any request, run the verb on `y` or `yes` in any case, and otherwise print `Kept, nothing changed.` and exit 130. `--yes` SHALL be one option shared with `flz reset`. Off a terminal no question SHALL be asked and the verb SHALL run exactly as it did before this requirement.

#### Scenario: A terminal asks before uninstalling

- **WHEN** `flz plugin uninstall kafka` is run on a terminal and the answer is empty
- **THEN** no archive SHALL be removed, stdout SHALL carry `Kept, nothing changed.` and the exit code SHALL be 130

#### Scenario: --yes skips the question

- **WHEN** `flz plugin uninstall kafka --yes` is run on a terminal
- **THEN** no question SHALL be asked and the plugin SHALL be uninstalled

#### Scenario: A script is never asked

- **WHEN** `flz namespace delete ghost` is run with stdin not a terminal and `ghost` does not exist
- **THEN** no question SHALL be asked, the error SHALL be `namespace.not_found` and the exit code SHALL be 5

### Requirement: `flz relay stop` SHALL wait until the relay has stopped

When `Relay.stop` answers that a steps relay's cooperative stop is under way, `flz relay stop` SHALL wait, on the controller, until the relay is no longer live (gone, or its completion recorded), for at most `--timeout <ms>` (default 60000), and then exit 0. When the time runs out it SHALL fail with `relay.stop_pending`, class `unavailable`, exit 7, whose message says the stop goes on. `--no-wait` SHALL return as soon as `Relay.stop` answers. Ctrl-C during the wait SHALL end `flz` with exit 130 and SHALL NOT cancel the stop. A stop whose answer is already final, such as a flow relay's, SHALL NOT be followed.

#### Scenario: A steps relay's stop is followed to its end

- **WHEN** `flz relay stop steps-1 -n sensors` stops a running steps relay
- **THEN** `flz` SHALL exit 0 only after `steps-1` is no longer live

#### Scenario: A stop that outlasts the timeout

- **WHEN** `flz relay stop steps-1 -n sensors --timeout 1000` is run and the relay is still running after one second
- **THEN** stderr SHALL carry `relay.stop_pending`, the exit code SHALL be 7, and the stop SHALL continue on the controller

#### Scenario: --no-wait keeps the old timing

- **WHEN** `flz relay stop steps-1 -n sensors --no-wait` is run
- **THEN** `flz` SHALL exit as soon as `Relay.stop` answers

#### Scenario: Ctrl-C ends the wait, not the stop

- **WHEN** Ctrl-C is pressed while `flz relay stop steps-1 -n sensors` waits
- **THEN** `flz` SHALL exit 130 and `steps-1` SHALL still end with completion status `cancelled`

### Requirement: Connecting SHALL be retried on a terminal only

When the controller cannot be reached and stdout is a terminal, `flz` SHALL try twice more, after 0.5 s and then 1.5 s, showing a spinner, before failing with `controller.unreachable`. Off a terminal it SHALL fail at the first refusal, as before. No request SHALL be retried once it has been sent.

#### Scenario: A script fails at once

- **WHEN** `flz relay list -n sensors` is run with stdout piped and no controller running
- **THEN** it SHALL exit 3 with `controller.unreachable` after one attempt

#### Scenario: A terminal tries three times

- **WHEN** the same command is run on a terminal with no controller running
- **THEN** it SHALL attempt the connection three times before exiting 3

