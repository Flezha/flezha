# Running the tests

The tests need a built checkout: [Setting up a checkout](setting_up.md) gets
you there.

## The controller

```sh
$ mix test
```

That runs the controller's unit and integration tests and the static gate of
the cross-SDK suite, and starts no runner. Slower slices of the suite, called
tiers, are left out of a plain run and are included by their tag.
`scripts/test.sh` runs the same and passes its arguments on, so
`scripts/test.sh test/flezha/convergence` runs one directory.

## The full suite

```sh
$ scripts/test-full.sh --list   # every row and its command, nothing run
$ scripts/test-full.sh          # run them all
```

The full suite is what a change can break: the compiles with warnings as
errors, the controller's suites, the `:system` tier under the Rust runner, the
handover, runner-loss, plugin and placement files of the `:multi_node` tier,
the Rust crates, every SDK, the plugins and the repository's gates. It runs
four rows at a time. Each row is reported `PASS`, `FAIL`, `NOISY` (green, but
with a stray warning or log line) or `NO ANSWER`. The logs land in
`storage/test-runs/<time>/`: one `<row>.log` per row and the verdicts in
`summary.txt`. A failed row runs again on its own with
`python3 scripts/run_gates.py --run <row>`.

It should take under ten minutes on a developer machine; a laptop on battery
takes longer. No limit applies to the whole run, but each row has its own, so a
hung row cannot stall it. A new test that makes the run slower is paid for by
removing or shortening another. These run elsewhere:

| Row | Where it runs |
|---|---|
| `@e2e-java` and `@e2e-elixir`, the `:system` tier under Java and Elixir | the nightly |
| `e2e-multi-node-4`, the rest of the `:multi_node` tier | the nightly |
| `e2e-plugin-package-release`, which builds a whole release | the nightly |
| `rust-test-ffi-napi` | the Node SDK workflow |
| `rust-test-ffi-ruby` | the Ruby SDK workflow |

## One SDK at a time

One end-to-end suite serves every SDK. `FLEZHA_E2E_RUNTIME` picks the SDK a run
uses, `rust` by default:

```sh
$ FLEZHA_E2E_RUNTIME=java mix test --include sdk_smoke   # the two-minute subset
$ FLEZHA_E2E_RUNTIME=java mix test --include system      # the whole suite
```

Each SDK's test app, `test/apps/<sdk>_runner`, carries a `conformance.json`
that names how to build it, how to launch it and which capabilities it does not
carry. A capability the manifest leaves out is skipped by name, and everything
else must pass. When the test app is not built yet, the run stops and names the
command that builds it.

[The cross-SDK conformance suite](https://github.com/flezha/flezha/blob/main/docs/internal/sdk/conformance.md)
has the whole contract: every tier and what runs it, what the Ruby and PHP
runs need on your machine, and what a new SDK owes.

## The Rust crates

```sh
$ cargo test -p flz_core -p flz_transport -p flz_nif -p flz
$ cargo test -p flezha_runner --features bench-internals,testing --lib --tests
```

Without the `testing` feature, cargo skips some of the runner's tests without
saying so.

## The Java SDK

```sh
$ mvn -f sdk/java/pom.xml -P coverage,native-verify verify
```

It needs the native library from
[Setting up a checkout](setting_up.md#the-native-library-for-java). The
`native-verify` profile checks that it is there and names the command that
builds it when it is not.

On a machine where `/tmp` is mounted `noexec`, set `FLEZHA_NATIVE_LIB_DIR` to
a writable directory the native library can be loaded from.

## CI on your machine

Every check a workflow runs, the suites included, is a row in
`scripts/gate_rows.py`, and the workflow selects rows by group. Run the same
group here and you run what CI runs:

```sh
$ python3 scripts/run_gates.py --list @core      # what a group runs
$ python3 scripts/run_gates.py --run @core       # the controller's compile and suites
$ python3 scripts/run_gates.py --run @sdk-java   # one SDK's gates and smoke tier
$ python3 scripts/run_gates.py --run <id>        # one row
```

`--list` with no group prints every row and the group it is in. A runtime's
runner is built by its manifest's `build.test` command, as the rows do, with
`scripts/build-runner.sh <runtime> test`. See
[the gates](code_standards.md#the-gates) for what the runner reports.

## The Docker stacks

Two smoke tests run against the development containers, so they need Docker
and are not part of `mix test`:

```sh
$ mix test.connection_healing
```

The first restarts the controller and the runner in turn and checks that they
find each other again. The second restarts the runner and checks that the
plugins enabled on its relay are still there.

The stacks start through `scripts/harness-boot.sh`, which checks the mounted
directories, fetches the Elixir dependencies when `mix.lock` changed, and waits
for the controller's socket. On a host where the image's file ownership does
not apply, such as one with user namespace remapping, start them with
`FLEZHA_CONTAINER_USER=0:0`: the script then fixes the ownership it needs and
drops root before it starts the service.

## Benchmarks

```sh
$ scripts/bench.sh            # Rust over UDS, the defaults
$ scripts/bench.sh --help
```

[The benchmarking guide](https://github.com/flezha/flezha/blob/main/docs/internal/operations/benchmarking.md)
covers every flag, the recorded floors, the CI gates and what to do when one
fails.

## Writing a test

A test waits on a condition, never on the clock.
[How a test waits](code_standards.md#how-a-test-waits) has the rules and the
one helper to use.

The shared Elixir helpers live in `test/helpers/`; reuse one rather than
writing a copy. `FlezhaTest.Helper.NodeTestHelper.wait_until/3` polls,
`FlezhaTest.Helper.Telemetry.capture/2` forwards telemetry events to the test,
`FlezhaTest.Helper.MimicGlobal.set_mimic_global_until_exit/1` holds Mimic's
global mode for one test, and `FlezhaTest.Helper.ProviderPrepare` prepares and
activates one provider and stands in for the writer a sink's outputs confirm
to. `FlezhaTest.Helper.WebhookServer` is the HTTP/1.1 origin a test drives a
client or plugin against, and `FlezhaTest.DurabilityBackendContract` is the blob
contract each durability backend's test file runs.

The Rust tests share `flz_core::test_support`, which a crate built on the core
reaches through its `test-support` feature, and the Rust SDK's integration
tests share `sdk/rust/tests/common`. The PHP SDK's tests fake the controller by
extending `Flezha\Tests\RefusingSpawnBridge`, which fails a call its test does
not expect. The Java SDK's tests capture standard error with
`com.flezha.sdk.CapturedStderr`, which the API module's test jar carries to the
runtime's tests.

A plugin package under `plugins/` uses the same helpers. A dependency compiles
only its `lib`, so the package's test `elixirc_paths` names each core helper
file it needs, as `plugins/flezha_kafka_plugin/mix.exs` does. A file named there
must compile on its own against the core's `lib`: a helper that lives beside
code needing more moves into a file of its own first.
