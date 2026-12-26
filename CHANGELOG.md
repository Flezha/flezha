# Changelog

## 0.2.0 (2026-12-26)

### Changed

- **Breaking, defaults:** a record no longer waits on two clocks before it is durable. The
  controller syncs a Cell's log as soon as the disk is free (one sync at a time per log, and
  what is written meanwhile joins the next one), and a runner's flusher ships a Cell's changes
  as soon as it records one, draining only the Cells that changed. `:agent_fsync_interval_ms`
  now defaults to 0 and is the least time between two rounds of syncs (0 to 1000), for disks
  that limit syncs per second; `FLEZHA_FLUSH_LINGER_MS` now defaults to 0 and is the least
  time between two flusher passes. Set either back to 5 for the old batching.
- **Breaking, on disk:** a controller keeps every Cell's records, and every steps instance's
  task journal, in a few shared logs under `<state_root>/_log/` instead of one file per Cell, so
  a sync costs one `fdatasync` per log however many Cells it covers. A compaction, a correction's
  rewind and a delete are small appends, never file rewrites. The first start of this version
  imports every per-Cell `.wal` and `task.journal` it finds and removes them; a build from before
  it cannot read the new layout. A writer with nothing owed now stops after
  `:state_writer_idle_ms` (60 s) and starts again at its next record.
- `ctx.effect` calls of one invocation may run side by side, through each language's own
  concurrency (a `CompletableFuture`, `Promise.all`, `asyncio.gather`, threads, goroutines, an
  Elixir `Task`); Rust adds `ctx.effects` for a list of calls, and PHP runs them one after the
  other. Each result is kept when its function returns. A call is refused with
  `effect.nested` when a call of its name is still running, or when its name already ran
  beside another call ([recorded effects](docs/public/topics/core/effectively_once.md#calls-side-by-side)).
- The C ABI's `flz_core_effect_end` and `flz_core_effect_release` take the call's name.
- The QUIC transport is stable: it no longer carries a maturity label, and neither the
  controller nor a runner announces it at start.
- A runner checks the controller's certificate against the name or address it dialled, where
  it used to check every controller against `localhost`. The controller's generated
  certificate names `localhost`, `127.0.0.1`, `::1` and the host's own name; a certificate of
  your own must name every address in the runners' `FLEZHA_QUIC_ADDRESSES`.
- A runner whose list names a controller that does not answer no longer waits out its idle
  timeout on it: one connection attempt shares `FLEZHA_CONTROL_ACK_TIMEOUT_MS` among the
  addresses it tries, so it reaches the next one in time to start.
- A controller whose listener stops lets go of the runners it held at once, so their relays
  move to the controller they reconnect to after `FLEZHA_GROUP_WITHDRAW_GRACE_MS`, rather than
  after their liveness runs out.
- The docs say Flezha runs as one system across several controllers. "Connecting a runner"
  teaches the socket and QUIC side by side, QUIC first without certificates and then with
  certificates from `make-certs.sh`, and how a runner moves to another controller.
- The agentdesk tutorial connects its runner over QUIC from its first page, and its cluster
  page shows a runner moving to the other controller when its own stops.
- An Elixir runner started without the `transport:` option takes `FLEZHA_TRANSPORT`, as the
  other SDKs do, and UDS when it is unset.

### Added

- `FLEZHA_STATE_LOG_STRIPES` sets how many shared logs a controller writes (unset: its online
  schedulers, at most 16), with `:state_log_segment_bytes` and `:state_log_reclaim_age_ms`
  beside it ([state persistence](docs/internal/state_persistence.md#the-shared-record-log)).
- `mix bench --cells N` spreads a keyed shape's inputs over `N` keys per relay.
- `FLEZHA_STATE_REPLICAS=1` keeps each relay's state on one other controller as well, the one
  the relay moves to if its own controller leaves, so a controller that dies with its disk loses
  at most the last few milliseconds of state without a durability backend. A replica further
  behind than `FLEZHA_REPLICA_LAG_ALARM_MS` turns `/healthz` degraded, and
  `flz controller status` shows the replicas and their lag. Off by default.
- Routed calls: a `call(...)` end that lists the factories it may reach and sends each request
  to the relay and channel the request names, in all eight SDKs. `ctx.callable()` gives an agent
  the listed channels as tools, and `Routed.fromTool` turns a model's tool call into a request.
- `FLEZHA_TRANSPORT_AUTH=off` on a runner switches its check of the controller off, as it
  does on the controller; the runner warns once per start.
- `deploy/dist-tls/make-certs.sh client` makes a runner's client certificate, naming its
  namespace with `--namespace`. The authority's name now follows its folder.

### Fixed

- A controller image given `FLEZHA_PLUGINS` and no `RELEASE_COOKIE` starts on a fresh volume
  again. The plugin sync before its first start exited looking for a cookie file the image
  does not ship, so the controller never started.
- The console guides add an account with `bin/flezha_console eval`, as `rpc` cannot reach a
  console that starts no Erlang distribution.
- A QUIC stream the controller resets or stops reading reaches the runner as that, not as a
  clean end, and a writer waiting on it is answered at once.
- A fast QUIC writer no longer grows the controller's read buffer past one chunk, and two
  stalled streams no longer take the flow-control credit every other stream of the
  connection needs.
- A controller given its own QUIC server certificate no longer writes a generated set over it
  when one of its other certificate files is missing: it generates only when none exists, and
  a set split over several folders no longer stops the boot.
- `flz controller stop`, and so a container's SIGTERM, ends the controller again. It used to
  stop answering and leave the VM running until it was killed, and a runner on QUIC then waited
  out its idle timeout before it reconnected.
- A runner on QUIC that stops, or replaces its connection, closes the connection, so its
  controller moves its relays at once instead of after the idle timeout.
- A Python runner on the asyncio executor stops as soon as its work is done. It used to wait
  out the whole shutdown drain, five seconds by default, even when idle.
- A relay bound to a `single` plugin right after its last relay left it is given the plugin's
  next copy. The bind used to fail when it met the old copy while that was still stopping.
- A controller plugin disabled and enabled again at once runs again. It could be left enabled
  with no running copy, so its notices were lost, when the enable met the copy still stopping.

### Security

- The controller and plugins use mint 1.12.1, hpax 1.1.1, db_connection 2.10.3, decimal 3.2.1,
  postgrex 0.23.1 and plug 1.21.0, serde_json is 1.0.157, and the Python SDK needs msgpack 1.2.3
  (pydantic 2.4 for its extra) and the Ruby SDK msgpack 1.8.7, clearing their advisories.

## 0.1.1 (2026-11-04)

### Changed

- A release now carries each guide's example (echo, tradedesk and agentdesk) for every SDK
  as one archive per language, beside the starters, and the bundled plugins' packages
  (`flezha_http`, `flezha_kafka`, `flezha_postgres_cdc`, `flezha_rabbitmq`). The guides
  download what they need from the release instead of cloning the repository.

### Fixed

- A relay moved by live handover during a drain no longer arrives with empty state when a
  second redistribution pass runs while the move is still in flight.
- The controller image starts on a bind mount whose host folder Docker created owned by root,
  which is what the guide's own `docker run` did on a fresh machine.
- A runner that cannot keep its id on disk, as on a desktop where `/var/lib/flezha-runner` is
  not writable, no longer warns on its first start; it uses a fresh id for the boot as before.
- A PHP runner on a PHP built with Zend signal handling now drains and ships its relays' final
  state on SIGTERM or SIGINT, where it used to end at once; a `pcntl` handler the application
  set still runs.
- A Node runner with worker threads (`FLEZHA_NODE_WORKERS`) no longer hands a relay started
  again under the same id the Cell state of the instance it just stopped: every worker now
  drops the stopped relay's Cells, not only one.

## 0.1.0 (2026-11-03)

The first public release. This section names what changed for a user of the
v0.1.0-alpha.1 pre-release.

### Added

- Distribution over mutual TLS, tested: `deploy/dist-tls/dist_tls.conf` is an options file
  that checks peers on both sides and offers TLS 1.3, and `deploy/dist-tls/make-certs.sh`
  makes a distribution authority and node certificates
  ([distribution with mutual TLS](docs/public/topics/core/authorization.md#distribution-with-mutual-tls)).
- The controller warns on every boot when distribution off loopback is plain TCP, and, over
  TLS, when its options file cannot be read, does not check peers, offers only TLS 1.2, or
  trusts the runner transport's authority. Nothing is refused.
- `FLEZHA_DIST_PORT` pins the distribution port of a started controller, so a firewall can
  name it; `flzvm rpc` and `remote` do not take it, and unset nothing changes.
- The Kubernetes manifests pin the distribution port to 9100 and ship
  `flezha-networkpolicy.yaml`, which admits EPMD and that port only from controller pods,
  and the HTTP API's port 8765 from console pods. The DaemonSet mounts the Secret
  `flezha-channel`, when it exists, at `/etc/flezha/channel` for the HTTP API's TLS files. `deploy/dist-tls/kubernetes/` is a cert-manager recipe that gives each
  controller pod its own certificate naming its IP.
- `.github/SECURITY.md` describes the security model and a checklist for hardening a
  production cluster, and the clustering, console, configuration and plugin pages describe
  ports, firewalls, WireGuard, certificate rotation, cutting a node off and what plugins can
  reach.
- The HTTP API serves live streams: `POST /v1/stream/<Name>` holds `Relay.listen`,
  `Logs.tail` and `Observability.tail` open as server-sent events, capped by `max_streams` and
  `max_pending_events` ([http_api.md](docs/public/plugins/http_api.md#live-streams)). A TLS
  listener speaks HTTP/2 beside HTTP/1.1, and `Namespace.whoami` answers the enforcement
  `posture` and lists the streams a role grants.

### Changed

- **Breaking:** the console no longer reaches a controller over Erlang distribution. A
  caller of source `ui`, a console still connecting as a hidden node with the cookie, is
  refused with `control.surface_retired` on every call. Use a console that calls the
  controller's HTTP API with a client certificate and a token, as `flezha_console` does from
  its first release, 0.1.0, and remove the cookie from its deployment
  ([the console](docs/public/console/console.md#how-it-reaches-the-controller)). Audit
  records already written with source `ui` read as before.
- **Breaking:** `Relay.relay_rows`, `Relay.registry`, `Relay.partition_groups` and
  `Dlq.tasklets` are removed from the published API, the HTTP API and MCP. Only the old
  console read them; `Relay.list` answers the relay rows and their partition groups, and
  `Dlq.stats` the tasklets that hold parked entries.
- **Breaking:** an `http_api` listener off loopback with TLS asks every client for a
  certificate. Set `tls_client_cacertfile` to the authority that signs your clients'
  certificates, or set `require_client_cert` to `false` and accept a warning on every enable
  and boot; until then the enable is refused with `http.client_cert_required`.
- `http.streams_full` names the plugin instead of the relay.
- **Breaking:** the HTTP API, MCP and `flz --json` answer a tuple as an array, a struct as the
  object of its fields, and bytes that are not UTF-8 as `{"base64": ...}`, where they used to
  write Elixir text such as `"{:ok, 1}"` or `"%Flezha.Plugin{...}"`. Stream events write
  their fields the same way ([http_api.md](docs/public/plugins/http_api.md#plain-json)).
- **Breaking:** file plugins read and write in a folder per namespace,
  `<root>/<namespace>/` (`<prefix>/<namespace>/` under an S3 root), and a plugin reaches
  only its own namespace's. To upgrade, stop the relays with file plugins, move each
  namespace's files one folder down, and start them again. A plugin enabled with a relative
  path needs nothing more, and a file source keeps its read position across the move, and
  across a disable and enable of the plugin. A plugin restored with an absolute path outside
  its namespace's folder is refused with `plugin.file_path_outside_namespace`, naming where
  the file now belongs ([file plugins](docs/public/plugins/file.md#moving-files-from-an-earlier-release)).
- A runner connecting to a controller whose authorization is on but not yet bootstrapped
  must prove its namespace with a credential or certificate, as after the claim; before, the
  namespace it named was taken as given.
- The [feature maturity](docs/public/publishing/maturity.md) record gains a
  preview label, for a part that stays while its surface may still change;
  nothing carries it yet. The record now also says what the compatibility
  promise means before 1.0: an interface may still change between releases,
  and every such change is named here.
- Each release carries the controller archive for Linux x86_64 and for macOS
  on Apple Silicon and Intel, each built on its own platform and started there,
  with a runner connected, before it is published. Check a download against the
  release's `SHA256SUMS.txt`, and fetch it with `curl` on a Mac, which keeps
  macOS from refusing the unsigned binaries
  ([deploying a controller](docs/public/topics/deploying/deploying_a_controller.md)).
  `make release-archive` packs the same archive from a checkout.
- The longest socket path is the platform's own: 107 bytes on Linux as
  before, 103 on macOS, where a socket directory may therefore be at most 56
  bytes ([files and sockets](docs/public/configuration/files_and_sockets.md)).
  The Rust code compiles for both Apple chips; a build on a Mac is not yet
  tested. Building from source lists the C compiler, cmake and protoc it
  needs, and how to get them on macOS
  ([building from source](docs/public/topics/deploying/building_from_source.md)).
- Relay liveness counters are kept per namespace, so two relays with the same
  id in different namespaces no longer share one row. Each relay row of
  `Controller.liveness_counters` carries its `namespace`, and the read takes
  `filter: [namespace: ns]` for every relay of one namespace; with `limit: 0`
  it answers no rows, only `totals`, each relay count summed over those relays
  on every controller. A reader that keys relay rates by `relay_id` alone
  should key them by namespace and id.
- A finished relay keeps nothing by default: its state directory is deleted
  when it ends, flow and steps alike, and `flz relay info` answers its status
  and error from the relay history. A class that needs its Cells, journal or
  result after the end declares `keep_finished` under `durable` (hours, or
  `true` for `FLEZHA_STEPS_RETENTION_HOURS`); `FLEZHA_KEEP_FINISHED_BY_DEFAULT=true`
  keeps every class as before. A tasklet's spawn repeated by a crash re-run
  after its instance ended is found in the relay history and starts nothing;
  a controller that cannot answer that lookup refuses the spawn as retryable
  (`relay.history_unreachable`). Breaking for a direct service caller:
  `Flezha.Service.Steps.completed_retention_hours` drops its metadata argument
  ([relay settings](docs/public/configuration/relay_settings.md)).
- A factory can be read in full with no instance running:
  `flz relay factory <factory_id>` and `Flezha.Service.Fleet.factory/3` answer
  how it runs, what its class declares (where it keeps its work, how long an
  idle instance waits before it sleeps, its time limit, and a flow's duplicate
  rule, acknowledgement, correction window and keying), its runners and
  controllers, and its graph, which now marks the tasklets that compensate,
  each dynamic tasklet's Cell bounds, and each channel's retries and call
  deadline. The rows of `Fleet.factories` carry `each`, `on_failure`,
  `declarations` and `declarations_disagree`. Runners announce these with
  their factories; a runner built before this reads as "not announced"
  ([Relay commands](docs/public/topics/cli/relay_commands.md#flz-relay)).
- The controller keeps a relay history: one `started` record when a relay run
  is started on purpose (by an operator, a partition group start, a schedule, a
  tasklet's spawn, a relay's call or a rescale) and one `ended` record when it
  ends for good, naming who or what started it, how it ended (`completed`,
  `undone`, `failed`, `stopped`, `timed_out`, `rescaled_away`, `cancelled`)
  and how long it ran; a start that fails writes `start_failed`. Moves,
  failovers, crash restarts, sleeps and wakes write nothing. It is on by
  default, works with observability off, and lives in
  `storage/app/relay_history/`, capped at 1 GiB
  ([Running and testing](docs/public/topics/core/running_and_testing.md#the-relay-history)).
- `flz logs` reads every durable log (`kinds`, `read`, `tail`, `files`,
  `stats`, `rotate`) across the whole cluster, newest first with a `next`
  cursor; `flz audit` is now `flz logs ... audit`, and `flz audit read`
  without a file reads the cluster newest first. Breaking for a direct service
  caller: `Flezha.Service.AuditLog` is replaced by `Flezha.Service.Logs`, each
  call naming its `kind`. Audit records carry wall-clock `ts_us` and the
  controller that wrote them in `node`; files written before keep being read
  through their `ts_iso`.
- The audit sink's bus filter is now the sources its allow-list names, so the
  bus no longer calls it, and no producer waits on it, for any other signal.
  Concurrent audit records share one sync. `:audit_log, :fsync_mode` takes
  `:interval`, which now syncs on its interval, with `:batched` kept as its
  spelling.
- `RelayCompleted` gains `undo` and `SpawnStepsRequest` gains
  `parent_relay_id`: every SDK picks both up when it is rebuilt against the
  new core, so a rolled-back run is told apart from a failed one and a spawned
  run names the relay that asked for it. An older runner sends neither.
- Large listings can be read one page at a time. `Relay.list`,
  `PluginManager.enabled`, `Dlq.list` and the steps reads `journal`,
  `committed_iterations`, `cells` and `undelivered` take an optional `opts` of
  `limit`, `after`, `sort` and `filter` and then answer `rows`, `total`, a
  `next` cursor and `unreachable`; a paged `Relay.list` adds the namespace's
  `summary`. `Controller.liveness_counters` takes a filter of named relays.
  `flz relay list`, `flz plugin list` and `flz dlq list` gain `--limit`,
  `--after` and filter flags ([CLI](docs/public/topics/cli/cli.md#listing-by-the-page)).
  Dead-letter stats are kept in memory and read no entry file. Every answer
  read without `opts` is unchanged.
- A paged `Relay.list` filters by run kind, `filter: [run: "flow" | "steps"]`,
  and `flz relay list` takes `--run`; any other run kind is refused.
- A page of a large listing is read faster: each row's sort key is made once,
  and a relay id of plain printable ASCII is ordered without `inspect/1`, in
  the same order as before. One page of 5,000 relays fell from about 110 ms to
  about 65 ms on a development controller.
- Reads answer for the whole cluster, whichever controller the caller is
  connected to: a relay's health is its hosting controller's verdict, a
  controller outside a namespace's hub lists its relays, the factory list holds
  every controller's factories, and steps reads, `Relay.info` and
  `Relay.diagnose` run where the relay or its state is
  ([Clustering](docs/public/topics/deploying/clustering.md#how-it-works)). The
  list answers of `Relay.list`, `Relay.relay_rows`, `Relay.relay_plugins`,
  `Relay.list_namespaces`, `Fleet.factories`, `Fleet.runners_for_factory` and
  `Controller.controllers` are now `{rows, unreachable}` instead of a bare list,
  so every SDK's `list_relays` answers that shape too; `unreachable` names the
  controllers that did not answer, and each row carries its `node`.
  `Relay.info`, `Controller.cluster_status` and
  `Controller.liveness_counters` gain `unreachable`. `Relay.list_namespaces`
  rows gain `nodes`, and `running` means running on any controller.
  `Controller.cluster_status` no longer answers `leader`, `is_leader` or
  `local_node`, and its node rows no `leader`; it answers `answered_by`.
  `Fleet.factories` rows gain `nodes`.
- The operational reads answer for the whole cluster too
  ([Clustering](docs/public/topics/deploying/clustering.md#how-it-works)).
  `Dlq.list`, `Dlq.stats` and `Dlq.tasklets` answer every controller's dead
  letters as `{rows, unreachable}`, each row with its `node`, and
  `Dlq.tasklets` rows are maps; `Dlq.get`, `Dlq.drop` and `Dlq.replay` act on
  the entry wherever it is parked. `Schedule.list` answers `{rows,
  unreachable}`, each row with the `node` holding the definition and
  `fires_on`, the node whose job fires it (formerly `node`); `Schedule.run` and
  `Schedule.remove` act on the controller holding it, and `Schedule.add`
  refuses a name any controller holds, naming that controller
  (`schedule.already_exists` gains `node`). `Observability.query` takes
  `since_us`, a wall-clock bound in microseconds, instead of `from_ts`, and
  answers `{rows, unreachable}` merged across controllers; every signal it or
  a tail hands on carries `node` and `at_us`. `Observability.list_sources`
  answers one row per source with `statuses` per controller in place of
  `status`, `list_sinks` answers `{rows, unreachable}`, and `enable_source` and
  `disable_source` apply on every controller and answer `{applied,
  unreachable}`. `Namespace.quota` answers `{total, by_node, unreachable}`.
  `Controller.status`, `boot_status`, `mem_top`, `durability_breaches`,
  `durability_status` and `Fleet.installed_plugins` answer `{rows,
  unreachable}`; `Fleet.providers` answers `{rows, refused, unreachable}`,
  each provider with its `nodes` and `refused` per controller.
- Relays move between controllers by cold swap by default: a relay stops on the
  controller it leaves before it starts on the new one, which copies its saved
  state first, so only one copy ever runs. During the move the relay answers
  nothing; a sender that waits for the answer sends again, and input sent
  without waiting is lost, as in a crash. A namespace that needs the relay to
  keep answering while it moves sets `flz namespace set-migration <name> hot`,
  and `flz namespace show` reports the setting
  ([Namespaces](docs/public/topics/core/namespaces.md#how-its-relays-move)).
  Upgrade every controller together to this release.
- The console is now named Flezha Console, in the `flezha_console` repository.
  The build setting that points at a console checkout is `FLEZHA_CONSOLE_PATH`,
  which replaces `FLEZHA_UI_PATH`.
- `flz template list` and `flz template create` are removed. Each release now
  publishes every SDK language's starter project as
  `flezha-<language>-starter.tar.gz`, downloaded and unpacked with one
  `curl ... | tar xz` and nothing else installed
  ([Starter projects](docs/public/topics/core/starter_projects.md)). The MCP
  tool `flezha_new_project` answers the same files as before; its refusal of an
  unknown template now lists the valid ones.
- `Relay.overwatch_state` no longer sends a relay's own data: its init values,
  snapshot, held outputs and seed answer `nil`. A relay started with large init
  values, such as a long price history, made each read copy all of it, enough
  to exhaust a console that read it every few seconds.
- `Controller.liveness_counters` answers the counters of every connected
  controller, not only the one asked. A console pinned to one controller saw
  no counters for a relay running on another, so its relay graph never showed
  data moving.
- `flz` sends each verb to the controller as one request over the controller's
  control socket, the Unix socket its runners attach to, instead of starting
  an Erlang VM for every command. Verbs start faster, need no Erlang cookie, and
  a controller whose runners use QUIC still opens the socket for `flz`. A shell
  reaches the controller whose `FLEZHA_SOCKET_FILES_PATH` it shares
  ([CLI](docs/public/topics/cli/cli.md#how-it-reaches-the-controller)). Use the
  `flz` of the controller's own release: an older controller is reported as
  `cli.protocol_unsupported` after five seconds. `flz controller start`, the
  `flz plugin install | uninstall | sync` verbs and `flz mcp`'s knowledge tools
  with no controller still start a VM of their own.

### Fixed

- A move of a relay without an input log now lets its runner apply the inputs already on their
  way to it before it takes the relay's state, as a stop does, so inputs the controller had
  confirmed to their senders are no longer missing from the state the relay arrives with.
- A relay whose state a move has read off its runner no longer forwards later input to that
  runner, which had already dropped the relay: a confirming sender is told the relay is not
  accepting input and sends it again, instead of being told it was taken and losing it.
- An input or control frame written on a runner stream whose socket has just closed is now
  refused instead of answered as sent and dropped by the transport, so a confirming sender
  sends it again (or a durable relay re-forwards it on the next bind) rather than losing it.
- The convergence probe no longer logs a warning each time a relay's state read times out while
  the relay is still binding, as during a large start; the read is still recorded as unknown
  and in the `safe_call` event.
- A listener no longer waits for ever when its relay ends just as the plugin's heartbeat fires:
  the release names the workers it stops, and their last heartbeat no longer reads as a
  re-attach.
- A relay start on a busy machine no longer fails when its first bind takes longer than 5 s:
  the start waits as long as the bind's own bounds allow (runner wait, ping, `AddRelay`,
  stream bind, restore) instead of `:overwatch_call_timeout_ms`.
- `Relay.api` and `Relay.call_channel` answer for a relay hosted on another controller of the
  cluster, where they answered `relay.not_found`, and `flz relay replay`, `flz state rotate`
  and `flz state delete` act on the controller that holds the Cell's state, as reading it
  already did; a delete called elsewhere used to succeed while deleting nothing.
- An HTTP API stream that its HTTP/2 client resets ends its operation at once, detaching what it
  listened to, instead of at the next heartbeat up to 15 seconds later.
- A listener whose process is killed outright, as a stream's request ends, detaches at once
  instead of staying attached until its plugin's heartbeat goes unanswered.
- `flz controller stop` prints its `drain:` lines again, and a namespace whose drain was
  refused (no peers, a partitioned or already draining hub, an error) says so with
  `refused=<reason>`; the `:drain_progress` event carries the same `refused` metadata.
- Stopping a relay whose runner has just disconnected no longer waits out the control call
  timeout (6 s per relay): the controller refuses the stop frame at once instead of queueing
  it on the closed control stream.
- The reference Kubernetes manifests boot again: the ConfigMap now puts the relay history
  (`FLEZHA_RELAY_HISTORY_DIR`) on the state volume, where the read-only root filesystem no
  longer stops the controller at its first boot.
- A relay start or schedule whose plugin spec only binds a plugin already enabled, naming no
  provider, no longer fails with `internal.uncatalogued`; its one option, `channel`, is read.
- A graceful stop no longer waits out its whole drain budget for a relay that
  ended on the stopping controller instead of moving, and its `migrated` count
  names only the relays that moved
  ([durability](docs/public/topics/core/durability.md)).
- A controller no longer leaves a namespace while a relay it is moving by cold
  swap has not reached its new controller, which then started the relay empty
  instead of from the state it left with.

- An effectively-once relay no longer counts an input twice when its sender
  never saw the answer and sends it again after the input was processed, as
  happens across a network cut. The input log keeps a record carrying a
  `flz.msg_id` for `FLEZHA_CALL_RETENTION_MARGIN_MS` (5 minutes) after it was
  written, so a repeat within that window is absorbed
  ([durability](docs/public/topics/core/durability.md#effectively-once)). A
  relay fed with ids keeps that much more input on disk.
- A controller whose state disk fills no longer loses input it had already
  acknowledged. An input the disk refuses is refused back to its sender, which
  sends it again. State changes written since the last disk sync are cut from
  the file, and the controller pulls the cell's current state from its runner;
  no repair other than a bind or a correction pushes a saved copy over a live
  cell any more. The input log and the WAL writer keep running, and take input
  again once space frees
  ([durability](docs/public/topics/core/durability.md#what-happens-in-each-situation)).
- With `FLEZHA_CLUSTER_DISCOVERY=k8s_pod_discovery`, a controller whose
  service account has no `token` or `ca.crt` mounted now refuses to start.
  It used to skip checking the API server's certificate when the CA was
  missing, while still sending the service-account token.
- Kubernetes discovery also refuses to start when the API server name,
  selector, node base name, service name, cluster name or namespace is blank,
  or the API server port is outside 1 to 65535. Such a setting used to boot
  a controller that logged a failed query and never found its peers.
  `FLEZHA_K8S_MASTER_NAME` now defaults to `kubernetes.default.svc`, the API
  server's address inside a cluster, so leaving it unset still boots.
- An effectively-once flow relay whose data stream closes, or whose data
  channel is killed, while its runner stays connected no longer loses or
  doubles acknowledged inputs. The data-plane rebind repairs it without
  flagging a stall: each relay with a durable input log holds its input until
  its stream is back, then sends the undelivered input again, the frames the
  broken stream swallowed first. A running relay bound again onto the runner
  it runs on keeps its live state, and a stalled relay is rebound instead of
  restored in place.
- A runner that no bind gave a cell can no longer replace the cell's saved
  history with its own: its writes are refused, and the `flezha_state`
  `wal_realign` event is gone.
- A controller that restarts while its runners keep running no longer restores
  saved state over a relay instance that had moved on, nor keeps one that was
  stale. Each bind gives the instance a seat token, and only an instance still
  holding the token this controller stored after its last restore is kept. The
  `AddRelay` answer's `kept` metadata is replaced by `seat`.
- A replayed slice that closed while its Cell was between rounds is no longer
  left buffered: the Cell delivers it instead of waiting for input that may
  never come. It affected every SDK built on the shared core.
- A run that completed while its relay was being bound to a runner again no
  longer ends as `stopped`: the rebind keeps the stop's cause and outcome.
- Stopping a halted steps relay removes it at once, instead of waiting for an
  answer its runner never sends.
- The convergence loop's start of a relay that ran nowhere no longer announces
  it as started.

- A cold move no longer loses input the old copy had already taken. A relay
  without an input log now stops behind the last input it was sent: its runner
  applies everything ahead of the stop and the records reach disk before the
  relay's files are handed over, within the stop's usual time limit.
- A relay that answers a move's readiness check after the check gave up no
  longer leaves an error line in the controller's log, and its late "ready"
  can no longer be taken as its answer to a later check.
- A controller shut down just after its cluster changed now hands its relays
  to a peer. The drain used to give up when the hub still had queued work,
  so the relays stopped and were restored from disk later instead of moving
  live; it now waits its turn behind that work inside the drain's time budget.
- Listing a namespace's relays or its enabled plugins no longer slows with the
  square of the fleet. At 2,000 relays a relay listing took about 14 seconds,
  past the caller's timeout, and a console showed the namespace as empty; it
  now answers in well under a second.
- A relay whose move between controllers was never finished no longer keeps
  confirming input it does not run. Once a move takes a relay's state its
  runner drops the relay, and when the hub went down before finishing the
  move, the relay stayed without it and the healthy runners were restarted
  as wedged. A relay no replacement took over within 30 s now binds to its
  runner again and restores from its saved state; one whose replacement runs
  all the same stops.
- With a durability backend, a busy controller's remote copy no longer falls
  minutes behind while `/healthz` reports no lag. Every workflow step and
  checkpoint asked for a ship of each file its relay held, and under load
  those requests queued faster than they shipped, holding the periodic ship
  and the RPO alarm behind them. A `durable: local` relay's changes now ship
  on the periodic ship alone (`FLEZHA_DURABILITY_SHIP_INTERVAL_MS`, 30 s), so
  its copy is about one interval behind, and a copy behind past the RPO target
  shows on `/healthz` and `flz controller status`.
- A network partition that heals no longer leaves a namespace unable to start
  relays. A controller's hub could crash as the partition healed and come back
  with an empty table of which controllers run which factory, while its peers
  kept the old rows, so starts were refused until the controller restarted.
  The hub no longer crashes on a peer that is slow to read, and a hub that
  restarts for any other reason rebuilds the table from the runners connected
  now and from its peers. A start that lands before the table is back answers
  `relay.factory_unserved`, which may be retried.
- A relay stopped from another controller right after its start answered is
  stopped, instead of the stop answering `relay_not_found` while the relay
  kept running. The start answers once the relay's own controller registered
  it, before the others have heard of it; a controller that does not know the
  relay now asks the others before it answers not found.
- A controller that restarts into a running cluster gets its relays back
  instead of seeing them started on a peer. Its first recovery round could run
  before its own runners reconnected and place them on the peers already
  serving their factories, or the peers started them themselves as it rejoined,
  so a workflow could run its steps twice. The peers now keep its factories
  for it and its first recovery round waits for one of its own runners, both
  for at most `FLEZHA_PROCESS_HUB_RECONCILE_INTERVAL_MS`; a start that reaches
  it first answers `relay.factory_unserved`.
- A `flz` verb called over Erlang distribution from another node writes its
  refusal to that node's stderr, beside its answer. It went to the
  controller's log, so the caller saw only the exit code.
- A relay moved live to another controller keeps its pending timers. The move
  shipped the Cells' values without their timers or change sequence, so a
  session timer set before the move never fired, and a compaction there could
  truncate the record that held it. A compaction is now also reported complete
  only once its snapshot is on disk.
- A large message to a runner is no longer dropped after the send buffer
  reopens. The buffer reopens at half full, and a message too big for the room
  left was answered as sent and then thrown away; a Cell restored that way
  came back empty. The message now waits until it fits.
- A relay stopped and started again under the same id no longer comes back
  with its old Cell state. The runner ships each Cell's last change as it
  drops the relay, and that change could arrive after the stop had deleted the
  relay's files, writing them again for the next start to restore. The stop
  now waits for the runner's answer and takes those changes in before it
  deletes anything.
- A disabled plugin no longer comes back on a relay that moved to another
  controller. A controller that had not yet heard of the disable could start
  the plugin again for a moment, the convergence loop bound the relay to it,
  and nothing took it down afterwards. The loop now stops a running plugin
  whose record is gone.
- Controllers no longer disagree for good on which of them serve a factory. A
  controller that joined while another changed what it serves could miss that
  change, and relay starts it placed were then forwarded without an answer. A
  joining controller is now sent each served set once it is in the cluster.
- The convergence loop no longer lets heals that keep waiting fill every tick.
  Twenty or more relays it could not place, such as relays whose factory no
  runner offers, took the whole per-tick budget, so a plugin whose controller
  died was never restarted elsewhere. A heal that found its precondition unmet
  now waits behind the others on the next tick.
- A `ctx.effect` result kept while the relay's input log stops is answered to the
  runner instead of failing with `internal.uncatalogued`.
- A plugin copy a disable stopped is no longer still listed on its controller
  for a moment after `flz plugin disable` answers.
- A plugin disabled through one controller no longer comes back on a relay
  hosted by another. The disable now waits until every controller of the
  namespace has dropped the plugin's record before it tells the relays, so a
  convergence tick on a slower controller cannot bring the binding up again.

### Security

- The controller image is built on Erlang/OTP 28.5.0.8 and Elixir 1.20.5, which fix
  published advisories in `ssl` (one critical), `public_key`, `erts`, `asn1`, `inets` and
  `stdlib`. The build fetches `rebar3` 3.28.0 by version and checks its SHA-256, and the image
  no longer ships the unused `releases/COOKIE`.
- The Java SDK uses Jackson 2.18.11 and AssertJ 3.27.7, clearing their advisories.
- A `spawner` can no longer enable a plugin by naming its provider in a relay start: the
  start is judged as `plugin.enable` too, and refused with nothing enabled or started.
- A pid-typed plugin option accepts only a pid, never a process name, so no caller can direct
  a plugin's messages at a process of the controller.
- A namespace admin can bind `runner@<ns>` only in `<ns>` (`authz.runner_principal_foreign`).
- The HTTP server plugin refuses the port of the controller's HTTP API and its health port
  (`http.port_reserved`).
- `/healthz` serves at most 64 connections at once and answers one more `503`.
- Generated runner-transport keys are owner-only before a key byte is written.
- The Kubernetes init container no longer opens the certificate and state host paths to
  other users: it sets ownership and closes the top directories (`0700`).
