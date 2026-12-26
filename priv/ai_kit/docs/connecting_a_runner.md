# Connecting a runner

A runner is a program of your own that runs your relays. It connects to a
controller, tells it which relay factories it can run, and then does the
work the controller gives it. This page covers how a runner reaches its
controller, how to run it as a service, and how to check that it connected.

You start and stop runners yourself, like any other service. Flezha does not
start, stop or restart a runner: `flz` has no command for it, and the
controller works only with the runners that connect to it.

## How a runner reaches the controller

A runner reaches its controller over one of two transports:

| | The socket | QUIC |
|---|---|---|
| Where the runner runs | on the controller's machine | on any machine that reaches the controller on UDP port 4433 |
| What it needs | a directory the two share | the controller's address, and certificates or the quick form below |
| When its controller stops | its relays move to the other controllers' runners | it connects to another controller it lists, and its relays follow it |
| How it is chosen | the default | `FLEZHA_TRANSPORT=quic` on the runner |

A controller listens on every transport `FLEZHA_TRANSPORTS` lists, so `uds,quic` serves
runners on its own machine over the socket and runners elsewhere over QUIC at the same time.

## The socket

Over the socket, a runner and its controller are on the same machine: **each
machine that runs runners runs a controller too**, and the runners on it
attach to that local controller through a directory the two share. The
controllers find each other and behave as one system, so a runner only talks
to the one on its own machine. The shipped Kubernetes manifests have exactly
this shape: a DaemonSet with one controller per node.

```mermaid
flowchart TB
    subgraph B["machine B"]
        CB["controller"]
        CB -. socket .- RB1["runner"]
        CB -. socket .- RB2["runner"]
    end

    subgraph A["machine A"]
        CA["controller"]
        CA -. socket .- RA1["runner"]
        CA -. socket .- RA2["runner"]
    end

    CA === CB
```

Dotted lines are Unix domain sockets, which stay on one machine. The solid
line is the controllers clustering ([`clustering.md`](clustering.md)).

### The socket directory

Both sides look for the socket directory the same way and stop at the first
candidate:

1. `FLEZHA_SOCKET_FILES_PATH`, when it is set: it names the directory outright.
2. `$XDG_RUNTIME_DIR/flezha`
3. `/run/flezha`
4. `./storage/app/sockets`, relative to the working directory.

The controller prints the answer on every boot:

```output
[flezha] runners attach with FLEZHA_SOCKET_FILES_PATH=/run/user/1000/flezha
```

`flz runner check` walks the same list a runner walks, needs neither a runner
nor a controller to run, and exits zero only when a controller answered:

```sh
$ flz runner check
```

```output
controller reachable
  directory  /run/user/1000/flezha (from $XDG_RUNTIME_DIR/flezha)
  checked    /run/user/1000/flezha
             /run/flezha
             /srv/flezha/storage/app/sockets
```

When it does not connect, `flz runner check` names the verdict and the fix.
Every verdict, and the two failures that are not verdicts:
[`../../troubleshooting/runner_cannot_connect.md`](../../troubleshooting/runner_cannot_connect.md).

### Where the controller runs

<!-- tabs-open -->

### Binaries

**Nothing to configure.** On one machine, as one user, the runner resolves the
same directory the controller did. Start it and it connects.

**A different user is the one case that needs work.** Directory traversal is
the authentication boundary here, and the socket directory is `0700`, so
another user cannot reach it. Either run the runner as the controller's user,
or start the controller with `FLEZHA_SOCKET_DIR_GROUP=<group>`, a group both
users belong to, which makes the directory `0750` owned by that group. The
controller logs a warning naming the group on every boot, and a group the
controller's user does not belong to refuses the boot. No setting opens the
directory wider than that. With two users, point both sides at an explicit
`FLEZHA_SOCKET_FILES_PATH`: `$XDG_RUNTIME_DIR` differs per user, so the
zero-configuration path works for one user only.

### Docker

**The socket is inside the container,** so the question is how to share that
one directory. Give it a volume of its own, separate from the data volume, and
mount it in both places.

If the runner is also a container, a named volume is the whole answer:

```sh
$ docker run -d --name flezha-controller \
  -v flezha_data:/flezha/storage/app \
  -v flezha_sockets:/flezha/storage/app/sockets \
  flezha/flezha:0.2.0

$ docker run -d --name my-runner \
  -e FLEZHA_SOCKET_FILES_PATH=/flezha/storage/app/sockets \
  -v flezha_sockets:/flezha/storage/app/sockets \
  my-runner-image
```

```sh
$ docker exec my-runner flz runner check
```

```output
controller reachable
  directory  /flezha/storage/app/sockets (from $FLEZHA_SOCKET_FILES_PATH)
  checked    /flezha/storage/app/sockets
```

If the runner runs on the host instead, bind mount a host directory in place
of the named volume:

```sh
$ docker run -d --name flezha-controller \
  -v flezha_data:/flezha/storage/app \
  -v /tmp/flz_sock:/flezha/storage/app/sockets \
  flezha/flezha:0.2.0

$ FLEZHA_SOCKET_FILES_PATH=/tmp/flz_sock flz runner check
```

**That one has a condition.** The image runs as uid 1000 and the directory it
creates is `0700`, so the host user has to be uid 1000 as well, or the socket
is there and unreachable. Two containers do not have this problem, because
both run as the same uid.

Keep the path short either way: the directory is capped at 60 bytes, because a
runner's data socket address has to fit beside it.

### Kubernetes

One controller per node, as a DaemonSet, with the runners on each node
attached to it: [`kubernetes.md`](kubernetes.md).

### Elixir application

An Elixir runner is a child of your application's supervision tree:

```elixir
children = [{Flezha.SDK, namespace: "default", relays: [MyRelay], transport: :uds}]
```

It connects over UDS (the default) or QUIC wherever it runs, the controller's
own BEAM included, and the **Binaries** tab applies to it unchanged. A runner
in the controller's BEAM finds the controller's socket when both resolve the
same socket directory, and presents a runner credential like any other
([the Elixir SDK guide](https://github.com/flezha/flezha/blob/main/docs/internal/sdk/elixir_sdk.md#where-a-runner-runs)).
A runner runs once per BEAM: one that stops or crashes is not started again in
that node, so the node is what a supervisor restarts, as with any other runner.

<!-- tabs-close -->

## QUIC

Over QUIC, a runner can run on any machine and list several controllers. The
connection is always encrypted with TLS 1.3; the two forms below differ in
whether each end checks who the other is.

```mermaid
flowchart TB
    R["runner"] -- QUIC --> C1["controller-1"]
    R -. "when controller-1 stops" .-> C2["controller-2"]
    C1 === C2
```

### The quick form

To try QUIC, or on a network you trust, turn the certificate checks off on
both ends. On the controller:

```sh
FLEZHA_TRANSPORTS=uds,quic
FLEZHA_TRANSPORT_AUTH=off
```

On the runner, on any machine:

```sh
FLEZHA_TRANSPORT=quic
FLEZHA_QUIC_ADDRESSES=controller-1.example:4433
FLEZHA_TRANSPORT_AUTH=off
```

Neither end needs a certificate file: the controller makes its own on first
boot. Each warns on every start, the controller with

```output
[warning] [Transport.Server] FLEZHA_TRANSPORT_AUTH=off: peer authentication is DISABLED; any client that can reach the endpoint is accepted. Unset to restore the secure default.
```

and the runner with

```output
WARN flezha: FLEZHA_TRANSPORT_AUTH=off: this runner does not check who signed the controller's certificate. The connection is still encrypted, but any host that answers at a listed address is taken for the controller.
```

What that leaves open: the traffic stays encrypted, but the controller takes
any runner that reaches its port, and the runner takes any host that answers
at a listed address for its controller. Anyone on that network can attach a
runner and be handed relays, or answer in a controller's place. Anywhere that
matters, use the secured form.

### The secured form

Each end checks the other against one authority of your own, the runner
authority, which is not the one your controllers' distribution uses
([distribution with mutual TLS](../core/authorization.md#distribution-with-mutual-tls)).
`make-certs.sh` makes the authority, a server certificate for each controller
and a client certificate for each runner:

```sh
$ curl -fsSLO https://raw.githubusercontent.com/flezha/flezha/v0.2.0/deploy/dist-tls/make-certs.sh && chmod +x make-certs.sh
$ ./make-certs.sh ca ./runners
$ ./make-certs.sh node ./runners controller-1 --dns controller-1.example
$ ./make-certs.sh node ./runners controller-2 --dns controller-2.example
$ ./make-certs.sh client ./runners runner-1 --namespace default
```

A server certificate must carry every name and address runners dial it by:
add one `--dns` or `--ip` for each. A client certificate made with
`--namespace` admits the runner to that namespace without a runner credential
when authorization is on ([`authorization.md`](../core/authorization.md)).
Keep `runners/ca.key` off the controllers and the runners.

Copy `runners/controller-1/` to controller-1, and on it:

```sh
FLEZHA_TRANSPORTS=uds,quic
FLEZHA_SERVER_CERT_PATH=/etc/flezha/runners/node.pem
FLEZHA_SERVER_KEY_PATH=/etc/flezha/runners/node.key
FLEZHA_QUIC_CLIENT_CA=/etc/flezha/runners/ca.pem
```

controller-2 the same with its own folder. Copy `runners/runner-1/` to the
runner's machine, and on it:

```sh
FLEZHA_TRANSPORT=quic
FLEZHA_QUIC_ADDRESSES=controller-1.example:4433,controller-2.example:4433
FLEZHA_CA_CERT_PATH=/etc/flezha/runner/ca.pem
FLEZHA_QUIC_CLIENT_CERT=/etc/flezha/runner/client.pem
FLEZHA_QUIC_CLIENT_KEY=/etc/flezha/runner/client.key
```

With its server pair given, a controller generates no certificate of its own
and logs which of its default files it left missing; runners on its socket do
not need them.

### Moving between controllers

Each entry of `FLEZHA_QUIC_ADDRESSES` is a name or a literal address with an
optional port, 4433 by default. Each entry is resolved through DNS on every
connection attempt, so a controller that moves behind its name is followed
with no reconfiguration, and an entry that fails to resolve is one failed
candidate rather than a fatal error. A runner that has connected once dials
that address first on later attempts, and orders the other candidates
randomly, so a fleet-wide restart does not converge on one node.

When its controller stops or cannot be reached, the runner connects to
another one it lists, on its own. A controller that stops hands its relays
over before it exits; one that is still running but has lost the runner stops
serving its factories once `FLEZHA_GROUP_WITHDRAW_GRACE_MS` passes without
it. Either way the relays move to a controller the runner now reaches, with
their state. Reconnecting to the same controller only moves the binding.

`FLEZHA_QUIC_ADDRESS` is retired and not aliased: set alone, it refuses the
start, naming the replacement. The controller's own listen address is
`FLEZHA_QUIC_LISTEN_ADDRESS`.

## Run it as a service

A runner is an ordinary program: run it from a terminal, under systemd, in
Docker or Kubernetes, or under any supervisor you already use. Once it runs,
it connects and offers the controller the factories it registered, and from
then on the controller decides what runs on it.

Three things matter when a supervisor runs it:

- **Stop it with SIGTERM.** The runner shuts down cleanly. Ctrl-C in a
  terminal does the same.
- **Restart it whenever it exits.** Losing the controller is not a reason to
  exit: the runner reconnects on its own, waiting longer between attempts, up
  to 30 seconds. It exits when it crashes, and when the controller tells a
  stuck runner to leave, with exit code 70, so that its supervisor starts a
  fresh one.
- **Keep standard input open for Node, Python, Ruby, PHP and Go.** These runners
  stop when standard input closes, unless it is a terminal, so a supervisor
  that starts them without one stops them at once. `docker run -i` keeps it
  open, and so does `stdin_open: true` in a compose file.

Each runner takes the namespace it serves when it starts
([`namespaces.md`](../core/namespaces.md)). In the example runners it is the first
argument, `default` when omitted. Each example names its language's published SDK
([Add the SDK to a project](../../getting_started/up_and_running.md#add-the-sdk-to-a-project)
lists the packages). One way to start each language's echo runner, from its
example folder:

<!-- tabs-open -->

### Java

```sh
$ mvn -q package && java -jar target/echo.jar
```

The jar carries the SDK, so nothing else goes on the classpath. The first
argument is the namespace.

### Rust

```sh
$ cargo run --release
```

The namespace follows `--`: `cargo run --release -- my_app`.

### Node

```sh
$ npm install && node runner.mjs
```

Start it from the example's folder, because the relay's module specifier
resolves against the working directory. The first argument is the namespace.

### Python

With Python 3.11 or later:

```sh
$ pip install -r requirements.txt && python3 runner.py
```

The first argument is the namespace.
[`sdk/python/examples/echo_deployment`](https://github.com/flezha/flezha_python_sdk/tree/main/examples/echo_deployment)
starts a controller and this runner together with Docker.

### Ruby

With Ruby 3.3 or later:

```sh
$ bundle install && bundle exec ruby runner.rb
```

The first argument is the namespace.

### PHP

With PHP 8.4 or later and `ext-ffi`:

```sh
$ composer install && php runner.php
```

The first argument is the namespace.

### Elixir

```sh
$ mix deps.get && mix run --no-halt
```

The namespace follows `--`: `mix run --no-halt -- my_app`. A standalone
Elixir runner is your own application, so it starts the way your application
starts. A runner in the controller's own BEAM starts with that application:
`Flezha.SDK` is a child in its supervision tree.

### Go

```sh
$ eval "$(go run github.com/flezha/flezha_go_sdk/cmd/flz-native@v0.2.0)"
$ go run .
```

The namespace is the first argument: `go run . my_app`. The first line fetches the
SDK's prebuilt core library and sets `CGO_LDFLAGS`. On a platform it has no library
for, set the folder up once as its README's
[Building from a checkout](https://github.com/flezha/flezha_go_sdk/tree/main/examples/echo#building-from-a-checkout)
says.

<!-- tabs-close -->

## Check that it connected

```sh
$ flz runner list
```

```output
Fetching runners for namespace 'default'...
Runners in namespace 'default':

  RUNNER                            PID      NODE                  CONNECTED AT          LATE
  default_23fc85126379              48213    flezha@127.0.0.1      2026-10-18T09:14:02Z  no
```

The runner's id in that list means it connected. When it is missing,
[`../../troubleshooting/runner_cannot_connect.md`](../../troubleshooting/runner_cannot_connect.md)
names each reason with its fix.

## One runner, one namespace

A runner process serves exactly one namespace, and at most one runner may run
in a process: a second one started beside it is refused, naming the namespace
already running. Serving two namespaces means two processes.

Two runner processes in the same namespace, on one machine, are an ordinary
way to spread the work, but each needs an identity file of its own. The
controller binds relays to a runner's durable identity, which the runner
reads from `FLEZHA_RUNNER_ID_PATH`, `/var/lib/flezha-runner/id` by default.
Two processes reading one file present one identity, and the newer one takes
the older one's work. Give each process its own path, or run them in
containers, where the default path is separate already.

The identity is also what lets a restarted runner pick its relays back up:
it presents the same identity, and the controller binds the relays it held
onto it again.

## Limits and gotchas

- **Socket transport is one machine.** A runner on another machine needs a
  controller of its own there, or QUIC.
- **QUIC needs UDP port 4433 open** from the runner to every controller it lists.
- **Short paths.** The socket directory is capped at 60 bytes.
- **Different users need a shared group** (`FLEZHA_SOCKET_DIR_GROUP`); the
  directory is not opened wider than `0750`.
- **A runner that connects runs nothing yet.** Relays are started
  separately ([`running_and_testing.md`](../core/running_and_testing.md)).

## See also

- [`building_blocks.md`](../core/building_blocks.md): what a runner is, and the code that registers its factories.
- [`deploying_a_controller.md`](deploying_a_controller.md): the controller the runner attaches to.
- [`namespaces.md`](../core/namespaces.md): the namespace a runner serves.
- [`kubernetes.md`](kubernetes.md), [`clustering.md`](clustering.md).
- [Files and sockets](../../configuration/files_and_sockets.md#the-socket-directory-ladder): the socket-directory settings.
- [`../../troubleshooting/runner_cannot_connect.md`](../../troubleshooting/runner_cannot_connect.md).
- Up and running: [Write the echo runner](../../getting_started/up_and_running.md#write-the-echo-runner) starts the echo runner.
