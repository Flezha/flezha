# Clustering

Flezha runs as one system across several controllers: each controller hosts part of the
relays, a relay moves with its state when its controller stops, and runners attach on the
controller's machine or over the network. One controller can carry a whole application,
but it is then a single machine to lose; a cluster of them is not.

A cluster is a set of controllers that hold the same secret and know each other's node
names. Each runner is connected to one controller at a time, and a relay runs on a runner
of the controller that hosts it. A runner on the controller's machine attaches over a
socket; a runner elsewhere attaches over QUIC, and can move to another controller when its
own stops ([`connecting_a_runner.md`](connecting_a_runner.md)).

## How it works

```mermaid
flowchart LR
    subgraph C1["controller"]
      R1["runner"]
    end
    subgraph C2["controller-2"]
      R2["runner-2"]
    end
    C1 <-->|"cluster (shared cookie)"| C2
    C1 --> DB[("durability backend")]
    C2 --> DB
```

- **Joining.** A controller joins the others when it holds the same `RELEASE_COOKIE` and can
  reach them by node name. A node name is `flezha@` and a host name (or IP), and a host name
  must contain a dot. `FLEZHA_INITIAL_NODES` lists the nodes each controller tries to connect
  to; on Kubernetes, `FLEZHA_CLUSTER_DISCOVERY=k8s_pod_discovery` finds them instead.
- **Sharing.** The relays are spread over the controllers. When a controller joins, it
  takes a share: some relays move to it as it joins, only relays of factories its own runners
  serve.
- **Leaving.** A controller that is stopped hands its relays to the others before it
  exits. The graceful-shutdown timeout bounds that (`FLEZHA_GRACEFUL_SHUTDOWN_TIMEOUT_MS`,
  60000 by default), and the orchestrator must give the process longer than that before it
  kills it: the timeout plus 15 seconds, 75 seconds by default.
  [deploying_a_controller.md](deploying_a_controller.md) has the pairing rule.
- **Reading.** A read answers for the whole cluster, whichever controller the caller is
  connected to. The relay list, relay info, the factory list, `flz namespace list` and
  `flz cluster status` ask every controller at once, all within one 5-second bound. A relay's health is the verdict of the controller that hosts it, each
  row names its `node`, and a controller that does not answer in time is named in the
  answer's `unreachable` (the CLI prints it on a closing `Did not answer:` line) instead of
  failing the read. A steps instance's journal, inbox and Cells are read on the controller
  that holds its state. The same holds for dead letters, schedules, observability signals,
  quota usage and each controller's own status: `flz dlq list` and `flz schedule list` show
  every controller's entries with the one holding each, and `show`, `replay`, `drop`, `run`
  and `remove` act where the entry is. A schedule name is unique across the cluster. A
  signal carries the controller that recorded it and its wall-clock time (`at_us`), and
  `flz controller status`, `flz controller mem-top` and `flz boot status` print one block per
  controller.
- **The state copy.** A durability backend (PostgreSQL, S3 or a path that outlives the node's
  disk) holds a copy of each controller's state, which a relay that moves is restored
  from. For a relay at `durable: local` the copy is made in the background, every
  `FLEZHA_DURABILITY_SHIP_INTERVAL_MS` (30000 by default), so it can be a little behind; a
  relay at `durable: remote` waits for it before each acknowledgement.
  [durability.md](../core/durability.md) has the levels.

## Configure a cluster

Every controller of the cluster sets:

| Variable | Value |
| --- | --- |
| `RELEASE_COOKIE` | the cluster's shared secret, the same on every controller. Unset, each node mints its own, which is enough for a single controller and keeps a cluster from forming |
| `FLEZHA_NODE_HOST` | this controller's host name (with a dot) or IP; the node name is `flezha@<host>` |
| `FLEZHA_INITIAL_NODES` | the node names of the cluster, comma separated |
| `FLEZHA_DURABILITY_BACKEND` | `postgres`, `s3` or `local_path`, with that backend's settings |
| the orchestrator's grace period | longer than `FLEZHA_GRACEFUL_SHUTDOWN_TIMEOUT_MS`: Compose `stop_grace_period`, Kubernetes `terminationGracePeriodSeconds` |

[configuration.md](../../configuration/environment_variables.md#cluster-and-nodes) lists every cluster setting
(reconnects, formation timeout, Kubernetes discovery), and
[its durability section](../../configuration/environment_variables.md#state-wal-and-durability) every backend's
settings.

## Example

The agentdesk example's `cluster.yaml` adds a second controller with its own runner, and a
PostgreSQL database, to its Compose file. Docker Compose reads it on top of `compose.yaml`
(`COMPOSE_FILE=compose.yaml:cluster.yaml`):

```yaml
# A second controller and its runner beside compose.yaml's, the two controllers one cluster,
# and a PostgreSQL database both keep a copy of their state in. Used with compose.yaml:
# COMPOSE_FILE=compose.yaml:cluster.yaml.
services:
  controller:
    environment: &cluster
      RELEASE_COOKIE: ${RELEASE_COOKIE:?set RELEASE_COOKIE, the same for every controller}
      FLEZHA_NODE_HOST: controller.agentdesk
      FLEZHA_INITIAL_NODES: flezha@controller.agentdesk,flezha@controller-2.agentdesk
      FLEZHA_DURABILITY_BACKEND: postgres
      FLEZHA_DURABILITY_PG_HOST: postgres
      FLEZHA_DURABILITY_PG_PASSWORD_ENV: DURABILITY_PASSWORD
      DURABILITY_PASSWORD: ${DURABILITY_PASSWORD:?set DURABILITY_PASSWORD}
    networks:
      default:
        aliases: [controller.agentdesk]    # a node name needs a host name with a dot
    depends_on: &postgres
      postgres:
        condition: service_healthy
    stop_grace_period: 75s                 # time to hand its relays over

  controller-2:
    build: controller
    environment:
      <<: *cluster
      FLEZHA_NODE_HOST: controller-2.agentdesk
      FLEZHA_AUTHZ_ENABLED: "false"
    ports:
      - "127.0.0.1:8081:8080"              # the gateway's HTTP port, when it runs here
    volumes:
      - app_data_2:/flezha/storage/app
      - sockets_2:/flezha/storage/app/sockets
    networks:
      default:
        aliases: [controller-2.agentdesk]
    depends_on: *postgres
    stop_grace_period: 75s

  runner-2:
    build: .
    environment:
      FLEZHA_SOCKET_FILES_PATH: /flezha/storage/app/sockets
    volumes:
      - sockets_2:/flezha/storage/app/sockets
    depends_on:
      controller-2:
        condition: service_healthy
    restart: on-failure

  postgres:
    image: postgres:17-alpine
    environment:
      POSTGRES_USER: flezha
      POSTGRES_PASSWORD: ${DURABILITY_PASSWORD}
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "flezha"]
      interval: 2s
    volumes:
      - durable:/var/lib/postgresql/data

volumes:
  app_data_2:
  sockets_2:
  durable:
```

Full file: [`cluster.yaml`](https://github.com/flezha/flezha_java_sdk/blob/main/examples/agentdesk/cluster.yaml)

- **The cookie** comes from the shell, so none is written in the project. The database
  password is named by `FLEZHA_DURABILITY_PG_PASSWORD_ENV`, never written into it.
- **The node names** each get a network alias with a dot.
- **Each controller has its own runner**, reached through its own socket volume.
- **Port 8081** is the gateway's while `controller-2` hosts it: the HTTP server plugin runs on
  whichever controller hosts the relay it is bound to.

The two secrets are set in the shell that runs Compose:

```sh
$ export RELEASE_COOKIE=$(openssl rand -hex 32) DURABILITY_PASSWORD=$(openssl rand -hex 16)
$ export COMPOSE_FILE=compose.yaml:cluster.yaml
$ docker compose up -d --build --wait
```

### See the cluster

The runners of both controllers serve the namespace:

```sh
$ flz runner list --namespace agents
```

```output
Fetching runners for namespace 'agents'...
Runners in namespace 'agents':

  RUNNER                            PID      NODE                  CONNECTED AT          LATE
  agents_c8cade00c78f               -        flezha@controller.agentdesk2026-10-18T09:20:41Z  no
  agents_00322d6189cc               -        flezha@controller-2.agentdesk2026-10-18T09:22:05Z  no
```

`flz relay list` shows which controller (`NODE`) and runner hosts each relay:

```sh
$ flz relay list --namespace agents
```

```output
Fetching relays for namespace 'agents'...
Relays in namespace 'agents':

  RELAY                          HEALTH      PARTS   NODE                  RUNNER
  anna                              suspended   -       flezha@controller-2.agentdeskagents_00322d6189cc
  bob                               suspended   -       flezha@controller-2.agentdeskagents_00322d6189cc
  carol                             suspended   -       flezha@controller.agentdeskagents_c8cade00c78f
  dave                              healthy     -       flezha@controller.agentdeskagents_c8cade00c78f
  gateway                           healthy     -       flezha@controller-2.agentdeskagents_00322d6189cc
```

The second controller took a share as it joined. The CLI, run in the first controller, sees
the whole cluster: each relay's health is the verdict of the controller hosting it, and a
controller that does not answer in time is named on a closing `Did not answer:` line
rather than failing the read:

```sh
$ flz cluster status --namespace agents
```

```output
Cluster status for namespace 'agents':

  Answered by: flezha@controller.agentdesk

  Nodes:
    flezha@controller.agentdesk: 2 relay(s) recovery_state=normal
    flezha@controller-2.agentdesk: 3 relay(s) recovery_state=normal

  Relay health: suspended=3, healthy=2
```

### Stop a controller

Stopping the second controller and its runner, as if their machine were shut down:

```sh
$ time docker compose stop controller-2 runner-2
```

```output
...
real	0m58.378s
user	0m0.163s
sys	0m0.058s
```

The controller handed its relays over before it exited, which is what
`stop_grace_period` leaves time for; here that took about a minute. Everything is on
`controller` again:

```sh
$ flz relay list --namespace agents
```

```output
Fetching relays for namespace 'agents'...
Relays in namespace 'agents':

  RELAY                          HEALTH      PARTS   NODE                  RUNNER
  anna                              suspended   -       flezha@controller.agentdeskagents_c8cade00c78f
  bob                               suspended   -       flezha@controller.agentdeskagents_c8cade00c78f
  carol                             suspended   -       flezha@controller.agentdeskagents_c8cade00c78f
  dave                              suspended   -       flezha@controller.agentdesk(none)
  gateway                           healthy     -       flezha@controller.agentdeskagents_c8cade00c78f
```

The moved relays kept their state: a session's next answer continues its conversation, and
the gateway's per-user token budget moved with it.

```sh
$ flz relay call anna --namespace agents --text 'Are you still there?'
```

```output
{"text":"Message 8: you said \"Are you still there?\". I am a demo model.","tokens":13}
```

## Securing the cluster

A controller that joins the cluster can run any code on the others, so the network between
controllers carries the cluster's whole trust. Distribution is for controllers only: the
[console](../../console/console.md) and every other client reach a controller through the
[HTTP API](../../plugins/http_api.md) or the runner transport, never with the cookie.
[The node cookie](../core/authorization.md#the-node-cookie) explains the model; this is what to
set up around it.

**Ports.** Controllers meet on two TCP ports: 4369, where EPMD tells a node which port
another one listens on, and that distribution port. The distribution port is random unless
`FLEZHA_DIST_PORT` pins it, and only a pinned port can be named in a firewall rule:

```sh
$ FLEZHA_DIST_PORT=9100 ./bin/flz controller start
```

`FLEZHA_DIST_PORT` applies to the commands that start a controller, not to `flzvm rpc` or
`flzvm remote`, which run VMs of their own on the same machine.

**Firewall by address.** Allow 4369 and the distribution port only from the other
controllers' IP addresses, written as addresses, since a rule by host name
is resolved once and goes stale. An address allowlist narrows who can try; it does not
authenticate anyone, because an address can be borrowed on a shared network. EPMD and the
distribution port listen on every interface unless told otherwise.

**A private network, optionally.** Running the controllers over WireGuard encrypts and
authenticates their traffic beneath distribution. Bind both listeners to the WireGuard
address so they are not reachable elsewhere:

```sh
$ export ERL_EPMD_ADDRESS=10.0.0.1
$ export ERL_FLAGS="-kernel inet_dist_use_interface {10,0,0,1}"
```

WireGuard is a layer under distribution, not a replacement for its own checks.

**Mutual TLS.** Run distribution over mutual TLS with an authority used for nothing else,
as [Distribution with mutual TLS](../core/authorization.md#distribution-with-mutual-tls)
describes, with the options file and certificate script in `deploy/dist-tls/`. The
controller warns on every boot while distribution off loopback is plain TCP, or its TLS
file leaves a gap.

**Kubernetes.** The reference manifests pin `FLEZHA_DIST_PORT` to 9100 and ship
`flezha-networkpolicy.yaml`, which admits EPMD and the distribution port only from pods
labelled `app: flezha` (the controllers), the HTTP API's port 8765 from pods labelled
`app: console`, the health port from anywhere, and QUIC for runners. A NetworkPolicy works only on a network plugin that enforces it.
`deploy/dist-tls/kubernetes/` adds mutual TLS: cert-manager keeps the distribution
authority, and each pod gets a certificate naming its IP when it starts.

## Limits and gotchas

- **A plugin's port moves with its relay.** The HTTP port is served by whichever controller
  hosts the relay, so clients reach it through a proxy that tries each controller, as
  [http_server.md](../../plugins/http_server.md#deployment) says.
- **The background copy can be a little behind.** A relay at `durable: local` that moves
  after its controller is lost, rather than stopped, is restored from the last copy shipped.
  `durable: remote` closes that gap at the cost of a wait per acknowledgement.
- **Replicas keep a second live copy.** Set `FLEZHA_STATE_REPLICAS=1` on every controller
  to keep each relay's state on a second controller as well, so a controller that dies
  with its disk loses only what its replica had not yet received, with or without a
  durability backend. Each controller then writes its own relays' state and other
  controllers' copies, so plan disk space for about twice the state
  ([Durability and delivery](../core/durability.md#keeping-a-copy-on-another-controller-replicas)).
- **Give the stop its time.** An orchestrator grace period shorter than the shutdown timeout
  kills the controller in the middle of the hand-over.
- **Bringing a stopped controller back into a running cluster** is not covered by this page.
- **One cookie for all.** A controller with a different cookie, or a minted one, does not join.
- **Plain distribution is readable on the network.** Off loopback, use mutual TLS or a
  private network ([Securing the cluster](#securing-the-cluster)).

## See also

- [deploying_a_controller.md](deploying_a_controller.md): settings, graceful
  shutdown and the grace-period pairing.
- [durability.md](../core/durability.md): durability levels and backends.
- [kubernetes.md](kubernetes.md): controllers on Kubernetes.
- [effectively_once.md](../core/effectively_once.md): what a crash may repeat.
- [configuration.md](../../configuration/environment_variables.md#cluster-and-nodes).
- Tutorial: [run_a_cluster.md](tutorials/run_a_cluster.html).
