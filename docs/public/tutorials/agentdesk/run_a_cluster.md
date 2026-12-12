# Run a cluster

On this page you add a second controller and a second runner, stop the second
controller as if its machine went down, and see the runner and the sessions
carry on on the first. `cluster.yaml` in the agentdesk folder adds the second
controller, a runner that lists both controllers, and a PostgreSQL database
both keep a copy of their state in.
[Clustering](../clustering.html) explains how controllers form a cluster
and hand work over.

> Give the cluster its two secrets, and tell Docker Compose to read both files, in this shell.
> {: .step}

```sh
$ export RELEASE_COOKIE=$(openssl rand -hex 32) DURABILITY_PASSWORD=$(openssl rand -hex 16)
$ export COMPOSE_FILE=compose.yaml:cluster.yaml
```

> Start what is new, and restart the controller with its new settings.
> {: .step}

```sh
$ docker compose up -d --build --wait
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

> Stop the second controller, as if its machine were shut down.
> {: .step}

```sh
$ docker compose stop controller-2
$ flz runner list --namespace agents
$ flz relay list --namespace agents
```

```output
  RUNNER                            PID      NODE                  CONNECTED AT          LATE
  agents_0c0799f18b60               -        flezha@controller.agentdesk2026-12-12T12:37:01Z  no
  agents_438ed476e6d5               -        flezha@controller.agentdesk2026-12-12T12:38:07Z  no

  RELAY                             HEALTH      PARTS   NODE                  RUNNER
  anna                              suspended   -       flezha@controller.agentdesk(none)
  bob                               suspended   -       flezha@controller.agentdesk(none)
  carol                             suspended   -       flezha@controller.agentdesk(none)
  dave                              suspended   -       flezha@controller.agentdesk(none)
  gateway                           healthy     -       flezha@controller.agentdeskagents_0c0799f18b60
```

The stop drains the second controller, which takes a few seconds. Both
runners are on the first controller now: `runner-2` connects to one of the two
controllers it lists, and to the other when that one stops. Everything the
second controller ran is on the first.

> Send Anna a message, and Dave one over HTTP.
> {: .step}

```sh
$ flz relay call anna --namespace agents --text 'Are you still there?'
$ curl -s -d 'Six' localhost:8080/sessions/dave/messages
```

```output
{"text":"Message 8: you said \"Are you still there?\". I am a demo model.","tokens":13}
dave has used 40 of today's 40 tokens
```

Dave's budget moved with the gateway.

## Next

[Kill the runner](kill_the_runner.md) looks at what a crash in the middle of a
message costs.
