# What is Flezha

*Scalable · Low latency · Self-hosted · Open source*

**Turn live data into safe actions.**

Flezha is a distributed event-to-action runtime. Each event updates the state
of its customer, device or order, and when something matters, Flezha acts,
[once](../topics/core/effectively_once.md#recorded-effects), even through
crashes. Add machines to scale; answers stay fast because state is kept close
to your code.

Flezha runs many small, independent pieces of work in parallel, on one machine
or across many. Each piece is a **relay**, running code you write. A relay is a
processing unit that works like a worker: it keeps its own state and carries
data through its tasklets, taking messages in and sending results on. One piece of code can run as one relay or as thousands, one per
user, device, order or job. Flezha decides which machine each relay runs
on, keeps its state on disk, and when a process crashes or a machine goes
away, starts it again elsewhere and carries on from where it stopped.

Flezha runs as one system across several controllers: each controller hosts
part of the relays, a relay moves with its state when its controller stops,
and runners attach on the controller's machine or over the network
([Clustering](../topics/deploying/clustering.md)).

Every event goes through the same loop, in four stages.

**Events in.** Events arrive as a stream, most often through
[plugins](../topics/plugins/plugins.md): pieces you attach to a relay from
outside, to add to what it can do without touching its code. The most common
are data connectors, which feed a relay from a file, an S3 bucket, an HTTP
endpoint, a WebSocket, Kafka, RabbitMQ or Postgres, and deliver its results to
another. Other plugins serve a relay over HTTP, or tell another service by
webhook what happens in the system. Plugins can be added, swapped and removed
while the relay runs, and when the one you need does not exist, you can
[write your own](../topics/plugins/writing_a_plugin.md). A relay can also read
from another relay, so a larger system is several relays connected, the
results of one becoming the input of the next.

**State per key.** Messages can be keyed, by customer, device or order, so that
each key gets a **cell** of its own: its own state, its own queue, one message
at a time, while the cells of different keys work in parallel. By default every
change to a cell's state is written to the controller's disk as it happens.

**The decision.** Inside a relay, your code is split into **tasklets**, small
processing stages of your own, and the relay wires them into a graph: one after
another, so the output of one feeds the next, side by side, or split apart and
joined again. A tasklet takes each message together with its state, and its code
decides what to keep and what to do. You write that code in Java, Rust, Node,
Python, Ruby, PHP, Go or Elixir, and relays in different languages run side by
side in one deployment.

**The action.** A tasklet that calls something outside its relay, a model, a
tool or a payment service, makes the call through `ctx.effect`, which keeps its
result: run again after a crash, the tasklet gets the kept result and does not
call out. A call that never answered is made again, and `ctx.stable_id()` lets
the outside service drop the repeat
([Recorded effects](../topics/core/effectively_once.md#recorded-effects)). An
action of several steps runs as a [workflow](../topics/core/workflows.md): each
finished step is on disk before the next one starts, and a step that cannot succeed
undoes the ones before it through the compensations you declare. When a decision
needs judgment, a step can ask a model, the way an AI agent does, with the
conversation kept as state.

By setting up relays in different ways, you can model the familiar forms
of data processing with them: streams and ETL pipelines, workflows and
long-running jobs, a service per user or device, or sessions with an AI agent.
The setup decides how a relay behaves: whether it keeps running or ends
when its job is done, whether it keeps state and how safely, whether it runs
as a single copy or as one copy per user or device, and what it reads from and
writes to. The code inside stays plain logic in your own language, and the
form comes from how the relay around it is set up.

## The pieces

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 10, "rankSpacing": 25, "padding": 8, "subGraphTitleMargin": {"top": 0, "bottom": 0}}}}%%
flowchart LR
    W(["a websocket"]) --> S1
    F(["a file"]) --> S2
    subgraph CI["controller"]
        S1["input plugin"]
        S2["input plugin"]
    end
    subgraph R["runner: your process"]
        subgraph OA["relay A"]
            A1["tasklet"] --> A2["tasklet"]
        end
        subgraph OB["relay B"]
            B1["tasklet"] --> B2["tasklet"]
        end
    end
    subgraph CO["controller"]
        K1["output plugin"]
        K2["output plugin"]
    end
    S1 --> A1
    S2 --> B1
    A2 --> K1
    B2 --> K2
    K1 --> P(["postgres"])
    K2 --> KF(["kafka"])
```

- A **controller** is the brain. It keeps the durable state, decides which
  runner runs what, heals what breaks, and answers the `flz` command line.
  Several controllers can run as [one cluster](../topics/deploying/clustering.md):
  they share the relays between them, and a controller that is stopped
  hands its relays to the others before it exits.
- A **runner** is a process of yours, in any SDK language, that runs
  your code. It offers capacity to a controller and does what it is told. One
  controller can have many runners, written in different languages and running
  different code, and a cluster of controllers, each with runners of its own,
  spreads the work over as many machines as you give it. When a runner goes
  away, its relays move to the others.
- A **relay** is what you start and stop. The code you write is its
  template, called a **factory**, and every start makes one more running
  instance of it.
- A **tasklet** is a step inside a relay with your own logic in it. A
  relay passes its data through one or more of them.
- A **cell** is where a tasklet's state lives. A tasklet whose input is keyed,
  by user or by device, gets one cell per key, each with its own state.
- A **plugin** connects a relay to the outside: an input plugin feeds it and an
  output plugin takes what it sends out. They ship with Flezha and attach with one
  command.

## Thousands of relays, each with its own settings

Every relay carries its own settings, and they do not depend on the other
relays running at the same time. A stream that never stops, a workflow that
keeps each step in a remote copy and a session that sleeps when idle can run
side by side on the same machines, each the way its own settings say. These
are the main ones:

- **How it runs.** By default a relay keeps running and handles each
  message as it arrives, the way an ETL pipeline does, until you stop it. With
  steps turned on, it does its work as a chain of steps instead: each finished
  step is on disk before the next one starts, and the relay ends when its
  steps are done.
- **How often the steps run.** Once, for a job such as a payment, or a nightly
  import that `flz schedule` starts on a timetable; once for every message,
  such as one turn per message in a conversation; or pass after pass, each one
  feeding the next, until there is nothing left to do.
- **What a failed step does.** It is retried first. A step that cannot succeed
  either undoes every step before it, or keeps what earlier passes finished
  and undoes only its own pass.
- **Where its work is kept**, the `durable` setting: in memory only, the
  fastest, where a crash starts the work over; on the controller's disk, the
  default, where a crash resumes where it stopped; or in a remote copy as
  well, where a finished piece of work counts as done only once the copy holds
  it, so losing the controller's disk loses nothing.
- **Whether it sleeps when idle.** A relay that waits a long time between
  messages can be written to disk, leave its runner, and wake with its state
  intact when its next message arrives.
- **Whether an output may arrive twice.** By default a message is delivered at
  least once. Outputs that must never arrive twice are sent effectively once.
- **How it is spread out.** A relay can be split into partitions over
  several runners, and its input keyed so that each user or device gets a
  state of its own.

## What you can build with it

Relays can be set up in different ways, and each setup suits a different
kind of work. These are the kinds they are set up for most often.

### Data pipelines and stream processing

Read from files, HTTP endpoints, WebSockets or another relay, reshape each
message with `map`, `filter`, `flat_map` and `key_by`, and write the results to
Postgres, Kafka or a file. State kept per key survives a crash, per-key timers
give you windows and timeouts, merged channels give you joins, and a message can
be timed by when it happened rather than when it arrived. The input and the
output are plugins, so moving from a file to a live feed is a command, not a
rebuild. [Streams](../topics/core/streams.md) covers how one is built, and
the tradedesk tutorial builds one.

### Workflows and long-running jobs

A relay that runs in steps does its work one step after another or side by side. Each
finished step is on disk before the next one starts, so a crash in the middle
resumes at the step it reached instead of starting over. A failed step is
retried on a ladder you declare, and a step that cannot succeed undoes the ones
before it. A tasklet can start one workflow per event, and `flz schedule`
starts one on a timetable. [Workflows](../topics/core/workflows.md) covers how
one is built, and the tradedesk tutorial builds one.

### Stateful services, one per user, device or account

A keyed tasklet gives every key a cell of its own: its own state, its own
queue, one message at a time. One factory runs as thousands of relays, each
independent of the rest. A relay can sleep while it is idle and wake with
its state intact when its next message arrives, so sessions that sit quiet hold
nothing on the runners, and a timer closes one that has gone quiet for good.

### AI agents

An agent turn is a chain of side effects: call a model, act on its answer, and
undo the action if a later step fails. Each of those is a place where a process
can die, and Flezha makes the chain survive it. The conversation is durable
state, a flaky model call is retried and a hopeless one set aside, an action is
undone by a compensation you declare, and a session waits between messages
without holding a runner.
[`durable_agent`](https://github.com/flezha/flezha_python_sdk/tree/main/examples/durable_agent)
is such a loop in Python. [The agentdesk tutorial](tutorials/agentdesk.html)
builds a whole service around one: an HTTP plugin of its own in front, an agent that streams its answers back, and one
session per user.

### Stateless handlers and the glue between systems

Code that keeps no state gets everything else all the same. It is placed on a
runner and moved when that runner goes away, a failed message is retried, and
one that keeps failing waits in a dead-letter queue, where you can inspect it
and send it through again. Relays can feed each other directly, and
[a plugin of your own](../topics/plugins/writing_a_plugin.md) connects Flezha to any system
you can reach from code.

## What comes with it

- **Durable by default.** Every change your code makes to its state is written
  to the controller's disk as it happens, and a restart resumes instead of
  starting over.
- **Effectively-once delivery** for the outputs that must never arrive twice.
- **Scale out, not up.** Split a relay into partitions, add runners, and run
  several controllers that hand work over to each other when one stops.
- **Your language, one engine.** The SDKs share one engine, so ordering,
  retries and durability follow the same rules whichever language you write in,
  and handlers written in different languages run side by side.
- **Plugins in the box.** Files and S3 buckets, HTTP polling, WebSocket feeds,
  Kafka, Postgres, and forwarding from one relay to another ship with
  Flezha, attach with one command, and change without touching your code.
- **Authorization on by default.** Every command and every runner has to say
  who it is, with a token or a key of its own, and gets to do only what its
  roles allow, and an audit log records who changed what.
- **Many applications, one cluster.** Namespaces keep each application's
  runners, relays and data apart, each with its own quotas and keys.
- **Operate it from the command line or from your code.** Everything `flz` does
  to a relay, a runner can do through its admin API.
- **Test without a deployment.** Local mode runs a relay's graph in your own
  process, in every SDK.
- **Run it where you run things.** Release binaries, Docker images, Kubernetes,
  or inside an Elixir application of your own.

## What it is not

- **Not a database.** It keeps the state your handlers need and lets you read it
  back, but it is not where other systems store and query their data. It writes
  to Postgres through a plugin.
- **Not a message broker.** It does not replace Kafka as the log other systems
  share. It takes messages in and sends them on through plugins, Kafka among
  them.
- **Not a place that hosts your code.** It does not build, ship or start your
  processes. You run your runners however you run services today, and Flezha
  places the work on them.

## Next

[Up and running](up_and_running.md) builds a first relay by hand.
