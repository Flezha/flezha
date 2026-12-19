# durability-peer-replicas Specification

## Purpose

Peer replicas: with `FLEZHA_STATE_REPLICAS=1`, a live copy of each persistent relay's durable
files on one other controller, the one the placement ring moves the relay to when its owner
leaves. The owner streams the bytes its writers have synced in the background, a rewritten file
is pulled whole, and the copy is kept apart from the relays that controller runs until a takeover
promotes it. A placement change moves the copy, and a replica that falls behind is reported,
never waited for.
## Requirements
### Requirement: A persistent relay has one replica controller when replicas are on

With `FLEZHA_STATE_REPLICAS=1`, every persistent relay SHALL have one replica: the second node
`GroupedHashing.belongs_to/4` returns for the relay with a replication factor of 2, among the
controllers serving its factory. No process SHALL run for a replica. A relay whose factory one
controller serves SHALL have no replica. With `FLEZHA_STATE_REPLICAS=0`, the default, nothing
SHALL be replicated and the controller SHALL behave as without this capability. A value other
than `0` or `1` SHALL refuse the boot, naming the variable.

#### Scenario: The replica is the ring's successor

- **WHEN** three controllers serve a factory, replicas are on, and a persistent relay of it runs on controller A
- **THEN** its replica SHALL be the second node of the ring's answer for the relay, never A

#### Scenario: Off by default

- **WHEN** `FLEZHA_STATE_REPLICAS` is unset
- **THEN** no replica files SHALL be written and no replication message SHALL be sent

### Requirement: The owner streams synced WAL bytes to the replica in the background

After each sync, the owner SHALL send each replica node the bytes its replicated writers
synced since the last bytes sent, with their offsets, in one message per replica node for every
reference synced meanwhile. A Cell's
bytes SHALL be its records as `RecordFrame` bytes (`Flezha.State.Ref.records/1`), at their offset
in those records; an input log's or effects log's SHALL be its file's. Only bytes covered by a
completed sync SHALL be sent. No acknowledgement, credit or
output SHALL wait for a replica, and a replica that is slow, absent or failing SHALL NOT delay the
owner. The replica SHALL write the bytes at their offsets in its copy's files and sync them.

#### Scenario: A synced append reaches the replica

- **WHEN** a replicated Cell appends and syncs a record
- **THEN** the replica's copy of that Cell's WAL SHALL hold the same bytes at the same offset after that sync, with no further write

#### Scenario: Unsynced bytes stay on the owner

- **WHEN** a record is appended and the owner is killed before its sync
- **THEN** the replica SHALL NOT hold that record

#### Scenario: A down replica delays nothing

- **WHEN** the replica node of a relay is unreachable and inputs keep arriving
- **THEN** the relay's acknowledgements and outputs SHALL keep their timing, and the replica lag SHALL grow

### Requirement: A discontinuity makes the replica pull the reference whole

The replica SHALL pull a replicated reference whole from the owner, through the existing
foreign-state pull into its replica store, when the reference is compacted, cut or given a new
lineage, or when its next delta does not start where the replica's copy ends, and SHALL resume
streaming from the pulled length. A pull that does not land whole SHALL leave the previous replica copy as it was.

#### Scenario: Compaction resyncs the replica

- **WHEN** a replicated Cell writes a snapshot and cuts its WAL
- **THEN** the replica SHALL hold the snapshot and the cut WAL, and later deltas SHALL apply after them

### Requirement: Replica files are kept apart from owned state

A controller SHALL keep the replica copy of a class in a sibling directory of the class directory
(`<class>.replica`), apart from the state of the
relays it runs, with each Cell's records in a per-Cell `.wal` file there rather than in the
shared logs. A controller SHALL NOT ship a replica copy to the durability backend, and SHALL
NOT read a replica copy as the state of a relay it runs until adoption has promoted it.
Promotion SHALL rename the directory and import its `.wal` files into the shared logs, synced,
before the relay serves.

#### Scenario: A replica is not shipped

- **WHEN** a controller with a backend holds a replica of a relay it does not run
- **THEN** no artifact of that replica SHALL be shipped by this controller

#### Scenario: A promoted replica serves from the shared logs

- **WHEN** a controller promotes its replica of a relay whose owner left
- **THEN** every Cell's records SHALL be in this controller's shared logs, and no `.wal` file SHALL remain in the class directory

### Requirement: Placement changes move the replica

When the ring changes so that a relay's replica is another controller, the new replica SHALL pull
the relay's files whole and then stream, and the old replica SHALL delete its copy after
`FLEZHA_REPLICA_RELEASE_GRACE_MS`, unless it has become the relay's owner.

#### Scenario: A joining controller becomes a replica

- **WHEN** a controller joins and becomes the replica of a running relay
- **THEN** it SHALL hold the relay's files after one whole pull, and the previous replica SHALL hold none of them after the grace

### Requirement: Replica lag is reported, not waited for

The owner SHALL emit `[:flezha, :state, :replica_lag]` with the age of the oldest delta a
replica has not confirmed. `flz controller status` SHALL show the replica posture and lag, and
`/healthz` SHALL report `degraded, reason: replica_lag_exceeded` while the lag is past
`FLEZHA_REPLICA_LAG_ALARM_MS`.

#### Scenario: Lag past the alarm degrades health

- **WHEN** a replica stays unreachable past the alarm threshold
- **THEN** `/healthz` SHALL report `degraded` with `replica_lag_exceeded`, and the relay SHALL keep running

