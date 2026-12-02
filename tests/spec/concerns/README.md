# The read/write-concern corpus

**Re-recorded against a replica set. All 57 cases pass.** As of M4.5 this
server advertises itself as a replica set, so a standalone's answers are no
longer the correct reference. Re-recording put the corpus at 53/57, failing on
purpose. The three sections below describe each of those four failures and
which of them were refusals and which were gaps. All four were
`readConcern: snapshot`, and all four passed once MVCC landed later in M4.5.

## What the four reds were

This is the state on the day of the re-recording. It is kept because the
sections below refer to these four cases. The current numbers are under
*Where it stands*.

```
read-concern      16 pass   4 fail
session-commands  18 pass   0 fail
write-concern     19 pass   0 fail
```

**`readConcern: snapshot`: 4 cases. These were a refusal, not a gap.** A real
replica set accepts it. This engine had no MVCC at the time, and serving a
non-snapshot read under a name that promises a snapshot is what M4's review
refused to ship for transactions. The earlier note here said they would fail
until there was something to snapshot, which needed a milestone, not a single
commit. That milestone was M4.5's MVCC row. `src/versions.zig` names the
versions the slab already kept, a transaction takes a snapshot when it opens,
and the four cases pass. **`atClusterTime` is still refused**, because a
snapshot at a time the client chooses is a different guarantee.

**The other two are fixed.** An unsatisfiable `writeConcern` is now reported
as mongod reports it: the write happens, and the failure is returned beside
`ok: 1` as a `writeConcernError` (100 `UnsatisfiableWriteConcern` for a numeric
`w` over one, 79 `UnknownReplWriteConcern` for an unknown mode name).
`createIndexes` answers `commitQuorum: "votingMembers"`, which a replica set
sends and a standalone does not.

## What re-recording settled

Re-recording also found two problems unrelated to concerns:

- **`commitTransaction`/`abortTransaction` are checked against the database
  first.** Anywhere but `admin` they return Unauthorized (13), "may only be run
  against the admin database". On a standalone the not-a-replica-set refusal
  fired before that check, so the rule was not visible while the corpus was
  recorded on one. It was fixed in the same commit, because it is part of what
  this corpus covers.
- **`readConcern: linearizable` is accepted.** On a set whose primary cannot be
  deposed it is trivially satisfied, and a server that advertises a replica set
  should not answer NotAReplicaSet. Also fixed.

## Two things the recorder has to get right

**It records against a replica set and refuses a standalone.** Until M4.5 it
did the reverse; the reason for the change is above.

**Four fields are stripped and one is masked.** `$clusterTime`,
`operationTime`, `electionId` and `opTime` describe the deployment, not what a
concern did, and they contain a wall-clock timestamp. Keeping them made two
consecutive recordings disagree on every case. `tests/spec/retryable/raw.js`
strips the same four. `atClusterTime` is masked instead of stripped: a snapshot
read that reports the time it read at is part of the concern's behaviour, and
only the value is unpredictable. Two consecutive recordings are now
byte-identical.

## The one rule

**Inputs are written here. Expectations are recorded from a real mongod.**

```
tests/spec/concerns/
  sources/*.json      commands, authored
  record.js           runs them against mongod, writes the expectations
  *.json              generated, unified format, do not hand-edit
```

```sh
mongod --port 27098 --replSet rs0 --dbpath <dir>
# In another terminal, initialize this disposable set once:
mongosh --port 27098 --quiet --eval 'rs.initiate()'
# Wait until the member is primary, then record:
node tests/spec/concerns/record.js --mongod-port 27098
node tests/spec/run.js --suite-dir tests/spec/concerns
```

The recorder requires an initialized replica set and refuses a standalone.
The default unified-runner fixture advertises a single-node set. With `--url`,
use the same deployment shape; `--repl-set ""` gives different answers.

Every case is a raw `runCommand`, because these options are handled at that
level: the driver rewrites or refuses several of them before they reach a
server. Sources are plain JSON, as in the index corpus. That costs one case
here: `afterClusterTime` takes a timestamp, which JSON cannot express, so it is
measured in the review instead.

## Where it stands

First recorded against mongod 8.3.7 at 18 pass / 39 fail, failing by
construction. All cases now pass:

```
read-concern.json      20 pass    0 fail   0 skip
session-commands.json  18 pass    0 fail   0 skip
write-concern.json     19 pass    0 fail   0 skip
```

The pinned crud+aggregate scorecard did not change at all, not by a case and
not by a byte. That was unexpected: 39 of its files name a `writeConcern` and 8
name a `readConcern`, and until this row the server discarded all of them
without reading them. Every one of them asks for something a standalone
satisfies (`w: 1`, `w: "majority"`, `level: "local"`). Those cases were passing
with the right answer for the wrong reason.

## Historical standalone measurements

The tables below describe the original M4 standalone reference, before M4.5
re-recorded the corpus against a replica set. In particular, the 123/20
read-concern refusals and the unsatisfiable-write answers are not the current
single-node-set expectations. The committed JSON is the current reference.
The [replication gates](../replication/README.md) measure multi-member
behaviour.

Read concern is checked by **three** rules in a fixed order:

1. the shape;
2. a per-command table of the levels that command supports at all;
3. the deployment.

Because of that order, one option can produce four different codes:

| | mongod |
|---|---|
| `local` | ok, on every command |
| `majority`, `available` | ok on `find`, `count`, `distinct`, `aggregate`, `getMore`; **InvalidOptions (72)** on every other command |
| `linearizable` | NotAReplicaSet (123) on those five; 72 elsewhere |
| `snapshot` | 123 on `find`, `distinct`, `aggregate`, `getMore`; **72 on `count`**, which supports every level but that one; 72 elsewhere |
| a level outside the five | BadValue (2) |
| a level of the wrong type, or a `readConcern` that is not a document | TypeMismatch (14) |
| an unknown field beside `level` | IDLUnknownField (40415) |
| an empty `readConcern` | ok everywhere; it names no level |
| `afterClusterTime` | IllegalOperation (20) |
| `atClusterTime` | InvalidOptions (72) |

A write is checked too, by the support table and not by the replica-set rule:
it answers 72 where a `find` answers 123. The source for that case originally
assumed otherwise. The "not a document" message names the command, except on
`find`, which names `FindCommandRequest`. That is an IDL artefact, and this
server reproduces it.

Write concern uses the same three phases:

| | mongod |
|---|---|
| `{w: 0}`, `{w: 1}`, `{w: "majority"}`, `{j: true/false/int}`, `{fsync: …}`, `{wtimeout: …}`, `{}` | ok |
| `{w: 2}` … `{w: 50}` | BadValue (2): "when a host is not replicated" |
| `{w: "nope"}`, `{w: null}` | BadValue (2), a non-majority mode |
| `{w: -1}`, `{w: 51}` | FailedToParse (9): "not greater than 50" |
| `{w: true}` | FailedToParse (9): "a number, string, or object" |
| `{w: {dc: 2}}` | **ok**; a tagged write concern is accepted on a node with no tags |
| `{w: {}}` | FailedToParse (9): "tagged write concern requires tags" |
| `{j: "yes"}` | TypeMismatch (14) |
| `{wtimeout: <anything>}` | **ok**; never type-checked, so a string, bool or null passes |
| an unknown field | IDLUnknownField (40415) |
| a `writeConcern` that is not a document | TypeMismatch (14) |
| any `writeConcern` on `find`, `count`, `distinct`, `listIndexes`, `ping`, … | InvalidOptions (72), "Command does not support writeConcern", but only after the grammar above has passed |

A fractional `w` is **truncated toward zero before anything else is checked**.
Only measurement showed this: `{w: 1.9}` is accepted, `{w: 2.0}` is not,
`{w: -0.5}` is accepted, and `{w: 51.5}` is refused with "found: 51".

The corpus also found something the review had not looked for:
**`txnNumber` must be a long, and an int32 is refused.** `reject_txn_fields`
accepts `.int32` beside `.int64`, so an `insert` carrying `txnNumber: 5` as an
int32 answers IllegalOperation (20) here and TypeMismatch (14) on mongod. M1
tested the type check with a long and never with an int. A plain-JSON source
produced the int by accident.

## What this corpus cannot see

These command/reply cases do not prove quorum durability or read isolation.
A single-node set can answer `ok` to `w: "majority"` without involving any
peer. Use the cluster, failover, crash and snapshot gates for those properties.

The `outcome` block on every case guards against a different failure. A
refusal must happen before the write. The case "a refused write concern writes
nothing" fails if the write lands first and the error is returned afterwards.
