# M5 design review — change streams

PLAN D8 defers this design to its milestone; this is that grilling. Everything
in §1 was measured against mongod 8.3.7 running as a single-node replica set,
with command monitoring on both halves, before any of §2 was decided.

PLAN's one-line sketch was **"change feed + resume tokens (likely log-seq
based)"**. §2 retires the parenthesis: the log cannot be the feed, and the
reason is not performance.

---

## 1. What a change stream is on the wire

**It is an ordinary `aggregate` and an ordinary `getMore`.** There is no
`tailable` flag, no new command, and no new opcode:

```
-> aggregate {aggregate: "c", pipeline: [{$changeStream: {}}], cursor: {}}
<- {cursor: {firstBatch: [], postBatchResumeToken: {_data: "826A7C…"},
             id: 5971793743171578713, ns: "cswire.c"}, ok: 1}
-> getMore   {getMore: 5971793743171578713, collection: "c"}
<- {cursor: {nextBatch: [ …events… ], postBatchResumeToken: {…},
             id: 5971793743171578713, ns: "cswire.c"}, ok: 1}
```

Three consequences, none of them obvious from the documentation:

1. **The cursor id survives an empty batch.** That is the whole of
   "tailability" here: an exhausted change-stream cursor is not closed, where
   every other cursor in this server is closed the moment it runs dry. The
   client polls the same id forever.
2. **`postBatchResumeToken` is on every cursor reply**, including the first,
   including empty ones. It is how a client that has seen no events still knows
   where it is — and it is the field that makes "resume from where I was" work
   after a quiet period.
3. **The pipeline is `$changeStream` followed by ordinary stages.** mongod
   desugars it (`$_internalChangeStreamOplogMatch` shows up in its error
   messages), and a `$match` or `$project` after it filters *events*, not
   documents.

### The events

| operationType | fields |
|---|---|
| `insert` | `_id, operationType, clusterTime, wallTime, fullDocument, ns{db,coll}, documentKey` |
| `update` | the same minus `fullDocument`, plus `updateDescription{updatedFields, removedFields, truncatedArrays}` |
| `replace` | as `insert` (a replacement carries the whole new document) |
| `delete` | `_id, operationType, clusterTime, wallTime, ns, documentKey` |
| `drop` | `_id, operationType, clusterTime, wallTime, ns` — no `documentKey` |
| `invalidate` | `_id, operationType, clusterTime, wallTime` — **no `ns` at all** |

**`invalidate` closes the stream.** Measured: after a `drop`, the stream yields
`drop`, then `invalidate`, and the driver reports `closed === true`; a further
`next()` throws `ChangeStream is closed` client-side without touching the
server. So the server must return `id: 0` with the invalidate event's batch —
the one moment a change-stream cursor *does* close.

### The refusals

| construct | code | sentence |
|---|---|---|
| `fullDocument: "nope"` | BadValue 2 | `Enumeration value 'nope' for field '$changeStream.fullDocument' is not a valid value.` |
| `$changeStream` not first | Location40602 | `$_internalChangeStreamOplogMatch is only valid as the first stage in a pipeline` |
| `$project: {_id: 0}` | **ChangeStreamFatalError 280** | `Executor error during getMore :: caused by :: Encountered an event whose _id field, which contains the resume token, was modified` |
| `$out` after `$changeStream` | IllegalOperation 20 | `$out is not permitted in a $changeStream pipeline` |
| unknown stage | Location40324 | `Unrecognized pipeline stage name: '$nosuch'` |

The `_id` one is worth pausing on: it is not raised when the pipeline is
*accepted* but when an event first flows through it, and it is fatal to the
stream. A resume token is not decoration — an event without one is an event a
client cannot resume past, so mongod kills the stream rather than emit it.

---

## 2. The feed cannot be the log, and the reason is correctness

PLAN guessed the change feed would be log-seq based. The log records are:

```
upsert(1)  delete(2)  index_create(3)  index_drop(4)
session(5) drop_collection(6) drop_database(7)
```

An insert, an update and a replace are **all `upsert`**, carrying the resulting
document and nothing else. From that record it is impossible to answer:

- whether the event is `insert`, `update` or `replace` — three
  `operationType`s the suite asserts separately;
- what an update *changed* — `updateDescription.updatedFields` and
  `removedFields` need the document as it was, which the log never held.

So the feed is **published by the command layer**, where both documents and the
verb are in hand, at the same moment the write is applied. The log is what makes
the write durable; it is not what makes the event correct. Rebuilding the feed
from the log would produce a stream that is plausible and wrong in a way no
client could detect — every update arriving as a replace with no description of
what changed.

This is the same shape as the transaction buffer's lesson (PLAN §6): *every path
that writes outside the buffer is a hole, and they are not all in the handlers*.
Here it inverts — every path that writes must publish, and a path that writes
without publishing is an event that silently never happened. The write paths are
enumerated in §5.

### What that costs: durability of the resume point

A published-in-memory feed cannot survive a restart, and mongod's cannot either
— its window is the oplog's, and a resume token older than the oplog answers
**ChangeStreamHistoryLost (286)**. So the design keeps a bounded ring and
answers 286 when a resume point has fallen out of it, which is mongod's own
failure mode rather than a new one. What differs, and must be said in the
README: this server's window is memory rather than a collection, so a restart
empties it, where mongod's survives.

---

## 3. The ring

- Engine-wide, not per collection: a client-level `watch()` sees every
  namespace, and merging N per-collection rings in timestamp order at read time
  would be strictly more work than filtering one.
- Fixed capacity, oldest overwritten. The bound is what makes a slow reader a
  *refused* reader rather than an unbounded allocation; PLAN D5's rule about
  bounds applies unchanged.
- Each entry owns its serialized event bytes. Events are small and built once,
  at publication, which keeps `getMore` a copy rather than a rebuild — and keeps
  the write path's cost fixed and visible.
- One monotonically increasing `seq` per entry, engine-wide. That is the
  ordering `clusterTime` must agree with, and it is what a resume token names.

Publication happens **under the collection lock the write already holds**, so an
event cannot be published before the write it describes is visible, and two
writers cannot interleave their events out of order. The ring's own mutex is
taken inside that, never around it — the lock order is catalog → collection →
ring, and it is asserted rather than described (M4's rule).

## 4. The resume token

mongod's `_data` is a hex-encoded KeyString carrying timestamp, version,
transaction op index, UUID, `operationType` and `documentKey`. **This server
does not have to reproduce that**, and should not pretend to: the client treats
the token as opaque, and the only two things it does with one are hand it back
in `resumeAfter`/`startAfter` and compare two of them for equality.

So the token is `{_data: <hex of the ring seq>}`, and the rules it must satisfy
are:

- **opaque and self-describing enough to reject a foreigner** — a token from
  another server, or from before a restart, has to be told apart from one of
  ours, because resuming from a token we cannot place is exactly the case that
  owes ChangeStreamHistoryLost rather than a silent restart from now;
- **totally ordered**, so "everything after this" is a scan bound;
- **stable across the batch boundary**: `postBatchResumeToken` is the position
  *after* the last event in the batch, not the last event's own token.

A tag byte and a generation number in the encoding cover the first: the
generation is drawn once per process start, so a token from a previous run is
recognisably not resumable rather than accidentally valid.

## 5. Where events are published

Every path that mutates a document or a namespace, which is more places than
the handlers:

| path | event |
|---|---|
| `insert` | `insert` per document |
| `update` (operators) | `update` with a diff of before/after |
| `update` (replacement) | `replace` |
| `update` (upsert that inserted) | `insert`, not `update` |
| `delete` | `delete` per document |
| `findAndModify` | whichever of the three it performed |
| `$out` / `$merge` | the writes they make, individually |
| a transaction's commit | every buffered write, in order, at commit |
| the TTL sweeper | `delete` — a document expiring is a deletion a watcher must see |
| `drop` | `drop`, then `invalidate` to every stream on that namespace |
| `dropDatabase` | `drop` per collection, then `dropDatabase`, then invalidates |
| `create`, `createIndexes` | nothing before 6.0 — expanded events are gated above the version this server reports |

The TTL row is the one that would have been missed: it deletes through the
ordinary write path, so it publishes for free *if* publication lives in the
engine's write functions rather than in the command handlers. That is the
argument for putting it there, and it is the same argument the transaction
buffer lost by putting it in handlers first.

## 6. The cursor, and how `getMore` waits

A change-stream cursor is a fourth source beside the index walk, the snapshot
and the transaction overlay: a ring position plus a namespace scope plus the
post-`$changeStream` pipeline. `Cursor` already carries a namespace, a filter
and a projection; this adds a position and a scope.

**Waiting is the part with a trap.** mongod's change-stream `getMore` blocks
until an event arrives or `maxTimeMS` elapses. A first cut that answers
immediately is *correct* but makes every driver spin: `next()` loops getMores
with no delay, burning a core per idle stream. So `getMore` on a change-stream
cursor waits, and the rules are:

- it holds **no lock** while waiting — not the catalog, not the collection, not
  the ring's mutex. A blocked reader that holds the catalog lock stops every
  writer, which is precisely the deadlock the M4 lock work exists to prevent;
- it waits on a condition the publisher signals, with a bound (`maxTimeMS`, and
  a default when the client names none), so the fiber cannot be parked forever;
- it must not hold the cursor **pinned** in a way that makes `killCursors`
  block. The registry's `pinned` flag already exists for concurrent use; a
  parked getMore has to remain killable, or a client that closes a stream hangs
  until the timeout.

## 7. What M5 refuses, and why that is not a gap

Amendment A6's rule applies with unusual force here, because a change stream
that silently omits events is undetectable by construction — the client cannot
tell "nothing happened" from "something happened and you were not told".

- **`fullDocument: "updateLookup"`** and the other post-image modes: they
  require reading the document *as of the event*, which needs the snapshot this
  engine does not have. Refused with mongod's enumeration sentence shape rather
  than answered with the current document, which would be a lie about a value at
  a point in time.
- **Pre- and post-images** (`fullDocumentBeforeChange`): gated to 6.0 upstream
  and not implemented; the 10 cases are already skipped by version.
- **`showExpandedEvents`** (`create`, `createIndexes`, `modify`, `shardCollection`):
  6.0+, skipped by version, and not part of this row.
- **`startAtOperationTime`**: a cluster time is not a ring position, and mapping
  one to the other requires the durable ordering the oplog has. Refused.
- **Sharded-cluster concerns** (`splitEvent`, resharding, `$_passthroughToShard`):
  not applicable to a single node.

## 8. The gate

`tests/spec/specifications/source/change-streams/tests/unified`, 89 cases:

- **27 gated above 4.4.0** — the version this server reports. Pre/post images,
  expanded events, `nsType`, disambiguated paths.
- **38 need `configureFailPoint`** — the whole resume-allowlist and
  resume-errorLabels files. They are about what a *driver* does when a stream
  errors, and they cannot run without injecting the error.
- **24 reachable**, which is the number M5 has to move, and they are the
  substantive ones: watch on a collection, a database and a client; the four
  event types; rename, drop and invalidate; projections after `$changeStream`;
  `comment`; `clusterTime`; and the rule that `$changeStream` must be first.

The runner was taught change streams first and validated against mongod
(34 pass / 0 fail) before being pointed here, because a harness that fails the
reference measures nothing. The baseline it then recorded is **0 pass / 21 fail**.

## 9. What could still be wrong with this design

- **The ring's capacity is a policy nobody has data for.** Too small and an
  ordinary client that pauses to process a batch loses history; too large and a
  quiet server holds megabytes of events nobody will read. It should be a
  documented flag with a defensible default, not a constant chosen once.
- **`clusterTime` in an event has to agree with the gossiped cluster time**
  M4.5 already emits, or a client comparing the two sees a stream that runs
  ahead of the server. They are two counters today.
- **A `$match` after `$changeStream` filters events the client never sees, but
  the resume token still has to advance past them** — otherwise a filtered
  stream resumes from an event it already skipped and replays everything since.
  This is what `postBatchResumeToken` is *for*, and it is the subtlest thing in
  the row.
- **Invalidate must reach streams on a namespace that is dropped while they are
  parked in `getMore`.** Waking a parked reader is the same mechanism as
  publishing an event, which is an argument for making the invalidate an entry
  in the ring rather than a flag on the cursor.
