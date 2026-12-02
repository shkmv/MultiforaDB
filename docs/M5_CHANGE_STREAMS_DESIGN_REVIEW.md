# M5 design review: change streams

PLAN D8 defers this design to its milestone; this review is that design.
Everything in §1 was measured against mongod 8.3.7 running as a single-node
replica set, with command monitoring on both sides, before any of §2 was
decided.

PLAN's one-line sketch was **"change feed + resume tokens (likely log-seq
based)"**. §2 drops the parenthesis: the log cannot be the feed, and the reason
is correctness, not performance.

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

1. **The cursor id survives an empty batch.** That is all "tailability" means
   here. An exhausted change-stream cursor is not closed, while every other
   cursor in this server is closed as soon as it runs dry. The client polls the
   same id indefinitely.
2. **`postBatchResumeToken` is on every cursor reply**, including the first and
   including empty ones. It tells a client that has seen no events where it is,
   and it is what makes "resume from where I was" work after a quiet period.
3. **The pipeline is `$changeStream` followed by ordinary stages.** mongod
   rewrites it internally (`$_internalChangeStreamOplogMatch` appears in its
   error messages), and a `$match` or `$project` after it filters *events*, not
   documents.

### The events

| operationType | fields |
|---|---|
| `insert` | `_id, operationType, clusterTime, wallTime, fullDocument, ns{db,coll}, documentKey` |
| `update` | the same minus `fullDocument`, plus `updateDescription{updatedFields, removedFields, truncatedArrays}` |
| `replace` | as `insert` (a replacement carries the whole new document) |
| `delete` | `_id, operationType, clusterTime, wallTime, ns, documentKey` |
| `drop` | `_id, operationType, clusterTime, wallTime, ns`; no `documentKey` |
| `invalidate` | `_id, operationType, clusterTime, wallTime`; no `ns` |

**`invalidate` closes the stream.** Measured: after a `drop`, the stream yields
`drop`, then `invalidate`, and the driver reports `closed === true`. A further
`next()` throws `ChangeStream is closed` client-side without contacting the
server. So the server must return `id: 0` with the invalidate event's batch.
This is the only case where a change-stream cursor closes.

### The refusals

| construct | code | sentence |
|---|---|---|
| `fullDocument: "nope"` | BadValue 2 | `Enumeration value 'nope' for field '$changeStream.fullDocument' is not a valid value.` |
| `$changeStream` not first | Location40602 | `$_internalChangeStreamOplogMatch is only valid as the first stage in a pipeline` |
| `$project: {_id: 0}` | **ChangeStreamFatalError 280** | `Executor error during getMore :: caused by :: Encountered an event whose _id field, which contains the resume token, was modified` |
| `$out` after `$changeStream` | IllegalOperation 20 | `$out is not permitted in a $changeStream pipeline` |
| unknown stage | Location40324 | `Unrecognized pipeline stage name: '$nosuch'` |

The `_id` refusal is not raised when the pipeline is *accepted*, but when the
first event flows through it, and it is fatal to the stream. The resume token is required: a client cannot resume past an event
without one, so mongod kills the stream instead of emitting the event.

---

## 2. The feed cannot be the log, for correctness reasons

PLAN guessed the change feed would be based on log sequence numbers. The log
records are:

```
upsert(1)  delete(2)  index_create(3)  index_drop(4)
session(5) drop_collection(6) drop_database(7)
```

An insert, an update and a replace are **all `upsert`**, carrying the resulting
document and nothing else. From that record it is impossible to determine:

- whether the event is `insert`, `update` or `replace` (three
  `operationType`s the suite asserts separately);
- what an update *changed*. `updateDescription.updatedFields` and
  `removedFields` need the previous document, which the log never held.

So the feed is **published by the command layer**, where both documents and the
operation are available, at the same moment the write is applied. The log makes
the write durable; it does not make the event correct. A feed rebuilt from the
log would look plausible and be wrong in a way no client could detect: every
update would arrive as a replace with no description of what changed.

This is related to the lesson of the transaction buffer (PLAN §6): *every path
that writes outside the buffer is a hole, and they are not all in the handlers*.
Here it applies in reverse: every path that writes must publish, and a path that
writes without publishing produces an event that is silently lost. §5 lists the
write paths.

### The cost: the resume point is not durable

A feed published in memory cannot survive a restart. mongod's cannot either: its
window is the oplog's, and a resume token older than the oplog gets
**ChangeStreamHistoryLost (286)**. So the design keeps a bounded ring and answers
286 when a resume point has fallen out of it. That is mongod's own failure mode,
not a new one. The difference, which the README must state: this server's
window is in memory, not in a collection, so a restart empties it, while
mongod's survives.

---

## 3. The ring

- Engine-wide, not per collection. A client-level `watch()` sees every
  namespace, and merging N per-collection rings in timestamp order at read time
  would be more work than filtering one.
- Fixed capacity, oldest entry overwritten. The bound turns a slow reader into a
  *refused* reader instead of an unbounded allocation. PLAN D5's rule about
  bounds applies unchanged.
- Each entry owns its serialized event bytes. Events are small and built once,
  at publication. `getMore` is then a copy, not a rebuild, and the write path's
  cost stays fixed and visible.
- One monotonically increasing engine-wide `seq` per entry. `clusterTime` must
  agree with this ordering, and a resume token names it.

Publication happens **under the collection lock the write already holds**. So an
event cannot be published before the write it describes is visible, and two
writers cannot publish their events out of order. The ring's own mutex is taken
inside that lock, never around it. The lock order is catalog → collection →
ring, and it is asserted in code, not only documented (M4's rule).

## 4. The resume token

mongod's `_data` is a hex-encoded KeyString carrying timestamp, version,
transaction op index, UUID, `operationType` and `documentKey`. **This server
does not need to reproduce that format** and should not imitate it. The client
treats the token as opaque. It only passes it back in
`resumeAfter`/`startAfter` and compares two tokens for equality.

So the token is `{_data: <hex of the ring seq>}`, and it must satisfy these
rules:

- **opaque, but able to identify a foreign token.** A token from another
  server, or from before a restart, must be distinguishable from a current one.
  Resuming from a token the server cannot place must answer
  ChangeStreamHistoryLost, not silently restart from the current position;
- **totally ordered**, so "everything after this" is a scan bound;
- **stable across the batch boundary**: `postBatchResumeToken` is the position
  *after* the last event in the batch, not the last event's own token.

A tag byte and a generation number in the encoding cover the first rule. The
generation is drawn once per process start, so a token from a previous run is
recognised as not resumable instead of being accidentally valid.

## 5. Where events are published

Every path that changes a document or a namespace. There are more of these than
the command handlers:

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
| the TTL sweeper | `delete`; an expired document is a deletion that watchers see |
| `drop` | `drop`, then `invalidate` to every stream on that namespace |
| `dropDatabase` | `drop` per collection, then `dropDatabase`, then invalidates |
| `create`, `createIndexes` | nothing before 6.0; expanded events are gated above the version this server reports |

The TTL row is the easiest to miss. The sweeper deletes through the ordinary
write path, so it publishes automatically *if* publication lives in the
engine's write functions and not in the command handlers. That is the reason to
put it there. The transaction buffer was first put in the handlers and got this
wrong.

## 6. The cursor, and how `getMore` waits

A change-stream cursor is a fourth source beside the index walk, the snapshot
and the transaction overlay: a ring position, a namespace scope, and the
pipeline after `$changeStream`. `Cursor` already carries a namespace, a filter
and a projection; this adds a position and a scope.

**Waiting is where the risk is.** mongod's change-stream `getMore` blocks until
an event arrives or `maxTimeMS` elapses. A first version that answers
immediately is *correct*, but it makes every driver spin: `next()` loops
getMores with no delay and uses a full core per idle stream. So `getMore` on a
change-stream cursor waits, with these rules:

- It holds **no lock** while waiting: not the catalog, not the collection, not
  the ring's mutex. A blocked reader that holds the catalog lock stops every
  writer, which is the deadlock the M4 lock work exists to prevent.
- It waits on a condition the publisher signals, with a bound (`maxTimeMS`, or a
  default when the client gives none), so the fiber cannot be parked forever.
- It must not keep the cursor **pinned** in a way that makes `killCursors`
  block. The registry's `pinned` flag already exists for concurrent use. A
  parked getMore must stay killable, or a client that closes a stream hangs
  until the timeout.

## 7. What M5 refuses

Amendment A6's rule matters especially here. A change stream that silently
omits events cannot be detected: the client cannot tell "nothing happened" from
"something happened and you were not told".

- **`fullDocument: "updateLookup"`** and the other post-image modes. They require
  reading the document *as of the event*, which needs a snapshot this engine
  does not have. Refused with mongod's enumeration message format. Answering
  with the current document would report a wrong value for that point in time.
- **Pre- and post-images** (`fullDocumentBeforeChange`): gated to 6.0 upstream
  and not implemented; the 10 cases are already skipped by version.
- **`showExpandedEvents`** (`create`, `createIndexes`, `modify`,
  `shardCollection`): 6.0+, skipped by version, and not part of this row.
- **`startAtOperationTime`**: a cluster time is not a ring position. Mapping one
  to the other requires the durable ordering the oplog has. Refused.
- **Sharded-cluster concerns** (`splitEvent`, resharding,
  `$_passthroughToShard`): not applicable to a single node.

## 8. The gate

`tests/spec/specifications/source/change-streams/tests/unified`, 89 cases:

- **27 gated above 4.4.0**, the version this server reports: pre/post images,
  expanded events, `nsType`, disambiguated paths.
- **38 need `configureFailPoint`**: the whole resume-allowlist and
  resume-errorLabels files. They test what a *driver* does when a stream errors,
  and they cannot run without injecting the error.
- **24 reachable.** M5 has to move this number, and these are the substantive
  cases: watch on a collection, a database and a client; the four event types;
  rename, drop and invalidate; projections after `$changeStream`; `comment`;
  `clusterTime`; and the rule that `$changeStream` must be first.

The runner was taught change streams first and validated against mongod (34
pass / 0 fail) before being pointed here, because a harness that fails against
the reference measures nothing. The baseline it then recorded is **0 pass / 21
fail**.

## 9. Open risks in this design

- **The ring's capacity is a policy with no data behind it.** Too small, and an
  ordinary client that pauses to process a batch loses history. Too large, and
  a quiet server holds megabytes of events nobody reads. It should be a
  documented flag with a reasonable default, not a fixed constant.
- **`clusterTime` in an event must agree with the gossiped cluster time** that
  M4.5 already emits. Otherwise a client comparing the two sees a stream that
  runs ahead of the server. Today they are two separate counters.
- **A `$match` after `$changeStream` filters out events the client never sees,
  but the resume token must still advance past them.** Otherwise a filtered
  stream resumes from an event it already skipped and replays everything since.
  This is what `postBatchResumeToken` is *for*, and it is the most subtle part
  of the row.
- **Invalidate must reach streams on a namespace that is dropped while they are
  parked in `getMore`.** Waking a parked reader uses the same mechanism as
  publishing an event. That suggests making the invalidate an entry in the ring,
  not a flag on the cursor.
