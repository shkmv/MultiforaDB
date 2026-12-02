# M4.5 design review: retryable writes

M4's review (`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md` §4) established that this
step comes first and why, but did not estimate its cost. This review measures
the step itself, before any code, like the four reviews before it.

Everything below was measured on 2026-08-11 against the single-node replica set
`rs0` (mongod 8.3.7 on `:27098`), over **raw OP_MSG**. The driver cannot be
used: it replaces `lsid` with its own implicit session and owns `txnNumber`
itself, so a retryable write cannot be observed through it. The first attempt to
probe this through `db.command()` produced one shared session and a
`Location40608` caused by the harness. That is the first finding, and it recurs
in §5.

---

## 1. Why this comes first, and why it cannot land alone

Advertising `setName` makes the driver attach `txnNumber` to **every** write:
`retryWrites` defaults to true, and only the topology was preventing it. This
server correctly refuses `txnNumber` with IllegalOperation (20), so the first
consequence of the advertisement would be that every write fails.

The converse also holds, and M4's review did not state it: **retryable writes
cannot be observed before the advertisement.** A standalone refuses
`txnNumber`, so the handshake already tells any client that could exercise the
feature not to try. Code landed first would be unreachable by any test outside
this repository.

So they are one change, not two in sequence. M4 staged its work the other way.
The reason for the difference: each of M4's four items was observable as soon as
it landed, and these two are observable only together.

## 2. What a retryable write is

The command set is small and fixed:

| | measured |
|---|---|
| `insert`, `update` (`multi: false`), `delete` (`limit: 1`), `findAndModify` | retryable |
| `update` with `multi: true` | accepted, then a per-statement **writeError code 72** beside `ok: 1`: "Cannot use (or request) retryable writes with multi=true" |
| `delete` with `limit: 0` | the same, "with limit=0" |
| `find`, `createIndexes`, `drop`, `aggregate` | **NotARetryableWriteCommand (50768)**, "txnNumber may only be provided for multi-document transactions and retryable write commands. autocommit:false was not provided, and `find` is not a retryable write command." |
| `txnNumber` with no `lsid` | InvalidOptions (72), which this server already answers |
| `w: 0` with a `txnNumber` | accepted |

The multi/limit-0 rows are important. A retryable write must be idempotent by
construction, and a multi-update is not. mongod refuses it per statement, not per
command, the same shape this server already uses for a hashed index meeting an
array. It is a writeError, so the rest of the batch lands.

## 3. What the server must remember

**The key is `(lsid, txnNumber, stmtId)`. The command's content is not part of
it.** This finding decides the data structure, and it is not what one would
assume:

- The same `(lsid, txnNumber)` carrying a **different document** returns the
  first statement's result and writes nothing.
- The same `(lsid, txnNumber)` carrying a **different command** (a `delete`
  where the first was an `insert`) also returns `n: 1` with
  `retriedStmtIds: [0]`.
- The client may supply `stmtIds`, and they *are* the key: the same documents
  under different `stmtIds` execute again.

So the server records a result per statement id and replays it without checking
the command. A retry is not recognised; it is assumed from the key alone.

**`findAndModify` is the exception (measured).** It carries one statement, and
mongod checks the retry for compatibility, answering `Location40608` ("is not
compatible with previous write in the transaction of type: i"). The batch
commands replay without checking. The feature has two rules, and only recording
reveals that.

The rest of the behaviour:

| | measured |
|---|---|
| the retry is visible in the reply | `retriedStmtIds: [0, 1, 2]` on batch commands, `retriedStmtId: 0` on `findAndModify` |
| a partial retry (2 of 3 statements) | replays those two, `retriedStmtIds: [0, 1]` |
| a server-generated `_id` | **not** regenerated; the recorded result comes back and no second document appears |
| a `findAndModify` retry | returns the identical `value` and `lastErrorObject`, and does not apply the update twice |
| a statement that **failed** | not recorded: a duplicate-key retry re-executes and fails again, with no `retriedStmtIds` |
| a `txnNumber` below the highest seen | **TransactionTooOld (225)**, whether or not that number was ever used |
| `endSessions`, then a retry | still replays; ending a session does not discard its recorded writes |
| a clean server restart, then a retry | **still replays**, and the document is not written twice |

The last row is the expensive one, and it was measured: stop mongod, start it,
send the same command, get `retriedStmtIds: [0]`.

## 4. What mongod stores, and what that suggests here

`config.transactions` holds **one row per session**, and the row does not hold
the results:

```json
{"_id": {"id": "<uuid>", "uid": "<hash of the credentials>"},
 "txnNum": 1,
 "lastWriteOpTime": {"ts": ..., "t": 2},
 "lastWriteDate": "2026-08-11T09:34:35.158Z"}
```

The row is a pointer into the oplog, not a cache of answers. The oplog entry it
points at carries `stmtId`, the original document, and `prevOpTime`, which
chains back through the session's earlier statements. So the durable record *is
the write log*, and the table is only an index into it. It is reaped by session
age (`localLogicalSessionTimeoutMinutes` and
`TransactionRecordMinimumLifetimeMinutes`, both 30).

**This server has the same two pieces.** `log_append` already writes every
mutation to an append-only log before it becomes visible (`db.zig:1510`), and
the catalog is already checkpointed. Two designs are possible; this review picks
the second:

1. **Log-only, like mongod.** Add `(lsid, txnNumber, stmtId)` to the log record
   and recover the table by replay. Replay already happens at open, so
   rebuilding the table would cost nothing. But the log is truncated at each
   checkpoint, so a session's record would disappear at a checkpoint boundary
   instead of after 30 minutes. That looks like a performance parameter but is a
   correctness bug: a retry arriving after a checkpoint is applied twice.
2. **A catalog section, rebuilt from the log.** Hold the table in memory,
   persist it beside the index catalog at checkpoint, and let replay add
   anything the log holds past the watermark. The table is bounded by live
   sessions (a few dozen rows), not by writes. It survives truncation because it
   is checkpointed, which is the property mongod gets from `config.transactions`
   being an ordinary collection.

Shape 2 also bounds memory, which shape 1 does not: a table keyed by session and
reaped at 30 minutes is bounded by a client's connection behaviour, and a table
keyed by statement is not. Storing the *result* instead of a pointer costs more
per row than mongod pays. It is the right trade here because this server's log
has no stable addresses to point at: compaction moves documents.

## 5. The gate is harder than the transaction gate

Of the 35 upstream `retryable-writes` files, **31 need `configureFailPoint`**
and **zero** declare topology `single`. `retryable-reads` is 45 files, all 45
needing a failpoint.

This follows from the feature. A retryable write is about what happens when a
write's acknowledgement is lost, and that cannot be produced without injecting
the failure. For transactions, the failpoint was a convenience in 20 of 44 files; here
every test depends on it.

**The wire-level behaviour can be reproduced without a failpoint.** What the
server must get right is "the same `(lsid, txnNumber, stmtId)` arrives twice",
and a harness can send that directly, as this review's probes do. Upstream uses
the failpoint to make the *driver* produce the duplicate; a harness can produce
it by hand.

That requires a harness the repository does not have. `tests/spec/run.js` drives
the official driver, and the driver owns `txnNumber`: it will not send a
duplicate on request, which is why every probe here is raw OP_MSG. The gate for
this row is therefore a **raw-wire corpus**, a fifth corpus beside the four
recorded ones, and its recorder cannot be `run.js`. This is the largest
unestimated item in M4.5. It should be built before the feature and recorded red
from the replica set, as `tests/spec/concerns/` was.

## 6. What to refuse instead of approximating

- **`multi: true` and `limit: 0`** get mongod's per-statement writeError (72)
  instead of silent acceptance. It is cheap, and it keeps a non-idempotent write
  from being retried.
- **Everything outside the four commands** gets NotARetryableWriteCommand
  (50768) with mongod's message.
- **`findAndModify`'s compatibility check (40608)** is left out of the first
  version, and that is stated. It requires storing enough of the original
  command to compare against, which is a second record shape for one command.
  Replaying without a check, as the batch commands do, is wrong only for a
  client that reuses a `txnNumber` across different commands. That is a client
  bug the batch path does not catch either.
- **`retriedStmtIds` / `retriedStmtId` must be emitted.** They are the only part
  of this feature a client can observe directly, so they are the only part a
  corpus can assert without injecting a failure. Without them the row could not
  be measured from outside.

## 7. The order

1. **The raw-wire corpus** (§5), recorded red from `:27098`.
2. **The session table**: in memory, keyed by `(lsid, txnNumber)` holding
   per-`stmtId` results, with the 30-minute reap and a hard cap.
3. **The four commands** recording and replaying, plus the two writeErrors and
   the 50768 refusal.
4. **Persistence**: the catalog section and its replay top-up (§4 shape 2),
   gated on a crash test in the shape of `tests/fuzz/crash-fuzz.js`: kill after
   the acknowledgement, reopen, retry, assert one document.
5. **The advertisement**: `hello` gains `setName` and the related fields, in a
   commit of its own. It is the switch that makes 1–4 reachable, and it changes
   every `hello` assertion in the repository at once.

Steps 1–4 are real work with no observable effect; step 5 enables them. The
shape is awkward, but §1 requires it.

## 8. What step 2 had to measure that this review did not

Added on 2026-08-11, before writing `src/session.zig`. §3 measured what the
server must *remember*. It did not measure what happens at the limits of the
table, and all three limits turned out to decide the data structure.

| | measured |
|---|---|
| the table is full | **TooManyLogicalSessions (261)** for the newcomer; sessions already admitted go on replaying |
| a session aged out, then a retry | **runs again**, no error, a second document |
| two sockets, one key, at once | the second **waits**, then replays; no error code exists for this case |

The cap row matters most, and it is the opposite of what the nearest similar
structure in this repository does. `cursor.Store` evicts its least recently
used entry when full. That is safe because the evicted cursor's client gets a
`CursorNotFound`, which every driver already handles. A session has no such
answer: evicting one costs its client a second copy of a write, and nothing
reports it. mongod with `maxSessions=5` refuses instead of evicting, and so does
this table. (mongod admitted only three client sessions at that setting, because
internal sessions take slots too.)

The ageing row changes how the 30-minute reap should be understood. It is not a
safety margin. It is a **silent double-apply point, in mongod as well as here**:
with the timeout cut to a minute, the record disappeared between 60 s and 90 s,
and the retry after that ran a second time. So refusing at the cap is a
*stronger* guarantee than mongod gives, not a weaker one. That settles the case
against eviction: a refusal the client can see is better than a duplicate it
cannot.

The concurrency row removes a question. There is no error code for a collision on
a busy session because mongod does not treat it as a collision: the second
command blocked and returned 13 ms later with `retriedStmtIds` covering all
60000 statements. So the table blocks too, and the lock order is session →
collection → log.

One consequence for §4's shape-2 persistence, stated before it is built: a table
that refuses instead of evicting must be able to refuse *before the write runs*.
That is why `reserve` exists and `record` is infallible. A statement that
executes and then cannot be remembered is the double-apply this feature exists
to prevent, and an out-of-memory error at that point would cause it.

## 9. Not covered

- The cluster clock (`$clusterTime`, `operationTime`). The advertisement also
  requires it, and it gets its own review.
- `bulkWrite`, which accepts a `txnNumber` on mongod and which this server does
  not implement at all.
- `retryable-reads`, whose 45 files are all failpoint-gated and which needs no
  server state.
- The transactions themselves, which M4's review §7 already sketched and whose
  lock-model question is still open.
