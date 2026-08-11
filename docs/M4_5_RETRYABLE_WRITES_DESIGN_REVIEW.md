# M4.5 design review — retryable writes

M4's review (`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md` §4) established that this
step comes first and why, but priced none of it. This one measures the step
itself, before any code, like the four reviews before it.

Everything below was measured on 2026-08-11 against the single-node replica set
`rs0` (mongod 8.3.7 on `:27098`), over **raw OP_MSG**. That is not a
preference: the driver replaces `lsid` with its own implicit session and owns
`txnNumber` itself, so a retryable write cannot be observed through it at all.
The first attempt to probe this through `db.command()` produced one shared
session and a `Location40608` that was an artefact of the harness — which is
itself the first finding, and it recurs in §5.

---

## 1. Why this comes first, and why it cannot land alone

Advertising `setName` makes the driver attach `txnNumber` to **every** write —
`retryWrites` defaults to true and only the topology was holding it back. We
refuse `txnNumber` with IllegalOperation (20), correctly, so the first
consequence of the advertisement would be that every write to this server
fails.

The converse is just as strong and M4's review did not say it: **retryable
writes cannot be observed before the advertisement.** A standalone refuses
`txnNumber`, so a client that could exercise the feature is a client the
handshake has already told not to try. Landing them first is landing code no
test outside this repository can reach.

So they are one change, not two in sequence. That is the opposite of the
staging M4 used, and the reason is specific: M4's four items were each
observable the moment they landed, and these two are only observable together.

## 2. What a retryable write is

The command set is closed and small:

| | measured |
|---|---|
| `insert`, `update` (`multi: false`), `delete` (`limit: 1`), `findAndModify` | retryable |
| `update` with `multi: true` | accepted, then a per-statement **writeError code 72** beside `ok: 1`: "Cannot use (or request) retryable writes with multi=true" |
| `delete` with `limit: 0` | the same, "with limit=0" |
| `find`, `createIndexes`, `drop`, `aggregate` | **NotARetryableWriteCommand (50768)**, "txnNumber may only be provided for multi-document transactions and retryable write commands. autocommit:false was not provided, and `find` is not a retryable write command." |
| `txnNumber` with no `lsid` | InvalidOptions (72) — already what this server answers |
| `w: 0` with a `txnNumber` | accepted |

The multi/limit-0 rows matter more than they look. A retryable write must be
*idempotent by construction*, and a multi-update is not, so mongod refuses it
per statement rather than per command — the same shape this server already uses
for a hashed index meeting an array. It is a writeError, so the rest of the
batch lands.

## 3. What the server must remember

**The key is `(lsid, txnNumber, stmtId)`, and the command's content is not part
of it.** This is the finding that decides the data structure, and it is not
what one would assume:

- The same `(lsid, txnNumber)` carrying a **different document** returns the
  first statement's result and writes nothing.
- The same `(lsid, txnNumber)` carrying a **different command** — a `delete`
  where the first was an `insert` — likewise returns `n: 1` with
  `retriedStmtIds: [0]`.
- `stmtIds` may be supplied by the client, and *are* the key: the same
  documents under different `stmtIds` execute again.

So the server records a result per statement id and replays it blind. A retry
is not recognised; it is *assumed*, from the key alone.

**`findAndModify` is the exception, measured.** It carries one statement and
mongod checks the retry for compatibility, answering `Location40608` — "is not
compatible with previous write in the transaction of type: i" — where the batch
commands replay without looking. Two rules for one feature, and only recording
finds that.

The rest of the behaviour:

| | measured |
|---|---|
| the retry is visible in the reply | `retriedStmtIds: [0, 1, 2]` on batch commands, `retriedStmtId: 0` on `findAndModify` |
| a partial retry (2 of 3 statements) | replays those two, `retriedStmtIds: [0, 1]` |
| a server-generated `_id` | **not** regenerated; the recorded result comes back and no second document appears |
| a `findAndModify` retry | returns the identical `value` and `lastErrorObject`, and does not apply the update twice |
| a statement that **failed** | not recorded — a duplicate-key retry re-executes and fails again, with no `retriedStmtIds` |
| a `txnNumber` below the highest seen | **TransactionTooOld (225)**, whether or not that number was ever used |
| `endSessions`, then a retry | still replays — ending a session does not forget its writes |
| a clean server restart, then a retry | **still replays**, and the document is not written twice |

That last row is the expensive one and it was measured rather than assumed:
stop mongod, start it, send the same command, get `retriedStmtIds: [0]`.

## 4. What mongod actually stores, and what that suggests here

`config.transactions` holds **one row per session**, and the row is not the
results:

```json
{"_id": {"id": "<uuid>", "uid": "<hash of the credentials>"},
 "txnNum": 1,
 "lastWriteOpTime": {"ts": ..., "t": 2},
 "lastWriteDate": "2026-08-11T09:34:35.158Z"}
```

A pointer into the oplog, not a cache of answers. The oplog entry it points at
carries `stmtId`, the original document, and `prevOpTime` — a chain back
through the session's earlier statements. So the durable record *is the write
log*, and the table is only an index into it, reaped by session age
(`localLogicalSessionTimeoutMinutes` and
`TransactionRecordMinimumLifetimeMinutes`, both 30).

**This server has the same two pieces.** `log_append` already writes every
mutation to an append-only log before it becomes visible (`db.zig:1510`), and
the catalog is already checkpointed. Two shapes follow, and the review picks
the second:

1. **Log-only, like mongod.** Add `(lsid, txnNumber, stmtId)` to the log
   record, and recover the table by replay. Replay already happens at open, so
   the table would cost nothing to rebuild — *except* that the log is truncated
   at each checkpoint, so a session's record vanishes at a checkpoint boundary
   rather than at 30 minutes. That is a correctness cliff disguised as a
   performance parameter: a retry arriving after a checkpoint double-applies.
2. **A catalog section, rebuilt from the log.** Hold the table in memory,
   persist it beside the index catalog at checkpoint, and let replay top it up
   with anything the log holds past the watermark. Bounded by live sessions
   rather than by writes — a few dozen rows — and it survives truncation
   because it is checkpointed, which is exactly the property mongod gets from
   `config.transactions` being an ordinary collection.

Shape 2 also answers the memory question, which shape 1 does not: a table keyed
by session and reaped at 30 minutes is bounded by a client's connection
behaviour, and a table keyed by statement is not. Storing the *result* rather
than a pointer costs more per row than mongod pays, and it is the right trade
here: our log has no stable addresses to point at, because compaction moves
documents.

## 5. The gate is worse than the transaction one

Of the 35 upstream `retryable-writes` files, **31 need `configureFailPoint`**
and **zero** declare topology `single`. `retryable-reads` is 45 files, all 45
needing a failpoint.

That is not a coincidence of how the suite was written. A retryable write is
about what happens when a write's *acknowledgement* is lost, and you cannot
produce that without injecting the failure. For transactions the failpoint was
a nicety on 20 of 44 files; here it is the method.

**But the wire-level fact is reproducible without one.** What the server must
get right is "the same `(lsid, txnNumber, stmtId)` arrives twice", and a
harness can send that directly — this review's own probes do. The failpoint
exists upstream to make the *driver* produce the duplicate; we can produce it
by hand.

What that costs is a harness the repository does not have. `tests/spec/run.js`
drives the official driver, and the driver owns `txnNumber` — it will not send
a duplicate on request, which is why every probe here is raw OP_MSG. So the
gate for this row is a **raw-wire corpus**, a fifth thing beside the four
recorded ones, and its recorder cannot be `run.js`. That is the largest
unpriced item in M4.5 and it should be built before the feature, not after:
recorded red from the replica set, exactly as `tests/spec/concerns/` was.

## 6. What to refuse rather than approximate

- **`multi: true` and `limit: 0`** get mongod's per-statement writeError (72)
  rather than silent acceptance. Cheap, and it is the row that keeps a
  non-idempotent write from being retried.
- **Everything outside the four commands** gets NotARetryableWriteCommand
  (50768) with mongod's message.
- **`findAndModify`'s compatibility check (40608)** is worth *not* reproducing
  in the first cut, and saying so: it requires storing enough of the original
  command to compare against, which is a second record shape for one command.
  Replaying blind, as the batch commands do, is wrong only for a client that
  reuses a `txnNumber` across different commands — which is a client bug the
  batch path does not catch either.
- **`retriedStmtIds` / `retriedStmtId` must be emitted.** They are the only
  part of this feature a client can observe directly, and therefore the only
  part a corpus can assert without injecting a failure. Omitting them would
  make the whole row unmeasurable from outside.

## 7. The order

1. **The raw-wire corpus** (§5), recorded red from `:27098`.
2. **The session table** — in memory, keyed by `(lsid, txnNumber)` holding
   per-`stmtId` results, with the 30-minute reap and a hard cap.
3. **The four commands** recording and replaying, plus the two writeErrors and
   the 50768 refusal.
4. **Persistence** — the catalog section and its replay top-up (§4 shape 2),
   gated on a crash test in the shape of `tests/fuzz/crash-fuzz.js`: kill after
   the acknowledgement, reopen, retry, assert one document.
5. **The advertisement** — `hello` grows `setName` and the rest, in the same
   commit as nothing else, because it is the switch that makes 1–4 reachable
   and every `hello` assertion in the repository move at once.

Steps 1–4 are honest work with no observable effect; step 5 is what turns them
on. That is an uncomfortable shape and it is the one §1 forces.

## 8. What step 2 had to measure that this review did not

Added on 2026-08-11, before writing `src/session.zig`. §3 measured what the
server must *remember*; it did not measure what happens at the edges of
remembering, and all three edges turned out to decide the data structure.

| | measured |
|---|---|
| the table is full | **TooManyLogicalSessions (261)** for the newcomer; sessions already admitted go on replaying |
| a session aged out, then a retry | **runs again**, no error, a second document |
| two sockets, one key, at once | the second **waits**, then replays — no error code exists for it |

The cap row is the one that matters most, and it is the opposite of what this
repository's nearest neighbour does. `cursor.Store` evicts its least recently
used when full, which is safe because the victim's client gets a
`CursorNotFound` every driver already handles. A session has no such answer:
evicting one costs its client a second copy of a write, and nothing anywhere
reports it. mongod with `maxSessions=5` refuses rather than evicts, and so does
this table. (It admitted only three client sessions at that setting — internal
sessions take slots too.)

The ageing row reframes the 30-minute reap. It is not a safety margin, it is a
**silent double-apply cliff, in mongod as much as here**: with the timeout cut
to a minute, the record went between 60 s and 90 s and the retry after it simply
ran a second time. So refusing at the cap is a *stronger* promise than mongod
makes, not a weaker one, and that is what settles the argument against
evicting — the only thing worse than a refusal the client can see is a
duplicate it cannot.

The concurrency row removes a question rather than answering one. There is no
error code for a collision on a busy session because mongod does not treat it
as a collision: the second command blocked and came back 13 ms later with
`retriedStmtIds` covering all 60000 statements. So the table blocks too, and the
descent is session → collection → log.

One consequence for §4's shape-2 persistence, worth stating before it is built:
a table that refuses rather than evicts must be able to *say so before the write
runs*. That is why `reserve` exists and `record` is infallible — a statement
that executes and then cannot be remembered is exactly the double-apply the
whole feature is against, and out-of-memory would deliver it at the worst
possible moment.

## 9. Not covered

The cluster clock (`$clusterTime`, `operationTime`), which the advertisement
also obliges and which has its own review to come; `bulkWrite`, which accepts a
`txnNumber` on mongod and which this server does not implement at all;
`retryable-reads`, whose 45 files are all failpoint-gated and which needs no
server state; and the transactions themselves, which M4's review §7 already
sketched and whose lock-model question is still open.
