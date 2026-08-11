# M4 design review — sessions and transactions

Written before any code, like the M2, `arrayFilters` and index-types reviews,
and for the same reason: each time the measurement disagreed with the plan
before the implementation did. This one disagrees with it harder than the
others, and about the milestone's shape rather than its details.

Everything below was measured on 2026-08-11 against three servers running side
by side:

| | |
|---|---|
| standalone mongod 8.3.7 | `:27099` |
| single-node replica set `rs0`, mongod 8.3.7 | `:27098` |
| this server at `35c1e65` | `:27020` |

The replica set is here because the standalone turned out not to be able to
answer the questions this milestone asks.

---

## 1. The gate names suites that cannot run

PLAN §3 gives M4 the gate "sessions + transactions spec suites green". Two
measurements, in the order they matter:

**They are not fetched.** `tests/spec/fetch.sh` sparse-checks out
`source/crud/tests/` and `source/unified-test-format/`. There is no
`source/transactions/`, no `source/sessions/`. This is the same finding M3
made about index types, and the third milestone in a row to make it.

**Fetching them would not help.** Of the 54 transaction files upstream — 44 in
`transactions/tests/unified/`, 10 in `transactions-convenient-api/` — **not
one** can run on a standalone topology:

```
transactions/tests/unified          44 files, 0 declaring topology "single"
transactions-convenient-api         10 files, 0 declaring topology "single"
sessions/tests                       7 files, 1 declaring topology "single"
```

Every one of the 44 carries the same `runOnRequirements`:

```json
[{"minServerVersion": "4.0", "topologies": ["replicaset"]},
 {"minServerVersion": "4.1.8", "topologies": ["sharded", "load-balanced"]}]
```

and `run.js:479` answers topology questions with a hardcoded `single`. So
adding the suites today buys 54 files of SKIP — a green that is green because
nothing ran.

The one sessions file that names `single` is
`snapshot-sessions-not-supported-server-error.json`, which asserts that a
standalone *refuses* snapshot reads. It requires `minServerVersion: 5.0`; this
server reports 4.4 (`maxWireVersion: 9`), so it skips as well. That file is the
whole of what the upstream corpus has to say to a server in our position, and
we cannot currently run it either.

## 2. A standalone mongod does not have transactions

This is the fact the milestone is built on and it was worth measuring rather
than recalling. On the standalone, with the driver's retryable-writes gate
disabled so the command actually reaches the server:

| sent | standalone mongod |
|---|---|
| `insert` with `txnNumber` | IllegalOperation (20) "Transaction numbers are only allowed on a replica set member or mongos" |
| `findAndModify` with `txnNumber` | the same |
| `delete` with `txnNumber` | the same |
| `commitTransaction` | the same |
| `abortTransaction` | the same |

With retryable writes left at their default, the driver does not even send it:
`insertOne` inside a session with a transaction open fails client-side with
"This MongoDB deployment does not support retryable writes." A standalone is a
deployment where `withTransaction` is not reachable at all.

So "parity with mongod" and "transactions" are two different projects, and
M4's row as written silently contains both:

- **Parity for what we are.** A standalone answers a fixed set of refusals.
  We answer most of them already and lie in four places (§3).
- **Transactions.** Reachable only by advertising a replica set, which is a
  topology change with the blast radius §4 measures.

## 3. What we already match, and the four places we lie

M1 did the `txnNumber` work well: our answer is identical to mongod's — code,
codeName and message — on `insert`, `findAndModify` and `delete` alike.
Measured against both servers in one run, not compared from memory.

The divergences:

| | mongod (standalone) | ours |
|---|---|---|
| `commitTransaction`, `abortTransaction` | IllegalOperation (20) | **CommandNotFound (59)** |
| `startSession` | `{id: {id: UUID}, timeoutMinutes: 30, ok: 1}` | **CommandNotFound (59)** |
| `refreshSessions` | `{ok: 1}` | **CommandNotFound (59)** |
| `readConcern` | validated (below) | **accepted, ignored** |
| `writeConcern` | validated (below) | **accepted, ignored** |

The last two are the M2 class of lie, and the worse of the two is
`readConcern`. Measured on the standalone:

| level | `find` / `aggregate` / `distinct` | `count` |
|---|---|---|
| `local`, `majority`, `available` | ok | ok |
| `linearizable` | NotAReplicaSet (123) | NotAReplicaSet (123) |
| `snapshot` | NotAReplicaSet (123) | **InvalidOptions (72)** |
| `bogus` | BadValue (2) "Enumeration value 'bogus' for field 'readConcern.level' is not a valid value." | |

`count` differing on `snapshot` alone is not a typo, and the reason is not the
one it looks like. It is not the replica-set check firing in a different order:
mongod keeps a per-command table of which read concerns each command supports
at all, and answers from it first — *"Command count does not support
{ readConcern: { level: "snapshot", provenance: "clientSupplied" } } :: caused
by :: read concern snapshot not supported"*. The messages are not uniform
either: `linearizable` says "to use read concern" where `snapshot` says "to use
readConcern: snapshot". Four codes and three distinct messages across one
option, none of them derivable from the other. The kind of thing recording
finds and reasoning does not.

`writeConcern`, same server:

| sent | answer |
|---|---|
| `{w: 0}`, `{w: 1}`, `{w: "majority"}`, `{j: true}`, `{wtimeout: 100}` | ok |
| `{w: 2}` | BadValue (2) "cannot use 'w' > 1 when a host is not replicated" |
| `{w: "nope"}` | BadValue (2) "cannot use non-majority 'w' mode ..." |
| `{j: "yes"}` | TypeMismatch (14) |
| `{w: -1}` | FailedToParse (9) "w has to be a non-negative number and not greater than 50" |

We answer `ok` to all ten. A client asking for `readConcern: snapshot` is told
it got one; a client asking for `w: 2` is told two nodes acknowledged. There
is one node. Neither is a transaction feature, both are in this row, and both
are cheap.

## 4. What advertising a replica set costs, measured

The tempting move is to put `setName` in `hello` and inherit transactions.
Traced on the replica set, command by command, here is what the driver does
the moment a server claims to be one — **before any transaction is opened**:

```
-> insert: insert=c documents=[1] ordered=true lsid txnNumber=1 $clusterTime={...}
<- insert: ok reply carries [$clusterTime, operationTime]
```

**A plain `insertOne` now carries `txnNumber`.** The advertisement turns on
retryable writes, because `retryWrites` defaults to true and only the topology
was holding it back. And `reject_bad_session_fields` (`commands.zig:705`)
refuses `txnNumber` with IllegalOperation 20 — correctly, today.

So the first consequence of advertising a replica set is that **every write to
this server fails**. Not a subtle regression; the whole write surface, on the
handshake alone. Retryable writes must land *before* the advertisement, not
after, and they are their own milestone-sized item: a per-session record of
`(lsid, txnNumber) → result`, persisted, so a driver's retry after a network
blip returns the first answer instead of inserting twice. 35 upstream files
test exactly that.

The rest of what the advertisement obliges, all visible in the same trace:

- **`$clusterTime` in, `$clusterTime` + `operationTime` out, on every command.**
  A cluster clock, gossiped and advanced. PLAN §6 already records that a
  standalone correctly sends neither and that causal consistency stays off
  because of it; the advertisement turns that reasoning around.
- **`hello` grows** `setName`, `setVersion`, `hosts`, `me`, `primary`,
  `lastWrite` with an opTime and a majority opTime.
- **Change streams become expected** (M5), because a replica set has an oplog.

The transaction wire surface itself is the small part, and is exactly what M1
already parses and refuses:

```
-> insert  ... txnNumber=2 autocommit=false startTransaction=true
-> insert  ... txnNumber=2 autocommit=false
-> find    ... txnNumber=2 autocommit=false
-> commitTransaction=1 ... txnNumber=2 autocommit=false
```

`commitTransaction` and `abortTransaction` must be run against `admin`;
against another database the standalone answers Unauthorized (13).

## 5. What a transaction owes, measured

Against the replica set, so the target is a fact rather than a memory:

| | measured |
|---|---|
| a read inside a txn, after an outside write commits | **does not see it** — snapshot held across both reads |
| a write inside a txn, read inside | visible |
| the same write, read outside | invisible until commit |
| after `abortTransaction` | rolled back |
| two txns writing one document | second write → **WriteConflict (112)**, label `TransientTransactionError` |
| the loser's commit | **NoSuchTransaction (251)**, label `TransientTransactionError`, "has been aborted" |
| a *plain* write against a document a txn holds | **blocks**, then MaxTimeMSExpired (50) — it waits for the lock rather than conflicting |
| `commitTransaction` twice | ok, idempotent |
| `createIndexes` in a txn | OperationNotSupportedInTransaction (263) |
| `drop` in a txn | 263 |
| `listCollections` in a txn | 263 |
| `count` in a txn | 263 |
| creating a collection implicitly by inserting | **allowed** |
| `transactionLifetimeLimitSeconds` | 60 |
| `maxTransactionLockRequestTimeoutMillis` | 5 |

Two of these are load-bearing for the design and neither is obvious. A
transaction takes **document-level** locks and an ordinary write *waits* on
them — so a transaction does not stop the collection, it stops the rows. And
conflicts are reported with an error *label*, which the reply builder has no
notion of today.

## 6. What this engine has, and what it does not

**The COW is for the checkpoint, not for readers.** `Index.page_mut`
(`index.zig:1465`) goes through `pager.page_mut_cow`, which copies the page and
**rewrites the node's page id in `node_pages`**. There is one live version of
the tree; the copy exists so the last published image stays intact for crash
recovery. A concurrent reader walking `node_pages` sees the new page. Readers
are kept out by the collection lock, not by versioning — there is no MVCC here
to build snapshot isolation on.

There is a real snapshot in the engine, and it is the wrong granularity: the
published image of the previous generation is held read-only (`protect_stable`)
and its pages are not reused for two generations. A reader that captured
`root`, `depth` and `node_pages` at publish time would have a genuinely
immutable tree. But publishes happen at the checkpoint threshold — 32 MB of
writes apart — so such a snapshot is arbitrarily stale and, fatally, cannot
contain the transaction's own writes. Read-your-own-writes (§5) rules it out on
its own.

**Durability is per command, and it precedes visibility.** `db.zig:5`: "All
mutations are logged and synced before they become visible", and the write path
is explicit about the order — reserve, `log_append` + fsync, then publish in
memory (`db.zig:1510`). A transaction cannot use that path per operation: an
aborted transaction would leave logged, replayable writes behind. Either the
writes buffer until commit and the log append moves to commit time, or the log
grows an undo/abort record. That is the central choice and it is a log-format
question, not a command-layer one.

**One collection lock at a time is an invariant, in writing.** `db.zig:199`:
locks are "never held while taking the catalog lock, and never more than one
collection lock at a time". A multi-document transaction across two
collections needs both, which is precisely the deadlock this invariant was
written to prevent. Locking is per command today (`commands.zig:188-242`);
holding a collection exclusive across commands hands one client the power to
stop every writer for as long as it likes — mongod's answer to that is a 60 s
lifetime limit and a 5 ms lock-request timeout, both of which we would be
inheriting as requirements, not as options.

## 7. What this milestone should be

M2 split in two when the measurement said the row was two things (amendment
A6). This one is the same shape, and the measurement is sharper: the two halves
have **different gates**, and the second half's gate is unreachable until the
first half's work is done anyway.

### M4 — an honest standalone

Everything in §3. No topology change, no transactions, no engine work.

1. `commitTransaction` / `abortTransaction` answer IllegalOperation (20) with
   mongod's message, instead of CommandNotFound. They join the command table
   as refusals, which is what the standalone's are.
2. `startSession` and `refreshSessions` implemented — a generated UUID and
   `timeoutMinutes: 30`, and `{ok: 1}`. PLAN §6 names both as M4 candidates and
   argues CommandNotFound is honest because no driver calls them. It is honest
   about *us* and wrong about *mongod*: both are real commands that answer ok
   on a standalone, and neither needs a session registry to do it.
3. `readConcern` validated: the level enumeration, `snapshot` and
   `linearizable` → NotAReplicaSet (123), and `count`'s InvalidOptions (72).
4. `writeConcern` validated: the five refusals in §3's table.
5. A recorded corpus, `tests/spec/concerns/` — same discipline as the last
   three, inputs authored, expectations measured from the standalone.

Gate: that corpus, plus the pinned scorecard not moving. Note in advance that
it *may* move: 39 crud files mention `writeConcern` and 8 mention
`readConcern`, and today all of them are accepted unconditionally. Any movement
is a case that was passing because we ignored something.

### M4.5 — the replica-set advertisement, and transactions

Only reachable in this order, and the order is forced:

1. **Retryable writes** — a persisted `(lsid, txnNumber) → result` map, because
   the advertisement turns them on for every write (§4).
2. **The cluster clock** — `$clusterTime` and `operationTime`.
3. **The advertisement** — `setName` and the rest of `hello`.
4. **Transactions** — buffered writes, a commit-time log append, error labels,
   the 263 refusal list, a lifetime limit.
5. **The suites** — `source/transactions/`, `source/sessions/`, and a
   `--topology` option for `run.js` so `runOnRequirements` stops answering
   `single`. 24 of the 44 transaction files (104 cases) need no failpoint and
   are the reachable target; the other 20, and 6 of the 10 convenient-api
   files, need `configureFailPoint`, which this server does not have.

**The isolation this can offer, and it is not the one mongod offers.** With no
MVCC (§6), snapshot isolation would have to be built. But a single-node
embedded engine has a cheaper option that is *stronger*: serialise write
transactions behind one engine-wide transaction mutex, buffer their writes, and
apply them under the collection locks at commit. Concurrent conflicting writers
then cannot exist, so WriteConflict never fires and the
`TransientTransactionError` retry loop never runs — the retry loop is still
implemented, and simply never needed. Reads inside the transaction go through
the buffer as an overlay. What this does *not* give is a stable read snapshot
against concurrent non-transactional writers: a transaction's second read can
see a row an outside write changed, where mongod's would not. That is a real
divergence from §5's first row and it should be recorded as one rather than
papered over — `isolation.json` is one of the 24 reachable files and is
presumably where it shows.

Whether that trade is right is the question M4.5 opens with, and it should open
with numbers: how much of those 104 cases the serialised design actually
passes. It is a smaller question than it looks, because a client that opened a
transaction against an embedded single-writer database has already accepted a
serialised database.

## Outcome

**M4's half landed; M4.5 has not started.** `tests/spec/concerns/` was recorded
red at 18/39 and driven to 57/57, and the whole measured matrix — 16 commands ×
5 read-concern levels, 9 read-concern shapes, 26 write-concern shapes, the
fractional-`w` rows — diffs byte-identically against a live standalone mongod
8.3.7, messages included.

Four things this review got wrong, kept because the point of writing it before
the code was to find out which parts would not survive contact:

1. **The per-command support table is the rule, not `count`'s exception.** §3
   and §7 both wrote InvalidOptions (72) as the code *`count`* gives
   `snapshot`. Measured across every command in the table, it is what *every
   command that is not one of the five reads* gives every level that is not
   `local` — including plain `majority` on an `insert`. The review saw one cell
   and described it as an oddity.
2. **"The five refusals in §3's table" was not the write-concern grammar.** A
   tagged write concern (`{w: {dc: 2}}`) is accepted on a node with no tags,
   an empty tag set is FailedToParse, `wtimeout` is never type-checked at all,
   and a fractional `w` is **truncated toward zero before anything is judged**
   — `{w: 1.9}` is one acknowledgement and passes, `{w: 2.0}` does not.
3. **The scorecard did not move.** §7 said to expect it might, on the grounds
   that 39 crud files name a `writeConcern` and 8 name a `readConcern`. It did
   not move by a case or a byte, and the reason is worth more than the
   prediction was: every concern the pinned corpus sends is one a standalone
   honours, so those files were passing for the right answer by the wrong
   route.
4. **The two transaction commands are not flat refusals.** §4 and §7 had them
   answering IllegalOperation and nothing else. Measured, they judge concern
   *shapes* and skip concern *verdicts*: a bogus level is BadValue, an
   unhonourable one is IllegalOperation. That distinction is what
   `Command.refuses_regardless` exists for.

What held up: the topology finding (54 files, zero runnable on `single`) and
everything built on it; the forced ordering of M4.5, retryable writes first;
and the uniformity of the commit/abort refusal, which is total across
database, fields and even the command value's type.

Two things measured on the way that this review had no reason to look for:

- **`txnNumber` must be an int64**, where this server also accepted an int32.
  M1 checked that field with a long and never with anything else; the corpus
  caught it by accident, because plain JSON has no syntax for a long and a
  source that meant one wrote an int.
- **`find` with no `filter` answers BadValue (2)** where mongod defaults it to
  `{}`, and `filter: null` answers BadValue where mongod answers TypeMismatch
  (14). Belongs to `find`, not to this row; PLAN §6.

§6's reading of the engine — that the COW is for the checkpoint and not for
readers, so there is no MVCC to build snapshot isolation on — was not exercised
by this half at all. It stands as the open question M4.5 opens with.

## 8. Not covered

Causal consistency (`afterClusterTime`, `atClusterTime`) beyond noting the
clock it needs; sharded-transaction concerns (`recoveryToken`,
`useMultipleMongoses`), which no single-node deployment sees; and
`configureFailPoint`, which 26 of the 54 transaction files want and which is a
test-harness surface rather than a database one — it would arrive with the
suites, if it arrives.
