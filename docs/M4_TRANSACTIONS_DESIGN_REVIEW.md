# M4 design review: sessions and transactions

Written before any code, like the M2, `arrayFilters` and index-types reviews,
and for the same reason: each time, the measurement contradicted the plan before
the implementation did. This time the measurement contradicts the plan more
strongly, and about the milestone's structure, not its details.

Everything below was measured on 2026-08-11 against three servers running side
by side:

| | |
|---|---|
| standalone mongod 8.3.7 | `:27099` |
| single-node replica set `rs0`, mongod 8.3.7 | `:27098` |
| this server at `d6404f6` | `:27020` |

The replica set is included because the standalone cannot answer the questions
this milestone asks.

---

## 1. The gate names suites that cannot run

PLAN §3 gives M4 the gate "sessions + transactions spec suites green". Two
measurements, in order of importance:

**The suites are not fetched.** `tests/spec/fetch.sh` sparse-checks out
`source/crud/tests/` and `source/unified-test-format/`. There is no
`source/transactions/` and no `source/sessions/`. M3 found the same about index
types; this is the third milestone in a row with this finding.

**Fetching them would not help.** Of the 54 transaction files upstream (44 in
`transactions/tests/unified/`, 10 in `transactions-convenient-api/`), **none**
can run on a standalone topology:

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

and `run.js:479` answers topology questions with a hardcoded `single`. Adding
the suites today would produce 54 files of SKIP: green only because nothing ran.

The one sessions file that names `single` is
`snapshot-sessions-not-supported-server-error.json`. It asserts that a
standalone *refuses* snapshot reads. It requires `minServerVersion: 5.0`, and
this server reports 4.4 (`maxWireVersion: 9`), so it skips as well. That file is
all the upstream corpus has to say to a server in this position, and it cannot
run here either.

## 2. A standalone mongod does not have transactions

The milestone depends on this fact, so it was measured. On the standalone, with
the driver's retryable-writes gate disabled so the command reaches the server:

| sent | standalone mongod |
|---|---|
| `insert` with `txnNumber` | IllegalOperation (20) "Transaction numbers are only allowed on a replica set member or mongos" |
| `findAndModify` with `txnNumber` | the same |
| `delete` with `txnNumber` | the same |
| `commitTransaction` | the same |
| `abortTransaction` | the same |

With retryable writes left at their default, the driver does not send it at
all: `insertOne` inside a session with a transaction open fails client-side with
"This MongoDB deployment does not support retryable writes." On a standalone,
`withTransaction` cannot be reached.

So "parity with mongod" and "transactions" are two different projects, and M4's
row as written contains both without saying so:

- **Parity for a standalone.** A standalone answers a fixed set of refusals.
  This server already gives most of them, and gives a wrong answer in four
  places (§3).
- **Transactions.** Reachable only by advertising a replica set. That is a
  topology change with the impact §4 measures.

## 3. What already matches, and the four wrong answers

M1 got the `txnNumber` work right: this server's answer is identical to mongod's
(code, codeName and message) on `insert`, `findAndModify` and `delete`. This was
measured against both servers in one run, not compared from memory.

The divergences:

| | mongod (standalone) | ours |
|---|---|---|
| `commitTransaction`, `abortTransaction` | IllegalOperation (20) | **CommandNotFound (59)** |
| `startSession` | `{id: {id: UUID}, timeoutMinutes: 30, ok: 1}` | **CommandNotFound (59)** |
| `refreshSessions` | `{ok: 1}` | **CommandNotFound (59)** |
| `readConcern` | validated (below) | **accepted, ignored** |
| `writeConcern` | validated (below) | **accepted, ignored** |

The last two are the same class of wrong answer as M2's, and `readConcern` is
the worse one. Measured on the standalone:

| level | `find` / `aggregate` / `distinct` | `count` |
|---|---|---|
| `local`, `majority`, `available` | ok | ok |
| `linearizable` | NotAReplicaSet (123) | NotAReplicaSet (123) |
| `snapshot` | NotAReplicaSet (123) | **InvalidOptions (72)** |
| `bogus` | BadValue (2) "Enumeration value 'bogus' for field 'readConcern.level' is not a valid value." | |

`count` differing on `snapshot` alone is not a typo, and the reason is not the
obvious one. It is not the replica-set check firing in a different order. mongod
keeps a per-command table of which read concerns each command supports, and
answers from it first: *"Command count does not support { readConcern: { level:
"snapshot", provenance: "clientSupplied" } } :: caused by :: read concern
snapshot not supported"*. The messages are not uniform either: `linearizable`
says "to use read concern" where `snapshot` says "to use readConcern: snapshot".
One option produces four codes and three distinct messages, and none can be
derived from another. Only recording finds this kind of detail.

`writeConcern`, same server:

| sent | answer |
|---|---|
| `{w: 0}`, `{w: 1}`, `{w: "majority"}`, `{j: true}`, `{wtimeout: 100}` | ok |
| `{w: 2}` | BadValue (2) "cannot use 'w' > 1 when a host is not replicated" |
| `{w: "nope"}` | BadValue (2) "cannot use non-majority 'w' mode ..." |
| `{j: "yes"}` | TypeMismatch (14) |
| `{w: -1}` | FailedToParse (9) "w has to be a non-negative number and not greater than 50" |

This server answers `ok` to all ten. A client asking for `readConcern: snapshot`
is told it got one. A client asking for `w: 2` is told two nodes acknowledged,
but there is one node. Neither is a transaction feature, both belong to this
row, and both are cheap.

## 4. What advertising a replica set costs (measured)

The obvious shortcut is to put `setName` in `hello` and get transactions. Traced
on the replica set, command by command, this is what the driver does as soon as
a server claims to be one, **before any transaction is opened**:

```
-> insert: insert=c documents=[1] ordered=true lsid txnNumber=1 $clusterTime={...}
<- insert: ok reply carries [$clusterTime, operationTime]
```

**A plain `insertOne` now carries `txnNumber`.** The advertisement turns on
retryable writes, because `retryWrites` defaults to true and only the topology
was preventing it. `reject_bad_session_fields` (`commands.zig:705`) currently
refuses `txnNumber` with IllegalOperation 20, which is correct today.

So the first consequence of advertising a replica set is that **every write to
this server fails**: the whole write surface, from the handshake alone.
Retryable writes must land *before* the advertisement. They are a
milestone-sized item of their own: a persisted per-session record of `(lsid,
txnNumber) → result`, so that a driver's retry after a network failure returns
the first answer instead of inserting twice. 35 upstream files test exactly
that.

The advertisement also requires the following, all visible in the same trace:

- **`$clusterTime` in, `$clusterTime` + `operationTime` out, on every command.**
  This is a cluster clock, gossiped and advanced. PLAN §6 already records that a
  standalone correctly sends neither, and that causal consistency stays off for
  that reason. The advertisement reverses that reasoning.
- **`hello` gains** `setName`, `setVersion`, `hosts`, `me`, `primary`,
  `lastWrite` with an opTime and a majority opTime.
- **Change streams become expected** (M5), because a replica set has an oplog.

The transaction wire surface itself is the small part, and M1 already parses
and refuses all of it:

```
-> insert  ... txnNumber=2 autocommit=false startTransaction=true
-> insert  ... txnNumber=2 autocommit=false
-> find    ... txnNumber=2 autocommit=false
-> commitTransaction=1 ... txnNumber=2 autocommit=false
```

`commitTransaction` and `abortTransaction` must be run against `admin`; against
another database the standalone answers Unauthorized (13).

## 5. What a transaction must provide (measured)

Measured against the replica set:

| | measured |
|---|---|
| a read inside a txn, after an outside write commits | **does not see it**; the snapshot holds across both reads |
| a write inside a txn, read inside | visible |
| the same write, read outside | invisible until commit |
| after `abortTransaction` | rolled back |
| two txns writing one document | second write → **WriteConflict (112)**, label `TransientTransactionError` |
| the loser's commit | **NoSuchTransaction (251)**, label `TransientTransactionError`, "has been aborted" |
| a *plain* write against a document a txn holds | **blocks**, then MaxTimeMSExpired (50); it waits for the lock instead of raising a conflict |
| `commitTransaction` twice | ok, idempotent |
| `createIndexes` in a txn | OperationNotSupportedInTransaction (263) |
| `drop` in a txn | 263 |
| `listCollections` in a txn | 263 |
| `count` in a txn | 263 |
| creating a collection implicitly by inserting | **allowed** |
| `transactionLifetimeLimitSeconds` | 60 |
| `maxTransactionLockRequestTimeoutMillis` | 5 |

Two of these shape the design, and neither is obvious:

- A transaction takes **document-level** locks, and an ordinary write *waits*
  on them. A transaction does not stop the collection; it stops the documents
  it holds.
- Conflicts are reported with an error *label*. The reply builder has no
  concept of labels today.

## 6. What this engine has, and what it does not

**The COW is for the checkpoint, not for readers.** `Index.page_mut`
(`index.zig:1465`) goes through `pager.page_mut_cow`, which copies the page and
**rewrites the node's page id in `node_pages`**. There is one live version of
the tree. The copy exists so the last published image stays intact for crash
recovery. A concurrent reader walking `node_pages` sees the new page. Readers
are kept out by the collection lock, not by versioning. There is no MVCC here to
build snapshot isolation on.

The engine does have a real snapshot, at the wrong granularity. The published
image of the previous generation is held read-only (`protect_stable`), and its
pages are not reused for two generations. A reader that captured `root`,
`depth` and `node_pages` at publish time would have an immutable tree. But
publishes happen at the checkpoint threshold, 32 MB of writes apart. Such a
snapshot can be arbitrarily stale, and it cannot contain the transaction's own
writes. Read-your-own-writes (§5) rules it out by itself.

**Durability is per command, and it comes before visibility.** `db.zig:5`: "All
mutations are logged and synced before they become visible". The write path is
explicit about the order: reserve, `log_append` + fsync, then publish in memory
(`db.zig:1510`). A transaction cannot use that path per operation, because an
aborted transaction would leave logged, replayable writes behind. Either the
writes are buffered until commit and the log append moves to commit time, or
the log gains an undo/abort record. That is the central choice, and it is a
log-format question, not a command-layer one.

**"One collection lock at a time" is a documented invariant.** `db.zig:199`:
locks are "never held while taking the catalog lock, and never more than one
collection lock at a time". A multi-document transaction across two collections
needs both, which is the deadlock this invariant was written to prevent. Locking
is per command today (`commands.zig:188-242`). Holding a collection lock
exclusively across commands would let one client stop every writer for as long
as it likes. mongod limits this with a 60 s lifetime limit and a 5 ms
lock-request timeout. This server would have to adopt both as requirements, not
options.

## 7. What this milestone should be

M2 was split in two when measurement showed the row was two things (amendment
A6). This one has the same structure, and the evidence is stronger: the two
halves have **different gates**, and the second half's gate cannot be reached
until the first half's work is done.

### M4: the standalone server

Everything in §3. No topology change, no transactions, no engine work.

1. `commitTransaction` / `abortTransaction` answer IllegalOperation (20) with
   mongod's message, instead of CommandNotFound. They join the command table as
   refusals, as they are on the standalone.
2. `startSession` and `refreshSessions` implemented: a generated UUID and
   `timeoutMinutes: 30`, and `{ok: 1}`. PLAN §6 names both as M4 candidates and
   argues that CommandNotFound is acceptable because no driver calls them. That
   is accurate about this server but wrong about mongod: both are real commands
   that answer ok on a standalone, and neither needs a session registry.
3. `readConcern` validated: the level enumeration, `snapshot` and
   `linearizable` → NotAReplicaSet (123), and `count`'s InvalidOptions (72).
4. `writeConcern` validated: the five refusals in §3's table.
5. A recorded corpus, `tests/spec/concerns/`, with the same method as the last
   three: inputs authored, expectations measured from the standalone.

Gate: that corpus, plus no change in the pinned scorecard. It *may* change: 39
crud files mention `writeConcern` and 8 mention `readConcern`, and today all of
them are accepted unconditionally. Any change would be a case that passed only
because this server ignored something.

### M4.5: the replica-set advertisement, and transactions

The steps can only be done in this order:

1. **Retryable writes**: a persisted `(lsid, txnNumber) → result` map, because
   the advertisement turns them on for every write (§4).
2. **The cluster clock**: `$clusterTime` and `operationTime`.
3. **The advertisement**: `setName` and the rest of `hello`.
4. **Transactions**: buffered writes, a commit-time log append, error labels,
   the 263 refusal list, a lifetime limit.
5. **The suites**: `source/transactions/`, `source/sessions/`, and a
   `--topology` option for `run.js` so `runOnRequirements` stops answering
   `single`. 24 of the 44 transaction files (104 cases) need no failpoint and
   are the reachable target. The other 20, and 6 of the 10 convenient-api
   files, need `configureFailPoint`, which this server does not have.

**The isolation this design can offer differs from mongod's.** With no MVCC
(§6), snapshot isolation would have to be built. A single-node engine
has a cheaper option that is *stronger*: serialise write transactions behind
one engine-wide transaction mutex, buffer their writes, and apply them under the
collection locks at commit. Concurrent conflicting writers then cannot exist, so
WriteConflict never fires and the `TransientTransactionError` retry loop never
runs. The retry loop is still implemented; it is just never needed. Reads inside
the transaction go through the buffer as an overlay.

What this does *not* give is a stable read snapshot against concurrent
non-transactional writers. A transaction's second read can see a document that
an outside write changed, where mongod's would not. That is a real divergence
from §5's first row and must be recorded as one. `isolation.json` is one of the
24 reachable files and is probably where it shows.

M4.5 starts with the question of whether that trade is right, and it should
start with numbers: how many of those 104 cases the serialised design passes.
The question is smaller than it looks. A client that opens a transaction against
a single-writer database has already accepted a serialised database.

## Outcome

**M4's half landed; M4.5 has not started.** `tests/spec/concerns/` was recorded
red at 18/39 and brought to 57/57. The whole measured matrix (16 commands × 5
read-concern levels, 9 read-concern shapes, 26 write-concern shapes, the
fractional-`w` rows) diffs byte-identically against a live standalone mongod
8.3.7, messages included.

This review got four things wrong. They are kept here, because the purpose of
writing the review before the code was to find out which parts would not hold:

1. **The per-command support table is the rule, not an exception for `count`.**
   §3 and §7 both described InvalidOptions (72) as the code *`count`* gives
   `snapshot`. Measured across every command in the table, it is what *every
   command that is not one of the five reads* gives every level other than
   `local`, including plain `majority` on an `insert`. The review saw one cell
   and described it as an oddity.
2. **"The five refusals in §3's table" was not the full write-concern grammar.**
   A tagged write concern (`{w: {dc: 2}}`) is accepted on a node with no tags.
   An empty tag set is FailedToParse. `wtimeout` is never type-checked. A
   fractional `w` is **truncated toward zero before anything is checked**:
   `{w: 1.9}` is one acknowledgement and passes, `{w: 2.0}` does not.
3. **The scorecard did not change.** §7 said it might, because 39 crud files
   name a `writeConcern` and 8 name a `readConcern`. It did not change by a
   case or a byte. The reason: every concern the pinned corpus sends is one a
   standalone honours, so those files were getting the right answer by the
   wrong route.
4. **The two transaction commands are not flat refusals.** §4 and §7 had them
   answering IllegalOperation and nothing else. Measured, they validate concern
   *shapes* and skip concern *verdicts*: a bogus level is BadValue, an
   unhonourable one is IllegalOperation. `Command.refuses_regardless` exists for
   this distinction.

What held up:

- the topology finding (54 files, none runnable on `single`) and everything
  built on it;
- the required ordering of M4.5, retryable writes first;
- the uniformity of the commit/abort refusal, which holds across database,
  fields and even the command value's type.

Two things measured along the way that this review did not anticipate:

- **`txnNumber` must be an int64**, but this server also accepted an int32. M1
  checked that field only with a long. The corpus caught it by accident: plain
  JSON has no syntax for a long, and a source that meant one wrote an int.
- **`find` with no `filter` answers BadValue (2)** where mongod defaults it to
  `{}`, and `filter: null` answers BadValue where mongod answers TypeMismatch
  (14). This belongs to `find`, not to this row; PLAN §6.

§6's reading of the engine (the COW is for the checkpoint, not for readers, so
there is no MVCC to build snapshot isolation on) was not exercised by this half.
It remains the open question M4.5 starts with.

## 8. Not covered

- Causal consistency (`afterClusterTime`, `atClusterTime`), beyond noting the
  clock it needs.
- Sharded-transaction concerns (`recoveryToken`, `useMultipleMongoses`), which
  no single-node deployment sees.
- `configureFailPoint`, which 26 of the 54 transaction files need. It is a
  test-harness surface, not a database one, and would arrive with the suites if
  at all.
