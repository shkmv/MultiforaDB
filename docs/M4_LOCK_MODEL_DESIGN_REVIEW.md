# M4 design review: the lock model

`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md` §7 left this question open, and three
milestones have postponed it since. This review settles it.

Unlike the five reviews before it, most of what this one measures is **in this
repository**, not on a socket: the question is what this engine can be made to
guarantee. The mongod half was measured on 2026-08-11 against a single-node
`rs0`, 8.3.7, through the driver, because transactions are one of the few things
the driver expresses better than a raw socket.

---

## 1. The invariant is only a comment

`db.zig:201`:

> Guards this collection's docs/slab/indexes. Writers take it exclusive, readers
> shared; never held while taking the catalog lock, and never more than one
> collection lock at a time.

**Nothing enforces the second half.** `lock_one` takes the lock and returns;
there is no held-lock count, no assertion, no ordering. The rule has held
because every path was written to respect it, and three paths took extra steps
to do so:

- `aggregate`'s `$out`/`$merge` (`commands.zig:34`) computes under the source's
  lock and leaves the write in `Context.pending_write`. The epilogue applies it
  once every lock is released.
- `drop` gave up its collection lock entirely, because it frees the object the
  lock lives in.
- `compact` and `checkpoint` walk collections taking and releasing one lock at
  a time. `note_compact` exists so that a rebuild runs *after* the caller's lock
  is dropped; `db.zig:2051` says a rebuild inline "would deadlock against the
  caller's".

So this engine has no lock ordering because there has never been a second lock
to order against. A transaction spanning two collections needs both held at
commit. `dbs` is a hash map with an unstable iteration order, so "take them in
map order" is not an order. **The design must supply one.** The cheapest correct
one is the pair `(db name, collection name)` compared lexically. It is stable
and total, and it is already every collection's identity.

## 2. What a transaction guarantees (measured)

| | measured |
|---|---|
| a read inside the transaction | sees the transaction's own uncommitted writes (`v: 9`) |
| the same read outside it | sees the old value (`v: 0`), and the new collection is empty |
| commit | both collections become visible together |
| a read inside, after an outside commit changed the document | **still sees the snapshot** (`9`, not the outside's `77`) |
| a write over a document committed since the snapshot | **WriteConflict** |

These four properties have different costs in this engine. From cheapest to most
expensive:

1. **Invisibility until commit**: free, and the mechanism exists already.
   `pending_write` means "compute now, apply when the locks are released".
2. **All-or-nothing across collections**: needs the lock ordering of §1 and
   nothing else, provided the writes are buffered.
3. **Conflict detection**: follows from whichever concurrency scheme is chosen,
   and maps to a code mongod already sends.
4. **A read snapshot**: the expensive one. See §4.

## 2b. The state machine (measured)

Added before starting the implementation, because this server will have to send
every code below and none of them was documented.

| | answer |
|---|---|
| `autocommit: false` with no transaction open | **NoSuchTransaction (251)** |
| `startTransaction: true` | opens it |
| a following op carrying `autocommit` and no `startTransaction` | joins it |
| `startTransaction: true` again on the same `txnNumber` | **ConflictingOperationInProgress (117)** |
| `commitTransaction` | ok |
| `commitTransaction` **again** | **ok, idempotent** |
| any op after the commit | **TransactionCommitted (256)** |
| `abortTransaction` after the commit | TransactionCommitted (256) |
| `commitTransaction` with no transaction ever started | NoSuchTransaction (251) |
| `abortTransaction` | ok, and the write is gone |
| a *newer* `txnNumber` while one is open | opens the new one, abandons the old |
| committing the abandoned one | **TransactionTooOld (225)** |
| `startTransaction` without `autocommit` | InvalidOptions (72), already sent |
| a DDL (`create`) inside a transaction | **accepted** |

Two rows need comment:

- **Commit is idempotent.** Committing twice answers `ok` both times. This makes
  a retried `commitTransaction` safe, on the same reasoning M4.5's retryable
  writes use. The transaction row reuses that machinery instead of needing its
  own.
- **A newer transaction number silently abandons the open one.** The session
  holds at most one transaction, and the abandonment is not an error until the
  old number is used again. `session.zig` already implements this
  one-live-number shape for retryable writes. This supports §6: the transaction
  state hangs off that table, not a second registry.

The DDL row is a likely divergence. mongod accepts `create` inside a
transaction, and this engine's DDL takes the catalog lock *exclusively*. That is
the one lock the buffering design cannot defer.

## 3. What this engine does not have

**No undo.** A write is applied to the slab and to every index as it happens,
and the log records it. There is no rollback and no place to put one:
`abortTransaction` would have to reverse index insertions, slab appends and the
free-list accounting, and each of these is one-way by design.

That settles one thing immediately: **transactions here must buffer, not apply
and undo.** This is the `$out` shape at a larger scale.

**No MVCC.** `Index.page_mut` goes through `pager.page_mut_cow`, which copies
the page and rewrites the node's page id in `node_pages`. The copy-on-write
exists for the *checkpoint*. There is exactly one live version of the tree, and
readers are excluded by the collection lock, not by versioning. A reader cannot
be given an older tree, because no older tree exists once the checkpoint has
moved on.

## 4. The snapshot is the main difficulty

Everything else is plumbing. A transaction that reads twice must see the same
data both times, and must not see what committed in between. With one live
version of the data, there are exactly three options:

**(a) Hold the locks for the transaction's lifetime.** Exclusion instead of
versioning: nothing can commit underneath, so the snapshot is stable. This is
correct and small. It makes WriteConflict *unreachable*, which is a divergence,
since mongod's retry protocol is built on that code. The cost is that the client
controls the transaction's lifetime: locks are held across network round trips,
so one slow client stalls every writer on those collections. mongod bounds the
same risk with a 5 ms lock-acquisition timeout and a 60 s transaction lifetime.
This server would need both, and the second needs a background reaper it does
not have.

**(b) Optimistic: buffer, then validate at commit.** Take no locks during the
transaction. Record what was read and what was written. At commit, take the
locks in §1's order, check that nothing read has changed, then apply or raise
WriteConflict. This design *produces* mongod's error instead of avoiding it, and
holds locks for microseconds instead of round trips.

Its gap is specific: validation catches a document that changed, but not a
document that **appeared**. Suppose a transaction ran `find({status: "new"})`
and commits after another client inserted a matching document. It did not read a
stale document; it read a stale *set*. A real snapshot prevents these phantoms.
Read-set validation does not, unless the read set records predicates and re-runs
them, which is as much work as a query engine.

**(c) MVCC.** The full solution, and a milestone of its own: a version chain per
document, a read timestamp per transaction (the cluster clock built in the last
row already provides timestamps), and a garbage collector for versions no live
reader can reach. It also closes `readConcern: snapshot`: the four cases
`tests/spec/concerns/` is red on, and the only thing left in M4.5.

## 5. The recommendation

**(b), with (a)'s exclusion as the fallback for the case (b) cannot cover, and
(c) recorded as a separate milestone.**

Concretely: buffer writes and reads. At commit, take every touched collection's
lock in `(db, coll)` order, validate the read set by document identity, and
raise WriteConflict if validation fails. Refuse, instead of silently
approximating, a transaction whose reads cannot be validated that way. Today
that means any transaction that reads a *range* and depends on it. Refusing is
unusual for a database, but it is correct here for the same reason as in every
previous row: a transaction that silently misses a phantom returns a wrong
result the client cannot detect. The reviews of the previous two milestones all
chose to refuse that class of problem.

This gives the transaction shape applications usually write (read some
documents by `_id`, write several collections, commit) with real atomicity and
real conflict detection, and a named refusal for the shape that needs MVCC.

## 6. What has to be decided before any code

- **The lock order** is `(db, coll)` lexical, asserted in code, not stated in a
  comment. §1 found that the current invariant is unenforced. The replacement
  must be checked, because correctness now depends on it.
- **`Collection.lock` gains a held-count in Debug/test builds**, so "two locks,
  wrong order" fails a test instead of hanging it. `commands.zig:9125` already
  notes that a deadlock here "cannot be asserted more politely from a single
  fiber". So the check should detect the *acquisition*, not the hang.
- **The transaction table is the session table.** M4.5 built one, keyed by
  `(lsid, txnNumber)`, with a reap and two bounds. A transaction is another
  entry under that key, not a second registry.
- **`autocommit: false` is currently refused before the retryable-write check**
  (`reject_txn_fields`). This refusal is where this row starts.

## 7. What the gate is

M4's review described the obstacle as "zero of 44 files run on topology
`single`". That was true then and is no longer the obstacle. This review counted
again instead of repeating it. Counting took two changes to the harness and gave
a different answer.

The suite was **not being fetched at all**: `fetch.sh` sparse-checks out
`crud/` and `unified-test-format/` and nothing else. And `run.js` declared the
topology as the literal `single`, which stayed unchanged through M4.5's
advertisement. So every transaction file kept skipping for a reason that no
longer applied. The topology is now read from the handshake: `setName` present
means `replicaset`. `single` stays in the list because a one-node set satisfies
anything written for a standalone.

With both fixed, of **258 cases in 44 files**:

| | |
|---|---|
| **174** | blocked on one thing: the runner does not implement `session` entities |
| 8 | topology `sharded`, `auth`, or a server newer than this one |
| the rest | multi-reason lines, dominated by the same two |

So the gate was not first blocked by transactions. It was blocked by the runner,
which had to learn to create a session entity and pass it through operations.

**That was done in the same commit as this review's follow-up.** 0/0/258 became
**8 pass, 75 fail, 175 skip**: 83 cases reached the server for the first time.
The 75 failures have *one cause*:

| | |
|---|---|
| 60 | "This MongoDB deployment does not support retryable writes" |
| 15 | "Transaction numbers are only allowed on a replica set member" |

The first is the second. The Node driver substitutes that message for any
`IllegalOperation` on a retryable write (`execute_operation.js:17`,
`MMAPv1_RETRY_WRITES_ERROR_CODE`). So both groups come from this server's
single refusal of `autocommit: false` in `reject_txn_fields`, the point §6
names. Nothing else in the 83 cases is wrong.

Of the 175 still skipping: **67 need a `failPoint`** and 20 need the runner's
`createEntities` operation, which are harness rows of their own; 8 are sharding,
auth or a newer server.

So the implementation row now has a real gate, and a number to move: the 83.

**Reporting the topology correctly also moved the crud scorecard**: 229/62/196
to 234/65/188. Eight cases stopped skipping; five pass and three fail. All three
failures are `$out`/`$merge` against a database-level `aggregate` or a
`linearizable` read concern over `$out`. These are pre-existing gaps that the
`single` topology had been hiding, not regressions from this change.

## 8. Not covered

- MVCC's design (§4c) beyond naming it.
- `readConcern: snapshot` and `atClusterTime`, which belong to the same
  milestone.
- Distributed two-phase commit, which needs shards.
- The 60-second lifetime reaper, which (a) would need and (b) would not.
