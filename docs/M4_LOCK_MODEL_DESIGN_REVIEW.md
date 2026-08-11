# M4 design review — the lock model

`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md` §7 left this open and three milestones
have gone around it since. This is the review that stops going around it.

Unlike the five reviews before it, most of what this one measures is **in this
repository**, not on a socket: the question is what our own engine can be made
to promise. The mongod half was measured on 2026-08-11 against a single-node
`rs0`, 8.3.7, through the driver, because transactions are one of the few things
the driver expresses better than a raw socket.

---

## 1. The invariant is a comment, and that is the first finding

`db.zig:201`:

> Guards this collection's docs/slab/indexes. Writers take it exclusive, readers
> shared; never held while taking the catalog lock, and never more than one
> collection lock at a time.

**Nothing enforces the second half.** `lock_one` takes the lock and returns;
there is no held-lock count, no assertion, no ordering. The rule has held
because every path was *written* to hold it, and three of them went out of
their way:

- `aggregate`'s `$out`/`$merge` (`commands.zig:34`) computes under the source's
  lock and leaves the write in `Context.pending_write` for the epilogue to
  apply once every lock is released.
- `drop` gave up its collection lock entirely, because it frees the object the
  lock lives in.
- `compact` and `checkpoint` walk collections taking and releasing one lock at
  a time, and `note_compact` exists precisely so a rebuild runs *after* the
  caller's lock is dropped — `db.zig:2051` says a rebuild inline "would
  deadlock against the caller's".

So there is no lock ordering in this engine because there has never been a
second lock to order against. A transaction spanning two collections needs
both held at commit, and `dbs` is a hash map: its iteration order is not
stable, so "take them in map order" is not an order at all. **Whatever the
design, it must supply one** — and the cheapest correct one is the pair
`(db name, collection name)` compared lexically, which is stable, total, and
already the identity every collection has.

## 2. What a transaction actually promises, measured

| | measured |
|---|---|
| a read inside the transaction | sees the transaction's own uncommitted writes (`v: 9`) |
| the same read outside it | sees the old value (`v: 0`), and the new collection is empty |
| commit | both collections become visible together |
| a read inside, after an outside commit changed the document | **still sees the snapshot** (`9`, not the outside's `77`) |
| a write over a document committed since the snapshot | **WriteConflict** |

Four properties, and they are not equally expensive here. In order of what
they cost this engine:

1. **Invisibility until commit** — free, and there is already a mechanism:
   `pending_write` is exactly "compute now, apply when the locks are gone".
2. **All-or-nothing across collections** — needs the lock ordering of §1 and
   nothing else, provided the writes are buffered.
3. **Conflict detection** — falls out of whichever concurrency scheme is
   chosen, and maps onto a code mongod already sends.
4. **A read snapshot** — the expensive one. See §4.

## 2b. The state machine, measured

Added before starting the implementation, because every code below is one this
server will have to send and none of them was written down anywhere.

| | answer |
|---|---|
| `autocommit: false` with no transaction open | **NoSuchTransaction (251)** |
| `startTransaction: true` | opens it |
| a following op carrying `autocommit` and no `startTransaction` | joins it |
| `startTransaction: true` again on the same `txnNumber` | **ConflictingOperationInProgress (117)** |
| `commitTransaction` | ok |
| `commitTransaction` **again** | **ok — idempotent** |
| any op after the commit | **TransactionCommitted (256)** |
| `abortTransaction` after the commit | TransactionCommitted (256) |
| `commitTransaction` with no transaction ever started | NoSuchTransaction (251) |
| `abortTransaction` | ok, and the write is gone |
| a *newer* `txnNumber` while one is open | opens the new one, abandons the old |
| committing the abandoned one | **TransactionTooOld (225)** |
| `startTransaction` without `autocommit` | InvalidOptions (72) — already sent |
| a DDL (`create`) inside a transaction | **accepted** |

Two rows are worth pausing on. **Commit is idempotent** — committing twice
answers `ok` both times, which is what makes a retried `commitTransaction` safe
and is the same reasoning M4.5's retryable writes are built on; the transaction
row inherits that machinery rather than needing its own. And **a newer
transaction number silently abandons the open one**, so the session holds at
most one transaction and the "abandon" is not an error until the old number is
used again — which is the same one-live-number shape `session.zig` already
implements for retryable writes, and the review's §6 guess that the transaction
state hangs off that table rather than a second registry.

The DDL row is a divergence waiting to happen: `create` inside a transaction is
accepted by mongod and this engine's DDL takes the catalog lock *exclusively*,
which is the one lock the buffering design cannot defer.

## 3. What this engine does not have

**No undo.** A write is applied to the slab and to every index as it happens,
and the log records it. There is no rollback and no place to put one:
`abortTransaction` would have to reverse index insertions, slab appends and the
free-list accounting, each of which is one-way by design.

That settles one thing immediately: **transactions here must buffer, not apply
and undo.** Which is the `$out` shape, one size up.

**No MVCC.** `Index.page_mut` goes through `pager.page_mut_cow`, which copies
the page and rewrites the node's page id in `node_pages` — the copy-on-write is
for the *checkpoint*, so there is exactly one live version of the tree and
readers are excluded by the collection lock rather than by versioning. A reader
cannot be handed an older tree because no older tree exists once the checkpoint
has moved on.

## 4. The snapshot is the whole difficulty

Everything else is plumbing. A transaction that reads twice must see the same
thing both times, and must not see what committed in between. With one live
version of the data, there are three ways out and only three:

**(a) Hold the locks for the transaction's lifetime.** Exclusion instead of
versioning: nothing can commit underneath, so the snapshot is trivially stable.
Correct, small, and it makes WriteConflict *unreachable* — a divergence worth
naming, since mongod's whole retry protocol is built on that code. The cost is
that a transaction's lifetime is paced by a client: it holds locks across
network round trips, so one slow client stalls every writer on those
collections. mongod bounds the same risk with a 5 ms lock-acquisition timeout
and a 60 s transaction lifetime; we would need both, and the second is a
background reaper this server does not have.

**(b) Optimistic: buffer, then validate at commit.** Take nothing during the
transaction. Record what was read and what was written; at commit, take the
locks in §1's order, check that nothing read has changed, apply or raise
WriteConflict. This is the design that *produces* mongod's error rather than
avoiding it, and it holds locks for microseconds instead of round trips.

Its gap is precise and worth stating rather than discovering: validation catches
a document that changed, and does not catch a document that **appeared**. A
transaction that ran `find({status: "new"})` and commits after another client
inserted a matching document has not read a stale document — it has read a
stale *set*. Phantoms are what a real snapshot prevents and what read-set
validation does not, unless the read set records predicates and re-runs them,
which is a query engine's worth of work.

**(c) MVCC.** The honest full answer, and a milestone of its own: a version
chain per document, a read timestamp per transaction — the cluster clock built
in the last row is already the timestamp source — and a garbage collector for
versions no live reader can reach. It also closes `readConcern: snapshot`, the
four cases `tests/spec/concerns/` is red on and the only thing left in M4.5.

## 5. The recommendation

**(b), with (a)'s exclusion as the fallback for the case (b) cannot cover, and
(c) named as the milestone it is.**

Concretely: buffer writes and reads; at commit take every touched collection's
lock in `(db, coll)` order; validate the read set by document identity;
WriteConflict if it fails. Refuse — rather than silently approximate — a
transaction whose reads cannot be validated that way, which today means any
transaction that reads a *range* and depends on it. Refusing is unusual for a
database and it is the right call here for the reason every previous row
reached: a transaction that quietly loses a phantom is a lie a client cannot
detect, and the two milestones' worth of reviews before this one all turned on
refusing exactly that class of thing.

What that buys is the transaction shape applications actually write — read some
documents by `_id`, write several collections, commit — with real atomicity and
real conflict detection, and a named refusal for the shape that needs MVCC.

## 6. What has to be decided before any code

- **The lock order** is `(db, coll)` lexical, asserted rather than commented.
  §1's finding is that the current invariant is unenforced; whatever replaces
  it should be checked, because it is now load-bearing rather than incidental.
- **`Collection.lock` gains a held-count in Debug/test builds**, so "two locks,
  wrong order" fails a test instead of hanging one. `commands.zig:9125` already
  records that a deadlock here "cannot be asserted more politely from a single
  fiber" — which is an argument for detecting the *acquisition*, not the hang.
- **The transaction table is the session table.** M4.5 built one, keyed by
  `(lsid, txnNumber)`, with a reap and two bounds; a transaction is another
  thing to hang off that key, not a second registry.
- **`autocommit: false` is currently refused before the retryable-write check**
  (`reject_txn_fields`), and that refusal is the seam this row opens.

## 7. What the gate is

M4's review established the wall as "zero of 44 files run on topology
`single`". That was true and it is no longer the wall, so this review counted
rather than repeating it — which took two changes to the harness and produced a
different answer.

The suite was **not being fetched at all**: `fetch.sh` sparse-checks out
`crud/` and `unified-test-format/` and nothing else. And `run.js` declared the
topology as the literal `single`, which stayed literal straight through M4.5's
advertisement — so every transaction file went on skipping for a reason that
had stopped being true. The topology is now read from the handshake:
`setName` present means `replicaset`, and `single` stays in the list because a
one-node set satisfies anything written for a standalone.

With both fixed, of **258 cases in 44 files**:

| | |
|---|---|
| **174** | blocked on one thing — **the runner does not implement `session` entities** |
| 8 | topology `sharded`, `auth`, or a server newer than this one |
| the rest | multi-reason lines, dominated by the same two |

So the gate was not gated on transactions at all first: it was gated on the
runner learning to create a session entity and thread it through operations.

**That was done in the same commit as this review's follow-up, and the result is
worth the whole exercise.** 0/0/258 became **8 pass, 75 fail, 175 skip** — 83
cases reaching the server for the first time. And the 75 failures are *one
thing*:

| | |
|---|---|
| 60 | "This MongoDB deployment does not support retryable writes" |
| 15 | "Transaction numbers are only allowed on a replica set member" |

The first is the second. The Node driver substitutes that sentence for any
`IllegalOperation` on a retryable write (`execute_operation.js:17`,
`MMAPv1_RETRY_WRITES_ERROR_CODE`), so both groups are this server's single
refusal of `autocommit: false` in `reject_txn_fields` — the exact seam §6 names.
Nothing else in 83 cases is wrong.

Of the 175 still skipping: **67 need a `failPoint`** and 20 need the runner's
`createEntities` operation, which are harness rows of their own; 8 are sharding,
auth or a newer server.

So the implementation row has a real gate now, and a number to move: the 83.

**Telling the truth about the topology also moved the crud scorecard**, which
is worth recording as its own fact: 229/62/196 to 234/65/188. Eight cases
stopped skipping, five pass and three fail, and all three are `$out`/`$merge`
against a database-level `aggregate` or a `linearizable` read concern over
`$out` — pre-existing gaps that a `single` topology had been hiding rather than
anything this change broke.

## 8. Not covered

MVCC's design (§4c) beyond naming it; `readConcern: snapshot` and
`atClusterTime`, which are the same milestone; distributed two-phase commit,
which needs shards; and the 60-second lifetime reaper, which (a) would need and
(b) would not.
