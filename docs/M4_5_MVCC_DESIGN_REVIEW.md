# MVCC design review: what a snapshot costs in this engine

Item 5 of the correctness order. Items 1–4 fixed five of the six remaining
transaction failures without a snapshot. This reviews the one that needs a
snapshot, plus the two rows that have been waiting on the same mechanism.

PLAN D8 defers a design to its milestone, and this is that review. It is
written before any code. Its first task is to say what MVCC would have to change
here, which is not what the term suggests.

---

## 1. What is still missing

| what | where it shows |
|---|---|
| a transaction's reads must not see writes committed after it began | `transactions/errors.json` "two transactions", the last failing case |
| `readConcern: "snapshot"` | four deliberate reds in `tests/spec/concerns/` |
| `fullDocument: "updateLookup"` | refused in `$changeStream`; needs the document *as of the event* |
| repeatable reads inside a transaction | recorded in PLAN §6, not covered by any gate |

Four items, one mechanism: **reading a document as it was at a point in time.**

## 2. The fact that decides the design

**A stored document has no header.** `Collection.doc_bytes(off)` reads a length
from the BSON int32 prefix *at the offset* and returns that many bytes. The
record and the document are the same object. There is no place for a version
stamp, and amendment A3 restricts adding one: an offset that was ever a record
start must stay a record start, because every index leaf holds one and
`doc_bytes` reads a length prefix in place.

A classic version chain, where each version points at its predecessor, would
change the slab record format: a header before every document, new offset
arithmetic everywhere, a new replay format, and a checkpoint that handles both.
That is a storage migration, not a feature.

**A second fact makes it unnecessary.** A replace already writes the new
document at a *new* offset and leaves the old bytes in place. The previous
version stays in the file until a rebuild or a window reclamation removes it.
The engine already has the versions. It lacks a way to *name* them.

## 3. The design: an out-of-band version index, bounded by a window

Keep versions out of the record format. Maintain an in-memory map from `_id` to
the recent history of that document:

```
(db, coll, id) -> [ (write_seq, offset | absent), … ]   newest first
```

- **`write_seq`** is the engine-wide write sequence the change feed already
  stamps on every event. Using the same counter is what makes "the document as
  of this event" answerable, which is `fullDocument: "updateLookup"`.
- **`absent`** is a real entry, not a null. A document *inserted* at seq N has
  no older version, and a reader whose snapshot predates N must see nothing, not
  the insert. That is the "two transactions" case.
- **A read at snapshot S** resolves to the newest entry with `seq <= S`.

**The index holds only recently changed documents, and that is its bound.** If
an `_id` is not in it, the document has not changed since the window began, so
the current version is correct for every snapshot inside the window. A
collection of 100M documents with no writes costs nothing. PLAN A3 requires
this: the engine deliberately removed a per-document hashmap because 64–100
bytes *per document* was the wrong design, and adding one back would undo M0.

The change feed already uses a window, and this should be the same window. A
snapshot older than the retained history is refused with `SnapshotTooOld`
(mongod's answer for a snapshot outside its window). It is not served from the
present.

## 4. What must stay fixed: the reclamation horizon

Reclamation is where this design affects the rest of the engine. A checkpoint
frees whole slab windows once their garbage counters fill, and "garbage"
currently means *not reachable from the `_id` index*. Under MVCC, a superseded
version is not garbage while a snapshot can still read it.

So reclamation gains a horizon: the oldest `write_seq` any open snapshot may
need. Nothing below it changes, and nothing above it may be freed. Two
consequences:

- **A long-open transaction holds garbage.** This is the standard MVCC cost, and
  every such system has a way to identify the transaction responsible. The
  session table already knows every open transaction and when it began, so the
  diagnostic is available. It belongs in `serverStatus`' `multifora` section.
- **The horizon is not persisted.** Snapshots end with their process, so a
  restart resets it. The change feed has the same in-memory window property and
  the same consequence: a snapshot cannot outlive the server.

## 5. What this does *not* provide

- **`readConcern: "snapshot"` at an arbitrary past cluster time.** mongod allows
  any time in its oplog window. This design allows only times inside the
  retained version window, which is smaller and empties on restart. The
  difference must be documented. A client that asks for a point in time this
  server cannot reconstruct gets `SnapshotTooOld`, not an answer from the
  present.
- **Eager write-write conflict detection.** Already done *without* MVCC
  (item 4). The intent registry answers it from the session table, because
  knowing who else has an uncommitted write on a document needs no versions.
  General lesson: two of the three problems MVCC was expected to fix did not
  need it.
- **Repeatable reads automatically.** A transaction must *take* a snapshot at
  its first read and keep using it. The read path gains a parameter, and every
  reader inside a transaction must pass it. That touches more call sites than
  the version index itself.

## 6. Slices, in the order they can be verified

1. **The write sequence on every write.** It already exists for the feed. Make
   it the engine's, not the feed's, and assert that the two agree.
2. **The version index, write side only.** Record every superseded offset.
   Nothing reads it yet, and the reclamation horizon is fixed at "everything" so
   nothing is freed early. Verifiable alone: after N writes, the index holds the
   N previous versions and `doc_bytes` still resolves each.
3. **The read side, behind a snapshot parameter that nothing passes yet.**
   `read_as_of(coll, id, seq)`, with a unit test walking a document's history.
4. **A transaction takes a snapshot at its first read.** The "two transactions"
   case passes here, and the read path gains the parameter.
5. **The horizon, and reclamation respecting it.** Until this lands, the server
   leaks slab space in proportion to writes during transactions, so 4 cannot
   ship without it. That is why 5 follows 4 immediately.
6. **`readConcern: "snapshot"`** on `find`/`aggregate`/`distinct`. The four
   `concerns` reds pass.
7. **`fullDocument: "updateLookup"`**, which is slice 3 called with the event's
   own seq. This is why the seq is shared with the feed.

Slices 1–3 are additive and cannot change any result. Slice 4 changes what a
transaction sees. Slice 5 is a correctness prerequisite for shipping 4, not a
follow-up. This order is the review's main recommendation.

## 7. Open risks

- **No data exists yet for choosing the window size**, the same as for the
  feed's. Too small, and a slow transaction is refused. Too large, and an idle
  server holds versions nobody reads. It should be one flag shared with the
  feed, since both retain the same history for two purposes.
- **The version index is per `_id`, so a workload that rewrites one document
  very often builds a long chain for it** while the rest of the index stays
  empty. A per-`_id` cap is easy and returns `SnapshotTooOld` to the affected
  readers, which is the correct failure.
- **Sorted reads and index scans do not go through `_id`.** A snapshot read via
  a secondary index gets a candidate offset and must still check the version
  index for whether that offset is the right version *for that snapshot*. The
  parameter must reach the index scan, not only the fetch. This is the part most
  likely to break without anyone noticing, because a stale version still parses.
- **The feed and the version index will tend toward one structure**, but should
  not be merged before both work. They retain the same history but answer
  different questions, and merging them early would tie a correctness mechanism
  to a client-visible one.
