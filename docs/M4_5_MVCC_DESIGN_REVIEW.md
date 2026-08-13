# MVCC design review — what a snapshot costs in this engine

Item 5 of the correctness order. Items 1–4 closed five of the six remaining
transaction failures without a snapshot; this is the review of the one that
cannot be, plus the two rows that have been waiting on the same thing.

PLAN D8 defers a design to its milestone and this is that grilling. It is
written before any code, and its first job is to say what MVCC would actually
have to change here — because the answer is not the one the phrase suggests.

---

## 1. What is still owed

| what | where it shows |
|---|---|
| a transaction's reads must not see writes committed after it began | `transactions/errors.json` "two transactions", the last failing case |
| `readConcern: "snapshot"` | four deliberate reds in `tests/spec/concerns/` |
| `fullDocument: "updateLookup"` | refused in `$changeStream`; needs the document *as of the event* |
| repeatable reads inside a transaction | recorded in PLAN §6, not covered by any gate |

Four things, one mechanism: **the ability to read a document as it was at a
point in time.**

## 2. The fact that decides the design

**A stored document has no header.** `Collection.doc_bytes(off)` reads a
length from the BSON int32 prefix *at the offset* and returns that many bytes:
the record and the document are the same object. There is nowhere to put a
version stamp, and amendment A3 forbids inventing one carelessly — an offset
that was ever a record start must stay a record start, because every index leaf
holds one and `doc_bytes` reads a length prefix in place.

So a version chain in the classic shape — each version pointing at its
predecessor — means changing the slab record format: a header before every
document, new offset arithmetic everywhere, a new replay format, and a
checkpoint that understands both. That is not a feature, it is a storage
migration.

**The second fact makes it unnecessary.** A replace already writes the new
document at a *new* offset and leaves the old bytes where they are: the previous
version is physically still in the file until a rebuild or a window reclamation
takes it. The engine has the versions. What it lacks is a way to *name* them.

## 3. The design: an out-of-band version index, bounded by a window

Keep versions out of the record format entirely. Maintain, in memory, a map
from `_id` to the recent history of that document:

```
(db, coll, id) -> [ (write_seq, offset | absent), … ]   newest first
```

- **`write_seq`** is the engine-wide write sequence the change feed already
  stamps every event with. Using the same counter is not tidiness: it is what
  makes "the document as of this event" answerable, which is
  `fullDocument: "updateLookup"`.
- **`absent`** is a real entry, not a null: a document *inserted* at seq N has
  no older version, and a reader whose snapshot predates N must see nothing
  rather than see the insert. That is exactly the "two transactions" case.
- **A read at snapshot S** resolves to the newest entry with `seq <= S`.

**The index holds only recently-changed documents, and that is the whole
bound.** If an `_id` is not in it, the document has not changed since the window
began, so the current version is correct for every snapshot inside the window.
A collection of 100M documents that is not being written to costs nothing —
which is the constraint PLAN A3 exists for: this engine deliberately removed a
per-document hashmap because 64–100 bytes *per document* was the wrong shape,
and re-introducing one would undo M0.

The window is the same idea the change feed already runs on, and it should be
the same window: a snapshot older than the retained history is refused
(`SnapshotTooOld`, and mongod's own answer for a snapshot outside its window),
not silently served from the present.

## 4. What has to hold still: the reclamation horizon

Reclamation is where this design gets its teeth into the rest of the engine. A
checkpoint gives back whole slab windows once their garbage counters fill, and
"garbage" currently means *not reachable from the `_id` index*. Under MVCC a
superseded version is not garbage while a snapshot can still read it.

So reclamation grows a horizon: the oldest `write_seq` any open snapshot may
need. Nothing below it changes; nothing above it may be freed. Two
consequences, both worth stating before they are discovered:

- **A long-open transaction pins garbage.** That is the standard MVCC cost and
  it is why every such system has a way to name the offender. The session table
  already knows every open transaction and when it began, so the diagnostic is
  available -- `serverStatus`' `multifora` section is where it belongs.
- **The horizon must survive nothing.** Snapshots die with their process, so a
  restart resets it. This is the same "window is memory" property the change
  feed has, and the same honest consequence: a snapshot cannot outlive the
  server, and nothing pretends otherwise.

## 5. What this does *not* buy

- **`readConcern: "snapshot"` at an arbitrary cluster time in the past.** mongod
  allows one anywhere in its oplog window; this would allow one inside the
  retained version window, which is smaller and empties on restart. The
  difference has to be documented rather than papered over -- a client that asks
  for a point in time this server cannot reconstruct gets `SnapshotTooOld`, not
  a plausible answer from the present.
- **Eager write-write conflict detection.** Already done, and done *without*
  MVCC (item 4): the intent registry answers it from the session table, because
  knowing who else has an uncommitted write on a document needs no versions at
  all. That is worth remembering as the general lesson -- two of the three
  things "MVCC" was supposed to fix turned out not to need it.
- **Repeatable reads for free.** A transaction must *take* a snapshot at its
  first read and keep using it, which means the read path grows a parameter and
  every reader inside a transaction has to pass it. That is more call sites than
  the version index itself.

## 6. Slices, in the order they can be verified

1. **The write sequence on every write.** Already exists for the feed; make it
   the engine's, not the feed's, and assert the two agree.
2. **The version index, write side only.** Every superseded offset recorded,
   nothing reading it yet, and the reclamation horizon pinned at "everything"
   so nothing is freed early. Verifiable on its own: after N writes, the index
   holds the N previous versions and `doc_bytes` still resolves each.
3. **The read side, behind a snapshot parameter that nothing passes yet.**
   `read_as_of(coll, id, seq)`, with a unit test walking a document's history.
4. **A transaction takes a snapshot at its first read.** This is where the
   "two transactions" case turns green, and where the read path grows the
   parameter.
5. **The horizon, and reclamation respecting it.** Until this lands the server
   leaks slab in proportion to writes-during-transactions, so it cannot ship
   without it -- which is the argument for doing 5 immediately after 4 rather
   than "later".
6. **`readConcern: "snapshot"`** on `find`/`aggregate`/`distinct`, and the four
   `concerns` reds turn green.
7. **`fullDocument: "updateLookup"`**, which is slice 3 called with the event's
   own seq -- and the reason the seq is shared with the feed.

Slices 1–3 are additive and cannot change an answer; 4 changes what a
transaction sees; 5 is a correctness prerequisite for shipping 4, not a
follow-up. That ordering is the review's main recommendation.

## 7. What could still be wrong with this

- **The window's size is a policy nobody has data for**, exactly as the feed's
  is. Too small and a slow transaction is refused; too large and an idle server
  holds versions nobody will read. It should be one flag with the feed, since
  they retain the same history for two purposes.
- **The version index is per `_id`, so a workload that rewrites one document
  furiously builds a long chain for it** while the rest of the index stays
  empty. A per-`_id` cap is easy and turns that into `SnapshotTooOld` for the
  readers that care, which is the right failure.
- **Sorted reads and index scans do not go through `_id`.** A snapshot read that
  arrives via a secondary index gets a candidate offset and must still ask the
  version index whether that offset is the right version *for it* -- so the
  parameter has to reach the index scan, not only the fetch. This is the part
  most likely to be got wrong quietly, because a stale version still parses.
- **The feed and the version index will want to be one structure** and should
  not be forced into one before both are working: they retain the same history
  but answer different questions, and merging them early would couple a
  correctness mechanism to a client-visible one.
