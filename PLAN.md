# PLAN: from MVP to a full-fledged MongoDB-compatible database

**Current work (2026-12-17):** the stable v0.1.0 track (§3, "Stable v0.1.0
track started 2026-12-02") and the
[production-readiness queue](#current-work-queue-production-readiness) after
§3's milestone table. Take work from there. The queue is not a milestone and
does not change the v0.1.0 bar.

**Historical summary, reviewed 2026-10-31 and not updated since.** The step it
calls active met its acceptance items on 2026-11-06 (§3, "Close-out"). It is
kept as the record of that review.

Status (code, commit history and existing gate reports reviewed 2026-10-31):
**M0–M9, the C API and P0/P2/P4 are complete.** P3 is mostly done.
Native P1 TLS is deferred to the documented gateway model. Replication is
committed: `cd311ec` adds Raft members and `7102b8e` integrates prepared
member application. The recorded cluster gate passes **81/81**. P4 does not
need to be restarted.

**Active major step: operationally bounded snapshot-based journal
compaction.** The uncommitted worktree implements:

- snapshot bases;
- private committed-prefix reconstruction;
- durable publication;
- authenticated snapshot-plus-tail resync;
- automatic retention;
- native WAL maintenance;
- durable session epochs.

The private-reuse baseline passes **613 tests / 1 skip** in both Fast and Safe.
The extended Safe 128 MiB lifecycle passes **89/89**. Private page reuse keeps
the fixture's image checksum/sequence and reduces its scratch-file length
**120.9 -> 50.3 MB**. These are verified implementation steps. They do not
close the full objective.

Follower batch packing and upfront command-history-list reservation passed
their focused Fast/Safe and runtime mutation checks and are adopted into the
worktree. Combined Fast/Safe each pass **619 tests / 1 skip**, both server
builds succeed, and the local v2 4,097-ID/4,096-capacity gate passes. Current
live/crash/storage gates pass. Upstream per-file scores match the preceding run.
The combined Safe 128 MiB lifecycle passes **89/89**. Original controller
**49210** now owns the clean Fast 2 GiB comparison. Its result is pending.

The preceding contact candidate completes a clean **2 GiB lifecycle, 89/89**.
It peaks at **30.78 GB allocated fixture files**, and snapshot foreground write
latency reaches **17.85 s**. Private reuse's clean Fast 2 GiB comparison also
completes **89/89**. It reduces peak allocation to **28.71 GB** and post-churn
scratch-file length **4.65 -> 2.30 GB**. Its maximum foreground latency reaches
**21.27 s**. Storage progress alone does not show acceptable operating costs.
The older 20 GiB run failed at the **24 GiB disk reserve**, after reaching
**355.7 GB** allocated. No tens-of-GB lifecycle is accepted. Remaining
acceptance work:

- legacy/capture-fault history safety;
- native and temporary space bounds;
- foreground costs;
- default automatic/concurrent-job measurements;
- the persistent committed-COW versus portable-image comparison;
- scorecard and benchmark evidence.

See §3's active-step table and completion sequence for the current order.

**Stable v0.1.0 is still open** on its separate release track. After snapshot
acceptance, the recommended next major step is the installed-service lifecycle,
a distribution channel chosen by the human, and a freshly gated, signed stable
candidate. The toolchain is **Zig 0.17.0**, pinned in `mise.toml`. This
document is the single source of truth for direction and milestone gates.

**v0.1.0-beta.1 was published on 2026-10-13** for controlled single-node
testing. Its SSH-signed tag points to `43cd4f7`. Hosted CI 1935 passed. Four
archives, their manifest and the hardware SSH signature were downloaded from
Gitea and verified, and the Linux archive was installed in a temporary prefix.
This is a prerelease in the existing private repository and predates P4. Stable
v0.1.0 is still open. **P4 closed on 2026-10-25**, and the prepared member-apply
integration was committed on 2026-10-26. A fresh build and cluster gate on
2026-10-29 passed **81 checks / 0 failures** at `acc382b`.
Evidence: `tests/e2e/results/beta-release-20261013.txt` and
`tests/e2e/results/p4-progress-20261029.txt`.

Navigation: [documentation and design index](docs/README.md),
[compatibility suites](tests/spec/README.md), [e2e gates](tests/e2e/README.md).

The current engine is documented in [README.md](README.md). The completed
performance work (B+tree, ordered `_id` index, compressed log, byte
storage, decomposed locks) is written up in [ROADMAP.md](ROADMAP.md).
Both are kept current. This file holds the *forward* plan.

---

## 1. Goal and constraints

Build on the existing MVP a **full-fledged document database that
is maximally MongoDB-compatible**, holding **tens of GB with excellent
performance** on ordinary machines.

- **In-process**: a host application runs the engine in-process. Real
  MongoDB drivers (`mongosh`, Node driver, PyMongo, …) connect over TCP (or
  a unix socket) to a server the host starts. The engine is a library
  (`src/lib.zig` already is one) and `src/server.zig` is a thin front-end. A
  stable C API is a later layer, so the architecture must keep that seam
  clean (D1).
- **Maximally compatible** is measured: the official MongoDB JSON
  specification test suites are the semantic gate. They sit on top of the
  existing hand-written e2e suites, which cover what the spec tests do not
  (crash durability, compaction, TTL, lifecycle) (D2).
- **Tens of GB** requires a disk-backed engine. The current all-in-RAM model
  costs ~1.5-2x data size in RSS (5 GB → 6-7 GB RAM), which is too much for
  the target. Storage therefore moves to disk, and the engine's behavior stays
  identical (D3, D4).
- **Excellent performance** is guarded by a benchmark-parity gate: no
  existing benchmark row may regress against the recorded phase8 baseline
  (D7).

### Out of scope for "full-fledged v1" (explicit, reconsidered only later)

- Sharding, Atlas Search, time-series collections. Replica sets were originally
  excluded here. Phase two added and completed them for MultiforaDB members (P4).
- Text and geo indexes (2d / 2dsphere). Unique / sparse / TTL / compound /
  hashed / partial are the index surface.
- Full ICU collation. Only the `simple` locale and a hand-rolled subset.
- OP_COMPRESSED was originally deferred to the last milestone. M9 completed
  zlib compression. Snappy and zstd are still refused.
- Multi-process access to one data directory. As in MongoDB, access is
  single-process: the server takes an exclusive lock on `<db>.lock` and refuses
  to start when another process holds it. The C API holds the same lock for the lifetime of its handle.
- GridFS needs no engine work. It is client-side and works over the wire
  protocol once cursors and aggregation are in place.

---

## 2. Decision record

### D1. Deployment model: in-process server now, architected as a library + C API later

The engine stays a library. The server is a thin front-end (177 lines
today). A host app starts the engine and runs the accept loop on its own
thread (or a unix socket). Compatibility is exercised through real drivers.
A stable C API is a *later* layer, not a current requirement. A custom API
cannot be "MongoDB-compatible" in any case; only the wire protocol can. The
engine's public surface must stay clean enough that a C API can be added
without a redesign.

### D2. Compatibility yardstick: official spec tests + own e2e (hybrid)

- **Gate for command semantics**: the official MongoDB JSON spec tests
  (github.com/mongodb/specifications): crud, aggregate, sessions,
  transactions, change streams, gridfs, collation (subset). This turns
  "maximally compatible" into a concrete list of test files.
- **Runner**: Node-based (the official `mongodb` driver is already a dev
  dependency). Pin a specific commit of `mongodb/specifications` and a
  specific driver version (lockfile).
- **Scorecard**: a committed file, **`tests/spec/scorecard.txt`**, with the
  runner and its pin in `tests/spec/` (see `tests/spec/README.md`). It holds
  per-file pass/fail/skip counts and every non-passing case with its reason,
  and is updated every milestone, the same way benchmark results are recorded.
  It must keep two properties, or the number overstates the engine:
  - nothing unimplemented is ever counted as a pass (it is a SKIP with a
    reason);
  - the one assertion class the runner does not yet check, `expectEvents`
    (command monitoring), is disclosed at the top of the file, so `pass` is
    an upper bound until M1 wires events up.
- **Own e2e stays**: crash pair, kill -9, compaction, TTL, concurrent
  clients, lifecycle (e2e.js … e2e6.js). The spec tests do not cover these.

### D3. Target scale: tens of GB → disk-backed engine required

All-in-RAM is ruled out at the target scale. The spec tests do not require
bounded memory, and **MongoDB itself is not memory-bounded** (WiredTiger
caches ~50% of RAM). The product requirement (tens of GB on ordinary
machines) does require it.
This decision drives D4 and the milestone order (D5).

### D4. Storage architecture: mmap data file + existing log as WAL

*Amended 2026-08-03 (see "Amendment A1" below): the checkpoint requires
copy-on-write. The rest of this decision stands as written.*

The data file holds the engine's structures as mmap'd regions. The
existing append-only log remains the **source of truth** (WAL) with a
**lagging checkpoint**:

- Documents live in a slab. B+tree nodes live in a flat u32-addressed
  arena with an overflow slab for long keys. u32 addresses are *file
  offsets*, so **on-disk format == in-memory format** and page-in needs no
  deserialization. (The ROADMAP chose the flat node array and the slab so
  that this checkpoint design works.)
- Caching and eviction are left to the OS page cache (LMDB-style). RSS is the
  working set, not the data size.
- The log keeps its record framing, torn-tail handling, group commit
  and fsync-before-ack. The checkpoint may lag: on open, map the data file
  and replay log records with seq > watermark. `Engine.apply_record` is
  already idempotent.
- **No page below the last watermark's allocation mark is ever stored
  into.** A mutation that would dirty such a page copies it to a freshly
  allocated page first. The watermark write is the atomic switch to the
  new set of pages (Amendment A1). The crash-recovery invariant below
  depends on this rule.
- **The in-memory docs hashmap is dropped.** At tens of GB it costs ~64-100
  bytes/doc (10+ GB of RAM at 100M docs). The ordered `_id_` B+tree becomes
  the primary lookup, and scans become index-ordered. Trap: the B+tree leaf has
  nowhere to put a document's slab offset. See Amendment A3, which
  supersedes the "entries must own their key bytes" framing.
- Crash-recovery invariant, to hold absolutely:
  **the checkpoint (data file) never describes a state ahead of the
  durable log tail** (D6).

### D5. Sequencing: narrow mmap foundation first, compatibility after

Milestone 0 is the riskiest technical piece because it touches every data
structure. Everything later is built on top of it: cursor internals (offsets
vs pointers), transactions (undo/COW), change streams (oplog tagging).
Building compatibility on the in-memory engine first would mean writing those
features twice. Therefore **M0 = narrow mmap+WAL foundation**, scoped tightly
(below). The spec-test runner is independent and is built in parallel. All
compatibility features land on the final substrate.

### D6. Foundation internals (agreed details for M0)

1. **One data file + the existing log.** Regions inside the data file:
   header/metadata, B+tree node arena (+ overflow), doc slab (8 MiB
   segments, as today). One file keeps backup and operations simple. Growth
   is ftruncate + remap (see 4).
2. **Page allocation: a free list is a prerequisite** (amended, see
   Amendment A2; this item previously said "start with abandon semantics,
   a freelist is defense-in-depth"). Copy-on-write abandons every node page
   it touches in an epoch, *every* epoch, so a write-heavy workload grows
   the file by `epochs × touched_set` without bound. The free list releases
   pages with a **two-generation delay**. This also keeps generation N-1's
   image intact and usable as a recovery fallback.
   The **churn gate stays**, retargeted at *document* garbage in the slab:
   after a 10-20 GB load with an index and ~50% churn (delete+reinsert),
   the data file must be ≤ ~1.3x the live data. Dead document bytes are
   reclaimed only by a full rebuild (D6.6/§5), never by a checkpoint,
   because index leaves hold physical slab offsets.
3. **Watermark: double-buffered header slot** (two 4 KiB slots,
   generation + checksum; pick the newer valid one), so a torn header write
   cannot advance the watermark past the durable log tail. The checkpoint
   protocol assumes the COW premise of D4 (*no page below the last
   watermark's allocation mark has been stored into*):
   1. snapshot collections (existing compaction machinery);
   2. msync + fsync data regions;
   3. write the catalog into freshly allocated pages, fsync;
   4. write the watermark, fsync;
   5. truncate the log;
   6. advance the stable mark and rotate the free lists.

   The watermark equals the group-commit sealed seq. It **never** moves past
   the durable log tail. The one ordering edge everything depends on: the
   watermark write happens strictly *after* the data-page msync/fsync. The
   watermark states that every page it describes is on disk.
4. **File growth = ftruncate + remap.** u32 offsets are file offsets, not
   pointers, so structures are unaffected even if remap moves the base.
   Reserve address space for tens of GB (64-bit, MAP_NORESERVE).
5. **Single-process only** (the server holds `<db>.lock` exclusively; added 2026-11-06).
6. **Backup** (a feature milestone, but the layout must not block it): a
   `backup` command (checkpoint → consistent snapshot → copy), like
   `sqlite3_backup`. Raw file copies are *not* consistent while the
   checkpoint lags.

### D7. Milestone 0 acceptance gate

1. Unit tests green in ReleaseFast **and** ReleaseSafe (existing
   discipline).
2. All existing e2e green unchanged: e2e.js, e2e2.js (concurrent +
   crash pair), e2e3.js, e2e4.js, e2e6.js. The mmap engine is a drop-in
   replacement with no semantic regression.
3. Large smoke: 20-30 GB load via big.js. RSS ≈ working set, not data
   size. Reopen in seconds (replay from checkpoint must beat today's full
   replay). kill -9 mid-write + reopen is safe.
4. Churn gate (D6.2).
5. **Benchmark parity**: no phase8 row regresses (compare-run.sh +
   concurrent.js). This is the guardrail for "excellent performance".
6. The spec-test runner exists and runs the crud + aggregate suites
   (red is fine at M0; it is the harness), and the scorecard file is committed.

### D8. Deferral policy

Deep design of cursors, the aggregation expression engine, transaction
snapshot isolation, and change-stream resume tokens is **deferred to their
own milestones**, when the substrate (mmap engine) exists. Designs written
now would target the wrong data model. Each such milestone gets its own
design review before implementation.

### D9. Working mode

This plan is the shared context. Milestones proceed one at a time, and each
starts by re-reading this document. The scorecard and benchmark results are
committed per milestone, so progress can be verified in any later session.

---

## 2.1 Amendments

Decisions D1-D9 were agreed before the M0 implementation review. That review
found three of them wrong or incomplete. The originals stay in place above,
with pointers here, so a later session can see what changed and why.

### Amendment A1: the checkpoint requires copy-on-write (amends D4, D6.3)

D4 as written is unsound. The doc slab and the overflow slab are
append-only, so replaying the log over them repairs whatever the checkpoint
missed. **B+tree node pages are mutated in place.** After a crash the file
holds an arbitrary mix of written-back and not-written-back pages. A tree
with half its dirtied pages persisted is not a valid tree, and replaying
`upsert` records into it does not repair it. There is no fallback either:
D6.3's protocol truncates the log, so below the watermark the data file is the
*only* copy.

The data file must therefore be a *consistent* snapshot at the watermark,
which requires shadow paging: **copy-on-first-touch above a stable mark, with
the watermark write as the atomic root switch.** This is LMDB's scheme without
MVCC, plus this project's WAL.

Recovery is then `image_G + replay(seq > W_G)` at every crash point. This
holds *only* because no page in `image_G` was ever stored into. Consequences
for the hot path:

- **Zero msyncs between checkpoints.** Dirty pages may stay in the page cache
  indefinitely, and the kernel may write any of them back at any time. Both
  outcomes are fine.
- The write path keeps exactly one fsync, the WAL's, in `Engine.commit`.
- Exactly one msync per checkpoint, ordered strictly before the watermark
  write.

A further consequence: **node ids cannot be page numbers.** `Node.parent`,
`next`, `prev` and `Slot.extra` are back-pointers *by id*, so COWing a page
would force its siblings and its whole subtree to COW as well. A small in-RAM
`id -> page` table per index, written in full at each checkpoint, keeps
every persisted id at its current width and meaning and gives COW a single
pointer to fix. It costs one dependent load per node access and 4 B/node
(~5.6 MB at 100M docs), against the 64-100 B/doc hashmap being deleted.
Dropping the back-pointers in favour of an LMDB-style cursor path stack is
the better long-term shape and would also give M1 its cursor stack. It is a
post-M0 A/B, not an M0 prerequisite.

Alternative considered and rejected: a dirty flag plus a full rebuild on
unclean shutdown (no COW, no free list, much less code). Rejected because
every `kill -9` would then cost a full log replay (minutes at 20-30 GB,
against D7.3's "reopen in seconds"), and the log could never be truncated,
since a full rebuild must always remain possible.

### Amendment A2: the page free list is a prerequisite (amends D6.2)

Follows from A1. D6.2 is rewritten in place. The analysis "abandon semantics
are fine, a freelist is defense-in-depth" was about *document* garbage, where
it is correct. COW garbage is a different kind of garbage.

### Amendment A3: the trap is the leaf payload, not key ownership (amends D4, §5 step 4)

"When the map goes away, entries must own their key bytes" describes work
that is not needed. `Index.store_record` already copies both the key and the
payload into the node page or the overflow slab, and `Entry.key` is already
an owned dupe. The real problem is that a leaf record has **nowhere to put a
document's slab offset**: `Slot.extra` is the payload length for a leaf and
the child node id for an internal separator.

Resolution: a leaf record becomes `key ++ offset_le`, so `extra` is always
8 and every byte-accounting site (`fits`, `record_cost`, `slot_cost`,
`balanced_cut`, `repack_keep_prefix`) is unchanged. `Entry.id` is **deleted**,
not re-owned. Every entry one document contributes shares one payload, so the
offset belongs on the mutation call. That also makes it impossible to confuse
the old offset (unique-check self-exclusion, entry removal) with the new one.
Records get *smaller*. `lookup_eq` / `lookup_range` yield `u64` values that
are unaffected by tree mutation, instead of byte slices that alias tree pages.

Do this for **secondary** indexes too, not just `_id_`. It removes the
`_id`-to-offset hash lookup on every index-driven query instead of replacing
it with a B+tree descent. It costs nothing on the write path, because a
replace already removes and reinserts every entry in every index. The price
is the invariant now recorded in §4: a checkpoint may never renumber slab
offsets.

### Amendment A4: `_id` uniqueness becomes canonical

`_id` uniqueness is enforced today by the docs hashmap, keyed on
`bson.serialize_value`. Under that key, int32 `1`, int64 `1` and double `1.0`
are three distinct documents. The `_id_` B+tree is keyed on
`bson.encode_key`, which *is* canonical, so those three collide, as they do
in real MongoDB. Making `_id_` a `unique` index is therefore a
**compatibility improvement**. The guard comment at the top of
`src/index.zig` anticipated it when it fenced off the old map fast path.

Migration hazard, accepted deliberately: a database written by the current
code may legitimately hold two such documents. This was agreed with the
human, not assumed.

*Corrected during implementation:* the hazard does **not** apply when `_id_`
becomes unique, and the reason affects sequencing. Replay does not
maintain `_id_` entries. `apply_record` evicts through the docs map, keyed on
`serialize_value`, and the tree is bulk-built afterwards by
`build_all_indexes`. That build calls `finish_bulk` with enforcement off,
which tolerates duplicate keys and already warns ("unique index '_id_' has
duplicate keys in existing data"), following the "database must always open"
rule. Such a database reopens with both documents intact and a warning, and
new colliding inserts are rejected from then on.

Document *loss* happens only with the commit that drops the docs hashmap:
eviction then goes through the canonical tree, and the second document
replaces the first. That commit must handle it, with a pre-flight scan for
compare-equal `_id`s that refuses to drop the map while any exist.

### Amendment A5: the doc-level free list, and what it did not fix (amends A2, closes D7.4)

D7.4 left M0 with a bound instead of a target: 1.65× delete-heavy and 2.47×
update-heavy, against a target of ~1.3×, with the conclusion that doc-level
free lists were an M1 item. They are now built. The mechanism is measured and
works, and **the steady-state ratio did not move**. This amendment records
both results.

**What was built.** A collection's slab carries a dense map of dead bytes per
`map_align` window: two bytes per window, so 2.7 MB for a 21 GB slab. A
checkpoint hands back every window with nothing live left in it, splitting the
runs around what is kept. The window is the unit because it is the smallest
thing that can be returned: `mark_appendable` refuses an unaligned start and
`protect_stable` rounds outwards. Counting is the complete liveness test,
because `evict_doc` removes a document's index entries before marking its
bytes dead. "No live bytes in this window" therefore means "nothing references
these bytes". Reclamation runs inside `checkpoint`, not beside it, so that
the run split and the `free_pages` become durable under one `publish`. There
is no new record type, no new catalog version and no replay path.
`alloc_slab_run` is a second policy in the same allocator. `take_free`'s best
fit exists to stop one-page copy-on-write requests from breaking up the
extents, and it can never match a request for 2048 pages against runs that
come back a few windows at a time.

**What it does not fix, and why no threshold reaches it.** The data file never
shrinks, so `file / live` is a high-water mark. The mark is set once, by the
one cost reclamation cannot avoid: a rebuild needs a whole second copy of the
live data before the first can be freed. The peak is live + garbage-at-trigger
+ copy, and it is reached in the first round, before any free pool exists to
build the copy from. Rebuilding earlier lowers only the garbage term.
Rebuilding later raises it. So ~2× is the floor of a rebuild-based design, and
tuning thresholds cannot lower it. Measured occupancy confirms this: 1.06–1.26×
in use against a 2.46× file, with 934 MB reclaimed over the run.

**The successor, recorded here so the next session does not re-derive it.**
Incremental compaction through a doc-id → offset indirection layer. This was
rejected option (b) of the M1 design, now promoted. It is the only approach
that removes the second copy: a rebuild becomes a move of one document at a
time, with the map updated after it. Its cost is the reason it was rejected:
the map has to be persistent and crash-safe, which means a second
copy-on-write B+tree per collection and a second random read on the
point-lookup path, and it undoes A3. That is a milestone, not a tuning
parameter. A second, cheaper option: return free space to the filesystem,
since 52% of the steady-state file is space the database owns and does not
use. It requires that the file never shrink below what the fallback
generation references, which needs its own crash-safety design.

**One planned commit was declined after measurement.** A same-length replace
could be written in place when the document's bytes are on an unpublished page.
The plan made this conditional on the update-heavy line still being the worst.
It is the worst, but the measurement shows the cause is not write
amplification: the peak is set by the first rebuild's second copy, so
generating less garbage does not change the number. The change would alter
the write path (on the part that runs after the log record is durable) for no
gate movement. It is left undone, with this reason.

**Small documents behave as forecast.** The forecast was written down before
the measurement. 200-byte documents reclaim nothing: a 16 KiB system page
holds ~70 of them and they never all die at once. The counters show the
mechanism correctly doing nothing, not misfiring. The payoff scales as
`doc_size / map_align`, so 4 KiB pages do four times better on the same code.

**One problem the gate found that the design missed.** A checkpoint is what
reclaims, and a checkpoint is triggered by log volume, but a delete logs only
an `_id`. Deleting half a 190 MB collection grew the log by a couple of
megabytes, so no checkpoint ran. The garbage passed the rebuild threshold, and
the rebuild reset the window map that reclamation would have used: six rounds,
six rebuilds, 1 MB reclaimed. `compact` now checkpoints before it copies. That
is also the right order in general: the cheap step runs first, and the
per-collection gate then judges what reclamation left. The same six rounds
then reclaimed 256 MB. Numbers and reproduction are in
`tests/e2e/results/m0-gates.txt` under `[M1.1]` and `[M1.2]`.

### Amendment A6: M2 splits in two, and its gate did not exist (amends the M2 row)

The M2 design review (`docs/M2_DESIGN_REVIEW.md`) found that the milestone's
gate names a corpus that does not exist. `mongodb/specifications` has no
aggregation suite. The thirteen `aggregate-*.json` files this project runs live
inside `crud` and test the aggregate *command*: cursor and `batchSize`,
`readConcern` routing, the write semantics of `$out`/`$merge`, `collation`,
`let`. They barely touch stages and do not touch expressions at all. `$lookup`,
`$unwind`, `$facet`, `$addFields` and `$replaceRoot` appear nowhere in the
pinned corpus. A literal "green" is also unreachable: all 19 skips are
version- or topology-gated and none can pass on a standalone, so the gate is
stated as *0 fail*, not *all pass*.

The milestone name covered two milestones, so they are split.

**M2 is the command surface**, gated on the corpus that exists: `$out`,
`$merge`, `db.aggregate()`, collation, `let`. The write stages alone account
for 8 of the 13 current failures. It is small and fully measurable today.

**M2.5 is the engine**, gated on a corpus this project has to write, in the
unified format the runner already reads. Every expectation is measured against
mongod 8.3.7, not recalled; that discipline corrected three assumptions in
M1's session work. The tiers, in dependency order:

1. the expression evaluator;
2. a per-stage document iterator (the stream is a materialized window today,
   which cannot express 1→N);
3. the accumulators.

`$unwind` is in the first cut because the iterator makes it trivial.
`$lookup` is out: a stage that takes a second collection's lock while the
pipeline holds one raises a lock-order question that needs its own decision.
`$facet` is out: sub-pipeline execution should wait until the iterator exists.

**Sequencing: command surface first, engine second.** This was chosen
deliberately, and it has a cost. The engine gives wrong answers *now*.
Measured against a live server:

- `$avg`, `$max` and `$push` all return `0`;
- a compound `_id` collapses every document into one group keyed by the
  unevaluated expression;
- `$literal` is echoed back;
- a `$match` after a `$project` still sees the projected-away field.

Six of eight probed pipelines answer `ok: 1` with a wrong result. Only
`$addFields` fails with an error. Doing the command surface first leaves these
in place for one more milestone.

*Measured after Tier 0 landed, correcting this amendment:* pricing the 13
failures one by one shows **6 of them cannot pass in M2 at all**. Three need
`$listLocalSessions` (M4) *and* `$addFields` (M2.5), two need the expression
engine, and one needs a collation. The gate reads "0 fail among the seven
reachable", not "0 fail". The remaining seven, `$out` and `$merge`, need a
lock-model decision this amendment did not anticipate. They write to a
collection the pipeline is not reading, which conflicts with the dispatch
contract, the static lock table and `Collection.lock`'s one-at-a-time
invariant. This is the same objection that kept `$lookup` out of M2.5's first
cut, and the review did not apply it to the write stages. Both options are set
out in `docs/M2_DESIGN_REVIEW.md` §7. Nothing past Tier 0 is implemented until
one is chosen.

**Therefore M2 carries the refusals.** Every construct the engine does not
implement stops answering `0` and answers an error instead, with the code
measured against mongod: unknown accumulators, non-path expressions where a
path is expected, `$project` anywhere but last. This follows the `expectEvents`
change made before the free list in M1, and it is expected to push the
scorecard *down*. An unrecognised stage gets reported as a bug. An `$avg` that
returns `0` is a wrong result nobody notices. Without the refusals, the
sequencing above would leave silent wrong answers in place for a long time. It
is acceptable only because the wrong answers are removed first.

---

### Amendment A7: M4 splits in two, and its gate cannot run (amends the M4 row)

The M4 design review (`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md`) measured three
servers side by side: standalone mongod 8.3.7, a single-node replica set, and
this server. It found that the row is two milestones with different gates, and
the second gate cannot be reached until the first milestone is done.

**A standalone mongod has no transactions.** Every transaction command answers
IllegalOperation (20), "Transaction numbers are only allowed on a replica set
member or mongos". With retryable writes at their default, the driver refuses
client-side before the command is sent. Parity with a standalone and
transactions are therefore two separate projects.

**The gate cannot run, for two reasons.** The suites are not in `fetch.sh`;
this is the third milestone in a row whose gate was never fetched. Fetching
them would not help: of the 54 transaction files upstream, **zero** declare
topology `single`, and `run.js:479` answers topology questions with a hardcoded
`single`. The one sessions file written for a standalone requires server 5.0,
and this server reports 4.4, so it skips as well.

**M4 is the standalone milestone**, gated on a recorded `tests/spec/concerns/`
corpus. It covers:

- `commitTransaction`/`abortTransaction` answer IllegalOperation instead of
  CommandNotFound.
- `startSession` and `refreshSessions` are implemented. §6 below argued that
  CommandNotFound was correct because no driver calls them. That matched this
  server but not mongod, which answers `{id, timeoutMinutes: 30, ok: 1}`.
- `readConcern`/`writeConcern` are no longer accepted and ignored.

The last item is the same class of wrong answer as in M2, and it is the larger
half of the work. A client asking for `readConcern: snapshot` is currently told
it got one, and a client asking for `w: 2` is told two nodes acknowledged.
There is one node. The pinned scorecard is expected to move: 39 crud files
mention `writeConcern` and 8 mention `readConcern`, and all of them pass today
partly because the server ignores it.

**M4.5 is the replica-set advertisement and transactions**, and its order is
forced. Advertising `setName` makes the driver attach `txnNumber` to *every*
write, because only the topology was holding retryable writes back.
`reject_bad_session_fields` refuses `txnNumber`, correctly. So the first
effect of the advertisement is that every write to this server fails. The
order is:

1. retryable writes (a persisted `(lsid, txnNumber) → result` map, 35
   upstream files);
2. the cluster clock;
3. the advertisement;
4. transactions;
5. the suites, plus a `--topology` option for the runner.

24 of the 44 transaction files (104 cases) need no failpoint and are the
reachable target. The other 20, and 6 of the 10 convenient-api files, need
`configureFailPoint`, which this server does not have.

**The isolation on offer is not mongod's.** The COW in this engine serves the
checkpoint, not readers: `page_mut` rewrites the node's page id in place, so
there is one live version of the tree, and readers are excluded by the
collection lock, not by versioning. There is no MVCC to build snapshot
isolation on. A single-node engine can instead offer something *stronger and
narrower*: serialise write transactions behind one mutex, buffer their writes,
apply at commit. Conflicts then cannot occur, so WriteConflict and the
`TransientTransactionError` retry loop are implemented but never needed. This
does not give a stable read snapshot against concurrent non-transactional
writers, which mongod measurably does give. It is recorded as a divergence to
be measured against `isolation.json`.

**Overturned, 2026-08-13; the amendment is kept to record that.** Two
paragraphs above describe the server as it was then. Now `readConcern:
snapshot` is accepted and honoured, and there *is* MVCC to build it on:
`src/versions.zig` names the versions the slab was already keeping, a
transaction takes a snapshot when it opens, and `isolation.json`'s "two
transactions" case is green. Conflicts do occur: a write-write conflict is
answered at the write with WriteConflict and its retry label.
`docs/M4_5_MVCC_DESIGN_REVIEW.md` replaced this reasoning, and §6's M4.5 entry
tracks where each part of it ended up. The *ordering* argument, which was the
amendment's main subject, still holds.

### Amendment A8: the pager grows a second backing, for a browser (amends D4, adds to the C API row)

Not a milestone and not on the M5–M9 path. A demonstration surface: the engine
compiled to `wasm32-wasi` and driven from a browser tab, with a tutorial over it
(`web/`). Recorded here because D8 and D9 require a decision to be written down
before it is relied on, and because it changed `src/pager.zig`, which D4 pins.

*2026-11-05: the browser tutorial is removed* (`web/`, `zig build tutorial`,
`zig build wasm`). The `.buffer` backing and `src/wasm.zig` stay: they are the
single-node simulator's engine (`zig build sim`), and the WASI host moved to
`tests/wasm/`. The demonstration surface is now the cluster simulator's
`--viz` page (`tests/sim/README.md`). The paths below are as they were then.

**The engine needed one change, and its shape is the decision.** `src/pager.zig`
now has two backings. `.mmap` is unchanged and remains the only supported
deployment. `.buffer` replaces the mapping with one heap allocation and pwrites
the range that `msync` would have published. It exists for wasm32, which has
neither mmap nor an MMU, because linear memory *is* the address space. Eight
`std.posix`/`std.c` call sites moved behind five seam functions.
`default_reserve_bytes` drops from 64 GiB to 256 MiB there, because under
`.buffer` the reservation is a real allocation inside a 4 GiB linear memory,
not free address space.

**The substitution is exact.** Nothing in the pager depends on writeback of a
range it never flushed: `sync` flushes `[0, allocated_bytes)`, `publish`
flushes the watermark slot explicitly, and recovery is
`image + replay(seq > watermark)` under either backing. `.buffer` is if
anything the stricter of the two. Losing the process loses every page no
`publish` covered, which is the power-loss case `publish`'s ordering exists
for, and a case a `kill -9` cannot produce.

**One difference between them, found by measurement.** Under `.mmap` a
`MAP_SHARED` store is visible to anything that later reads the file, with no
`msync` at all, so the data file's header was readable from the moment it was
written. Under `.buffer` it was not. A database created and then killed before
its first checkpoint reopened as `error.InvalidDataFile`, which breaks ground
rule 4 (the database must always open). `write_header` now flushes its one
page. The guard lives in `web/tools/shim-test.js`, not in `pager.zig`, because
the test in `pager.zig` is mutation-checked *vacuous* on a native target: with
the flush removed the native suite stays green, since under `.mmap` the header
is in the file either way.

**Two 32-bit portability bugs also surfaced.** They were latent because nothing
had built this for a 32-bit target before. `usize` is `u32` on wasm32, and
`commands.zig` added a `u64` skip to a `u64` limit and assigned the result to a
`usize`, and sliced by a `u64`. Both type-checked only because the two widths
were equal. Neither was a behavioural bug on a 64-bit target, and neither is
now.

**The gate compares bytes, not behaviour.** `tests/wasm/wire-diff.js` sends the
same command documents to the wasm engine and to `zig-out/bin/multiforadb` over
a socket and compares the reply *frames*. It masks only `cursor.id`, and asserts
that it differs: `cursor.Store.init`'s random nonce is what stops a stale
`getMore` from reading a recycled slot, so that field must differ. All 24
commands, including the error replies, are identical.

**Not a deployment.** The browser target is a demonstration surface and carries
no durability guarantee. `.buffer` must never be cited as one. `src/wasm.zig`'s
export surface is a *preview* of the C API row at the end of §3, shaped so that
row can reuse it: a handle, bytes in, bytes out.

---

## 3. Milestones and gates

| # | Milestone | Scope | Gate |
|---|---|---|---|
| M0 | **mmap + WAL foundation** | data file format, page/extent allocator, mmap slab + B+tree arena, copy-on-write + page free list (A1/A2), watermark/replay, checkpoint (= compaction repurposed), leaf payload → slab offset (A3), drop docs hashmap, churn measurement | D7 (6 items) |
| M1 | **Cursors + wire polish** | getMore / killCursors / batchSize; server-side cursor state with idle timeout; sessions plumbing (lsid accepted) as drivers send it; hello advertisement updates; **`moreToCome` on requests** (see the bug below); command-monitoring assertions in the spec runner | crud spec suite green; e2e green |
| M2 | **The `aggregate` command surface** | `$out` and `$merge` (7 of the 13 failures), and refusing every pipeline construct the engine does not implement instead of answering `0` (amendment A6). The other 6 failures are blocked on M2.5, M4 and M8; see `docs/M2_DESIGN_REVIEW.md` §7 | `aggregate-*.json`: 0 fail among the 7 reachable cases |
| M2.5 | **The aggregation engine** | expression evaluator, per-stage document iterator, the accumulators, `$unwind`; `$lookup`/`$facet` explicitly out of the first cut (amendment A6) | a purpose-built stage corpus, every expectation measured against mongod |
| M3 | **Update operators + index types** | `distinct` (**done**); positional paths refused, not applied destructively (**done**); `$`/`$[]`/`$[<ident>]` + `arrayFilters`, logical operators inside a filter included (**done**); $setOnInsert, $addToSet, $mul, $min/$max, $pop, $pullAll, $currentDate + `$push`'s modifiers, `$sort`'s full grammar included (**done**); pipeline-style updates (**done**); partial indexes (**done**); hashed indexes (**done**); the implication test that lets a partial index serve a read (**done**); the update path's creation rules (**done**); key-pattern directions (**done**). **Row closed** | `tests/spec/positional/` 0 fail (69), `tests/spec/operators/` 0 fail (275, re-measured 2026-08-14; the row first recorded 167) and `tests/spec/indexes/` 0 fail (78), all recorded from mongod: **green**. The named gate covered none of the three (see below). Remaining crud coverage; e2e3/e2e4 green |
| M4 | **The standalone server** | `commitTransaction`/`abortTransaction` refused as mongod refuses them (**done**), `startSession`/`refreshSessions` implemented (**done**), `readConcern` and `writeConcern` validated instead of accepted and ignored (**done**), per amendment A7. **Row closed** | `tests/spec/concerns/` **57/57**. Re-recorded against a replica set once M4.5's advertisement landed. It carried four deliberate reds (`readConcern: snapshot`) until M4.5's MVCC row added snapshots. The pinned scorecard did not move either time; §6 explains why that was unexpected |
| M4.5 | **Replica-set advertisement + transactions** | retryable writes first (the advertisement turns them on), then the cluster clock, the `hello` change, transactions, and the suites (amendment A7). The retryable-write half is reviewed in `docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md` and lands *with* the advertisement, not before it | a **raw-wire corpus** for retryable writes, then the 104 failpoint-free cases in `source/transactions/`. The corpus is raw wire because 31 of the 35 upstream files need a failpoint and none runs on `single`, and the driver owns `txnNumber`, so `run.js` cannot express a retry |
| M5 | **Change streams** | the harness first, because the suite saw nothing (**done**); the design review, which removed this row's original parenthesis (**done**); the feed, published by the write path (**done**); `$changeStream`, the cursor that survives an empty batch, the waiting `getMore`, `postBatchResumeToken`, drop→invalidate, `$match`/`$project` over events and `updateDescription` (**done**). **Row closed** | change-streams suite **22 pass, 0 fail**, from 0 pass / 21 fail. It stood at 20/0 until `renameCollection` landed and closed the last two reachable cases. The runner was first validated at 44/0 against mongod 8.3.7, then at 47/0 once it supported the `rename` operation |
| M6 | **Admin/ops commands** | dbStats (**done**), collStats (**done**) and the `$collStats` stage beside it, which is what `db.c.stats()` sends (**done**); listDatabases' `nameOnly`/`filter`/`authorizedDatabases`, which were accepted and ignored (**done**); serverStatus, ping, buildInfo and dropDatabase durability were already in place. **Row closed** | `tests/e2e/mongosh-smoke.js` **28/28, and 28/28 against mongod**; `tests/spec/admin/` 58 pass with one deliberate red (the filesystem fields, see §6); e2e green |
| M7 | **Auth** | SCRAM-SHA-256 (**done**), `createUser`/`dropUser`/`usersInfo` durable through their own log record (**done**), `--auth` and the dispatch check (**done**); roles are **refused**, not stored unenforced, and SHA-1 is derived but not offered. **Row closed** | `tests/e2e/auth.js` **23/23**. The gate is local because the upstream suite cannot grade a server: `source/auth/tests/` holds an OIDC file that needs a provider and a connection-string file that tests how a *driver* parses a URI |
| M8 | **Collation** | The row's original claim was wrong. It read "refused", but measurement showed collation was **accepted on every command and thrown away**: `{locale: "en_US", strength: 2}` answered `ok` and compared bytes. Now the dispatch refuses it. The dispatch sees every command, including the per-statement collations in `update`/`delete`/`createIndexes` that a top-level check missed. `{locale: "simple"}` is accepted because it *is* byte comparison, and no other field may accompany it. A real ICU subset is **not** in this row and is not planned: the comparator, the sort and the index key encoder would each have to carry it | the scorecard's collation rows now record a refusal with a reason instead of a wrong count; 244 → 243 pass. The lost case counted an exact match where the collation could not change the answer |
| M9 | **OP_COMPRESSED** | zlib, negotiated in `hello`/`isMaster` and applied by the transport, not the dispatch, so no command handler sees compression (**done**); snappy and zstd are **refused symmetrically**: not offered in the handshake, and answered with an error if a client sends one anyway. **Row closed** | the official driver on `compressors=zlib` inserts, counts, reads by `_id` and round-trips a 2 KB field over OP_COMPRESSED both ways; `offered zlib+snappy -> ["zlib"]`, `offered snappy+zstd -> []` |
| - | **C API** (after M9 or when demanded) | stable C surface over the engine, the seam kept since D1: ten functions, a BSON command document in and a BSON reply document out (**done**); the handle single-threaded and the reply borrowed (**done**); the TTL and cursor sweeps handed to the host, because they are `server.zig`'s fibers and not engine state (**done**); `renameCollection`-style typed helpers and a cursor iterator **refused**: a cursor here is a `getMore`, and a second command layer would drift from the first. Reviewed in `docs/C_API_DESIGN_REVIEW.md` before any code. **Row closed** | The row asked for "C smoke tests", which is the smaller part. `tests/capi/smoke.c` has **38 checks** on what a diff cannot see (handles, the borrowed reply, the two error channels, TTL, cursor reaping). `tests/capi/diff.c` sends **24 commands** through the library and through a real `zig-out/bin/multiforadb` over TCP and compares the reply *bodies* byte for byte, masking only `cursor.id` while asserting it differed. Both are mutation-checked |

### Current work queue: production readiness

*Requested by the owner on 2026-12-17.* An ordered work list, not a milestone.
It does not change the v0.1.0 bar or the 2026-12-02 decisions at the end of
"Active major step" below; only the RC rows belong to that track. Before
RC-SIM the owner names the candidate SHA and its scope (which other rows land
before it); this queue proposes neither. *Named 2026-12-17* (the decisions
after the 2026-12-02 ones): the scope is the current tree plus FIX-PROJ and
FIX-FEED, `$redact` and `$graphLookup` included, and the SHA is fixed once
those two rows land. The
historical rows, decisions, amendments and §6's known deviations stay as
recorded. Every row follows ground rules 1-2 (A/B on one harness;
mutation-check a new invariant test). A row closes when its acceptance holds,
with the evidence recorded beside it. A mismatch AUDIT finds gets its own new
FIX row.

| ID | Pri | Needs | Work | Accepted when |
|---|---|---|---|---|
| RC-SIM | 1 | FIX-PROJ, FIX-FEED; then the SHA (owner, 2026-12-17) | Establish the seed CI state of the candidate SHA the owner named. `ci.yml` runs `cfo.js --smoke` (seeds 1-16) and `--cluster --smoke` (1-16 and 38) with determinism checks on every push; `vopr.yml` runs random seeds nightly. This queue was written without CI access, so the current result is unverified | the push CI and nightly VOPR results for that SHA are cited here; every failing seed has its reproduce command and is fixed, or the owner lists it as a known limitation; if the SHA changes, CI is rerun and cited for the new SHA |
| RC-HOST | 1 | FIX-PROJ, FIX-FEED; then the SHA (owner, 2026-12-17) | The owner runs `deploy/verify-systemd.sh` as root on a systemd host, built from the candidate SHA the owner named. Since 2026-12-17 that host is a separate VM, not a development machine | for that SHA, a successful run's output is committed under `tests/e2e/results/`, and the "Stable v0.1.0" text records the system-account lifecycle as verified; a failed run is recorded and the row stays open; if the SHA changes, the run is repeated for the new SHA |
| RC-TAG | 1 | RC-SIM, RC-HOST | Gate and sign `0.1.0-rc.1` only, on the owner's SHA. The sources already say `0.1.0-rc.1`. This row used to read "the same SHA is then promoted to `0.1.0`" (the 2026-12-02 decisions) and asked for an owner decision, because `tools/release.sh:113` requires the versions in the sources to equal its argument. Decided 2026-12-17: stable `0.1.0` is a new commit that changes only the version and release metadata, and every gate below is repeated on it | for that SHA: fresh Fast/Safe units, the e2e, crash and cluster gates, scorecard and benchmark re-recorded (D9); `tools/release.sh` dry run, then a signed `v0.1.0-rc.1` tag and `SHA256SUMS`; `install.sh` verifies the published assets with the independently supplied key |
| FIX-PROJ | 2 | - | First available fix. `$project: {_id: 0, n: <expression>}` answers every field plus `n`; mongod answers only `n` (§6, the `$graphLookup` entry). First probe which expression forms trigger it and whether `find`'s projection shares it | a `tests/spec/aggregate/` case recorded from mongod 8.3.7 by `record.js` (for example `{_id: 0, n: {$add: ["$a", 1]}}` over `{_id: 1, a: 1, b: 2}`) fails before and passes after; reverting the fix turns it red; the `sources/graphlookup.json` case written as two projections can become one; `zig build`, `zig build test` in Fast and Safe, `run.js --suite-dir tests/spec/aggregate` and `e2e.js` pass |
| FIX-FEED | 2 | - | A change event the Engine cannot allocate is dropped so the write succeeds, and a stream reading past it is not told (§6, "History that cannot be allocated") | an injected allocation failure for one event makes every stream whose range covers it fail with an error instead of skipping it; the chosen code and its reasoning are recorded; the test is mutation-checked; upstream change streams stay 23/21 and `cluster.js` passes |
| AUDIT | 2 | - | Amendment A6 as a differential: send the constructs this server *accepts* (commands, options, stages, operators) to it and to mongod 8.3.7 and compare. FIX-PROJ is the class it hunts: a wrong answer, not a refusal | a committed harness and result file name every construct compared; each mismatch becomes a FIX row here or a §6 deviation; none is left unclassified |
| IDX | 2 | - | B+tree page damage is not detected (v0.1.0, "What is explicitly out"). Add test-only corruption injection, a `validate` command (absent today) and an index rebuild path. No on-disk format change: page checksums wait for their own design review (D8) | injected damage is reported by `validate`, naming collection and index, without a crash; the database still opens (ground rule 4); after a rebuild the index answers as a collection scan does on the same corpus |
| RESTORE | 3 | - | Rehearse README's procedures end to end: the stopped-file pair, a member's `.repl` directory, `mongodump`/`mongorestore` | one script restores each kind into a fresh directory and compares documents, indexes, users and grants with the source; a restored member rejoins; restore time and size are recorded |
| BACKUP | 3 | RESTORE | Online backup: D6.6's `backup` command (checkpoint, consistent snapshot, copy), after a design review with the owner | under continuous inserts the restored copy passes RESTORE's checks with no holes (README measured 98,306 with a file copy); `kill -9` during a backup leaves the source opening cleanly |
| UPGRADE | 3 | RESTORE | Format 2 is checked by strict equality and there is no in-place upgrade (README). Define and test the format 1 → 2 path (a 0.1.0-beta.1 file) and the way back | a gate upgrades a format-1 database to format 2 by the documented path and passes RESTORE's checks; rollback to the old binary is tested (its refusal, then restore from the pre-upgrade backup); the gate is repeated for every later format change, and none ships without it |
| OPS | 3 | - | Metrics an operator alerts on: per-command latency, checkpoint/WAL/fsync time and size, free disk, cursors and sessions, replication lag | each metric is exposed (`serverStatus` or a surface the owner picks) and a test moves it with a real event; the list is documented with units |
| SEC | 3 | - | One reviewed secure profile: `--auth`, `--bootstrap-user`, the TLS gateway, a private bind, key-file and unit hardening | a gate starts the server with the profile and checks each claim (unauthenticated commands refused, no unauthenticated `createUser`, the network-bind warning); what the server cannot enforce is listed as operator duty in `SECURITY.md` |
| LATENCY | 4 | OPS | The pauses in CHANGELOG's known limitations (24 s fsync stall, unpaced scratch write-back, ~1 s follower fsyncs, 5.7-9.0 s maxima, ~0.5 s majority batch) and the single-node checkpoint pause | each change is an A/B on `cluster-snapshot-scale.js` or a single-node harness, recording p50/p99/max; thresholds are proposed with the data and set by the owner |
| HA | 4 | OPS, RESTORE | Failover and member replacement as an operator runs them: real processes, a killed leader, a partition, a full disk on one member. Dynamic membership stays refused (115) unless the owner decides otherwise | a script records election time, and a checker over the client log finds no majority-acknowledged write lost; a runbook replaces a member through initial sync and has been executed once |
| SOAK | 5 | OPS, RESTORE, SEC, HA | Pilot criteria, proposed here for the owner to accept. No results exist | proposed: a continuous mixed workload on one node and on three members under the SEC profile, for a duration the owner sets; zero unexplained crashes; zero acknowledged writes lost (checker); no unexplained monotonic growth of RSS or file size; OPS metrics archived; RESTORE passes at the end |
| P3-TAIL | 6 | every Pri 2-3 row | Every name in the "Left" list of P3's row in "Phase two" below, after reliability. `$geoNear` waits for geo indexes (§1, out of scope); names with no meaning on a single node stay refused | each implemented stage is measured against mongod 8.3.7 in `tests/spec/aggregate/`, as the earlier stages were |

**Can start now, in parallel:** FIX-PROJ, FIX-FEED, AUDIT, IDX, RESTORE, OPS
and SEC; RC-SIM and RC-HOST (owner) once the owner has named the SHA and
scope. RC-TAG waits for RC-SIM and RC-HOST; the Needs column orders the rest.
Since 2026-12-17 FIX-PROJ and FIX-FEED come first: the RC's SHA is fixed after
them.

### Amendment A9: keep the replica-set advertisement (answers P0)

P0 asked whether `--repl-set` should stay advertised by default. The question
rested on an unchecked claim in this plan: that the server tells a client "your
write will survive a failover" when it cannot fail over. **Measured against
mongod 8.3.7, that claim is wrong.** A single-node replica set cannot fail over
either. That is what the reference container in this repository runs, and it is
the standard way to get transactions and change streams on one machine.
`setName` does not promise redundancy. In driver-visible terms it promises five
things:

| what the advertisement implies | here |
|---|---|
| sessions carrying a `txnNumber`, and retryable writes deduplicated by it | implemented, and durable since the statement key landed on the log record |
| transactions | implemented (M4.5) |
| change streams | implemented (M5), over an in-memory feed |
| causal consistency: a cluster clock and `afterClusterTime` | implemented (M4.5) |
| the introspection surface: `replSetGetStatus`, `replSetGetConfig`, `local.oplog.rs`, `local.system.replset` | **was missing entirely** |

**Why not option B (drop the claim).** It would remove features that work. A
standalone mongod started for this measurement refuses a `txnNumber` with **20**
("Transaction numbers are only allowed on a replica set member or mongos"),
`$changeStream` with **40573**, and `afterClusterTime` with **20**. Four of the
five rows above would stop working, and the claim is not false about any of
them.

**Why not option A (build the set).** That is P4, larger than M0 through M9
together. P0 only decides whether it is wanted. It is wanted, it is not next,
and the advertisement does not depend on it.

**Why option C, and how its objection is answered.** The plan's objection to
"keep the claim and qualify it" was that no `hello` field says "I am a set of
one that cannot fail over", so the qualification could only live in
documentation a driver never reads. The measurement answers this. The gap is a
list of namespaces and commands, and each one either answers correctly or
refuses. The qualification is in the server's behaviour, where a client meets
it.

**What the decision required, and what the measurements found:**

- **`local.oplog.rs` answered zero documents.** A namespace nobody created
  reads empty, and the advertisement defines this one. A monitoring tool that
  measures replication lag from the newest oplog entry saw no lag. A client
  tailing it waited forever. An insert into it was **accepted**. mongod cannot
  be in this state: a set always has an oplog and a standalone does not
  advertise one. So there is no mongod answer to copy for the read, and A6
  decides it: the read is refused, with a message saying which kind of gap it
  is. The write refusal matches mongod exactly: **73** and its message. Under
  `--repl-set ""` the namespace is ordinary again and reads empty, as on a
  standalone mongod.
- **`replSetGetStatus` and `replSetGetConfig` answered 59, CommandNotFound.**
  Both can be answered correctly for a set of one: one member, which is the
  primary, in state 1. Both are implemented. Fields that need an oplog
  (`optimes`, `lastHeartbeat`, `syncSourceHost`) are left out on purpose: a
  fabricated `optime` of zero reads as "no replication lag" to a monitoring
  tool, the same wrong answer as the empty oplog. Under `--repl-set ""` they
  answer **76**, "not running with --replSet", measured from a standalone.
- **`--repl-set ""` gated nothing.** The flag changed `hello` and nothing else,
  so a client could open a transaction on a server that had just said it was
  not a set. The constant `not_a_replica_set_txn` had been in `commands.zig`
  since M4 and was **unused after M4.5 removed the gate**. It is used again: 20
  for the transaction surface, 40573 for `$changeStream`. `afterClusterTime`
  already answered 20 correctly.
- **Eight unit tests exercised set-only features against a context that said
  it was not a set.** `test_ctx` left `repl_set` null, so the tests modelled a
  standalone while testing transactions and retryable writes. They passed
  because nothing enforced the check in that direction. The context now
  defaults to what the binary starts as, and the three tests that test a
  standalone set it explicitly.

**What remains untrue about the advertisement.** There is no oplog, so a change
stream cannot resume across a restart, and `startAtOperationTime` before the
feed's window is refused (§6 has the change-stream review that established a
feed cannot be rebuilt from a WAL). There is no secondary, so `w: 2` is refused
with **100**, "Not enough data-bearing nodes", which is mongod's answer on the
same configuration. There is no election, and `replSetStepDown` and the rest of
the reconfiguration surface are absent. Apart from named time zones, this list
is the shortest it has been, and every item on it is a refusal, not an empty
answer.

**Sequencing is unchanged.** P1 → P2 → P3, with P4 last. The answer to P0 does
not schedule P4. It removes the reason to schedule it first.

### Toolchain migration: Zig 0.17.0

*Requested 2026-10-12.* The checkout uses mise to select Zig 0.17.0. CI,
Docker, the source installer and the package manifest use the same version.
Earlier design notes and benchmark records keep their 0.16 references as
historical evidence. The deployment decisions are unchanged. Moving the
compiler does not implement P1, P2 or P4.

The migration replaces the removed array-repeat operator with `@splat`, and
adopts the new enum backing conversions, build argument forwarding, formatter
paths and `BufferFirstAllocator`. Optimization modes are now spelled `fast`,
`safe`, `small` and `debug`. Raw POSIX operations use the system layer, so the
Linux server stays static and safety builds still protect the stable mmap
image. The concurrent gate exposed an existing catalog/collection lock
inversion: `lock_collection` held the collection while reacquiring a shared
catalog lock, so another creator could hold the catalog and wait for that same
collection. Creation now keeps the catalog exclusive until the command releases
the collection, and returns the lock mode it holds to dispatch for cleanup. The
regression test fails when the old downgrade is restored in an isolated mutant.
The Node WASI host also translates absolute virtual paths relative to its
preopen, because Zig 0.17's opening flags no longer accept the old absolute
form. Verification results are in
`tests/e2e/results/zig-0.17-migration.txt`. The beta release goal is separate
from this compiler migration. Source installation reads the archive's compiler
pin before downloading Zig, so the earlier 0.16 tags still build.

### Phase two: what the compatibility work did not build

**Current status, 2026-10-31:** P0, P2 and P4 are complete. Snapshot-based
journal compaction is the active follow-up. Member recovery, test-triggered
local compaction and authenticated snapshot-plus-tail initial sync are
implemented in the worktree. Automatic retention and configuration have a first
live gate; their final acceptance gates are still open. P3's tail and stable
v0.1.0 are open, and native P1 is deferred to the gateway model. The argument
below records why phase two was opened, and its claims about missing subsystems
describe that starting point. The milestone table is the current authority.

Every row above is closed and the pinned corpora are green. That measures one
thing: whether this server answers what mongod answers. It says nothing about
whether the server is safe to run. Three subsystems were missing entirely, each
the size of several closed rows, and two of them each block a network
deployment.

**The first decision was whether the advertisement stays.** This server calls
itself a replica set (`--repl-set`, default `multifora`), and drivers depend on
that: it makes every driver enable retryable writes and offer transactions.
Behind it there was one node, no oplog, no secondary and no election.

*This paragraph used to continue: "A client is therefore told 'your write will
survive a failover' by a server that cannot have one." **That was factually
wrong.** Amendment A9 records the measurement that corrects it: a single-node
replica set cannot fail over in mongod either. P0 is answered there: the
advertisement stays.*

| # | Milestone | Scope | Gate |
|---|---|---|---|
| P0 | **The advertisement, decided** | **Answered: the advertisement stands.** Everything it implies that a one-member set can deliver is delivered. Amendment A9 has the reasoning and the obligations that followed: `replSetGetStatus`/`replSetGetConfig` implemented, `local.oplog.rs` refused instead of read as empty, and `--repl-set ""` gating the set-only surface as a standalone mongod gates it. **Row closed** | the decision, recorded as amendment A9 with the measurements behind it; the enforcement covered by a mutation-checked test |
| P1 | **TLS** | **Deferred.** The deployment model is documented in its place (see the v0.1.0 row below). Two claims in the original row were wrong and are corrected there: "every credential crosses the wire in clear" (SCRAM sends a proof, not a password; `createUser`'s `pwd` is the one credential that does), and the gate's demand for channel binding (mongod offers no `SCRAM-SHA-256-PLUS` at all, so `src/auth.zig:232-237` refusing `p=` already matches mongod). The row stays open because every document and every query crosses in clear. Server-side certificates first; client certificates and `MONGODB-X509` are their own row | a driver connecting with `tls=true` and a self-signed CA, and the same e2e matrix over TLS. The channel-binding clause is **struck**: it asked for a mechanism mongod does not implement |
| P2 | **Authorization (done, 2026-10-13)** | Five built-ins, durable normalized grants, updateUser, fail-closed dispatch, pipeline namespaces, principal-owned cursors/sessions and fresh transaction privilege checks including empty reads. Legacy empty grants are not promoted; local maintenance migration is documented. Unsupported roles and auth-catalog collection views are refused | tests/spec/authorization: 522/522 role/command/database outcomes from mongod 8.3.9; 21/21 standalone security observations; replica-set 27 reference matches + 4 intentional stricter revocation outcomes; 10 persistence checks; fast/safe, existing e2e/spec, mutation and A/B evidence in tests/e2e/results/authorization-20261013.txt |
| P3 | **`$expr` and the aggregation tail** | **Most of the way.** `$expr` is implemented and shares the aggregation evaluator. The tail was counted, then closed family by family: **117 of mongod's 154 expression operators and 26 of its 39 stages**, up from 19 and 19. Done: the string, array, arithmetic/trigonometry, conversion and date families, plus `$sortByCount`, `$bucket`, `$bucketAuto`, `$sample`, `$unionWith`, `$redact` and `$graphLookup` (top level only; refused inside `$facet` and `$unionWith`). §6 records what measurement found in each family. It found real bugs: the arithmetic operators accumulated in an `f64`, `$switch`'s refusals were wrong in eight of ten shapes, and every `$expr` refusal inside a `$match` answered "internal error". Left: `$setWindowFields`, `$documents`, `$densify`/`$fill`, `$geoNear` (needs geo indexes), `$indexStats`, `$listSessions`/`$listLocalSessions`, and the five Atlas or sharding names that have no meaning on a single node | done: the count, then a corpus per family recorded from mongod on the M2.5 pattern. `tests/spec/aggregate/` is **1084 cases, 0 fail**, from 70 |
| P4 | **Replication** | **Done, 2026-10-25, for MultiforaDB members** (`docs/P4_CLUSTER_DESIGN_REVIEW.md`). `--repl-set NAME --key-file FILE` makes a real member: `replSetInitiate`, Raft over the retained journal (persistent term/vote, exact `(index, term, checksum)` log matching, a current-term no-op before writes), authenticated peer transport, a follower applier that applies committed outcomes, rollback by rebuilding the Engine from the journal, resync of a wiped member, a primary that steps down without a majority, `replSetStepDown`/`replSetFreeze`, `w: N`/`majority` waits with `wtimeout`, `majority` reads at the commit point, `linearizable` and `afterClusterTime` on any member, primary-only TTL, change streams on every member, and the driver-facing `hello`/state-change codes/error labels. The original row asked for an oplog, secondaries, initial sync, elections, read preference routing and a `w: 2` that waits. All are delivered, with the journal as the oplog. Without `--key-file` the single-node advertisement is unchanged | **met.** `configureFailPoint` (`failCommand`, `onPrimaryTransactionalWrite`, `failGetMoreAfterCursorCheckout`, `stopReplProducer`) behind `--enable-test-commands`; `node tests/spec/run.js --topology replicaset` on three members. Retryable writes **109 pass / 1 fail** (34 of 35 files clean) and transactions **132 / 15**, against a three-member mongod 8.0.4 under the same runner at 110 / 1 and 132 / 15 **with identical failing-case lists**. The failures come from the driver's own command shapes. `tests/e2e/cluster.js`: **81 pass / 0 fail across 17 sections**, reverified at `acc382b` on 2026-10-29; its invariants were mutation-checked in the recorded implementation gates |

**P4 implementation history, 2026-10-13 through 2026-10-26.** The paragraphs
below keep the intermediate gates and limitations of each step. Statements that
transport, consensus or live application are still open are historical. The
closure and member-apply integration at the end of this history supersede them.
Pinned snapshot bases and journal compaction remain open in §6.

**P4 entered preparation on 2026-10-13**, at the human's request after beta.
The P3 tail remains open. `docs/P4_REPLICATION_DESIGN_REVIEW.md` is a proposal,
not an approved consensus protocol. On 2026-10-13 the human chose **MultiforaDB
members only**: real mongod is a reference, not a peer.
`tests/spec/replication/reference.js` records twenty groups on three mongod
8.3.9 members, including driver failover, rollback, majority retry/transaction
history, losing-branch history replacement, stream resumption, and initial sync
with concurrent data/index/grant changes. These are reference observations, not
MultiforaDB replication passes. The durable/apply pause probe is still
inconclusive. The majority-survival check is verified by fault injection.

The isolated version-one journal framing is in `src/repl_journal.zig`: bounded
buffers and files, identity, ordered term/index, checksummed complete outcomes,
fsync coverage and torn-tail recovery. Its twelve unit tests, two SIGKILL cases
and two invariant mutations are the foundation gate, not multi-node replication
passes. On 2026-10-14 `src/repl_outcome.zig` added a versioned resolved-outcome
codec: twelve mutation kinds, stable UUIDs, per-operation times,
post-images/update descriptions, catalog/security changes and complete
retry/transaction results. Thirteen codec tests and four combined SIGKILL cases
cover its validation and atomic framing. These layers are isolated from the
wire surface. Outcome capture/application, dual-file recovery, transfer,
initial sync and quorum were still open at this point.

`src/repl_state.zig` persists term/vote and a nominated commit anchor by
atomically replacing a 128-byte snapshot. Eleven unit tests, three more SIGKILL
cases (seven combined) and two mutations cover vote uniqueness and
fsync-before-publication. `src/repl_ledger.zig` couples those files: exact
locally durable commit binding, anchor validation before torn-tail repair,
protected suffix truncation and fail-closed reopening. Five more journal tests
and eight ledger tests cover the local invariants. Three more suffix SIGKILL
cases bring the combined crash gate to ten. A derived sparse index bounds lookup
reads without changing either disk format. Elections, quorum proof, Engine
application/rollback and peer transfer were still open. The state commit
`3bfcee4` is SSH-signed, pushed and fully green in CI 1951. Evidence for the
state and coupling layers: `tests/e2e/results/p4-state-20261014.txt` and
`tests/e2e/results/p4-ledger-20261014.txt`. Existing beta database formats are
unchanged.

`docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md` proposes the concrete Engine
protocol: one atomic outcome redo unit, a checkpoint-bound applied anchor, a
pinned committed base and staged branch repair. The human approved this
direction on 2026-10-14 ("yes, go ahead"), and Engine integration follows that
protocol. New recovery observations are in
`tests/spec/replication/recovery-reference-20261014.json`. They are reference
measurements, not MultiforaDB multi-node passes. The expanded snapshot/stream
reference is in `tests/spec/replication/snapshot-stream-reference-20261014.json`:
the freshly synced node keeps UUIDs, indexes, credentials and committed
transaction state, but answers 217 for the older retry result and 286 for the
older stream token. Snapshot migration must preserve incomplete history safely.
It must not re-execute it or silently return an empty stream. Initial
sync/history retention and the index build commit quorum are still
implementation work.

The first Engine integration persists collection UUIDs in an explicitly opened
experimental materialization (WAL/catalog v2), bound to cluster/member/generation
and the pager's generation UUID. Eight unit tests and three Engine SIGKILL cases
cover WAL-only restore, durable checkpoint before WAL truncation,
post-truncation restore, rename/recreate and physical rebuild. The combined
crash gate has thirteen cases. The CLI and C API keep v1, and no follower
serving mode is enabled. Full outcome redo, applied-anchor binding, strict
history/index restoration, committed rollback roots and journal-driven recovery
were still open. Evidence: `tests/e2e/results/p4-engine-identity-20261014.txt`,
including invariant mutations and a same-harness standalone A/B against
`2fc45b2`. The benchmark now requires a loaded ObjectId hit and real changes.
Historical miss/no-op rows are not treated as equivalent to these
measurements. No new phase8 baseline is claimed.

The next integration slice is `Engine.open_recovery`: journal-bound startup
recovery in an explicitly opened experimental WAL/catalog v3. Each redo record
carries one complete outcome, its exact journal anchor and its generation. All
twelve action kinds apply their resolved effects. Retry results and committed
transaction replies are restored strictly. The applied anchor is part of the
same checkpoint catalog as documents, indexes, UUIDs, users and history. A
handle is returned only after the whole locally durable journal prefix is
recovered. Unsupported catalog options, conflicting history, foreign
generations and missing or mismatched journal anchors prevent opening. Ordinary
live mutations are refused in this mode. Three more SIGKILL boundaries cover a
torn transaction redo, its completed WAL fsync before private application, and
checkpoint/truncation. The combined gate has sixteen cases. This gives startup
visibility atomicity: application may allocate and fail while the Engine is
still private. After this slice, live publication, pinned rollback roots,
staged generations, directory durability, outcome capture, transport and
consensus were still open. The default server/C API v1 and the earlier
identity-only v2 are unchanged. No multi-node pass or quorum is claimed.
Evidence: `tests/e2e/results/p4-engine-redo-20261014.txt`. Format and scope are
specified in `docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md` §8.

On 2026-10-15 `src/repl_apply.zig` added experimental serialized **live
document application** under the approved protocol. All four document actions
and the complete retry/transaction history are prepared before the journal
fsync. One whole redo/fsync follows, then publication that cannot fail, behind a
reader barrier. Sequential unique constraints, repeated document effects,
sticky multikey state, slab/index/COW and history capacity are resolved first.
Existing session rows and buffers are reused. If persistence is uncertain,
reads, writes and checkpoints are fenced until reopen. An applied Engine cannot
be reused on a different journal branch. Catalog/security actions and open
transactions are refused before persistence. The server and C API do not enable
this library API. It does not capture commands, publish MVCC/change-feed
history, acknowledge quorum or repair branches. Experimental v3 compaction is
refused. Eleven new tests bring Fast/Safe to 445 pass / 1 skip. Five live
SIGKILL boundaries bring the combined crash gate to 21/21. Fourteen runtime
mutations cover durability, preallocation, history, uniqueness, fencing and
reader visibility. Evidence and same-harness measurements:
`tests/e2e/results/p4-engine-live-20261015.txt`. Protocol and limitations:
recovery review §9. General catalog/security publication, command integration,
pinned rollback roots, generation installation, peer transfer and consensus
were still open. This step did not close P4 or change the beta release.

**P4 closed on 2026-10-25**, under the human's instruction to do the whole row
("do the whole of P4"). `docs/P4_CLUSTER_DESIGN_REVIEW.md` §1 records, with reasons,
the choices the earlier reviews left open, so they can be reviewed after the
fact:

- Raft as the consensus protocol;
- the empty Engine at genesis as the rollback base;
- Raft catch-up from index 1 as the initial sync;
- a shared key file with an HMAC proof as the peer credential;
- static membership fixed by `replSetInitiate`;
- outcome capture at `Engine.log_append` under one write gate.

Its §7 lists the measurements and the deviations. The leader publishes before
it journals (acknowledgment still waits for both fsyncs). Rollback costs the
whole retained history. The journal is retained whole until snapshot compaction
exists. The measurements found two engine bugs older than P4, both now fixed: a
`find` that streamed a whole collection ignored `readConcern: snapshot`, and
`$regex` with a BSON regular expression operand matched nothing. Evidence:
`tests/e2e/results/p4-cluster-20261025.txt`.

The serialized live-apply API above (2026-10-15) was built in parallel. Its
member integration was committed on **2026-10-26** (`7102b8e`, recorded by
`acc382b`). Document-only entries use `Gate.apply_durable`. MVCC versions,
change events and retry/transaction history are prepared before redo
persistence and publication. Resource shortages defer application instead of
rebuilding the Engine. Catalog and security entries, startup recovery and the
leader's own writes keep their separate paths (design review §8 and §6 below).
Evidence: `tests/e2e/results/p4-member-apply-20261026.txt`.

**Reverified on 2026-10-29 at `acc382b`:** `zig build` succeeded and the full
`node tests/e2e/cluster.js` gate passed **81/81 across 17 sections**. This
covers elections/failover, majority reads and writes, losing-branch rollback,
wiped-member resync, full-cluster restart, prepared-apply resource deferral,
transactions, credentials, TTL and change streams. This run did not repeat the
earlier unit, upstream-reference, mutation or benchmark gates; their dated
evidence is above. `tests/e2e/results/p4-progress-20261029.txt` records the
check and the remaining code limits. P4's original scope is complete.

**Original sequencing, and the reasoning.** P1 before P2, because authorization
over a clear channel does not protect against an attacker on the path. P2
before P4, because a replica set replicates the security model, and any
weakness in it, to more machines. P3 is independent of all three and was taken
first for that reason: it improves the product without deciding what the
product is. P4 last: it would make the advertisement true, but A9 records
that the advertisement does not depend on it. It is wanted, not required. It is
still larger than M0 through M9 together.

**Out of scope for this phase.** Sharding, `$text`/geo indexes, wildcard
indexes, an ICU collation and a query profiler are all real gaps, and none is
here. They are features for a database that is already safe to run, and this
phase is about making it safe to run. §6 keeps them.

Cross-cutting in every milestone: **error-code parity** with MongoDB for the
commands touched (the spec tests assert codes), and scorecard and benchmark
results committed.

### Active major step: snapshot-based journal compaction

*Requested for implementation on 2026-10-29 after the progress review. This is
a follow-up to the completed P4. The full snapshot publication/transfer design
is in progress in `docs/REPLICATION_SNAPSHOT_DESIGN_REVIEW.md`.*

**Progress reviewed 2026-10-31:** the snapshot work below is uncommitted on top
of `acc382b`. It does not change P4's completed status. Members now open
snapshot bases, load retired config from the image, and rebuild or roll back
from image plus tail. A serialized worker performs automatic live compaction.
`mfSnapshotNow`, behind `--enable-test-commands`, also exercises that
publication path. Authenticated image transfer handles wiped and lagging
members, including interrupted installation and leader changes. Automatic
retention/configuration is implemented with a first small live gate. The
journal cap still refuses writes instead of discarding required history. The
newer `repl_snapshot_generation.zig` implements private validation of a
received image and atomic directory selection. The member adoption API drains
Engine users and rebuilds before serving. Authenticated peer commands now call
it through bounded sessions and an asynchronous receiver worker. All of this is
uncommitted. The later native-WAL checkpoint worker is connected to member
startup. Its first corrected live gate passes 32/32, after fixing local
commit-reply retention and requesting a native checkpoint after prefix
retirement. The operational follow-up therefore stays open, although P4's
original replication scope is complete.

| Part | Current state | Remaining work |
|---|---|---|
| Base-aware journal and archive | Implemented; exact anchors, bounded frames, corruption and torn-tail checks | Representation comparison and scale measurements |
| Portable Engine image and recovery | Implemented, including member startup/config, rollback and network received-image adoption | Scale measurements and long-lived historical-session admission |
| Committed-prefix builder | Implemented; protected read-only prefix, disposable reconstruction with an 80-byte non-reopenable marker and no native redo; same-fixture A/B retains image checksum/sequence; current Fast/Safe and live/crash gates pass | Scratch data and whole-member space/cost at scale; committed-COW/image representation comparison |
| Private page reuse | Implemented only for disposable restoring/header-only Engines between whole entries, with no loaded/published root; same fixture data-file length 120.9 -> 50.3 MB, unchanged image checksum/sequence; 18 focused Safe, ten runtime mutations, full Fast/Safe 613 pass/1 skip and refreshed live/crash gates | Current scale/fragmented-churn costs and bounds; does not solve live native layout or add durable COW pins |
| Prepared follower batch packing | Adopted after focused Fast/Safe 5/5 and three runtime mutations; initial-load fixture file length 75.5 -> 41.9 MB with exact data/index/history after native reopen | Large workload comparison; fragmented churn/native space bounds (combined Fast/Safe 619/1 skip and current live/crash/storage gates pass) |
| Retry command payload admission | Adopted; fresh history list reserves before execution, infallible recording; mid-command flushes carry completed statements (`Capture.pending`); a capture failure in cluster mode journals nothing and answers 11602; `cluster-retry-flush.js` 8/8 with mutations red (2026-11-05) | None for history safety; the 217 boundary is settled below |
| Durable local publication and retention | Implemented; voter preserved, active/prepared images protected, transfer image and required tail pinned by bounded leases | Sustained-space and scale measurements |
| Running-member compaction | Automatic thresholds/backoff and public configuration implemented; manual 60-check and automatic 54-check live gates; policy mutations and Fast/Safe pass | Whole-member space, scale and performance gates |
| Native member WAL maintenance | All-role worker implemented, including replayed WAL bytes, failed-I/O rearming, leader commit replies and checkpoint requests after retirement; Fast/Safe live gate 32/32; six mutations red; final regression gates pass | Whole-member materialization space and scale/cost gates |
| Stable-term peer contact | Separate authenticated known-leader contact and durable nomination workers; unchanged deadlines; 1 GiB load 7/7 with one election/no rollback; blocked-journal/partition gate 14/14 on Fast/Safe; eight runtime mutations red; full Fast/Safe 608 pass/1 skip and live/upstream/crash gates refreshed | Append retry cost; complete current 20 GiB lifecycle after the private-reuse 2 GiB 89/89 comparison; sustained/default-job costs |
| Durable session epochs | Live v2 capture, lease emission and durable retirement/admission connected; native-v4 4,097-ID/4,096-capacity gate passes; v1 legacy history at capacity reaps the oldest recorded-idle row at publication (`Table.legacy_victim`), probe now in the unit suite; no path loses history, so no 217 is produced (legacy torn statements keep 5637601) | None open for history; v1 reaping residual recorded in the design review |
| Scale/cost measurement harness | 20 GiB lifecycle 89/89 (2026-11-06), peak 238.6 GB, write maxima ≤9.0 s; 2 GiB pause A/B, automatic (`--automatic`) and representation runs recorded | Operating-cost follow-ups only: paced scratch write-back, concurrent automatic build I/O |
| Received-image installation | Connected to async receiver; bounded chunks, private restore, copied voter, atomic directory selection, reader barrier and orphan cleanup; crash/mutation/regression gates pass | Scale measurements |
| Snapshot transfer and initial sync | Authenticated peer integration implemented; live gate covers wiped/behind-window members, interrupted chunks/selection, leader changes, concurrent writes and auth; 15 focused + 3 live mutations recorded | Scale measurements |
| Completion gate | Every acceptance item met 2026-11-06 (item-by-item list in the close-out block below): history safety, 20 GiB lifecycle 89/89, automatic/representation measurements, pause investigation, refreshed gates, scorecard 272/33/182 and benchmark | Measured costs the pause investigation left: concurrent automatic build I/O, scratch write-back pacing, fsync-bound batches |

**Implementation started:** `src/repl_journal.zig` supports a version-two header
with an exact nonzero snapshot base and a separately created tail that keeps
retained entry indices, bytes and checksums. Version-one genesis journals are
unchanged. Focused tests cover protected recovery, every torn-tail cut, base
corruption, sparse lookup and target I/O failure. Removing the commit guard or
breaking the checksum link turns the tests red. This primitive does not publish
snapshots or retire the active journal by itself. The local Store below
supplies publication. Member recovery/rollback, small repeated live compaction
and authenticated snapshot transfer are implemented as recorded below. The
policy below adds automatic retirement. Final scale measurements are still owed
before the requested implementation is complete.

On 2026-10-30 `src/repl_snapshot.zig` added an immutable framed archive codec
with cluster/snapshot identity, an exact base anchor, the Engine sequence and
the cluster time. Readers validate the whole archive in a caller-supplied
bounded buffer before exposing any frame. Five tests cover round trips, every
byte cut and corruption, pending files, size limits, foreign identities and a
failed final fsync. Removing whole-body validation turns the corruption gate
red. This codec only supplies framing. Engine import and publication are
separate layers, described below. Foundation verification (Fast/Safe, format
mutations, cluster 81/81, lifecycle 72/72 and the crash pair) is in
`tests/e2e/results/snapshot-foundation-20261030.txt`. The server gates still
use genesis journals and do not claim snapshot integration passes.

**Private Engine images implemented, 2026-10-30:**
`src/repl_snapshot_engine.zig` and `src/repl_snapshot_history.zig` export and
restore a portable committed image. It includes UUIDs, live data, index
definitions and sticky multikey state, credentials/grants, and exact or
incomplete session history. A fresh recovery Engine can start from the matching
snapshot base and replay only its retained tail. A checkpointed image can
reopen without the old journal entries. Eight focused tests include another
member identity, a 100,001-statement history through a 64 KiB buffer, a late
import I/O failure, and covered old WAL records after retirement. They exposed
and fixed a native checkpoint reader limit that confused a whole session with
one command's batch. Five invariant mutations went red. This is a library
image/recovery path. Automatic member publication, peer transfer and the full
scale gates were still open. Evidence:
`tests/e2e/results/snapshot-engine-20261030.txt`, including Fast/Safe, cluster
81/81, lifecycle/crash gates, and unchanged upstream three-member regression
totals of retryable writes 109/1/32 and transactions 132/15/111.

**Durable local publication implemented in the worktree, checked 2026-10-30:**
`src/repl_snapshot_store.zig` fsyncs and durably names the immutable archive,
copies the exact durable tail, then replaces and directory-fsyncs the active
journal before switching its live handle. Term, vote and nominated commit stay
unchanged. If publication is uncertain, the owner is fenced until reopen.
Opening validates the selected image before torn-tail repair. Archive pruning
keeps the active base and prepared candidates. Open readers that own their
handle stay usable after an old pathname is retired. Archive v2 records the
base's applied operation time separately from the cluster clock. Publishing a
legacy image with an unknown applied time is refused.

Fresh focused verification: **11/11 ReleaseSafe Store tests**, including a real
injected directory-fsync failure, and **7/7 publication crash/control cases**.
These exercise the local library protocol with a private Engine, not a running
replica set or simulated power loss. At that progress check, invariant
mutations and the full Fast/Safe, cluster/upstream and benchmark gates for the
newest Store changes were still owed. The builder verification below supersedes
this where stated. Evidence:
`tests/e2e/results/snapshot-publication-progress-20261030.txt`.

**Protected-prefix builder implemented, 2026-10-30:**
`src/repl_snapshot_builder.zig` captures owned journal and base-image handles
and the exact protected commit end offset under the ledger lock. The initial
builder copied that prefix into a new private scratch ledger. The 2026-10-31
read-only view follow-up below removes that copy. The builder restores a
private Engine and exports an image at the captured commit. Later live appends,
term/vote changes, suffix replacement, publication and archive pruning do not
change the captured input. Config and applied time come from durable history.
Memory-only session intent and client gossip on the live Engine cannot enter
the image.

Seven focused ReleaseSafe cases pass. They include a pinned image whose
pathname is pruned before building, a clock ahead of the last applied
operation, corruption, and exclusive scratch/output ownership. Seven runtime
mutations went red and were restored:

- copying the speculative prefix;
- substituting gossip for applied time;
- omitting pre-repair validation;
- omitting uncertain-publication fencing;
- omitting the post-rename directory fsync;
- pruning active archives;
- pruning prepared archives.

These are library interleavings. Automatic member scheduling and concurrent
cluster/scale evidence were still open. Fast/Safe and the C API pass. The
detailed ReleaseFast summary is 502 pass / 1 skip. Regressions on the rebuilt
server pass cluster 81/81, lifecycle 72/72, the crash pair and local
publication crash/control 7/7. Upstream three-member totals stay at retryable
writes 109/1/32 and transactions 132/15/111. These are baseline totals, not a
new comparison against mongod or of failing-case lists. Evidence:
`tests/e2e/results/snapshot-builder-20261030.txt`.

**Member integration implemented, 2026-10-30:** `src/repl_member_storage.zig`
validates an image before journal repair, keeps that reader open across config
and Engine opening, and reconstructs applied and committed times independently
of gossip. Missing components or images never reset a voter or delete surviving
history. `Node.compact_journal` runs a bounded background job. Private building
and full archive validation do not hold the foreground write gate. Publication
requires the live applier to cover the selected base. An exact Prepared handle
allows pruning without rescanning the whole image under the gate. A peer
refusal carries the base anchor, and a leader checks it exactly before raising
its retry floor.

The live gate exposed a prerequisite bug. Nomination ran only after applier
work, so a primary accepting client writes could leave durable C behind
indefinitely. Nomination now runs on the timer and rechecks the captured point
under the ledger lock. Nine focused member tests and six runtime invariant
mutations pass. `tests/e2e/cluster-snapshot.js` passes **60/60**: three cycles
per member with concurrent writes, full restart, failover, live losing-branch
rollback, retained indexes/retry/transaction history, auth-required grants, and
three real-member publication SIGKILL boundaries. These are small
process-recovery fixtures, not power-loss or scale evidence. Fast and Safe both
pass **511 tests / 1 skip**, C API included. The existing cluster gate stays at
81/81 and lifecycle at 72/72. Upstream three-member totals stay at retryable
writes 109/1/32 and transactions 132/15/111. Evidence:
`tests/e2e/results/snapshot-member-20261030.txt`.

**Received-image generation installer implemented in the worktree, code checked
2026-10-30:** `src/repl_snapshot_generation.zig` accepts sequential chunks of at
most 256 KiB, checks that retries carry exactly the same bytes, validates the
archive and config, and restores a private Engine before publication. A new
`g-<uuid>` directory holds the image, the based journal and a copy of the
receiver's voter. Its directory entry is synced before an atomic version-two
`member.meta` replacement selects the whole pair. The receiver keeps its own
identity, term and vote. Committed history cannot regress or change anchor at
an equal index. If installing the pointer is uncertain, the old ledger is
fenced until reopen. Legacy metadata stays readable. Member startup follows the
selected directory, and an Engine rebuild keeps its storage UUID.

This initial storage slice was checked before the member adoption and network
transfer below were added. At that point the worker only compacted locally,
and peer dispatch/transport had no snapshot-transfer RPC. Those limitations are
historical. The generation tests cover copied authority, new receivers, chunk
retries, semantic validation, stale terms/commits, directory-sync faults,
reopen, and local compaction after installation. At this slice, member
adoption, transfer leases/orphan cleanup and real-process interrupted-install
gates were still owed. The adoption slice below supersedes this where stated.
The progress review lists the checks rerun against this newer worktree. The
earlier 511-test totals predate this installer.

**Progress-review verification, 2026-10-30:** on the current worktree, a fresh
server build, the metadata tests (**5/5**), the generation/dependency tests
(**295 pass / 1 skip**), the live snapshot gate (**60/60**) and the existing
cluster gate (**81/81**) pass. Full ReleaseFast and ReleaseSafe gates each pass
**525 tests / 1 skip**, including the C API gate. Results and the limits of this
review are in `tests/e2e/results/plan-progress-20261030.txt`. This review claims
no fresh upstream reference, scale or benchmark result.

**Member adoption API and received-generation crash gate implemented,
2026-10-30:** `Node.prepare_received_snapshot` validates an image privately
without blocking Engine borrowers. `install_received_snapshot` takes exclusive
Engine ownership and rechecks receiver, config, leader and term authority. It
protects the current volatile commit as well as its lagging nominated copy,
then selects and adopts the new ledger/Store and rebuilds before serving.
Existing static config and peer clients stay allocated. New receivers recheck
that standalone files have not appeared. Uncertain pointer I/O, or a recovery
failure after publication, exits for recovery. Initialization and join share
the job/Engine barriers, so they cannot race this switch. A timer nomination
captured before installation now skips points already covered by the newly
installed base instead of reading a retired entry.

The focused generation gate has **22 cases**, including real reader
interleavings and application of a following tail through the member's running
applier. The new `generation-crash.js` passes **32/32** storage/member
process-recovery cases. It covers new and existing receivers from partial input
through the pointer switch, with two native reopens each. These are small
fixtures and SIGKILL, not power loss or network transfer. Eighteen runtime
invariant mutations went red and were restored. Final Fast/Safe gates each pass
**536 tests / 1 skip**, C API included. Cluster stays at **81/81**, live local
compaction at **60/60** and lifecycle at **72/72**, and the owned write-crash
pair passes. Upstream three-member totals stay at retryable writes
**109/1/32** and transactions **132/15/111**. No new reference or failing-case
comparison is claimed. The first config binds preinitialized outbound clients
once, without replacing atomics the timer reads. The following-tail test starts
the member's background work before validation and adoption. Full evidence is
in `tests/e2e/results/snapshot-generation-20261030.txt`.

At that adoption-only slice, no peer command or production transfer worker
called these owner APIs. The network integration below supersedes that
limitation. The earlier 536-test and mutation evidence does not cover its newer
changes.

**Authenticated snapshot-plus-tail transfer implemented, code reviewed
2026-10-30:** `repl_commands.zig` routes Begin/Chunk/Finish/Status only after
cluster-key authentication. SCRAM root is not peer authority.
`repl_snapshot_transfer.zig` owns one incoming session. The session is bound to
the cluster, the leader and term, the exact base, the image identity and
length, and a receiver-generated token. Chunks are at most 256 KiB, and retries
are compared byte for byte. Finish queues private validation on a concurrent
worker. Short status polls keep leader contact alive through validation and
adoption. Control replies that need no Engine use a nonblocking clock borrow,
so they stay responsive while the exclusive Engine rebuild runs.

The sender owns its immutable image handle and pins the required tail through
installation and catch-up. Idle leases default to 30 seconds, with an absolute
lifetime of one hour. Loss of leadership or expiry revokes them. Retirement
checks run before building and again at publication. Only a durable completed
installation advances match to B. Ordinary AppendEntries then applies B+1
onward. Higher terms revoke incoming permits, including late checks before
pointer publication. Worker ownership prevents a timeout or supersession from
freeing a generation under validation. A validated selection permits cleanup of
unreachable owned generations and legacy files. Missing authority never permits
resetting a surviving voter. Cleanup of unreachable files is best effort after
a valid member has opened.

`tests/e2e/cluster-snapshot-transfer.js` exercises the live path:

- behind-window and wiped members under majority writes;
- SIGKILL during partial chunks and after selection, then restart;
- responsive control polling during rebuild;
- tail pinning;
- a later election and forwarding from a received member;
- leader changes before adoption;
- retry/transaction answers, indexes, and restoration of auth-required grants.

Fresh review results and the remaining verification limits are in
`tests/e2e/results/snapshot-transfer-review-20261030.txt`. Earlier dated
evidence remains the authority for its own implementation slice. The full
snapshot objective is still open.

**Historical review blocker, resolved below:** the fresh full ReleaseFast unit
gate reported **547 pass / 1 skip / 1 fail**. The compacted-peer retry test
built a one-member config and sent AppendEntries with leader slot 0 to that same
member, and the newer `note_append_leader` guard rejects authority that comes
from the member itself. The fixture needed valid peer authority while keeping
its exact-base assertions, followed by a rerun of the full gates. The live
transfer gate passed **60/60**, the existing cluster gate **81/81**, and the
nine focused transfer/session/cleanup tests passed in ReleaseSafe. These passes
did not cancel the full-suite failure. The full ReleaseSafe run reported **546
pass / 1 skip / 1 fail / 1 crash**: the same authority failure, plus exit 70 in
the running-worker adoption test with `commit nomination failed (Canceled)`
during cancellation. The shutdown/nomination interaction was treated as
unresolved; this review did not establish its frequency or a fix. Both full
gates still passed formatting and the C API smoke checks.

**Transfer integration verification and review fixes, 2026-10-30:** the peer
fixture now uses a real second member and asserts that self and out-of-range
authority is refused. Nomination defers cancellation through its small durable
voter update and restores the earlier protection. Its focused injected-fsync
test goes red if that protection is removed. Full Fast/Safe each pass **549
tests / 1 skip**, C API and format included. Fifteen focused runtime mutations
and three live protocol mutations went red and were restored. The live ones
cover source-tail retirement, polling without the Engine during rebuild, and
peer-key authentication. Existing cluster **81/81**, local compaction
**60/60**, network transfer **60/60**, generation crash **32/32**, lifecycle
**72/72** and the write-crash pair pass. Upstream three-member totals stay at
retryable writes **109/1/32** and transactions **132/15/111**, with no new
comparison against mongod or of failing-case lists. These totals predate the
automatic-policy changes below. Evidence:
`tests/e2e/results/snapshot-transfer-20261030.txt`.

**Automatic retention/configuration implemented, first live gate 2026-10-30:**
`repl_snapshot_policy.zig` drives the existing committed-prefix job without
test commands. Its default minimum threshold is 256 MiB, scaled by the current
image size and clamped to journal headroom. Zero disables automatic jobs.
Eligibility counts the exact nominated committed bytes beyond B and requires the
applier to cover C. Pressure may start work earlier, but cannot
discard speculative or required history. Failed and deferred jobs use bounded
backoff of up to one minute. The hard write-refusal cap stays. A due job defers
replacement source leases while keeping existing ones and ordinary
append/refusal contact. This stops repeated offers to a disconnected peer from
continually replacing expired pins and starving retirement.

The CLI and config expose `--repl-snapshot-threshold`, `--repl-snapshot-max`
(default 128 GiB), `--repl-snapshot-idle-ms` (default 30 seconds) and
`--repl-snapshot-lifetime-ms` (default one hour, at most seven days).
`getCmdLineOpts` reports the effective values under `replication.multifora`.
Invalid limits are refused before storage opens. Tightening the image limit
never resets existing authority. Sender and receiver both use the configured
leases.

`cluster-snapshot-retention.js` passes **51/51** on small fixtures. It covers:

- automation without test commands;
- more than twice a 128 MiB cap in acknowledged update payload while a member
  is offline;
- repeated retirement;
- lease expiry, priority and catch-up;
- restart and election;
- retained versions and indexes;
- disabling with a zero threshold;
- config/CLI overrides;
- a startup with a tighter limit that keeps voter and history.

The measured run acknowledged **304,087,040 payload bytes**, with a peak
retained journal of **68,076,128 bytes**. Apparent/allocated per-member peaks
were **603,079,127 / 547,528,704 bytes**, including materialization and
temporary files. These are sampled small-fixture measurements, not a
tens-of-GB or foreground-latency gate. Focused policy **4/4**, sender **2/2**
and retirement-priority **1/1** tests pass. These first measurements predate
the final verification below.

**Automatic-policy final small gates, 2026-10-30:** seven focused runtime
mutations and two live-server mutations went red and were restored. For
example, dropping retirement priority on a pin deferral stalls progress at the
hard cap. Startup now reclaims durably named unpublished archives after the
selected member opens, keeping the active journal and voter bytes. Member write
epilogues no longer keep attempting the standalone rewrite, which is
deliberately unsupported. The CLI rejects a journal bound that cannot fit its
write reservation plus 1 MiB (minimum 68,419,584 bytes).

The final automatic gate passes **54/54**. It acknowledges **304,087,040 update
payload bytes** with a maximum retained journal of **68,076,128 bytes**.
Sampled per-member apparent/allocated peaks are **601,961,424 / 549,638,144
bytes**. The maximum numbers of image names and storage generation directories
are **2 / 1**. This includes native materializations, MVCC and temporary files,
and is not a whole-member 1.3x bound. Fast/Safe each pass **555 tests / 1
skip**, C API and format included. Cluster **81/81**, local compaction
**60/60**, network transfer **60/60**, generation crash **32/32**, lifecycle
**72/72**, limits **65/65** and the write-crash pair pass. Upstream totals stay
at retryable writes **109/1/32** and transactions **132/15/111** (no new
comparison against mongod or of failing cases). CI is wired to the snapshot
gates; no hosted run is claimed. Evidence:
`tests/e2e/results/snapshot-retention-20261030.txt`.

**Code progress review, 2026-10-30:** P4's implementation is in commits
`cd311ec` (Raft members) and `7102b8e` (prepared member apply). A fresh build
and `cluster.js` run still pass **81/81** on the current worktree. Fast/Safe
each pass **556 tests / 1 skip**, with format and C API checks included. The
replication work is implemented. Snapshot compaction is the active follow-up,
and P4 does not need to be started again.

`Node.start` now launches `checkpoint_main`. It rechecks the actual native WAL
bytes, uses the existing Engine checkpoint protocol, and rearms failed I/O with
bounded retries. The new `cluster-checkpoint.js` exercises all three members
with TTL disabled, incompressible update payload, prefix retirement, and
crash/restart checks for documents, indexes, retry/transaction replies and
credentials. Its first run passes **31/32**, failing the primary's WAL bound. A
second run, after `cluster.js` exits, passes **30/32**: it also fails one
follower's Engine-generation preservation on restart. The primary keeps
**171,971,784 bytes** after **167,772,160 payload bytes**, although its settled
replication journal is **96 bytes**. The two followers' native WALs are **80 /
16,985,676 bytes**. Documents, indexes, retry/transaction replies and
authenticated restart pass in both runs. These failures mean native
maintenance and the whole snapshot objective cannot be marked complete. The
earlier **555/1** unit and snapshot gates above predate this worker. Their
dates and scope do not make them final gates for the latest source. Current
review evidence and measurements are in
`tests/e2e/results/replication-progress-review-20261030.txt`.

**Native member WAL maintenance fixes, 2026-10-30:** the failures above were
diagnosed and fixed. The primary kept committed transaction state without its
local commit-reply bytes, so native checkpoints refused with
`InvalidCommitReply`. It now reserves reply room before applying writes, and
publishes the owned reply and committed state under the session mutex before
releasing the cluster gate. Followers already restored those bytes from the
journal.

Retirement could also advance B past the last native checkpoint while the WAL
was below the threshold. A restart then rebuilt safely from the committed image
(`SnapshotTargetNotEmpty`), which changed the Engine generation. A successful
local retirement now requests asynchronous native checkpoint maintenance
regardless of size. A crash before that maintenance may still rebuild. The
disposable native checkpoint is never used to certify committed B. Finally,
checkpoint eligibility now uses the retained sealed WAL bytes, including
replayed bytes, instead of a counter that resets on open. The strengthened I/O
test went red under the old calculation and passes after the fix.

The first corrected live run passes **32/32**, with all three native WALs at
their **80-byte** headers after 160 MiB of update payload. Six explicit
mutations (four focused, two live) went red, and source and server were
restored. These fixes close the small-fixture maintenance failures found so
far. Final regression and large-scale storage/cost evidence are separate
requirements.

**Native-maintenance final small gates, 2026-10-30:** the restored final source
passes **557 tests / 1 skip** in each of Fast/Safe, with format and C API
checks. The native checkpoint gate passes **32/32** against both a Fast and a
separate Safe server. Every native WAL settles at **80 bytes**, and all three
Engine generations survive restart. Cluster **81/81**, local compaction
**60/60**, transfer **60/60**, automatic retention **54/54**, generation crash
**32/32**, lifecycle **72/72**, limits **65/65** and the write-crash pair pass.
Upstream three-member totals stay at retryable writes **109/1/32** and
transactions **132/15/111**, without a fresh comparison against mongod or of
failing-case lists. CI includes the native checkpoint gate; no hosted run is
claimed. File-class measurements, mutation results and exact server hashes are
in `tests/e2e/results/snapshot-checkpoint-20261030.txt`. These are small
fixtures, and the full snapshot objective is still open.

**Scale harness and pilots, 2026-10-31:** `cluster-snapshot-scale.js` measures
the three members on the project disk. It runs an index, two 50% churn rounds,
repeated serial snapshot creation, restart, rollback, wiped resync, and checks
of retained history and credentials. Majority counter writes continue during
background work. Accounting separates apparent and allocated native WAL/data,
journal/images, builder/validation/staging files, deleted open inodes and RSS.
Hardlinks are counted once, and an unreadable metric is an error. Three
accounting mutations and three harness mutations (reserve, revision
verification and actual loaded bytes) go red, and the restored tests pass. CI
includes the accounting unit; the large run is opt-in.

The **128 MiB and 2 GiB pilots pass 80/80**. The 2 GiB run loads
**2,147,547,984 BSON bytes** and reaches **35,747,303,424 allocated bytes**
across the three-member fixture. It measures **39.7 seconds** to reopen the
cluster, **120.4 seconds** for rollback rebuild and catch-up, and **278.8
seconds** for wiped resync. Per-member image creation takes **75.7–122.7
seconds** in the first round and **177.2–220.3 seconds** after churn. Counter
writes continue without errors, but their measured maximum during snapshot
creation is **11.3 seconds**. These costs remain part of the evidence, even
though the correctness score is green. These pilots predate the paired
foreground baselines, Engine counters, observer timing and asynchronous report
writes added to the current harness. Scope and exact hashes are in
`tests/e2e/results/snapshot-scale-pilot-20261031.txt`.

The **20 GiB run failed**. It used the same server, three members, serial
forced jobs, automatic scheduling disabled and a 24 GiB free-space reserve. Its
JSON report is `.zig-cache/snapshot-scale/20g-20261031.json`: **23 pass / 1
fail**, a reserve breach during post-churn snapshots, and **355,710,803,968
bytes** peak allocated in the fixture. The restart, rollback, resync and auth
phases were not reached. The original harness removed its fixture itself, with
no external termination or restart. The final report hash and component
inventory are in the progress evidence. This failure is not scale acceptance
for the current source. Still owed: peaks with default automatic and concurrent
jobs, the pinned-committed-COW comparison, and scorecard and benchmark parity.

**Session-history recovery investigation, 2026-10-31:** focused runtime probes
found two failures beyond the small lifecycle fixtures. Reusing an expired ID
with a lower transaction number failed with `StaleReplicationHistory`, because
recovery validated the old floor before the table applied that ID's recorded
expiry. The worktree now performs strict history validation and restoration
under the session mutex, and prepares an expired replacement privately until
durable publication. This also removes recovery's unlocked session-row lookup.
Focused recovery, prepared-publication, checkpoint/reopen and mutation results
are in `tests/e2e/results/snapshot-history-progress-20261031.txt`. Final broader
gates for this newer source are separate from the 2026-10-30 evidence above.
Fast/Safe now each pass **562 tests / 1 skip**, with format and C API checks.
Five focused mutations go red, and the restored units pass. The newer server
was built into a separate installation so the running scale job keeps its
original binary. Fresh live cluster and upstream gates for this source are
still pending.

The **legacy historical-session capacity failure is still open**. A live server
reaps idle IDs, while private journal reconstruction accumulates different IDs
until `TooManySessions`. `src/repl_snapshot_history_probe.zig` keeps the
reproduction, which fails on purpose, outside the normal suite. Sweeping every
old row against the current wall time is not an accepted fix. Cached retries
refresh the live row without necessarily recording the refresh, and discarding
retained replies can allow duplicate execution. The fix needs an explicit
durable retirement/history rule. That rule must cover pending retirement across
native checkpoints and crashes, and exact or incomplete-history replies. The
long scale harness's fixed history-seed age also needs checking against the
advertised idle timeout. An expired seed must not be misclassified as snapshot
data loss or silently excluded.

**Durable session protocol primitives, 2026-10-31:** `repl_sessions.zig`
supplies bounded lease/retirement metadata. Version-two data keeps an epoch
until explicit retirement. Version-one recovery keeps legacy per-ID expiry.
Private recovery validates owners before native redo and publishes under the
session mutex after sync, fencing uncertain errors. Prepared history keeps
retained replies, and builder/image tests cover committed-C retirement and
leases. Eight invariant mutations go red, and all sources are restored. In this
primitive slice the producer still used legacy mode. The live integration below
supersedes that wiring limitation. It does not close legacy replay. Evidence:
`tests/e2e/results/snapshot-session-metadata-20261031.txt`. The final full Fast
and Safe gates each pass **579 tests / 1 skip**, including format and C API
checks. These supersede the earlier 562-test unit count above. The earlier live
cluster/upstream gates keep their older source scope. Legacy reconstruction
also needs a bounded migration/recovery path. Retirement records appended after
a prefix that is already over capacity cannot stop replay from exhausting its
table before it reaches them.

**Live session integration, 2026-10-31:** member Capture now emits retained
epochs. Admission and the leader's monitor persist retirement in the journal
and native redo before removing rows. Every retry/transaction checkout emits a
lease without promoting a memory-only floor. Waiters release the cluster gate,
busy follower metadata defers, and cancellation is blocked only across durable
publication. Retirement batches fit the retained file's payload bound. The
production-path lifetime gate accepts **4,097 identities at capacity 4,096**,
then recovers the exact final reply through private replay and checkpoint
reopen. The current-v4 repeat also passes at final anchor **8,199**. It uses
forced local leadership and does not replace the real cluster gate.

A real step-down reproduction exposed another boundary. After local reaping was
disabled, local-only intents could fill a follower forever. A sticky per-ID
canonical marker now lets only intents that were never journaled expire
locally. The marker survives a higher memory-only transaction number. Durable
capture, recovery, prepared publication and portable history restore set it.
Native member catalog **v4** persists the marker. v3 is read conservatively,
and standalone catalogs and the portable image layout are unchanged. The marker
does not make a working checkpoint a committed snapshot. **14 focused Safe
checks** pass. Controller and provenance mutation evidence is recorded, with
all sources restored. Current full Fast/Safe each pass **596 tests / 1 skip**,
including format and C API checks, and the freshly built server passes **81/81
cluster checks**. The native-v3 to v4 process upgrade passes **9/9**: the exact
retry reply, no double execution, the index, credentials and grants survive,
and the Engine generation stays the same. Removing the owned old checkpoint
produces the expected generation assertion failure (**8/1**), which separates
checkpoint compatibility from a journal rebuild. Other current-v4 snapshot,
upstream and crash/lifecycle regressions are still pending. Earlier runs keep
their dated source scope. Evidence:
`tests/e2e/results/snapshot-session-live-20261031.txt`.

The promised **snapshot migration 217 boundary is also still unverified**.
Current per-statement incomplete flags lead to the legacy native-torn-history
code 5637601. A distinct migration marker and wire gate must keep that legacy
behavior and prevent re-execution where snapshot history is incomplete. This
audit also needs negative and crash evidence for the retry-capture allocation
and partial-flush paths. Successful exact-cache checks do not cover them.

The original **20 GiB job completed its first snapshot round and both churn
rounds, then failed the reserve guard during post-churn snapshots**. Member
creation times in the first round are **817.9 / 1,119.5 / 1,442.6 seconds**.
Its 35,165 counter calls recorded no errors, but the maximum latency is **103.2
seconds**. Baseline and during-round rates are **22.29 / 10.38 calls per
second**. Compilers and other tests overlapped this round, so these are
descriptive costs, not a clean A/B. The largest observer call is 602 ms and the
largest sample gap 4.275 seconds, so observer blocking alone does not explain
the whole long call. The original process and binary were kept until the
original harness exited and cleaned up. No completed tens-of-GB lifecycle pass
is claimed.

**Sequential private recovery, 2026-10-31:** the missing-journal suffix in
`Context.finish` now does one exact starting-anchor validation followed by a
sequential frame scan. This replaces two sparse-boundary rescans per entry. On
one 2,048-entry diagnostic, point and sequential traversal read **1,872,864 /
6,144** times with identical ordered contents. This is traversal evidence, not
total snapshot cost or the representation comparison. Four journal cases and a
real checkpoint-recovery read bound pass, and five mutations go red with
sources restored. Full Fast/Safe each pass **584 tests / 1 skip**. Fresh
cluster, local snapshot, transfer, retention, checkpoint and crash gates pass.
Upstream totals stay at **109/1/32** retryable and **132/15/111** transactions.
Lifecycle first failed its sampled compaction-size check, then passed 72/72 on
a fresh-file repeat. A control run on the unchanged binary also passes. The
evidence keeps that first observation. These results predate the live session
producer integration. The running scale job keeps the older binary. Evidence:
`tests/e2e/results/snapshot-sequential-recovery-20261031.txt`.

**Why finish this before more replication features:** default operation now
retires committed history automatically, and its operational cost and
large-scale bounds still need the remaining measurements. `Node.begin_write`
refuses writes near `--repl-journal-max` (default 64 GiB). Enabling automatic
retirement therefore needs sustained-space and regression evidence.
Snapshot-plus-tail transfer provides the catch-up path, while required history
and the hard cap stay protected. `Engine.compact` is still separate and refuses
replication materializations.

**Read-only builder journal prefix, 2026-10-31:** the builder no longer copies
the journal into scratch. `Journal.open_prefix` borrows Source's independently
owned descriptor and verifies every frame up to the exact captured C. It does
no repair, no source fsync and no reads beyond the captured boundary. Mutation
APIs and ledger voter changes refuse before any I/O. The view leaves descriptor
ownership with Source. Existing capture/replacement/pruning interleavings stay
covered. On one same-fixture A/B, copied journal writes fall from **2,103,793
bytes to 0**, with identical image checksum and Engine sequence. This is
journal I/O evidence; the observed build times do not show a latency
improvement. It does not remove the private native WAL/data, add persistent COW
pins, or establish a whole-member bound. Thirteen initial invariant mutations
and two follow-up runtime checks fail as intended, with sources restored.

Current full Fast/Safe each pass **602 tests / 1 skip**, including format and
C API smoke. Fresh server gates pass: cluster **81**, local snapshots **60**,
transfer **60**, retention **54**, checkpoint **32**, lifecycle **72**, the
concurrent/crash pair, and crash probes **21/7/32**. The native-v3/v4 upgrade
repeats **9/9**. Upstream three-member totals stay at retryable **109/1/32** and
transactions **132/15/111**, with all **35/44** files run and no file errors.
No fresh mongod or case-by-case reference comparison is claimed. A current
128 MiB three-member lifecycle completes **82/82**, including restart,
rollback, wiped resync and auth, with no builder-journal files in its 438
samples. Its peak allocated fixture is **2,174,873,600 bytes**. This small
correctness run overlaps other workloads and does not establish a scale or
performance bound. The current 4,097-ID repeat also passes at unchanged
capacity 4,096, keeping the exact final reply through private recovery and
native checkpoint reopen at anchor **8,199**. The legacy no-retirement
reproduction is still open. Evidence:
`tests/e2e/results/snapshot-prefix-view-20261031.txt`.

**Disposable builder and scale-gate follow-up, 2026-10-31:** only the protected
prefix builder skips native redo during private reconstruction. An exclusive
file-version-4 scratch marker is synced, then its directory, before data
creation. Normal opens and scratch reuse refuse it. Commands, ordinary catalog
entry, mutation, commit, redo and checkpoint APIs refuse the mode. The logical
sequence and applied C are kept, while native `committed_seq` and the watermark
stay zero. Archive export and publication keep their durable protocol. Real
members' native WAL and received-generation validation are unchanged. A
same-fixture A/B changes native bytes/syncs from **2,105,053 / 71** to **80 /
1**, with identical image checksum and sequence. Scratch data, live
native/MVCC and pinned inputs remain. Nine invariant mutations go red, and
sources are restored.

Current Fast/Safe each pass **605 / 1 skip**, format and C API included. Fresh
cluster, local, transfer, retention, checkpoint, lifecycle, upgrade and crash
gates pass. Three-member upstream totals stay at **109/1/32** and
**132/15/111**, with no file errors. The **4,097-ID / 4,096-capacity**
recovery/checkpoint repeat also passes.

The scale harness now cancels driver/socket waits and sleeps at the reserve,
bounds failed disposal, and keeps complete hashed member logs before cleanup.
It keeps the first abort timestamp. Its original three and three new abort/log
invariant mutations fail, and the restored controls pass. Long runs renew the
original retry/transaction sessions through cached requests, so idle expiry is
not mistaken for snapshot loss. A stale-fixture budget and three controller
mutations guard that scope. History is checked after rollback and on the
resynced member after promotion, including the actual stored counter. The
extended current 128 MiB run passes **89/89**, with three successful renewal
rounds, no renewal errors and a maximum gap of **60,163 ms** against the
advertised **1,800,000 ms**. Its promoted-receiver data assertion is
fault-injected and mutation-checked.

A clean current **2 GiB** pilot ran without competing project compilers or
heavy gates, using serial forced jobs, three members and the unchanged **24
GiB** reserve. It ended **1 pass / 1 fail** during load after **25,600 rows**,
before any snapshot phase, with `Primary stepped down while waiting for
replication`. Its member logs reach term **27** with repeated rollback rebuilds.
The peak allocated fixture is **10,542,755,840 bytes**; this is not a completed
2 GiB dataset. Its 1-second election and 200-ms heartbeat settings come from
the shared harness; Node's production default is 10 seconds. The liveness fault
had to be isolated on one harness before changing that setting or blaming
disposable building, whose path had not run. Bulk RPCs share the heartbeat path
and use half an election interval as their timeout. The reduced diagnostic
below measures this path. Server.run already sets an unlimited async limit, so
general Group.async portability concerns do not explain the observed failure
on their own. All three complete log hashes and the fixture cleanup are
verified. One driver disposal exceeded its bound and is recorded; the harness
still saved evidence and exited. The next scale attempt depended on that
investigation. Evidence:
`tests/e2e/results/snapshot-disposable-builder-20261031.txt`.

The reduced `tests/e2e/cluster-load-liveness.js` diagnostic uses the same
binary, three members on the project filesystem, 64-document batches of about
4 MiB, majority writes, and the unchanged 1-second election and 200-ms
heartbeat settings. Automatic snapshots are disabled. Its **256 MiB control
passes 7/7**, with one election and no rollback. Its **1 GiB attempt fails 1
pass / 3 fail** after **9,600 acknowledged rows**, with ten elected-primary log
events and one rollback before cleanup. The first primary loses contact at
about 110 MiB, so total dataset size alone does not explain the difference.
Process samples show filesystem waits around the first timeout. A separate
timing-only copy of the source shows both followers syncing their journals for
**989/1,000 ms**, while the leader's **500-ms** RPC watchdog closes both sockets
before the durable replies arrive. The leader then steps down. Journal-lock
waits and timer-loop stalls also exceed 900 ms. This establishes one failure
sequence under the harness settings. It does not establish a production fix or
a result with the default 10-second deployment setting. The timing run finishes
**5 pass / 2 fail**: all **16,372 rows** are acknowledged and present on all
three members, but eleven elected-primary events and two rollbacks fail its
liveness assertions. Full reports and log hashes, the instrumentation scope and
limits are in `tests/e2e/results/snapshot-load-liveness-20261031.txt`.

The follow-up separates authenticated stable-term contact from the durable
append/transfer workers, and moves commit nomination off the timer. Contact is
accepted only from the already known leader in the durable current term and
the configured cluster, and it never advances replicated, applied or committed
progress. The same 1 GiB load now passes **7/7**, with all **16,372 rows** on
all members, one election and no rollback. Election, heartbeat and RPC
deadlines are unchanged. Append RPC timeouts still occur, and their retry cost
is still open. A real blocked-journal/nomination/partition gate passes
**14/14** on Fast and Safe. Six focused and two live worker/timer mutations fail
at runtime and are restored. Full Fast/Safe each pass **608 / 1 skip** after
initializing the failpoint pointer of an existing bare-Node test fixture.
Cluster, snapshot, crash, upgrade and upstream gates are refreshed. That test
fix does not change the rebuilt production binary. Evidence:
`tests/e2e/results/snapshot-heartbeat-20261031.txt`.

The clean **2 GiB** retry completes **89/89** on that exact binary, with the
original three-member workload, 1-second election and 200-ms heartbeat, serial
forced jobs and the 24 GiB reserve. No compiler or heavy project gate overlaps
it. Both snapshot rounds, restart, losing-branch rollback, wiped resync, exact
history on a promoted receiver and authenticated restart pass. The terminal
report is `.zig-cache/snapshot-scale/contact-history-2g-20261031.json`, SHA-256
`8cbd1f977c5e53fe6911c2e86686cda81e7a71294fca96bc515ca8e3bf2989af`. The
original exec terminates successfully and its fixture is removed. Evidence:
`tests/e2e/results/snapshot-contact-scale-2g-20261031.txt`.

Its completed load is **32,744 rows / 2,147,547,984 BSON bytes** in **304.880
s**, and the first three snapshots finish in **76.107 / 78.221 / 77.931 s**.
Foreground writes continue without recorded errors, but their **10.553-second
maximum** during that round is still an operational-cost concern. Settled
follower native data files are **4.653 GB apparent / 4.280 GB allocated each**,
against the primary's **2.295 / 2.165 GB**, although slab bytes are close to
the live data and about 2 GiB is free and ready on the followers. Prepared
whole-batch extent reservation is a hypothesis for this difference, based on
the source, not yet an A/B result. Any fix must keep the reservation that makes
publication infallible. Better initial packing alone would not address
churn/defragmentation or the full space bound. Evidence:
`tests/e2e/results/snapshot-materialization-observation-20261031.txt`. Both
churn rounds complete **32,744 replacements** in **389.993 s**. Post-churn
snapshot builds take **121.832 / 124.834 / 120.249 s**, with a foreground
maximum of **17.853 s**. Sampled allocation peaks at **30,778,159,104 bytes**
and RSS at **8,816,877,568 bytes** across the fixture. Restart opens in
**23.655 s**. Rollback and reconvergence take **167.461 s**, and wiped install
and catch-up **275.183 s**. These are measured costs, not operating-cost or
tens-of-GB acceptance.

The post-churn scratch data also reaches **4,653,084,672 apparent bytes**. A
disposable page-reuse implementation now reclaims dead slab windows and
promotes retired pages between complete entries. It does this only in the
private restoring Engine, which has no durable root. Ordinary two-generation
reclamation is unchanged. The fixture's data-file length changes **120,913,920
-> 50,331,648 bytes** with identical portable checksum and sequence. Eighteen
focused Safe checks, ten runtime mutations and full Fast/Safe **613 / 1 skip**
pass, and the current live, crash and upstream gates are refreshed. The
extended Safe **128 MiB** lifecycle also passes **89/89**, including
promoted-receiver history and authenticated restart. The clean Fast **2 GiB**
comparison now completes **89/89**: original exec **2746**, report
`.zig-cache/snapshot-scale/private-reuse-history-2g-20261031.json`, binary
`0936511c28938fe829794ac5d54ecbfc551d3d532d42c606932ebb4c2368ce04`. The report
SHA-256 is `513687e2b6dc05272b199a2e0460075c4198580646b462238e6b8d608b94da68`.
The fixture is removed and no cleanup timeout is reported. In this single-run
pair, the post-churn scratch maximum falls **4.65 -> 2.30 GB** and the fixture
peak allocation **30.78 -> 28.71 GB**, but the foreground maximum rises **17.85
-> 21.27 s**. Sampled allocation includes a peak of **2.156 GB** from an open
unlinked image. All lifecycle phases and receiver history pass. Native layout,
costs and full scale/fragmentation acceptance are still open. Details:
`tests/e2e/results/snapshot-private-reuse-scale-2g-20261031.txt`. See also
`tests/e2e/results/snapshot-private-reuse-20261031.txt` and the design review.
This continues the space/cost work and does not complete it.

**Next completion step: history safety, storage bounds and operational
acceptance.** The remaining order is:

The load-liveness fix has passed its partition gate and the clean 2 GiB
lifecycle with the contact change. The private-reuse run also completes 89/89
under the same workload and timings. The comparison above shows storage savings
and leaves foreground pauses unresolved. The queued packing verification starts
only after the original measurement process exits. The follower batch-packing
candidate now passes focused Fast/Safe and three runtime mutations, and is
adopted into the worktree. Initial-load fixture file length falls **75.5 ->
41.9 MB**, including checkpoint/reopen checks. Upfront reservation of the retry
command payload also passes its focused controls and its pre-fix runtime
mutation. Combined Fast/Safe each pass 619/1 skip, and both server builds
succeed. Current CRUD/index/TTL, crash, cluster, snapshot and disk-full gates
pass, and upstream file scores match the previous run. The combined Safe
128 MiB lifecycle passes **89/89**. Scale controller **49210** now owns the
clean Fast 2 GiB comparison, PID/start **1232262 / 108436978**; that job must
be left running. Details:
`tests/e2e/results/snapshot-packing-capture-gates-20261031.txt`. New scale
measurements, fragmented churn and the remaining capture/history safety work
are still owed.

1. Verify and measure the follower-packing candidate. Then address the
   remaining scratch and live native layout, foreground pauses and append retry
   costs. The completed private-reuse comparison closes its pending 2 GiB
   observation. Lifecycle passes alone do not establish operational acceptance.
2. Finish bounded legacy recovery/migration, with live crash, rollback, resync
   and capture-fault checks. Establish the distinct migration incomplete-history
   217 boundary. Keep retained exact and incomplete replies. Raising capacity
   does not close this, and neither does guessing expiry from the current wall
   time.
3. Address the space use and foreground disruption of the failed 20 GiB run,
   and obtain a complete lifecycle measurement on the current source. Inspect
   per-file peaks, live data, native materialization/MVCC, the retained/pinned
   tail, deleted inodes, temporary generations, RSS and foreground costs.
   Investigate the multi-second pauses and the build/reopen costs found by the
   2 GiB pilot before calling the operational cost acceptable.
4. Measure peaks with default automatic and concurrent jobs, and close the
   representation comparison on one harness. Finish the scale, compatibility
   and benchmark gates below. A passing serial portable-image run alone does
   not close the objective.

This continues the active snapshot work; it is not a new replication
milestone. Dynamic membership and more aggregation stages are separate.

**Progress review and recommended next major step, 2026-10-31:** source and git
history confirm that the replication work is present: `cd311ec` implements
Raft members and `7102b8e` connects prepared document application. The current
worktree also connects automatic snapshot creation, asynchronous installation
of received images and native checkpoint maintenance in `Node.start`. The
remaining task is to **finish operationally bounded snapshot replication and
get it accepted**. P4 does not need to start again.

At **2026-10-31 02:57 Moscow time**, the same 20 GiB job was running post-churn
snapshots with no reported failure. It had loaded **21,474,889,566 BSON bytes /
327,431 rows** and completed **327,430 replacement rows** across two churn
rounds in **2,247.751 seconds**. Its sampled peak allocated fixture space was
**280,477,736,960 bytes across three members** at that point. Its harness
PID/start identity and the parent identities of all three children were
verified in the native process namespace. The binary, harness and metrics
hashes still matched the launch record. This is partial evidence, not a
completed lifecycle gate. No server rebuild or competing heavy runtime gate was
started for this review. Evidence: `tests/e2e/results/plan-progress-20261031.txt`.

The job's terminal result at **2026-10-31 04:04 Moscow** supersedes that
observation: **23/1**, a reserve breach, **355.7 GB** peak allocated fixture
files, and the later lifecycle phases not reached. The original harness cleaned
its fixture. `snapshot-scale-20g-progress-20261031.txt` records the final
report hash and the preserved component inventory. The next run must remove the
excessive copies and temporary materializations and measure their cost. Lowering
the reserve, or counting the partial run as acceptance, is not an option.

Acceptance for this next major step requires:

- durable session-history integration and legacy recovery;
- the distinct incomplete-history boundary;
- the completed 20 GiB lifecycle;
- space and foreground-cost measurements with default automatic and concurrent
  jobs;
- the same-harness committed-COW/immutable-image comparison;
- refreshed compatibility and benchmark evidence.

The 2 GiB pilot's **11.3-second** and the current 20 GiB first round's
**103.2-second maximum write latency** make investigating pauses part of that
work. The 20 GiB figure overlaps other workloads and needs a clean follow-up.
Once these gates close, the recommended next major step is the **stable v0.1.0
release track** below: verify the installed service lifecycle, decide the
accessible distribution channel with the human, and gate and sign a release
candidate. P3's remaining aggregation stages can follow. They do not resolve the
measured replication operating costs.

**Design and measurement still owed**, building on
`docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md` §5 and
`docs/P4_CLUSTER_DESIGN_REVIEW.md` §6. Compare a pinned committed COW root with
an immutable snapshot generation on one harness. The existing pager does not
provide persistent snapshot pins. In the implementation above, specify the
exact committed anchor, the base publication and directory-fsync order, safe
prefix retirement, restart and rollback recovery, snapshot transfer, concurrent
catch-up and the resync policy for lagging members. Then close the remaining
representation and scale measurements. A working checkpoint that contains
uncommitted writes must never become the committed base.

The proposed scope and acceptance gates are:

- **Safe base and prefix retirement.** Crash and mutation checks at every
  publication/retirement boundary prove that the committed base and retained
  tail always reconstruct the required committed state. No page reachable from
  a retained base may be reused. Required history is never discarded to meet a
  limit.
- **Snapshot plus tail for recovery and initial sync.** A wiped member and a
  member behind the retained window install a validated base, then catch up
  while writes continue. Collection UUIDs, indexes, credentials/grants, the
  cluster clock and safe retry/committed-transaction history are preserved.
  Interrupted installs and losing branches must recover before serving.
- **Accurate history boundaries.** Keep exact retry replies where available and
  explicit incomplete-history markers otherwise: the reference's 217 must be
  returned instead of re-executing an old successful write. Stream tokens
  outside the available history still answer 286. A durable change-stream
  window is separate work unless the review explicitly includes and gates it.
- **Measured bounds and regression gates.** Show repeated compaction under
  sustained writes without journal growth proportional to total lifetime
  history. Account for live data, the retained tail, pinned pages and temporary
  generations. Measure snapshot creation, rollback and resync at tens-of-GB
  scale, plus the write-throughput/latency cost on the same harness. Run
  Fast/Safe, the applicable e2e and crash gates, cluster.js, upstream
  replica-set retryable writes/transactions, and scorecard and benchmark
  comparisons. Commit the measurements with the work.

**Close-out, 2026-11-05/06** (measured on `ada38ee` plus this work, binary
`c5ef7ee0...` built as `.zig-cache/ab/d`; re-gated after rebasing onto
`1d8f105`: Fast unit suite, cluster 84, cluster-snapshot 60,
cluster-retry-flush 8):

- **History safety closed.** A command flushed in several journal entries lost
  its completed statements if the leader died between entries, and the
  successor ran them again (E11000 on an ordered `insertMany`, reproduced).
  Flushes now carry them. A capture failure in cluster mode rolls the member
  back and answers 11602 instead of journaling writes without history. v1
  legacy history at capacity reaps as a v1 member did. No path loses history
  now, so the distinct 217 has nothing to mark. The legacy torn statement keeps
  5637601. Gate: `tests/e2e/cluster-retry-flush.js`. Details are in the design
  review, "History safety closed".
- **Pauses attributed and reduced.** The checkpoint gate is not the cause
  (≤1.4 s). Journal fsyncs wait behind other members' unsynced image writes on
  the shared disk. Paced image fsyncs and write-back before the checkpoint gate
  are adopted after a four-way A/B (all 89/89): first-round write maximum 22.9
  -> 3.9 s, post-churn 23.6 -> 11.0 s, gate holds of ≥500 ms 179 -> 22. The
  builder's unpaced scratch write-back and ~1 s follower fsyncs remain.
  `tests/e2e/results/snapshot-pauses-ab-20261106.txt`.
- **Default automatic jobs measured, not solved:** 89/89 and 19 installs, but
  +35% peak space, a 24 s checkpoint fsync and a 22.9 s write maximum while all
  three members build at once on one disk.
  `tests/e2e/results/snapshot-automatic-2g-20261106.txt`.
- **Representation decided: the immutable image stays.** On the same run a
  pinned COW root would hold back ~2.03 GB against the 2.15 GB image, so space
  does not decide it. A leader cannot take a pin, and a wiped member still needs
  an exporter. `tests/e2e/results/snapshot-representation-20261106.txt`.
- **Gates refreshed on that binary:** Fast/Safe unit suites, cluster 84,
  snapshot/transfer/retention/checkpoint 60/60/54/32, crash and generation
  gates, cfo 16/16 and 17/17, e2e and crash pair, retryable 22. Upstream is
  unchanged: retryable 109/1/32, transactions 132/15/111, change streams 23/21.
  The scorecard is identical at 272/33/182, and the benchmark shows no
  MultiforaDB regression. `tests/e2e/results/snapshot-history-closeout-20261106.txt`,
  `bench-20261106-004355.txt`. mongosh-smoke was not run (no mongosh on the
  host).
- **20 GiB lifecycle completed: 89/89.** Every phase ran on that binary in
  7.3 h: load, both rounds, churn, restart, rollback from image plus tail, and
  wiped resync, where the receiver installs the leader's image, is promoted and
  keeps exact history. Then an authenticated restart. Peak allocated space was
  238.6 GB across three members (~3.7x live per member), with 133.5 GB still
  free above the reserve. The 2026-10-31 run breached at 355.7 GB. Write p50 was
  68-134 ms. Maxima during builds were 5.7-9.0 s, all journal fsyncs on the
  shared disk. The first attempt stopped on the harness's own sample cap, which
  now thins samples instead of failing.
  `tests/e2e/results/snapshot-scale-20g-20261106.txt`.

**Acceptance, item by item** (the list above, unchanged):

- Durable session history and legacy recovery: done.
- The 217 boundary: settled; no path produces it.
- Capture faults and partial flushes: gated.
- The 20 GiB lifecycle: completed.
- Space and foreground cost with default automatic/concurrent jobs: measured.
- Committed COW vs image: compared on one harness and decided.
- Scorecard and benchmark: refreshed.
- The multi-second pauses: investigated, as the list requires. They are
  attributed to journal fsyncs behind other members' I/O on the shared disk,
  and the two largest causes are fixed.

What the investigation leaves is measured but not solved, and is not called
acceptable here:

- concurrent automatic builds (+35% space, 24 s fsync stalls on one disk);
- the scratch builder's unpaced write-back;
- ~1 s follower fsyncs during builds;
- write maxima of 5.7-9.0 s during 20 GiB builds;
- the ~0.5 s journal-fsync-bound 4 MiB majority batch, which predates this
  work.

Every item was re-measured on the committed source `01865a2` (this work rebased
onto the database lock): the 20 GiB lifecycle 89/89 again, all regression and
upstream gates, the scorecard byte-identical and the disk benchmark within run
spread (`snapshot-scale-20g-20261106.txt`, `bench-20261106-225922.txt`). The
human decides whether those costs block the stable v0.1.0 track that PLAN
recommends next.


**Stable v0.1.0 is a separate release track:** the installed systemd
system-account lifecycle is still unverified, an accessible distribution
channel needs the human's decision, and the stable candidate needs its own
fresh gates and signed artifacts. P4 and this follow-up were not requirements
of the original standalone release bar. P3's aggregation tail is still
open. Dynamic membership, concurrent leader writes and native TLS are not added
to the snapshot scope.

**Stable v0.1.0 track started 2026-12-02.** The human's decisions:

- The measured snapshot costs above **do not block** v0.1.0. They are listed
  under "Known limitations" in CHANGELOG's release entry.
- The distribution channel is settled: the repository is public on GitHub and
  `install.sh`/`tools/release.sh` use it.
- **0.1.0-rc.1 comes first.** It is the first release published on GitHub, so
  it exercises that path. The same commit is promoted to 0.1.0 if nothing turns
  up. *(Superseded on 2026-12-17, below: `tools/release.sh` cannot promote
  the same commit.)*
- The systemd system-account lifecycle is verified by
  `deploy/verify-systemd.sh`, which the human runs as root. It installs the unit
  exactly as its header says, then checks client writes, restart, SIGKILL
  recovery, clean stop and a second start, and removes everything on exit.

**Decisions of 2026-12-17 (the owner), on the RC's scope and SHA.** They
answer the question RC-TAG raised in the
[production-readiness queue](#current-work-queue-production-readiness):

- **The RC follows FIX-PROJ and FIX-FEED.** Its scope is the current tree plus
  those two fixes, so it includes `$redact` (cf5f1b8) and `$graphLookup`.
- **The candidate SHA is fixed after those two rows land**, not before. RC-SIM
  and RC-HOST run on that SHA.
- **The sources already say `0.1.0-rc.1`** (`src/commands.zig`'s
  `multifora_version` and `build.zig.zon`), so the RC needs no version commit.
- **Before the tag:** the GitHub Actions CI for that SHA, and
  `deploy/verify-systemd.sh` run on a separate VM, not on a development host.
- **Stable 0.1.0 is a new commit**, not the RC's SHA. It changes only the
  version and release metadata (the two version strings and CHANGELOG), and
  the gates are repeated on it. This replaces "the same commit is promoted",
  which `tools/release.sh:113` blocks: it refuses an argument that differs
  from the version in the sources.

### v0.1.0: the release bar

*Decided 2026-08-17, when the question "what besides TLS does v0.1.0 need" had
no document to answer it from.*

**v0.1.0 was not defined anywhere.** Every occurrence of `0.1.0` in this
repository was a placeholder in an example: `install.sh`'s `--version 0.1.0`
usage line, `AGENTS.md`'s `tools/release.sh 0.1.0`, and the symlink
illustration in `docs/DISTRIBUTION_DESIGN_REVIEW.md` §5. Nothing said what the
version would contain. Version numbers had tracked release-engineering patches
(0.0.1 shipped the installer, 0.0.2 fixed an error message and a stray literal)
separately from M0–M9 and P0–P4, and nothing linked the two. This section gives
the number a meaning before it is published.

**The bar: v0.1.0 is the first version that may be deployed.** It does not
mean feature-complete against mongod; the compatibility rows measure that
separately and will keep moving for a long time. Deployable means a server
that someone other than its author can bind to a non-loopback address and leave
running. That is this phase's subject ("safe to run"), applied to a version
number.

**Why the bar is more than TLS.** The compatibility work measured whether this
server answers what mongod answers, and it scored well, which is easy to
mistake for readiness. Measured against the deployment bar, TLS is about a
sixth of the work, and three other gaps each block a network deployment:

- **P2 (authorization) is a separate requirement, not a refinement of P1.** M7
  correctly refused roles instead of storing roles it would not enforce, so
  every authenticated client is root. TLS without P2 secures the channel to a
  server that cannot tell users apart.
- **One client can block the server, and nobody can see or stop it.**
  `server.zig`'s accept loop uses `async_limit = .unlimited`. This is
  deliberate (its comment records why), but with no cap it means a thread per
  connection and no bound on connections. There are no socket timeouts, so a
  connection that sends nothing holds a thread forever. `maxTimeMS` is accepted
  and ignored. There is no `currentOp` and no `killOp`. Each of these is
  reachable before authentication.
- **There is no way to take a backup.** D6.6 named a `backup` command as
  something the layout must not block, and it was never built. D6.6 also
  records why its absence matters: *raw file copies are not consistent while
  the checkpoint lags*. So the obvious procedure is wrong, and the README does
  not mention backups at all.

**The operational commands have the bug class amendment A6 covers.** A6 says
an unimplemented construct is refused, not answered with an empty or invented
result. It has been applied to collation, the aggregation accumulators, `let`,
`readConcern`/`writeConcern` and `local.oplog.rs`. It was never applied to the
commands an operator uses. `getCmdLineOpts` answers a hardcoded
`dbpath: "multiforadb.log"` and `port: 27017` whatever was passed.
`serverStatus` answers a hardcoded `host`, and its `connections.current` is the
monotonic connection counter, not the live count, so it only ever rises. `hint`,
`allowDiskUse`, `comment` and `bypassDocumentValidation` are accepted and
dropped; they do not appear anywhere in `src/`. These are the same wrong
answers the milestones removed elsewhere, now given to the operator on call.
v0.1.0 fixes them.

**What is in.** The full breakdown, with file references and the gate each item
owes, is the working document. The rows are:

- LICENSE and the release hygiene around it;
- P1 TLS;
- P2 authorization;
- the peer address, which the server never recorded;
- connection caps, socket timeouts, `maxTimeMS`, `currentOp`/`killOp`;
- a signal handler and a clean shutdown, which the server never had;
- structured logging in place of 108 `std.debug.print` calls;
- correct answers from the operational commands above;
- a backup procedure;
- a written statement about on-disk format compatibility.

**Done so far** (two of these items each needed a correction, recorded after
the list):

- the connection ceiling and the handshake timeout (`--max-connections`,
  `--handshake-timeout-ms`);
- the live connection gauge, which fixed `serverStatus.connections.current`
  reporting the monotonic total;
- the abandoned-transaction abort and the idle-session reap; the reap calls a
  `sweep` that had existed since M4.5 with no production caller;
- the refusal to start with `--auth`, no users and a network bind;
- `maxTimeMS`, honoured at sixteen sites, with every refusal code measured
  against mongod 8.3.7 side by side.

Three things the plan got wrong:

- **The ceiling cannot use `async_limit`.** Past the limit, `groupAsync` runs
  the handler inline on the accept fiber. An inline task is also invisible to
  the group and cannot be cancelled, so the bound would have cost more than it
  gained.
- **`SO_RCVTIMEO` is unusable** with `std.Io`, which treats the `EAGAIN` it
  produces as a programmer bug and panics in Debug. The idle reaper is a fiber
  that calls `shutdown(2)` instead.
- The plan predicted the pinned scorecard would move once `maxTimeMS` stopped
  being ignored. It did not change by a single byte, because the runner
  rewrites `maxTimeMS` from CSOT `timeoutMS`, and §6 already records that as
  the one assertion it does not make.

**Two of those are done, and the smaller bug was hiding the larger one.**
`client_desc` was the literal `"127.0.0.1:0"` on every
connection, so `whatsmyuri` answered a fixed string. That was cosmetic, but it
hid a real bug. mongod's first-user exception is the *localhost* exception:
with `--auth` and an empty user table, `createUser` is allowed without
credentials, from loopback only. This server implemented all of that except the
loopback check, because the dispatch had no address to test. So with
`--auth --bind 0.0.0.0`, the first client on the network to connect could
create the first admin account. `server.zig` now calls `getpeername` on the
accepted socket. This uses `std.posix` against the house style, with the same
justification `pager.zig` records for its own use: `std.Io` has no way to ask.
Dispatch tests `ctx.client_is_loopback`. Loopback is all of `127.0.0.0/8`,
`::1`, and the v4-mapped form a dual-stack listener sees. If `getpeername`
fails, the peer is *not* loopback, so an unidentified peer gets no privileges.
A unit test asserts the refusal, the loopback success, and that the exception
ends once a user exists. It is mutation-checked by deleting the conjunct, which
changes the first assertion from 13 to null.

**The format statement is a decision, not a task, and the easiest item to
skip.** `pager.zig` checks its format byte for strict equality and otherwise
answers `InvalidDataFile`, the same error as corruption, through an
`open_failed` path that can only explain `FileNotFound`. There is no migration
tool and no dump/restore, so the first format change strands every database
written before it. Below 0.1.0 that was acceptable because nothing was
promised. At 0.1.0 the release must state one of: the format is stable from
here, there is an upgrade path, or neither. Saying nothing is not an option,
because users read a version number as a commitment.

**What is explicitly out**, listed so it does not come up later as a surprise:

- P4 replication (larger than M0–M9 together, and A9 recorded that the
  advertisement does not depend on it);
- Windows (§6's one remaining `(open)` row; a compile failure, not a packaging
  gap);
- P3's tail;
- `explain`, which is not implemented and, unlike the other gaps, is not even
  listed in the README's "Not (yet) implemented";
- `collMod`, tailable cursors, ICU collation, geo/text/wildcard indexes, snappy
  and zstd, a query profiler;
- per-page data checksums. The header and both watermark slots are hashed, but
  B+tree pages and the document slab are not, so corruption inside an extent is
  not detected. This is a real gap, recorded here and not fixed here.

### The TLS decision: a gateway

*Decided 2026-08-18, after being asked how TigerBeetle solves the same problem.*

**TigerBeetle does not solve it; it leaves it out of scope.** Checked in the
source: there is no TLS code in the repository, no TLS issue by title, and TLS
between clients and replicas is on the roadmap (issue #259). The documentation
is explicit: *"You should never allow untrusted users or services to interact
with it directly"*, *"TigerBeetle does not support authentication"*. The
recommended architecture puts a stateless gateway in front for authN, authZ and
TLS, with the database behind it on a trusted network.

**Two objections to copying that approach were raised here, and neither held
up:**

- *"Without TLS, passwords cross in clear."* **Incorrect.** SCRAM does not
  transmit the password; `src/scram.zig:8-12` says so, correctly. An
  eavesdropper gets the salt, the iteration count and a nonce-bound proof. That
  allows an offline dictionary attack, not a stolen credential. The one place a
  password does cross is `createUser`'s `pwd` (`src/commands.zig:3913`). The P1
  row's text said "every credential", which overstated the gap.
- *"MongoDB drivers require TLS."* **They do not.** Plain `mongodb://` is
  normal; only `mongodb+srv://` turns TLS on by default. A driver connects with
  `tls=true` to the gateway, and the gateway speaks clear to the database. This
  is how pgbouncer fronts Postgres.

**One interaction does not carry over, with a feature built two commits
earlier.** `client_is_loopback` restricts the first-user exception, and a
gateway on loopback makes *every* client look like loopback. The hole closed by
the `getpeername` work reopens in exactly the recommended deployment. The
proxy cannot be detected, because the MongoDB wire protocol has no
forwarded-for field. So the dependency on the address is removed instead. The
plan is `--bootstrap-user` at startup. The interim fix that shipped was a
**refusal to start** with `--auth`, an empty user table and a non-loopback
bind. That did not close the hole: the recommended gateway runs on the same
host and forwards to loopback, which the refusal allowed.
**`--bootstrap-user` landed (2026-11-02)** for the standalone server. With
`--auth` and no users it creates the named user (root on `admin`, password from
`MULTIFORADB_BOOTSTRAP_PASSWORD`) before listening, and refuses to start
without it. No unauthenticated `createUser` remains. A replica set member's
first user is a replicated write, which it cannot make before the set exists.
So a member takes the same flag as a *login*: root on `admin` while the set has
no users, held by the server, not the Engine, so it works before
`replSetInitiate`. Neither `replSetInitiate` nor `createUser` is accepted
unauthenticated any more.

**Why in-process TLS was deferred.** Three reasons, most important first:

1. The only pure-Zig candidate, `ianic/tls.zig`, declares
   `minimum_zig_version = 0.17.0-dev` on main and has **no tags at all**. A
   compatible window exists (`fe60069`, 2026-04-15, "upgrade to zig 0.16.0";
   `5452baf`, 2026-05-11, still min 0.16), but adopting it means vendoring an
   untagged three-month-old commit and maintaining the fork.
2. It would be the project's first external dependency, and cryptography is the
   worst category for a first dependency.
3. `install.sh --build-from-source` fetches a source archive from Gitea and runs
   `zig build`, so a `build.zig.zon` dependency would add github.com to the
   install path.

The row returns when the project moves to 0.17, or when tls.zig lands in std
(its author is upstreaming it).

**What ships instead**: the deployment model, stated in `README.md` and
`SECURITY.md`, and a startup warning on a non-loopback bind that names what
crosses in clear. Operators need to know which configuration they are running
for it to count as supported.

### What the v0.1.0 row still owes

The operational pieces and **P2 authorization are implemented**. Deployment
verification was revisited on 2026-10-13:

- **Docker is exercised on Linux x86_64**: 25 checks cover a fresh named
  volume, the non-root writer, clean drain, crash recovery, data and unique
  indexes. `/data` ownership and a build context containing local data/cache
  files were corrected. The systemd unit passes `systemd-analyze verify` with a
  staged executable. A disposable user service with the shipping
  hardening/limits passed restart/checkpoint, SIGKILL recovery and clean stop.
  The exact named system-account installation is still unverified. TLS
  termination through a restricted HAProxy container passed trusted-CA
  SCRAM/CRUD and rejected an untrusted connection. Stopped-file backup/restore
  kept data, indexes, credentials and grants. The launchd plist passes
  `plutil -lint`.
- **CI has a registered runner**: run 1873 executed commit `6bb1ee5` and failed
  downloading Zig, before running tests. Compiler downloads now have bounded
  retries and caching. Run **1908**, commit `b276ade`, completed successfully:
  fast/safe units, server build, C API differential, driver e2e and crash
  recovery. Run 1894 exposed an eager `Group.async` dependency deadlock on the
  unit runner. The concurrency tests now require `Group.concurrent` and run with
  an async pool limit of zero. This closes the hosted-CI verification item.
- **Signing is exercised for beta**: the human selected the existing hardware
  SSH key. The tag and `SHA256SUMS` are signed, with the manifest bound to the
  `multiforadb-release` namespace. `install.sh` accepts one independently
  configured SSH public key and refuses a missing signature or verifier, another
  signer, another namespace, or tampering. Minisign and GPG are still
  available. A public key served by the release host is not an independent
  trust anchor. Getting it by another route is the operator's job.

- **Repository visibility.** At the time of this audit the repository was
  private on Gitea, and anonymous repository/release API requests returned 404,
  while the installer instructions assumed public distribution. This is
  resolved: the repository is now public on GitHub
  (`github.com/shkmv/MultiforaDB`), and release assets are served from there.

**This audit reproduced and fixed a release-blocking authentication bug.** The
M7 user table never reached the checkpoint catalog, although its design
required it. Checkpoint truncated the user table's only durable log records, so
a clean restart could erase every account and reopen the first-user exception.
A new optional trailing catalog section stores credentials and role bytes
inside the catalog checksum. User mutations exclude checkpoint through both the
WAL append and the table update. Empty collection catalogs also restore their
watermark sequence; `dbs.count() > 0` was not a valid test for a loaded image.
The regression test fails before the fix and when the user section is omitted.
The real-driver auth gate adds clean checkpoint/restart checks. This fix cannot
reconstruct user records that were already truncated.

*The two items this paragraph used to list as not built are now built.*
`--config` reuses the argument parser over the file's tokens, so the file and
the command line cannot drift apart. SIGTERM/SIGINT drain, checkpoint and exit;
in the measurement this took a 1.35 MB log to 16 bytes and left all 40,000
documents intact. A `shutdown` *command* was considered and declined: until P2
exists, any client could send a wire command that stops the database.

**Sequencing, where it differs from the P-row order.** Resource control comes
*before* the TLS code. An unauthenticated client can already exhaust the
server, and a TLS handshake makes a connection more expensive to establish, so
landing P1 first would make that problem worse. The peer address and the
loopback gate come next, because they are small and the gate closes a live
hole. Then P1, then P2 in the order this plan already argued for. The rest is
independent.

### Bug found by the spec harness: `$sort` in an aggregate crashes the server

**Severity: remote, client-triggerable heap corruption. Present at `86c6283`.**
Fix this before anything else in M0.

In `commands.cmd_aggregate`'s `$sort` stage, the branch that materializes a
stream that is not yet materialized builds its list with the *reply arena*, then
hands it to `trees`, whose `defer trees.deinit(ctx.gpa)` frees it with the
**gpa**:

```zig
var all: std.ArrayListUnmanaged(*const bson.Document) = .empty;
for (offs.items) |off| try all.append(arena, try doc_tree(arena, coll, off));
trees.deinit(ctx.gpa);
trees = all;            // arena-owned buffer, gpa-freed at scope exit
```

So the list buffer is freed by an allocator that never owned it. macOS malloc
catches this and aborts (SIGTRAP, exit 133) with no panic text, so the symptom
looks like "the connection closed":

```
  faulting thread:  mfm_free  <-  Allocator.rawFree
                    <- array_list.Aligned(*const bson.Document).deinit
                    <- commands.cmd_aggregate
```

Trigger: **any pipeline with `$sort` and no preceding `$group`**, e.g.
`aggregate([{$sort: {x: 1}}])`. With a `$group` first, the stream is already in
tree form, the branch is skipped, and nothing happens. Every existing e2e
aggregate case sorts *after* grouping, which is why this went unnoticed:
`e2e.js` and `e2e6.js` both use `$match + $group + $sum + $sort`.

Fix: allocate the list with `ctx.gpa`. The `*const bson.Document` values may
stay in the arena, which outlives the command; only the ArrayList's own buffer
needs an allocator that matches its `deinit`. Add an e2e case for a bare `$sort`
pipeline, and mutation-check it by restoring `arena` on the append.

### Bug found by the spec harness: a nameless command leaked the catalog lock

**Fixed. Severity: permanent denial of service, remotely triggerable by an
ordinary query.** This bug blocked the M0 scorecard and cost three invalid
baselines.

`dispatch` resolved the namespace *after* taking the catalog lock, and returned
with `orelse return` when the collection name was missing. A plain return runs
neither the `errdefer` nor the explicit unlocks, so the shared lock stayed held
for the life of the process. `db.aggregate(...)` triggers it: it sends
`{aggregate: 1}`, whose value is not a string.

How it stayed hidden matters, because the pattern recurs: readers do not notice
a leaked *shared* lock. `ping` and `listDatabases` kept answering in
microseconds, and an external prober saw `ok 15ms` throughout the hang, so the
server looked healthy. Only a write that needed the catalog exclusively to
create a collection blocked. The damage appeared one command later, on a
different connection, as a client-side timeout with nothing linking it to the
cause.

The driver's own command log found it: an insert waited for exactly
`socketTimeoutMS` against an idle engine.

Namespace resolution now happens before any lock is taken. Two lessons are kept
in `tests/spec/README.md`: a responsive server does not prove the engine is
healthy, and probe with the operation that is stuck, not with `ping`.

### Bug found by the spec harness: unacknowledged writes corrupt the connection

**Fixed** (in M0, not M1 as originally recorded, because it is a correctness
bug, not a missing feature, and the fix is a few lines).

`wire.Message.flags` is parsed and stored but **never read**. A driver sending
an unacknowledged write (`writeConcern: {w: 0}`) sets `moreToCome` (bit 0x2) on
the *request* and does not wait for a reply. The server replied anyway, so that
reply sat unread in the socket and every later command on that connection read
the wrong reply. Reproduced end to end:

```
acknowledged insert:                     ok
unacknowledged insert returned:          {"acknowledged":false,"insertedId":2}
next command on same connection FAILED:  MongoUnexpectedServerResponseError:
                                         BSON element "cursor" is missing
```

`countDocuments` read the stale `insert` reply. So `w: 0`, a normal performance
choice, broke a connection on first use. The existing e2e suites did not catch
it because none of them use `w: 0`.

The fix suppresses the reply when `flags & 0x2` is set on an OP_MSG request; the
command still runs. The e2e case pins `maxPoolSize` to 1, because with a larger
pool the driver may give the next operation a different connection and hide the
bug.

### What the harness was worth

Its first valid run, after the two bugs above and two leaks in the runner
itself were fixed, reports **131 pass, 161 fail, 195 skip** over 175 files,
with zero timeouts. Before the catalog-lock fix the same suite reported 45
passes. That difference is what one leaked lock was hiding. It is also why a
scorecard is committed only once it agrees with every case that passes in
isolation.

The remaining failures are real work, and they fall into clear groups:
update-operator gaps (`bad update`, `update must be a document`, M3),
unimplemented commands (`distinct`, `$merge`, `$out`, M2/M3), and result-shape
mismatches in `bulkWrite`/`insertMany`. That grouping, not the total, is the
milestone backlog.

All three named commands have since landed: `$out`/`$merge` in M2, `distinct`
as M3's first commit, and the `arrayFilters` cluster (14 cases) with M3's
positional operators. The same grouping today gives this backlog: the
`findOneAndUpdate`/`findOneAndReplace` shapes (~10), pipeline-form updates
(~10), and `create-null-ids` (6).

---

## 4. Ground rules (inherited and new)

From ROADMAP.md, still binding:

- **Measure A/B on one harness. Do not trust the model.**
- **Mutation-check any test guarding an invariant**: break it and confirm it
  goes red.
- **The index invariant is absolute**: an index only generates candidates;
  the full filter is re-applied afterwards. Over-approximating is slow;
  under-approximating is a wrong answer.
- **The database must always open**: replay never refuses to start over
  recoverable damage.

New for the mmap era:

- **The checkpoint never describes a state ahead of the durable log
  tail.** Watermark advancement is the last step of the checkpoint
  protocol, after the data-file fsync.
- **No page below the stable mark is ever stored into.** The rest of the
  crash-safety design depends on this rule (Amendment A1). It is enforced
  structurally by routing every writable page access through a
  copy-on-write accessor, and mechanically by `mprotect`-ing the stable
  prefix read-only in ReleaseSafe and test builds, so a missed COW segfaults
  in the suite instead of silently corrupting a database.
- **A checkpoint never renumbers slab offsets.** Index leaves hold physical
  offsets; only a full rebuild may move documents, and it rebuilds every
  index in the same pass.
- **Index entries carry a slab offset, not a document id** once the docs
  map is dropped (Amendment A3).
- **Write-then-extend discipline** for mmap: ftruncate before touching new
  pages; never fault past the end of the mapped file (SIGBUS protection).
- Replay idempotence of `apply_record` is a *tested invariant*. A lagging
  checkpoint is safe because of it.
- **`Engine.seq` is restored on open** as `max(watermark.seq, max replayed
  record.seq)`. M0 fixed the earlier restart-at-zero behavior; without this
  restore a watermark would silently discard later records.
- **A log rewrite never emits a record whose seq is ≤ the data file's
  watermark**, or the next open discards it. The pre-M0
  `compact_snapshot_coll` stamped every re-emitted record with the live
  `self.seq`; M0 replaced that path with a rebuild and an empty log.

---

## 5. Milestone 0: work breakdown (where the next session starts)

The original eight-step list is refined into the ordered commit sequence
below. The work is the same. The order keeps **`zig build test` in
ReleaseFast *and* ReleaseSafe, plus the e2e matrix, green at every commit**.
Steps 2-5 exist to make step 11 smaller; without them it is one large
change.

The data file's own format is recorded in `src/pager.zig`'s header comment,
in the style of the log format at the top of `src/storage.zig`. Its shape:
an array of 4 KiB pages with a single tail-bump extent allocator. Page 0 is
the file header, pages 1-2 are the watermark double buffer, pages 3.. hold
data. D6.1 called for a region table, but the region count is dynamic and
unbounded (one node arena per index, one slab per collection), and N
contiguous regions cannot all grow at the tail. With extents there is one
growth path, so the write-then-extend discipline lives in one place, and
`ls`/`du` report the real size, as D6.6's backup story needs.

| # | Commit | Notes |
|---|---|---|
| 0 | amend this document | Amendments A1-A4 |
| 1 | spec-test runner + scorecard | original step 1, still fully independent |
| 2 | tighten `reserve_for`'s node bound | `n*(depth+2+n/8)+4` demands ~528 MiB of headroom for a 1000-entry multikey batch; free as ArrayList capacity, real file growth once the arena is file-backed |
| 3 | accessors for node pages and overflow bytes | pure refactor over the existing ArrayList; add the missing comptime asserts pinning `@sizeOf(Node) == 4096` and `@sizeOf(Slot)` |
| 4 | heap-allocate `Index`; move its scratch buffers out | kills the 5 KB struct memmove in `Collection.remove_index` that dangles a live `Plan.index` |
| 5 | `_id_` becomes `unique`; add an exact point lookup | Amendment A4, including the replay warning and the test-corpus updates |
| 6 | leaf payload becomes the slab offset | Amendment A3; the docs map stays as a shadow cross-check that asserts both agree |
| 7 | streaming candidates + a reverse leaf iterator | a materializing full scan is ~160 MB at the 20 GB gate; cursors are M1 but *streaming a scan* is required here |
| 8 | `src/pager.zig`: page allocator, mmap over a fixed reservation | engine-unused; unit tests only |
| 9 | watermark double buffer, catalog stream, free list | engine-unused |
| 10 | the doc slab lives in the data file | offsets become absolute; the reservation moves ahead of the log append. **First measurable point**: A/B bulk-insert throughput and RSS here, before the rest depends on it |
| 11 | node arena and overflow live in the data file | 11a overflow, 11b node pages + the id→page table |
| 12 | copy-on-write above the stable mark; two-generation free list | inert while the stable mark is 0, so testable in isolation first |
| 13 | checkpoint + watermark; open from the checkpoint; restore `Engine.seq` | log **not** yet truncated, so full replay stays a live safety net and both paths are exercised |
| 14 | truncate the log after a durable checkpoint | the safety net comes out in its own small commit |
| 15 | `compact` becomes a data-file rebuild | `compact_snapshot_coll` deleted; same tmp+rename+retry shape |
| 16 | drop the docs hashmap | original step 7 |
| 17 | gates | D7's six items; churn gate per amended D6.2 |

All seventeen commits have landed. Two harness fixes were prerequisites for
the gate and are also in. `bench-run.sh` no longer copies its report over
`bench-latest.txt` after a degraded run; before, a degraded run could
overwrite the baseline being defended. The four B+tree dev harnesses
(`spill.zig`, `spill2.zig`, `stress.zig`, `fuzz_split.zig`) now have a
`zig build fuzz` step. They were in no build step, so `zig build test` could
not detect an API break in the only code that fuzzes splits and >1 KB keys.

### The gate result

Measured numbers, and the command that reproduces each, are in
`tests/e2e/results/m0-gates.txt`. In short:

| D7 | gate | outcome |
|---|---|---|
| 1 | unit tests RF + RS | pass, 122/122 both |
| 2 | e2e matrix unchanged | pass, every suite |
| 3 | 20-30 GB smoke, RSS ≈ working set, fast reopen | pass at 21.5 GB |
| 4 | churn gate | measured, bounded, above the hoped-for 1.3x |
| 5 | benchmark parity | pass except bulk insert, -24% |
| 6 | spec runner + scorecard | pass, scorecard unchanged |

Two of these need explanation.

**D7.4** targeted ~1.3x of live data. It settles at 1.65x (delete-heavy) to
2.47x (update-heavy), flat in both cases. Before the gate's own findings were
fixed it was 4.1x and *climbing linearly*: nothing was reclaimed. The gate's
purpose (amendment A2) was to decide whether doc-level free lists are needed
after M0. They are, in M1. A rebuild needs a second copy of the live data
before the first copy can be freed, so rebuild-only reclamation cannot reach
1.3x however it is tuned. M0 needed a bound, and it has one.

**D7.5** requires that no phase8 row regresses. Bulk insert throughput
regresses 24%, reproducibly (732 → 555 MB/s). This is risk 1 as written:
document bytes now reach the disk uncompressed in the data file, in addition
to the LZ4 log, and that writeback bandwidth is new. Every other row is
within this machine's run-to-run spread. Two consecutive runs of the same
binary showed 27-51% spread on the sub-10 ms rows. The gate is met for the
read and latency rows and not for bulk load. The same change improves
`createIndex` by 62%, also reproducibly.

### What the gates found

Five bugs. No unit test or e2e suite had reached any of them. Four of them
need a long-running workload or a second concurrent writer to appear:

1. The compaction trigger had been dead since commit 14. It gated on
   `log.data_bytes`, and truncating the log at every checkpoint zeroes that.
2. `page_mut_cow` checked `p >= stable_pages`, which is false for a recycled
   page, so every write to one copied and freed it again.
3. First fit let copy-on-write's one-page requests shave the extents the doc
   slab needs, so the free list drained every generation.
4. A rebuild's freed space took two unrelated checkpoints to become reusable,
   so the next rebuild grew the file instead of reusing it.
5. `reserve_pages`' promise was a single counter on the pager, and two upserts
   on different collections release it independently. The first to finish
   revoked the second's promise mid-write. This aborted the server at four
   concurrent clients on the first concurrent benchmark after the data file
   landed. This is risk 3. Its mitigation (private pre-allocated runs) was
   listed in this document and never built.

The lesson for M1 is the shape of 1-4: each is a *reclamation* bug, invisible
to any test that does not run long enough to reach a steady state. The unit
suite showed that each mechanism works once. Only the churn gate showed that
none of them worked twice.

A compatibility gap also surfaced, outside M0's scope: `update.apply`
rejected any update document whose first key was not `$`, so `replaceOne`,
`findOneAndReplace` and `bulkWrite`'s `replaceOne` all failed with "bad
update". It was fixed right after the gate instead of being deferred to a
milestone, because it was small and the scorecard measured it (below).

### After the gate, before M1: two CRUD corrections

Not milestone work. Both came out of the gate run and were cheap to fix.

**Replacement-style writes.** MongoDB decides between an operator update and
a replacement by the update document's first field. A replacement replaces
every field except `_id`, which is immutable. Two options are now refused
instead of ignored: `multi` with a replacement, and `sort` on an update spec
(a MongoDB 8.0 addition; ignoring it would write a *different* document than
the client asked for). The scorecard moved from 131 pass / 161 fail to
161 / 131. Sixteen files improved and none regressed.

**`nModified` counted every write.** MongoDB counts a document as modified
only if the update changed it, and writes nothing when it did not. The check
is in the engine, where the document is already serialized, before the log
append. A no-op now costs no log record, no fsync and no garbage. This
exposed a second problem: `_id` was not stored first. MongoDB moves it to the
front whatever order it arrives in, and the Node driver appends a generated
`_id`, so replacing a document with itself was a byte-level change. 163 pass
/ 129 fail.

Both were found by *running* the suites, not by reading them. The second was
visible only after the first stopped masking it.

### Before the free list: eight bugs the M1 design work turned up

The doc-level free list increases traffic through the reclamation paths, so
those paths were reviewed before anything was built. Three of the eight bugs
were found by reading. The other five were found by the tests written for
those three. This repeats M0's gate lesson one milestone early: a reclamation
bug stays invisible until something runs long enough, or concurrently enough,
to reach the state that exposes it.

1. **`write_freelist` counted its entries before allocating its own pages.**
   The allocation goes through `take_free`, which `swapRemove`s an exact-fit
   entry. The loop therefore wrote one entry fewer than the count it had
   already committed to, and the hash landed eight bytes short.
   `read_freelist` then declared the list corrupt and dropped all of it. A
   one-page freelist stream and a one-page hole are both common, so this
   fired at almost every reopen: the free list had been discarded on every
   restart since it was added.

2. **The free lists were read and written with no lock.** `free_pages`
   appended to `free_pending` while `publish` rotated the three lists under
   `alloc_lock`, and `write_freelist` walked all three while a concurrent
   `free_pages` could reallocate them. Found by the test written for (1).

3. **A checkpoint never released the generation it replaced.** The catalog
   stream and the freelist stream are allocated fresh on every publish and
   were never freed, so an idle server grew without bound.

4. **A checkpoint could publish a watermark above the durable log tail.** The
   snapshot's `seq` check does not catch a writer that appended *before* the
   walk started and has not committed yet. The window is as wide as an fsync.
   This was an assertion, so the failure was a server abort under the load
   that makes checkpoints frequent. Without the assertion it would be the
   loss of an acknowledged write, because the truncation after a checkpoint
   would discard the record. The checkpoint now retries: it seals and
   re-snapshots.

5. **A document append could land in the published image.** `slab_reserve`
   checks that the append cursor is writable. `publish` can clear the
   unpublished set between that check and `slab_append`'s copy, because the
   log append and its fsync run in between. The result is SIGBUS where
   `protect_stable` is compiled in, and a silent overwrite of durable data in
   ReleaseFast, where it is not. Fixed with a pager-level append lock, held
   shared by appenders and exclusively by `publish`. It has no measured cost
   on the write path (8 clients × 1500 inserts at `{w:1,j:true}`:
   23779–24879 docs/s before, 23823–24452 after).

6. **`write_catalog` read `slab_extents` under only the shared catalog lock**,
   while `slab_reserve` appended to that ArrayList under the collection's.

7. **Writers that held no lock in common shared the engine's counters.**
   `live_docs`, `dead_docs`, `live_bytes` and `dead_bytes` are updated by a
   writer that holds its own collection's lock and the catalog lock shared.
   Two writers on different collections therefore lose each other's updates,
   and a reader could not read the totals consistently with the
   per-collection figures they should equal. The fix is `counter_lock`, a
   leaf lock, with a `Counters` snapshot for the two readers that compare
   them. This is the only one of the eight that is **not** mutation-checked.
   It aborted three of eight ReleaseSafe runs once (8) made the checkpoint's
   consistency check reachable. It then did not re-trigger in 34 further
   runs, on the reverted fix and on the pre-fix revision alike. The rate
   depends on machine load. The fix rests on inspection. The concurrency test
   now asserts the identity once everything is quiet, instead of relying on
   catching the race.

8. **The slab did not count what the appender skips.** `slab_used` grew only
   by a document's length. Two kinds of gap were counted nowhere: the gap
   left when a checkpoint pushes the append cursor up to a system page, and
   the tail of an extent abandoned because a document no longer fits. This is
   real garbage. The trigger that decides whether a rebuild is worthwhile
   could not see it, and it is part of the 1.65×/2.47× the churn gate
   measured.

Accounting is now an identity instead of four independent counters:
`dead_bytes` is the sum of `slab_used - live_bytes` over the collections that
exist. `read_catalog` recomputes it on open instead of trusting the
watermark's hint. `compact` recomputes it from what a rebuild leaves behind
instead of zeroing it. `write_catalog` returns both sums, and the checkpoint
asserts them under the quiescence condition it already had. That assertion
surfaced (7) and mutation-checks (5) and (8).

Two of the eight (the drop that charged a dropped collection's live bytes to
`dead_bytes`, and the counters) also changed the watermark's role. Its
`dead_bytes` field is now a hint for tools inspecting the header, not a
source of truth. A collection dropped after the last checkpoint is gone from
the catalog but would still be charged in the hint.

**Still open, deliberately.** `rebuild_collection` frees the pages it
abandoned while holding only the collection's lock, and a concurrent
`checkpoint` may already have snapshotted a catalog that claims them. The
`seq` retry does not see this, because a rebuild appends no log record. The
fix is mutual exclusion between `compact` and `checkpoint`. It is out of
scope here because it needs its own design pass, and because the free list
must not add a second instance of the same pattern.

*Status after the free list.* The free list did add a second instance:
reclamation frees pages as a checkpoint phase, and two checkpoints can be in
flight. That half is closed: `checkpoint` now takes its own lock. The work
showed two things. The publish was never exposed, because it already runs
under `log_lock`. And the whole class is now *detectable*: in test and Debug
builds, `write_catalog` asserts per run that the pager has not already been
given it. That assertion is confirmed to fire. The original instance
(`compact`'s rebuild walk against a concurrent checkpoint) is unchanged and
still needs the design pass.

### The spec runner starts reading `expectEvents`

354 of the 487 cases declare `expectEvents`, and the runner read none of
them. A case could send the wrong command and still pass as long as the
result was right. The old `pass` column was an upper bound by construction
and said so. It now asserts that the engine answered correctly **and**
received the right command. **Scorecards recorded before this are not
comparable with ones recorded after.**

The totals moved 168/124/195 → 194/97/196 across the commits. Turning the
assertion on cost 34 passes, and each of them was a defect the result column
could not see.

What it found, in order:

1. **The runner dropped `collectionOptions`.** Every collection entity was
   built as `db.collection(name)`, so the 15 entities declaring
   `writeConcern: {w: 0}` never got it. **Every "unacknowledged write" case
   in the corpus ran an acknowledged write.** They passed because both
   produce results that a `$$unsetOrMatches` expectation accepts. Only the
   command on the wire distinguished them, and nothing read the command.
2. **The wire version disagreed with the version string.** `buildInfo` said
   4.4.0; the handshake said maxWireVersion 8, which is 4.2. A driver trusts
   the wire version. It refused *client-side* to send `hint` on an
   unacknowledged delete or findAndModify, and withheld `comment` from
   getMore, listCollections and listDatabases. 16 cases. The value 8 had a
   reason: it was meant to keep drivers off the streaming hello protocol. But
   that depends only on omitting `topologyVersion`, which the driver checks
   and which is the whole mechanism. A test now asserts that the two numbers
   agree, because the defect was that they drifted apart silently.
3. **`$$unsetOrMatches` was changing root-ness.** The operator wraps a value;
   it does not reposition it. The runner matched the wrapped value as a
   nested document. 25 cases, all of them results the engine had right.
4. **An event's command is not the shape the driver sends.** A sort is held
   as a JS `Map`, so `Object.keys` on it is empty and every expected key read
   as missing. This is easy to miss: EJSON prints a Map exactly like a
   document, so the event dump suggests the matcher is wrong about something
   else.

Two assertions are declined. Both are listed in the runner and in
`scorecard.txt`, and neither can hide anything the engine did:

- **`maxTimeMS`**: the harness causes it. Every client carries CSOT
  `timeoutMS`, which overwrites `maxTimeMS` with the remaining budget, so the
  value on the wire comes from the harness. It is refused unconditionally,
  not only when it would fail, so it cannot become a pass by coincidence. One
  case. Dropping `timeoutMS` instead would cost far more: it replaced the
  outer race that once produced ~190 phantom timeout FAILs.
- **`cmap`/`sdam` event types, `ignoreExtraEvents`, `hasServiceId`,
  `hasServerConnectionId`**: none occurs in this corpus. Each is reported as
  unsupported where asserted, not waived.

**Left failing on purpose: `bypassDocumentValidation: false`, 4 cases.**
mongodb@7.5.0 strips the field unless it is exactly `true` on the bulk and
findAndModify paths (`lib/bulk/common.js:292`,
`lib/operations/find_and_modify.js:19`), while sending it correctly for
single-document operations. So 4 sibling cases pass and 4 fail because of
the driver. The field is built client-side and never reaches the engine. A
refusal was written and discarded. Made unconditional, it also skipped the 4
that legitimately pass. Made conditional, it would be a
skip-when-it-would-fail rule, which inflates a scorecard. Four undeserved
failures are the smaller error, and this note records them. Revisit when the
driver is bumped; that already has to be its own commit with its own
re-recorded scorecard.

---

## 6. Deferred designs (grill each at its milestone)

*Swept on 2026-08-14, when §3's last row closed.*

**Most remaining rows need a running mongod.** Seven of the entries below
have the form "this server answers X where mongod answers Y". D2 and ground
rule 1 say the fix is recorded from the reference, not reasoned from the
documentation. A session without `mongod 8.3.7` on the path can close a row
whose target behaviour an earlier measurement already wrote down here. It
cannot close a row whose target nobody has read off the wire. The BSON-value
renderer, `$bit`, `distinct`'s 16 MB cap and the five unmeasured transaction
refusals are in that second group. Guessing would replace one divergence with
another and record a green corpus against it.

One design is still deferred: the **Win32 pager backing**, the entry directly
below (the C API has since landed). The rest of this section records what
the delivered designs settled, and the divergences and leftovers each left
behind. A closed row is struck through with what closed it, not deleted,
because the reason a prediction was wrong is worth keeping. An open row says
so in bold and names where in the source it was last checked. A number
without a date is the number when that entry was written; §3's gate column
and the corpus READMEs hold the current ones.

- **(open) There is no Windows build, because the pager has no Win32 backing.**
  Found by the distribution work (`docs/DISTRIBUTION_DESIGN_REVIEW.md`), which
  needed a target list and found this target unbuildable, not only
  unpackaged. `src/pager.zig:90` selects the backing as `.mmap` for every
  non-wasm target, and those arms call `std.posix.mmap`, `munmap` and
  `msync`, none of which Windows has. So `-Dtarget=x86_64-windows` does not
  compile.

  The `.buffer` backing added by amendment A8 is **not** a substitute, and the
  file says why (`src/pager.zig:72-88`): one heap allocation stands in for the
  mapping, and "It is not a deployment... nothing about `.buffer` is a
  durability guarantee." Routing Windows through it would advertise a
  tens-of-GB database that is capped by RAM and survives no crash. That is an
  empty answer presented as a real one, which A6 forbids. So Windows is
  *refused*: `install.sh` refuses on `MINGW*|MSYS*|CYGWIN*` with this reason,
  `install.ps1` is a refusal pointing at WSL2, and the shipped targets are the
  four POSIX ones.

  Per D8, a real design must cover these before any of it is relied on:
  `CreateFileMapping`/`MapViewOfFile` against the `.mmap` contract this file
  is written to, `FlushViewOfFile` where `msync` publishes a range, and a plan
  for address-space reservation. `grow_to`'s reserve-then-commit has no
  direct Win32 equivalent, and A1's copy-on-write checkpoint depends on that
  reservation. Two other unknowns are outside the pager. The data file is
  little-endian host pages, which is fine on x86_64 and aarch64 Windows but is
  another platform assumption to state. And the server's `std.Io` networking
  path has never been compiled for Windows, so the pager may not be the only
  obstacle.

- **(closed) The advertisement made three concern answers wrong, and `tests/spec/concerns/`
  now passes for the wrong reason.** That corpus recorded a *standalone*
  mongod, and its answers were right while this server was a standalone.
  Measured side by side against a single-node `rs0` on the day the
  advertisement landed:

  | | rs0 | here |
  |---|---|---|
  | `readConcern: linearizable` on `find` | ok | NotAReplicaSet (123) |
  | `readConcern: snapshot` on `find` | ok | NotAReplicaSet (123) |
  | `writeConcern: {w: 2}` | ok, then `writeConcernError` 100 after the timeout | BadValue (2) up front |

  `majority` already agreed, so the gap was three cells, not the whole table.
  `linearizable` on a set that cannot have a stale primary is trivially
  satisfiable and should be accepted. `snapshot` is different: it needs MVCC,
  which this engine did not have then. Accepting it would repeat what M4's
  review refused for transactions. So that cell was a deliberate refusal, not
  a gap, until there was something to snapshot. The `w: 2` difference is
  failing fast where mongod fails slow. That is defensible but still a
  difference. *Re-recorded on 2026-08-11.* `linearizable` is accepted now;
  `snapshot` stays refused as above; the `w` row turned out to be a semantics
  difference and is the separate entry above. Re-recording also found two
  issues unrelated to concerns: the transaction commands' admin-database rule
  (fixed) and `commitQuorum` (above).

  *The snapshot cell closed two days later.* The MVCC row gave it something to
  snapshot, so `readConcern: "snapshot"` is accepted instead of refused, and
  `tests/spec/concerns/` is **57/57**, measured again on 2026-08-14. The
  refusal reasoning above still applies to `atClusterTime`, which is a
  snapshot at an instant the client names and stays refused. Any text in this
  file that still says "the four deliberate reds" predates this and is wrong.
- ~~**A torn commit can leave a retryable write applied but not recorded.**~~
  **Closed.** The statement key is now on the write record. This is what the
  row asked for, and what mongod's oplog carries for the same reason. What the
  design settled beyond the row:

  - **The trailer goes after the document, which makes the change compatible
    in both directions.** `bson.Document.parse` reads its length prefix and
    ignores trailing bytes, so a reader that does not know about the key
    parses the same record as before. No file version bump, no refusing an
    older log, nothing to migrate. A header bit, reserved and zero in every
    record ever written, says whether the trailer is present. 28 bytes: lsid,
    `txnNumber`, `stmtId`.
  - **The key records identity, not outcome, and that decides what a retry is
    told.** A statement can produce several write records (a `multi` update
    writes one per document it changed). Summing per-record outcomes gives
    `nModified` but cannot give `n`, which also counts documents that matched
    and did not change. A `findAndModify`'s pre-image fits in no trailer. So
    replay records only that the statement *ran*, and a retry of it answers
    **IncompleteTransactionHistory** instead of re-executing (a duplicate the
    client never asked for) or inventing an `n` (a number nobody measured).
    mongod answers the same way when an oplog entry survives and its image
    does not. ~~**The code, 89, is taken from mongod's source, not read off
    the wire**~~. That code was wrong in the worst direction. Measured against
    mongod 8.3.7 in a container and against the Node driver's own
    `MONGODB_ERROR_CODES`: **89 is `NetworkTimeout`, and it is in the
    retryable set**. Answering it would tell every driver to retry the write
    *again*, which is the duplicate the statement key exists to prevent. The
    guessed code did not only mismatch mongod; it reversed the fix. The code
    is now **5637601**. That is mongod's answer for the closest loss it can
    suffer (a retryable `findAndModify` whose stored pre-image is gone:
    `Location5637601`, "image collection no longer contains the complete
    write history of this transaction"). It was measured by deleting
    `config.image_collection` under a recorded write and retrying it. A
    Location code marks a site in the source, not a named error, so borrowing
    one is defensible: it is the same class of loss, it is in no driver's
    retry list, and this server's message describes what *it* lost.
  - **The session record still wins.** It is appended after the writes, so
    replay meets the key first and the record second; `supersede` replaces
    the provisional entry with the outcome. The two never disagree; the
    record has more information.
  - **The key is ambient on the engine, not a parameter.** The statement id
    belongs to the command layer, which loops over a batch, while
    `log_append` is four calls deep in the write path. `Engine.stmt_key` is
    set per statement and cleared where the handler returns. That also stops
    the `$out` epilogue (a write with no statement of its own) from
    inheriting the last key.

  Tested by staging the state in a test, not by crashing a server. The tear
  means "the session record never reached disk", and truncating the log after
  the write and before the record produces that state exactly, every time.
  Mutation-checked twice (drop the key from the write record; drop
  `supersede`), and each mutation goes red on its own. The original text of
  this row:

  **A torn commit can leave a retryable write applied but not recorded.** The
  session record is appended after the writes it describes and lands in the
  same fsync. The only exposure is a command whose records span more than one
  256 KiB log block, plus a crash inside its own commit: the earlier block is
  durable, the block holding the record is not, and the retry re-executes.
  The opposite order (record first) would instead let a retry answer success
  for a write that is not there. That is silent data loss, which is worse
  than a duplicate of a write the client never saw acknowledged. The proper
  fix puts the statement key on each write record so the two cannot separate,
  as mongod does and as its oplog is designed for. It is a log-format change
  and not part of M4.5. `tests/spec/retryable/crash.js` covers the ordinary
  case, from both the log and the catalog section.
- **Two refusal messages are deliberately shorter than mongod's.**
  `InvalidLength` on a mismatched `stmtIds` quotes the whole command back,
  including defaults the client never sent (`bypassDocumentValidation`,
  `ordered`). `TransactionTooOld` names the session as
  `<uuid> - <uid> -  - `, where the uid is a base64 SHA-256 of the
  credentials; on a server with no authentication, that is the hash of the
  empty string. Both are reproduced up to the part that carries meaning. No
  corpus compares them: `strip` drops `errmsg` because it quotes a session id
  that varies per run.

- **M1 cursors**: *settled and implemented.* The design is in
  `src/cursor.zig`'s module comment. Its decisions, and how each was reached:
  - **Cursor ids** are `(nonce << 20) | slot`, always positive, never 0. The
    nonce is required: without it a recycled slot would serve one client
    another client's documents, the worst failure this feature could have.
  - **batchSize semantics** were *measured against mongod 8.3.7*, not
    recalled, and three assumptions were wrong: a bare `getMore` does **not**
    inherit the find's batchSize (4998 of 5000 documents come back), a
    namespace mismatch is `Unauthorized` (13), not `CursorNotFound`, and
    `CursorInUse` is 143, not the 12051 an earlier note claimed.
    `internalQueryFindCommandBatchSize` is 101, `cursorTimeoutMillis`
    600000, `clientCursorMonitorFrequencySecs` 4.
  - **Never look ahead**: a batch that met its target leaves the cursor open
    even when the source is exhausted, so four documents at `batchSize: 2`
    take three commands. The pinned suites assert that count.
  - **Idle expiration** is a second monitor fiber, separate from the TTL one.
    The cadences differ by an order of magnitude, and a TTL sweep failure
    must not stop cursor reclamation. The registry has a fixed capacity and
    evicts the least recently used cursor; its client gets the same
    `CursorNotFound` as after an idle timeout.
  - **Against a lagging/compactable engine**, what survives depends on what
    the cursor stores, so the check is per source. A repack changes no key,
    so a streaming cursor resumes. Slab offsets all move, so an offsets
    cursor is killed with `QueryPlanKilled`. A snapshot needs no collection
    at all. `Collection.layout_epoch` and `Index.epoch` are the tokens.
  - **Resume** anchors on `(key, off)` plus a position hint gated on
    `Index.epoch`, with an exact-order band walk bounded by
    `resume_walk_max`. Implementation found two hazards. A deleted anchor
    must resume at its band position, or the rest of an equal-key band is
    silently dropped. On a *unique* index, a same-key entry can only be the
    anchor rewritten; resuming at it returned updated documents twice. This
    was caught by draining a collection while it was being updated.

  The doc-level free list is built; see amendment A5 for what it did and did
  not achieve, and `[M1.1]`/`[M1.2]` in the results file for the numbers. The
  eight reclamation bugs above were fixed first, as preconditions for it.
  Command monitoring (`expectEvents`) landed next, so later work is measured
  by an instrument that no longer overstates.
  **The prerequisite** was that *an offset that was ever a record start must
  remain a record start*, because `doc_bytes` reads a `u32` length prefix in
  place and an offsets cursor holds such offsets. It is met by construction,
  not by a check: a window is returned only when every byte in it is dead, so
  every document touching it has already gone through `evict_doc` and out of
  every index. The remaining case is a cursor holding a *saved* offset list.
  It is handled the way a rebuild handles it: `layout_epoch` is bumped when,
  and only when, a collection actually released space.
- **M1 sessions**: *settled and implemented.* `lsid` is parsed and validated
  but has no effect; `txnNumber`, `startTransaction` and `autocommit` are
  refused; `endSessions` validates the array it discards. Every code and
  message was **measured against mongod 8.3.7** with a raw OP_MSG probe,
  because the driver overwrites `lsid` with its own session and cannot send a
  malformed one. Three measurements contradicted the design they checked:
  - **Unknown fields inside `lsid` are rejected** (IDLUnknownField 40415). The
    design said to tolerate them, assuming the server tolerates unknown
    fields everywhere. It does not here.
  - **`uid` is accepted.** It is the hash of the credentials owning the
    session, which a driver sends once authentication is on. Rejecting it
    would have broken every command in M7.
  - **An unknown command with a malformed `lsid` answers CommandNotFound**,
    so command lookup precedes session validation, and the check sits there.

  The refusals, recorded so M4 does not reopen them:
  - **No session registry.** A session here would own nothing: no
    transactions to scope, no retryable writes (a driver disables them for a
    standalone), and cursors outlive their connection for their own reasons.
    It would be a mutex on the dispatch path guarding state nothing reads.
    M4's transaction state machine decides what shape it needs.
  - **`lsid` is not echoed.** Measured: mongod answers a well-formed one with
    exactly `{ok: 1}`. A driver reads only `$clusterTime` and
    `operationTime` from the reply, and a standalone sends neither. That is
    correct: without `operationTime`, `afterClusterTime` has nothing to
    attach to, and causal consistency stays off.
  - **`startSession` and `refreshSessions` are not implemented.** Both are
    real mongod commands, but a driver calls neither (it generates session
    ids locally), so CommandNotFound is the accurate answer. Candidates for
    M4. *Overtaken by amendment A7:* accurate about this server, wrong about
    mongod. Measured, a standalone answers
    `{id: {id: UUID}, timeoutMinutes: 30, ok: 1}` and `{ok: 1}`, from any
    database, and neither needs the registry refused above. Both are in M4.

  Five deliberate divergences from mongod remain. Three have one cause:
  mongod keeps a per-command table of which commands accept `txnNumber` and
  answers Location50889 or OperationNotSupportedInTransaction 263 for those
  that do not, *before* reaching the standalone refusal. This server has no
  such table and gives the standalone answer for every command. Replies are
  therefore identical for every CRUD command (everything a driver would send
  these fields on). They differ only on commands like `ping`, where mongod's
  answer is more specific, not more correct. The other two are
  `startSession`/`refreshSessions` above, with `commitTransaction` alongside
  them, reachable only by a client whose write this server has already
  refused.

  **Effect on the scorecard: zero, as predicted.** 194/97/196 before and
  after. The corpus has no `session` entity, no operation taking a `session`
  argument, and no `lsid` assertion. The value is protocol hygiene. After
  Stage 1, a wrongly refused command would show up as a changed event stream
  instead of going unnoticed.
- **M2 aggregation**: *settled, see amendment A6 and `docs/M2_DESIGN_REVIEW.md`.*
  The three questions this entry held are answered: the tiers, the gate (the
  named one does not exist), and the first cut ($unwind in, $lookup and
  $facet out). The review did *not* settle the following, and the engine
  milestone must: `$out`/`$merge` durability semantics, whether the
  expression evaluator is shared with M3's pipeline updates, and whether
  `allowDiskUse` must stop being accepted and ignored.
- **`drop` unlocked the collection it had just freed**: *fixed.* Found while
  writing the positional-refusal tests, but not caused by them; it reproduced
  at `a7a08a4` with that work stashed.

  A use-after-free, not an allocator quirk. Dispatch held `drop`'s collection
  lock across the handler, the handler freed the `Collection` that contains
  the lock, and dispatch then ran `unlock_collection` on freed memory: an
  atomic read-modify-write inside `Io.RwLock.unlock`. One insert and one drop
  were enough.

  The wire path did not fault only by luck. 25 insert/drop cycles against a
  live server pass because the general allocator leaves the freed page
  mapped, so the atomic write lands somewhere harmless. It was the same
  undefined behaviour either way; `testing.allocator` made it visible.
  **`drop` had no unit test at all**, which is why it went unnoticed.

  Fixed by giving `drop` no collection lock. The catalog lock is what
  excludes other work. Every collection lock in the engine (dispatch, the TTL
  sweep, `compact`'s rebuild, `write_catalog`, `slab_stats`, reclamation) is
  taken while holding the catalog at least shared, so `drop` holding the
  catalog exclusively already keeps all of them out. The collection lock
  added no exclusion and required locking an object about to be freed.

  That change also made the dispatch epilogue's predicate wrong, and it had
  already been wrong. It fired on `locks.coll == .exclusive` as a proxy for
  "this was a write", and **`dropDatabase` is the one write that never held a
  collection lock**, so it had never reached the commit and checkpoint
  epilogue. It is now keyed on `kind == .write`.

  Two issues were left open here; both have since closed. ~~`drop_collection`
  writes no log record, so a dropped collection resurrects on reopen unless a
  checkpoint happened to run~~: **closed**; record types 6 and 7 are the entry
  further down this list, and `$out`'s replace logs its drop with them.
  ~~**Still open:** `apply_pending_write` (`$out`/`$merge`) calls `drop_collection`
  under `engine.rwlock` instead of the catalog lock, so it is not excluded by
  the reasoning above; it holds no collection lock, so it is not this crash, but
  the two drops disagree about which lock protects the namespace and that wants
  one answer.~~ **Closed, and it was worse than this entry estimated.**
  `engine.rwlock` is not a coarser lock than the catalog lock. `db.zig`'s
  field comment says it is *legacy*, taken by the unit tests' explicit
  `lock()` calls and by **no other production path**. So `apply_pending_write`
  excluded nobody. It dropped a collection (freeing a `*Collection` other
  fibers hold pointers to), created one, and wrote documents and index
  entries, while every other command read those maps under the catalog lock.
  An `$out` concurrent with a `drop`, a `create`, or a write to the target is
  the same use-after-free `drop` had at `a7a08a4`, reachable from any
  pipeline. The fix is `lock_catalog(true)`. Exclusive on the catalog is
  enough for the reason `cmd_drop` already gives: every collection lock in
  this engine is taken while holding the catalog at least shared.

  **The comment did not prevent the bug, so the rule is now an assertion.**
  `drop_collection` takes no lock of its own and never did. Its header says
  the caller must hold the catalog exclusively, and one caller did not for
  five milestones. `Engine.catalog_exclusive` is a flag written only under
  the lock it describes, and `drop_collection` asserts it. Mutation-checked:
  restore `engine.lock()` and `commands.test.$out and $merge write through
  the epilogue` does not fail, it *aborts*.

  ~~**Half of it is deliberately not closed, and here is the audit.** The same
  assertion belongs on `get_or_create_collection`'s two *creating* branches. A
  lookup that finds its collection is fine under the shared lock, a create is
  not. Every production creator was checked and all four hold the catalog
  exclusively: `lock_collection`'s upgrade window, `cmd_create`,
  `apply_transaction`, and now `apply_pending_write`; replay holds nothing and is
  correct to, since the engine it is building is a local no other fiber can
  reach. What stops the assertion landing is the *tests*: **51 of them** build a
  bare `Engine` and create collections through `insert`/`upsert` with no lock at
  all, and teaching them the protocol is a diff that would bury this one.~~
  **Closed in the next commit.** How the tests were accommodated is worth
  recording. Wrapping 51 tests in a lock they do not need would be ceremony.
  Weakening the assertion until they passed would remove the only check for
  the bug it targets. `Engine.single_fiber` is the third option: a
  *declaration* that this engine has one fiber and no server, made by
  `open_single_fiber`, which only a unit test can make truthfully.
  `Engine.open` makes the same claim about itself for its own duration,
  because reading the catalog out of the data file and replaying the log both
  create collections while no other fiber can reach the engine.
  Mutation-checked through the gap that showed the need: swap
  `apply_transaction`'s `lock_catalog(true)` for the legacy lock (which the
  suite accepted silently before this) and it now aborts.
- **M3's gate is `tests/spec/positional/`, not the one named in §3.** The row
  said "remaining crud coverage; e2e3/e2e4 green". `e2e3` and `e2e4` contain
  no positional paths, and the pinned crud corpus covers only
  `$[<identifier>]`: no `$[]` case and no bare `$` case. Both would have
  stayed green through the worst version of the array-destroying bug. So M3
  has its own corpus, built like M2.5's: 51 cases, inputs authored in
  `sources/`, every expectation recorded from mongod 8.3.7, run through the
  shared runner with `--suite-dir`.

  It stood at 15 pass / 36 fail against the refusal, as intended;
  `expressions.json` was 1/26 before the evaluator and is green now.
  Recording it settled a dozen points. The first contradicts what the design
  review assumed: `y.$[i].c.$[i].d`, reusing one identifier at two levels, is
  **accepted**, not a duplicate-identifier error. Also: `$[]` over an empty
  array is a no-op; `$[]` over an array with a non-document element is error
  28 where every other path failure is 2; a positional segment never creates,
  so a missing or non-array path is an error where `$set: {'a.b': 1}` would
  create it; and an upsert gets no special case.

  **Green as of the two implementation commits**, 51/51, and the pinned crud
  scorecard moved 204 → 218 with it. Three divergences from mongod were
  measured and left in place instead of guessed at. **Two of the three have
  since closed** (see the two entries after this list), and the corpus is now
  69/69:
  - **`$` with two predicates on one array.** `{"y.b": 3, "y.c": 2}` matches
    `[{b: 3, c: 1}, {b: 1, c: 2}]` although no element satisfies both, and
    the document still matches. mongod writes element 1; this server writes
    element 0. mongod's answer is an artefact of which predicate last wrote
    its match position: the same query with the two predicates *reversed*
    still gives 1. There is no rule to copy, only a behaviour to record.
  - **An array filter with a top-level `$and`/`$or`.** mongod accepts
    `[{$or: [{"i.b": 3}]}]` and finds the identifier inside it; this server
    refused it with 9, the same answer it gives `[{}]`. The identifier was
    read off top-level field names, and an operator is not one.
    **Closed.** That conclusion did not follow: an array filter *is* a query,
    and mongod descends through `$and`, `$or` and `$nor`, at any depth, to the
    field names inside. Two parts changed: the binding, and the rewrite that
    re-points the predicate onto the element wrapper. `{$or: [{"i.b": 3}]}`
    now reaches the matcher as `{$or: [{"e.b": 3}]}`, which `query.zig`
    already handles. The surrounding refusals are not uniform and were
    measured one by one: a logical operator's argument must be a non-empty
    array of documents (three messages), `$expr` is **224** where `$where`
    and `$text` are 2, `$comment` is *ignored*, and any other `$`-prefixed
    name is "unknown top level operator", with `$not` getting its own message
    pointing at `$nor`. 18 cases in `filtered.json`.
  - **A literal index into a scalar element.** `$set: {"y.0.b": 1}` on
    `y: [null]` is PathNotViable (28) on mongod; here it replaced the null
    with `{b: 1}`. The positional walk refuses this (`Walk.element` is where
    the corpus measures it), but the plain indexed path still took
    `set_path`'s creating branch. One rule, reached two ways, and only one
    agreed. It needed one commit and its own measurements first: the padding
    case (`y.3.b` past the end) is a *legal* creation on mongod, so the fix is
    not "refuse a non-document element". **Closed. The measurement found a
    second bug in the same twenty lines.** A path descends into a document or
    an array and through nothing else, at any depth, for every operator that
    creates (`$unset` and `$setOnInsert` on an update do not create, so they
    do not refuse). The padding exception is handled by testing whether the
    *index existed*, not the element's type. The second bug: **a path never
    creates an array.** `$set: {"z.0.b": 1}` with no `z` writes
    `{z: {"0": {b: 1}}}` on mongod and wrote `{z: [{b: 1}]}` here: a
    different data shape from the first write, and a unit test asserted the
    wrong one. The measurement added a third: an array inside an array is
    *indexed*, not replaced. `tests/spec/operators/paths.json`, 27 cases,
    filed under no operator because the walk belongs to none.
- **`partialFilterExpression` was accepted and ignored**, which made `unique`
  mean the wrong thing. An index built over every document instead of the
  filtered subset still answers reads correctly (it holds a superset, never a
  subset), but a *unique* one then rejects inserts mongod accepts:

  ```js
  createIndex({a: 1}, {unique: true, partialFilterExpression: {t: true}})
  insertMany([{a: 1, t: false}, {a: 1, t: false}])
  // mongod: accepted, neither document is in the index
  // ours:   E11000 duplicate key error
  ```

  Uniqueness within a subset is the purpose of the option, so every use of it
  refused a legal insert. It is now refused at index creation, on the same
  judgement `cmd_update` applies to an update spec's `sort`. Nothing in the
  repository covered this row: the pinned suite is crud and aggregate, and
  neither `e2e5.js` nor `e2e6.js` writes a partial or hashed spec. Hashed, by
  contrast, was correctly reported as missing: refused, with the wrong code
  (2 where mongod says 67) but the right outcome.

  **Partial indexes landed**; `partial.json` is 24/24. The filter is checked
  in one place, `build_entries`, so the insert and remove paths cannot
  disagree about which documents the index holds, and `unique` then works
  without extra code. Persisted through a fifth flag bit in
  `write_index_catalog`, with `catalog_version` still 1. **The planner does
  not read from a partial index**: it holds a subset, so answering a query
  from it is correct only when the query implies the filter, and that
  implication test is the last step of the row. Too few documents is worse
  than no index. (That step has since landed; see the implication entry
  below.)

  **Hashed indexes landed**; `hashed.json` is 18/18, so `tests/spec/indexes/`
  is 42/42. A hashed component stores a tag byte and a 64-bit hash of the
  value's *ordinary encoded* bytes. Hashing the encoding instead of the value
  makes `{a: 5}` and `{a: 5.0}` one entry at no cost, because
  `bson.encode_key` already normalizes numerics through f128 so the tree can
  use memcmp. Collisions are harmless under this file's governing invariant
  (an index generates candidates; the full filter is re-applied to each one).
  The one place that would not survive a collision is uniqueness, so `unique`
  is refused, not approximated. The planner rule mirrors the partial rule:
  equality only, because a range or a sort would read leaves ordered by hash,
  which is an arbitrary set of values.

  **The review's catalog guess was wrong, at no cost.** It proposed a sixth
  flags bit for "this key is hashed". Hashed is a property of a *key
  component*, not of an index: a compound index may hold one hashed component
  beside range ones. The per-component direction byte has always been written
  and has only ever held 0 or 1. A third value needs no format change, and
  `catalog_version` stays 1.

  Recording corrected three more assumptions. `{a: "bogus"}` is 67 with
  codeName `CannotCreateIndex`, while the two hashed-specific refusals are
  bare location numbers (31303, 16764) whose codeName is `Location<n>`. An
  array at a hashed path is 16766 as a per-document **writeError beside
  `ok: 1`** on an insert or update, and a command error only from
  `createIndexes` over data that already holds one. It is also refused for a
  *one-element* array through the path, which a value count cannot tell apart
  from a plain subdocument, so the check walks the path instead of counting
  values.

  **`tests/spec/indexes/` is the gate**, recorded red at 3/39 across 42 cases
  and since grown to 48 by the implication work.
  A case there is a *sequence* (create, insert, read, list), because an index
  outlives a `deleteMany` and every case is about which indexes exist.
  Recording it corrected two of the review's own guesses: `$in` in a partial
  filter is **allowed** (the review grouped it with `$ne` and `$regex`, which
  are 67), and the same key with a different filter and no explicit name is
  **IndexKeySpecsConflict (86)**, not 67.

  `docs/M3_INDEX_TYPES_DESIGN_REVIEW.md` measures both features' rules and
  sets out the planner rule that decides the design: a partial index may only
  answer a query whose predicates *imply* its filter, so until that test
  exists the safe rule is to maintain the index and never read from it. Too
  few documents is the one failure worse than no index.

- **The implication test closes M3's row, and the two gates see opposite
  halves of it.** A partial index may answer a query that cannot match a
  document its filter excluded. There are two routes. In the first, the query
  pins a value at the filter's path, and the *real matcher* runs against a
  stand-in document holding that value. This is sound because every operator
  the partial grammar admits is existential, so more values at a path only
  make it easier to satisfy. In the second, the query's bounds are at least
  as tight as the filter's. An array value and a null value are refused, not
  approximated: `{a: [1, 2]}` matches `{a: [[1, 2], 3]}`, whose values at `a`
  do not include 1 or 2, and `{a: null}` matches a document with no `a` at
  all, which has no values there, not more of them.

  Soundness is judged against **this server's** matcher, not mongod's:
  `query.matches_bytes` decides the index's contents in `build_entries` and
  re-filters every candidate. Where this server's comparison differs from
  mongod's (the type-bracketing item below), both are wrong together, which
  is a matching bug and not a lost document.

  Measured with two mutations, and the results are not symmetric. Forcing the
  test to `true` takes `partial.json` to 23/7, and every failure reads
  "expected N, got N-1", the exact shape of the bug. Forcing it to `false`,
  the behaviour it replaced, leaves the corpus **30/30**: no client can
  observe *that* an index was used, only that an answer went missing. So the
  corpus guards soundness, and the unit test on `plan()` is the only check
  that sees the feature work. Without `explain` on the read path there is no
  third option.

- **A dropped collection came back on the next open, with its documents.**
  Neither `drop` nor `dropDatabase` wrote a log record, so replay rebuilt the
  namespace from the records before the drop. The README listed it as a known
  limitation, and a unit test asserted it, citing the README. Because it was
  written down, nobody looked at it again. The fix is two record types (6 and
  7) carrying only their header's namespace. Replay applies them in log
  order, so a collection re-created after a drop keeps what was written after
  the drop and loses what came before.

- **`ordered` was read by nobody, and a malformed statement failed the whole
  batch.** These are two separate write-batch rules. `ordered` defaults to
  true (every driver's `insertMany` and `bulkWrite` send it) and means the
  batch stops at its first failing statement. This server ran the rest, so an
  application ended up with different data. And a malformed statement got a
  command error where mongod answers `ok: 1` with a per-statement
  `writeErrors` entry, so the good statements were lost along with the bad
  one. Both were measured by diffing the surviving *documents*, not the
  replies.

- **`$type` and `$mod` are implemented.** They were the two operators on the
  refused list that real clients send. `$type`'s alias table is mongod's, and
  its numbers are the BSON tag bytes, so the table is the implementation. Its
  refusals use different codes (an empty array of types is FailedToParse, a
  bool operand is TypeMismatch). `$mod` truncates both sides toward zero and
  takes the remainder's sign from the dividend. Implementing `$type` moved the
  pinned scorecard 234 -> 237, the first movement in this stretch. Still
  refused (the complete list): `$expr`, `$where`, `$text`, `$jsonSchema`, the
  `$bits*` family, the geo family, `$alwaysTrue`/`False`, `$rand`,
  `$sampleRate`.

- **Eight more operands are checked before the scan**, completing the class
  `$push`'s modifiers started: `$pop`, `$pullAll`, `$addToSet`'s `$each`,
  `$currentDate`, `$inc`, `$mul` and `$rename`'s destination. The split is
  mongod's and is the notable part: `$inc` by a non-numeric *operand* is
  rejected before anything is read, while `$inc` against a non-numeric
  *field* is not. `$rename` to a non-string turned out to be accepted and to
  do nothing.

- **Four more silent wrong answers, found while closing the two query rows.**
  Each returned `ok: 1` with an answer no client could tell from the correct
  one, and none was what the probe was looking for:
  - **`{a: MinKey()}` dropped the connection.** minKey and maxKey had a rank
    in `compare` but no path through the parser, so a document holding either
    answered InvalidBson, and the server closes the socket on a message it
    cannot parse. They are values a client sends, not internal sentinels for
    the engine's own comparisons.
  - **`$pull: {a: {$gt: 1}}` removed nothing.** The operator branch required
    the element to be a document and then looked up a field named after the
    operator with its `$` removed, so `$gt` was read as the field `gt`. The
    documented form of `$pull` over an array of numbers matched no element.
  - **`{projection: {_id: 1}}` returned every field *except* `_id`.** The
    projection kind was decided from the non-`_id` fields alone, and with none
    it fell through to "exclusion", where `_id`, being named, was then
    excluded. The result was the exact complement of the request, on the
    projection every id-only read uses.
  - **`{a: {}}` matched every document.** It was read as an empty list of
    operators, so there was nothing to check. It is a value to compare
    against.

  As a class: all four were found by running the same request against both
  servers and diffing, three of them while building a probe for something
  else. None was reachable from the pinned corpus. The corpora that cover
  them now are written in this repository.

- **An `aggregate` any client could send killed the server.** It was found by
  accident while counting. `{$project: {r: {$eq: "x"}}}` (a string where an
  array of two operands belongs) compiled to *one* argument, and the
  evaluator reads `args[1]` for all six comparisons unconditionally. In
  ReleaseFast that is not a panic; it kills the process. `$ifNull` had the
  same problem by another route: it reads `args[args.len - 1]`, which
  underflows on an empty list.

  `op_arity` existed, and the six were missing from it. Its rule is now a
  test, not a comment: **an operator whose evaluation indexes `args` at a
  fixed position needs an entry**, and operators that iterate must not have
  one. Mutation-checked: remove the comparisons again and the test names
  `eq`.

  `$ifNull` is variadic with a minimum and has its own code and message,
  `Location1257300` "needs at least two arguments, had: N". This was
  measured, because the obvious guess (that it shares 16020 with the
  fixed-arity operators) is wrong. Nine arity shapes compared against mongod
  8.3.7 and identical on all nine.

- **The string family: seventeen operators, every rule measured.** `$toUpper`,
  `$toLower`, `$concat`, `$strLenCP`, `$strLenBytes`, `$substrCP`,
  `$substrBytes`, `$substr` (which *is* `$substrBytes`; measured, its error
  reports itself under that name), `$split`, `$trim`, `$ltrim`, `$rtrim`,
  `$strcasecmp`, `$indexOfCP`, `$indexOfBytes`, `$replaceOne`, `$replaceAll`.
  **58 shapes compared against mongod 8.3.7 and identical on all 58**:
  values, codes and messages.

  **The family has five different answers to a null operand, with no rule
  connecting them.** This is the main finding, and the reason each operator
  had to be measured separately instead of implemented from a description:

  | | null / missing operand |
  |---|---|
  | `$toUpper`, `$toLower`, `$strcasecmp` | read as `""`; a *number* is read as its text, so `{$toUpper: 42}` is `"42"` |
  | `$concat`, `$split`, `$trim`, `$replace*` | one null makes the whole result `null` |
  | `$strLenCP`, `$strLenBytes` | a **type error**, and the two have different codes (34471, 34473) |
  | `$indexOfCP`, `$indexOfBytes` | answer `null` |
  | `$substrCP`, `$substrBytes` | answer `""` |

  An implementation with a single policy would be wrong four times. Two more
  details no description gives: `$substrBytes` refuses a *negative start* and
  accepts a negative *length* as "to the end", and its UTF-8 refusal has
  **two spaces** after the colon.

  Structurally this needed `ExprDiag`, because each older evaluator error
  stands for one fixed message, while this family names types, indices and
  values. It lives on the `Context` and carries a **fixed buffer**, not an
  allocation. The evaluator runs inside a per-document arena that is freed
  before the reply is built, so an allocated message would dangle exactly
  when it is needed.

- **The array family: twenty-three operators, and the first variables this
  server binds.** `$size`, `$isArray`, `$arrayElemAt`, `$first`, `$last`,
  `$in`, `$indexOfArray`, `$slice`, `$concatArrays`, `$reverseArray`,
  `$range`, `$objectToArray`, `$arrayToObject`, `$allElementsTrue`,
  `$anyElementTrue`, `$setUnion`, `$setIntersection`, `$setDifference`,
  `$setEquals`, `$setIsSubset`, `$filter`, `$map`, `$reduce`. **194 shapes
  compared against mongod 8.3.7 and identical on all 194.** The shapes are
  committed as `tests/spec/aggregate/array-expressions.json`, not left in a
  scratch file. 87 of them are refusals, recorded from mongod by `record.js`.

  **The family is inconsistent about a null input, as the string family was,
  and the split does not follow from what the operators do:**

  | | null / missing input |
  |---|---|
  | `$slice`, `$concatArrays`, `$reverseArray`, `$objectToArray`, `$arrayToObject`, `$indexOfArray`, `$filter`, `$map`, `$reduce` | answer `null` |
  | `$setUnion`, `$setIntersection`, `$setDifference` | answer `null` |
  | `$setEquals`, `$setIsSubset` | **raise**, 17044 and 17042 |
  | `$size`, `$in` | **raise**, 17124 and 40081 |
  | `$allElementsTrue`, `$anyElementTrue` | **raise**, 17040 and 17041 |
  | `$arrayElemAt`, `$first`, `$last` | `null`, but a non-array *value* raises 28689 |

  The five `$set*` operators use three policies between them. The refusals
  also **distinguish missing from null in the message**: `$size` of an absent
  field says "of type: missing", and `$size` of a null says "of type: null".
  A `?bson.Value` collapsed to null before formatting prints the wrong one.

  Three more details no description gives. `$reduce` names the offending
  *value* where the rest of the family names its type ("found: 42", not
  "found: int"). `$reduce` accepts an `as` and **it binds**: it renames
  `$$this` while `$$value` keeps its name. This is undocumented and was found
  only because the shape was in the comparison. And two mongod messages are
  missing a space (`$range`'s step, `$indexOfArray`'s start index). Both are
  reproduced, because a client matching on the text would otherwise see two
  different servers.

  **Structurally this needed a compile-time scope.** `$filter`, `$map` and
  `$reduce` bind a variable for the length of their body, and the question is
  where the binding is resolved. A runtime lookup is simpler but wrong here:
  a pipeline naming an unbound variable would return an *empty result* over
  an empty collection, because nothing would ever evaluate the name. That is
  the silent empty answer A6 forbids. So `compile_expr` carries the list of
  bound names and refuses `$$q` before any document is read. `$reduce`'s
  `initialValue` is compiled outside that list, because the accumulator does
  not exist until the fold starts (mongod agrees: 17276). At evaluation the
  bindings are a slice on a context copied per call, so the structure
  enforces scope and nothing has to remember to pop. An inner `$map` shadows
  an outer `$$this` because a backwards scan finds it first.

- **An absent collection stopped the pipeline from being checked at all.**
  Found by the test written for the array family's variable scope.
  `aggregate` over a namespace that does not exist returned an empty cursor
  *before compiling the pipeline*, so every refusal in this section became
  `[]` there. Measured against mongod 8.3.7: six shapes, all six refused by
  mongod and all six answered `[]` here:

  | | mongod | here, before |
  |---|---|---|
  | `{$project: {r: "$$q"}}` | 17276 | `[]` |
  | `{$project: {r: {$eq: "x"}}}` | 16020 | `[]` |
  | `{$nosuchStage: {}}` | 40324 | `[]` |
  | `{$project: {r: {$nosuchOp: 1}}}` | 31325 | `[]` |
  | `{$project: {r: {$add: [1], $size: [1]}}}` | 16410 | `[]` |
  | `{$limit: -1}` | 5107201 | `[]` |

  It stayed hidden because every corpus creates its collection before
  aggregating over it, and because "no such collection is an empty result" is
  *true*, but only after the pipeline has been parsed. The fix makes the
  collection optional through the stage walk instead of returning early: the
  stream is empty, every stage still parses, and no stage reads a document
  because there are none. Four of the six now match mongod exactly. The codes
  for an unknown operator and for two operator fields in one expression
  differ for older reasons and diverge the same way over an existing
  collection, so they are left unchanged instead of patched at one call site.

  `{$limit: -1}` was the sixth, and a second bug: `stage_count` **clamped a
  negative to zero**, so a nonsense count returned an empty result over any
  collection. `$skip` and `$limit` have different codes for the same mistake
  (5107200, 5107201), `{$limit: 0}` has a third (15958) and a message naming
  neither stage nor value, and `{$skip: 0}` is legal. Eleven shapes compared
  and identical on all eleven; they are in the corpus.

- **Arithmetic and trigonometry: twenty-seven operators, and the numeric tower
  the first five lacked.** `$abs`, `$ceil`, `$floor`, `$trunc`, `$round`,
  `$sqrt`, `$pow`, `$exp`, `$ln`, `$log`, `$log10`, `$isNumber` and the
  fifteen trigonometric functions, plus a rewrite of `$add`, `$subtract`,
  `$multiply`, `$divide` and `$mod`. **142 shapes compared against mongod
  8.3.7 and identical on all 142** (one deliberate exception below), recorded
  as `tests/spec/aggregate/arithmetic.json`.

  **The old five accumulated in an `f64` throughout, which was wrong in two
  ways.** `{$divide: [6, 3]}` returned int32 where mongod answers a double,
  and `{$add: [<two large longs>]}` lost low bits of a value both servers
  represent exactly. The three BSON numeric types form a *tower*, and the
  measured rule is that a result **widens one step instead of failing**:

  | | |
  |---|---|
  | int32 + int32 | int32, or **int64** when it will not fit |
  | int64 + int64 | int64, or **double** when it will not fit (not an error) |
  | anything + double | double |
  | `$divide` | **always** a double, even dividing exactly |
  | `$mod` | the wider of the two integer types |
  | `$abs`, `$ceil`, `$floor`, `$trunc`, `$round` | the type they were given, so `$ceil` of `2.5` is the **double** 3 |
  | `$sqrt`, `$exp`, the logarithms, all trigonometry | always a double |
  | `$pow` | multiplication's widening, and a double once the exponent goes negative |

  Also measured: `$round` is **half to even** (2.5 rounds *down*, 3.5 up),
  `$mod` truncates toward zero (-7 mod 3 is -1), `{$add: []}` is 0 and
  `{$multiply: []}` is 1, and `$add` accepts **one** date and any number of
  numbers, while two dates is 16612.

  **The error code depends on which of mongod's two query engines ran the
  expression.** A `$group` evaluates its `_id` and its accumulator arguments
  in the slot-based engine. That engine has its own codes *and its own
  wording* for a **type** error, and matches exactly on every **domain**
  error. Measured across `$project`, `$match`'s `$expr` and `$group`:

  | | `$project` / `$expr` | inside `$group` |
  |---|---|---|
  | `{$add: ["x", 1]}` | 14, "$add only supports numeric or date types, not string" | 7157723, "only numbers and dates are allowed in an $add expression" |
  | `{$divide: [1, 0]}` | 2 | **4848401**, same sentence |
  | `{$mod: [1, 0]}` | 16610 | **4848403**, same sentence |
  | `{$abs: "x"}` | 28765 | 7157700, and the type is no longer named |
  | `{$sin: "x"}` | 28765, "only supports numeric" | 7157802, "**supports only** numeric" |
  | `{$sqrt: -1}` | 28714 | 28714 (*domain*, so unchanged) |
  | `{$ln: 0}`, `{$asin: 2}`, `{$abs: <long min>}` | 28766, 50989, 28680 | the same, all three |

  The split is type versus domain, not per operator, and it is reproduced as
  is. A client switching on the code sees both numbers from one real server,
  so a server answering one code everywhere would be wrong half the time. The
  trigonometric functions also split across two codes (7157800 and 7157802)
  with no pattern in their names, so that part is a list, not a rule.

  **`decimal128` is refused, not computed.** mongod does decimal arithmetic
  and propagates the type to the result (`{$add: [NumberDecimal("2.5"), 1]}`
  is a decimal `3.5`). This server stores a decimal as sixteen opaque bytes
  and has no arithmetic for it, so an operand of that type is refused instead
  of being read as something else.

  **One shape is deliberately left out of the corpus: `{$exp: 1}`.** macOS
  libm answers `2.7182818284590455` where the glibc mongod is built against
  answers `2.718281828459045`. Checked against exact arithmetic, glibc is
  correctly rounded and macOS is one ULP high. The difference comes from the
  *platform*, not the implementation: Zig's `std.math.exp`, the `@exp`
  builtin and macOS's own `exp(3)` all agree with each other and differ from
  glibc. Recording it would make the corpus red on one machine and green on
  another. Every other transcendental value checked, 43 of 45, is
  bit-identical.

- **Re-recording the aggregate corpus in extended JSON found three wrong
  expectations and two runner bugs.** The corpus recorder read its sources with
  plain `JSON.parse` and wrote results with plain `JSON.stringify`. It could not
  express an int32, a long or a double at all. This family needs that:
  `int32max + 1` is a long, and the same arithmetic on doubles is not. Fixing
  the recorder surfaced four separate faults:

  1. `EJSON.parse` in **relaxed** mode turns `{"$numberLong": "..."}` into a JS
     double, so every typed operand was silently widened. `$abs` of long-min
     answered instead of refusing. `run.js` had always used `{relaxed: false}`;
     the recorder now uses the same call.
  2. Without `promoteValues: false` the driver returns a plain JS number, which
     carries no type, and `EJSON.stringify` guessed. An integral double past
     int32 range was written into the corpus as a **`$numberLong`**. But
     `9223372036854776000` is not a long, and it wrapped to negative when the
     runner replayed it. Three expectations were wrong this way.
  3. `run.js` reported a recorded `NaN` as different from the identical `NaN`
     beside it ("expected NaN, got NaN"), because NaN is not `===` itself.
  4. mongod does not define `$addToSet`'s element order: two recordings of one
     case against one server disagreed. That case now sorts its result through
     `$setUnion`, so it asserts the set and not the iteration order.

  What the corpus still cannot hold: the unified format compares numbers **by
  value**. It widens an Int32, a Long and a Double to one JS number before
  comparing, so no corpus case can tell an int32 `3` from a double `3`. The
  return-type table above is therefore pinned by a unit test against the BSON
  tag. That is the only place it can be pinned.

- **Type inspection and conversion: `$type`, eight `$to*` shorthands and
  `$convert`.** **119 shapes compared against mongod 8.3.7, identical on all
  119**, recorded as `tests/spec/aggregate/conversions.json`. 32 of them are
  refusals. A `$to*` is a `$convert` with a fixed target and no fallbacks.
  mongod treats it that way: every conversion failure names `$convert`
  whichever spelling the client used. Both spellings run through one engine
  here too.

  **The matrix is asymmetric in unpredictable places**, so all of it was
  measured:

  | | |
  |---|---|
  | date → long, date → double | fine |
  | date → **int** | refused, 241 |
  | **int** → date | refused, 241. Long, double, string, objectId and timestamp all reach a date |
  | `""` → bool | **true**. Only a numeric zero is false |
  | `" 42"` → int, `"2.5"` → int | refused: "Did not consume whole string." |
  | `"+42"` → int | 42 |
  | `"0x10"` → int | its own sentence, "Illegal hexadecimal input" |
  | `""` → int | "No digits", a third tail |
  | `"Infinity"`, `"NaN"` → double | accepted |

  **The nine shared words sit in the middle of the sentence**, not at the end:
  `<reason> in $convert with no onError value: <detail>`. An earlier version
  put the phrase at the end of all fifteen conversion refusals. **No corpus
  case would have caught it**: the unified format asserts `errorCode` and
  accepts any message. One unit assertion now pins the sentence. It was added
  because the mutation that moved the phrase back passed every other gate.

  The overflow refusal prints the offending value **as a double, in C++'s `%g`
  at six significant digits**. `$toInt` of the long `99999999999` says "1e+11",
  and `1234567890123` says "1.23457e+12". So `format_g6` reproduces
  `operator<<` and does not print the integer it was given.

  `onError` and `onNull` are recorded **by presence, not by value**.
  `{onError: null}` turns a failed conversion into null, while no `onError` at
  all lets it refuse. `$switch`'s missing default needed the same distinction.

  **Four targets are refused, not converted.** This is a deliberate divergence:
  - `decimal` needs decimal128 arithmetic, and this server keeps a decimal as
    sixteen opaque bytes;
  - `array` and `object` are parsed out of JSON by mongod 8.3.7, which would
    need a JSON reader that nothing else here needs;
  - `binData` needs a `format` argument, which is its own small design.

  Each refuses with 241 and a sentence saying that this server has not
  implemented it. It does not use mongod's words, because those would claim
  this server had implemented it. A `$convert` carrying `onError` still works
  over them, so a pipeline with a fallback is unaffected.

  **This family added a civil calendar, which the date family needs.** The tree
  had no ISO-8601 parser and no formatter. `days_from_civil` /
  `civil_from_days` are Hinnant's, and `Broken.of` divides with `@divFloor`
  throughout. Truncating division gives a negative time of day before 1970:
  `-1000` renders as 1970-01-01 with a negative clock instead of
  1969-12-31T23:59:59Z. A test round-trips every day from 1900 through 2099 and
  pins that anchor; the mutation to `@divTrunc` fails it.

- **The date family: twenty-one operators, and three rules that go against the
  obvious choice.** The operators are the thirteen extractors, `$dateToParts`,
  `$dateFromParts`, `$dateToString`, `$dateFromString`, `$dateAdd`,
  `$dateSubtract`, `$dateDiff` and `$dateTrunc`. **193 shapes compared against
  mongod 8.3.7, identical on all 193**, recorded as
  `tests/spec/aggregate/dates.json`.

  Each of these three picks one of two plausible behaviours, and the wrong one
  looks correct in review:

  | | |
  |---|---|
  | `$dateAdd` | **clamps** a month end: 31 January plus one month is 29 February, not 2 March |
  | `$dateFromParts` | **rolls over**: month 14 is next February, month 0 the December before, day 0 the day before the first |
  | `$dateDiff` | counts **boundary crossings**: 2019-01-31 to 2020-03-15 is 14 months and 1 year, where elapsed time says 13 and 1 |

  Two adjacent operators disagree on the same number, twice. `$isoWeekYear`
  answers a **long**, while every other extractor answers an int32.
  `$dateToParts` writes the same `isoWeekYear` as an **int32**. Both were
  measured; neither follows from a rule.

  `$dateTrunc` counts its bins from a reference of 2000-01-01. For `week` it
  snaps that reference **forward** to the next start of week. 2000-01-01 was a
  Saturday, so a Sunday-based week counts from 2000-01-02, not from the
  1999-12-26 that a backward snap gives. Only a `binSize` above 1 shows the
  difference, so the corpus has one.

  `$dateToString`'s default format **loses its trailing `Z` when a timezone is
  given**: the instant is no longer in UTC, so `"...789Z"` becomes `"...789"`.
  Other format details:
  - `%Z` is the offset **in minutes**; `%z` is the `+HHMM` text;
  - `%w` counts Sunday as 1; `%u` counts Monday as 1;
  - `%U` is the Sunday-based week; `%V` is the ISO week. `$week` of 2021-01-01
    is **0** and its `$isoWeek` is **53, of 2020**.

  **Named time zones are refused. This is a deliberate divergence.** mongod
  carries the IANA database and resolves `America/New_York` per instant. This
  server has no zone database, so a named zone other than UTC or GMT is refused
  with 40485 and a sentence that names the gap. Reading it as UTC would be
  hours wrong with no visible sign, which is what A6 forbids. The cost: a zone
  that does not exist gets this server's sentence, not mongod's "unrecognized
  time zone identifier". Without the database the two cases cannot be told
  apart. All three offset spellings mongod accepts are supported (`+02:00`,
  `+0200`, `+02`). As on mongod, **`Z` is not one of them**.

- **`$sortByCount` and `$bucket` are desugarings, and desugaring them found two
  bugs.** Neither is implemented as a stage. `$sortByCount` **is** a `$group`
  plus a `$sort`. `$bucket` **is** a `$group` whose `_id` is a `$switch` over
  the boundaries. This is not a guess: mongod's own refusal for a `$bucket` with
  no `default` is `$switch`'s error, so the desugaring shows through the
  message. Reproducing the desugaring reproduces the message without copying
  it. The expansion runs before the walk, so the write-stage scan, the lock set
  and the count fast path all see a `$group` where the client wrote a
  `$bucket`.

  **Reproducing that error showed that `$switch`'s refusals were wrong in eight
  of ten shapes.** Seven answered a generic `BadValue` where mongod has seven
  distinct Location codes. **Two were silently accepted**: an unknown argument
  at the top level and an unknown key inside a branch. A6 forbids ignoring
  both:

  | | mongod | here, before |
  |---|---|---|
  | `{branches: []}` or no `branches` | 40068 | 40069 with the runtime sentence, or 2 |
  | non-array `branches` | 40061 | 2 |
  | branch with no `case` / no `then` | 40064 / 40065 | 2 |
  | non-object branch | 40062 | 2 |
  | unknown key in a branch | 40063 | **accepted** |
  | unknown key at the top | 40067 | **accepted** |
  | non-object argument | 40060 | 2 |
  | all cases constant false, no default | 40069, at **parse** time | the runtime error |
  | no branch matched at runtime | **40066**, or 7158303 inside a `$group` | 40069 |

  The last two rows are one finding. mongod has two errors here, and this
  server had merged them. mongod constant-folds, so a switch whose cases are
  all constant `false` is refused before any document is read. A case that
  depends on a field fails at runtime, with a different code and a different
  sentence. The runtime error also follows the same two-engine split as the
  arithmetic family.

  **The larger bug: every expression refusal inside `$match`'s `$expr` answered
  code 1, "internal error".** Eight refusals were measured: `$divide` by zero,
  `$add` over a string, `$size`, `$sqrt`, `$toInt`, `$abs`, `$filter`, `$year`.
  All eight returned code 1, where mongod returns 2, 14, 17124, 28714, 241,
  28765, 28651 and 16006. The cause was structural. The aggregate walk reports
  its own evaluator errors, but a `$match` carrying `$expr` runs the evaluator
  from inside the read paths (`find`, `delete`, `update`, `count`), and none of
  them had a reply to report to. **Every family added to the evaluator since
  had widened this bug**, unseen, because every comparison harness used
  `$project`. The fix is in the dispatcher's own error handler, not at six call
  sites, because the set of paths that can reach the evaluator keeps growing.

  The date family's `$group` codes were measured at the same time. The thirteen
  extractors share **5157904** and name themselves *without* the `$` ("year
  parameter 'date' must be coercible to date"). `$dateToString` is 4997901 and
  `$dateTrunc` is 7157932, and both keep the `$`. That is a third sentence
  shape for the same split.

  Deliberately left unpinned: **`$sortByCount`'s order among equal counts is
  unspecified.** Two runs against the same mongod disagreed. The corpus gives
  its documents three distinct group counts and does not assert a tie order
  that neither server promises.

- **`$bucketAuto`, `$sample`, `$unionWith`, and a distribution rule derived
  from thirty-two measurements.** 71 shapes compared against mongod 8.3.7,
  identical on all 71, recorded as `tests/spec/aggregate/stages2.json`. Stages
  go to 24 of 39.

  **`$bucketAuto`'s bucket sizes are not documented, and the obvious model is
  wrong.** Measured across eight collection sizes (5 to 12) and four bucket
  counts, the rule is:

  1. the target size is **`round(n / k)` computed once**, rounding half *away
     from zero*. 5 documents in 2 buckets is 3 and 2, not 2 and 3;
  2. every bucket takes the target; the last takes whatever remains;
  3. a bucket **may not split equal values**, so after the target it keeps
     taking while the next value equals the last one taken;
  4. buckets that would be empty are dropped. **6 documents in 4 buckets is
     three buckets of two**, not four.

  A close alternative model fails: a *per-bucket*
  `round(remaining / remaining_buckets)` fits every 7-document case exactly
  and fails at 9. Mutating the implementation to it fails 11 corpus cases. The
  first version of this note used that model, and the measurement at n=9
  refuted it.

  `granularity` is **refused**, not ignored. It rounds every boundary to a
  preferred-number series and changes the answer (`R5` moved a boundary from 1
  to 0.63), so accepting and dropping it would answer a different question.
  The refusal says which kind of gap it is.

  `$bucketAuto`'s `output` runs through `run_group` unchanged, with no second
  accumulator implementation. The bucket's `_id` is a constant for the
  documents in it, so a `$group` over a `$literal` key is exactly what it
  needs.

  **`$sample` truncates a fractional size**: `{size: 2.9}` is two documents,
  not three. A non-positive size is refused (28747), not answered with an
  empty batch. Its output order is random and cannot be pinned. The corpus pins
  every refusal, the counts, and that sampling the whole collection and sorting
  it returns the collection.

  **`$unionWith` had two bugs.**
  - Its collection was **not in the pipeline's lock set**, which is built from
    `$lookup`'s `from`. The stage read a second collection without holding its
    lock, the same kind of bug `drop` had in this file. Both spellings (`"o"`
    and `{coll: "o"}`) now add it, so the lock does not depend on the spelling.
  - The union **appended past the stream's window**. `$sort`, `$limit: 2`,
    `$unionWith` answered nine documents where mongod answers four: the
    documents a `$limit` had removed came back. The stream is now cut to its
    window before anything is appended.

  The corpus recorder gained two features from this work. It can seed **other
  collections** beside `coll` (`"collections": {"o": [...]}`), which
  `$unionWith` needs and `$lookup` will need. And the eight collection sizes
  live in one collection behind a discriminator, selected by a leading
  `$match`. The unified format seeds `initialData` per **file**; a per-test
  `initialData` is not in the format, and the runner correctly does not read
  one.

- **`$redact`, measured against mongod 8.3.7.** 101 shapes, identical on all
  101, recorded as `tests/spec/aggregate/redact.json`. Stages go to 25 of 39.
  The stage is a `Rewrite` (`src/commands.zig`), so the main walk, `$facet`
  and `$unionWith`'s sub-pipeline run the same code, and a pipeline-style
  update refuses it with 72 as mongod does. What measurement settled:

  - `$$KEEP`, `$$PRUNE` and `$$DESCEND` are the strings `"keep"`, `"prune"`
    and `"descend"`, and the bare strings decide the same way. `"KEEP"`, a
    number, null, a document, an array and a missing value are 17053.
  - DESCEND keeps every scalar, judges every subdocument (inside arrays and
    arrays of arrays too) and never judges an array, which stays even when
    every element was pruned. A pruned `_id` subdocument leaves the result
    without an `_id`.
  - Inside the stage `$a` and `$$CURRENT` read the subdocument being judged
    and `$$ROOT` the top-level document. `$$ROOT` is therefore a bound
    variable there, not the plain path it compiles to elsewhere.
  - The three decision variables exist only inside the stage: `$$KEEP` in
    `$project`, `$addFields`, a `$group` key, `$expr` or the next stage is
    17276, at compile time, so over an empty input too.
  - A field path reads through an array, in `$redact` as in every
    expression: `$acl.g` over `{acl: [{g: "a"}, 3, [{g: "z"}]]}` is `["a"]`.
    Only document elements are read, arrays inside arrays nest the result
    (`[[1, 2], 3]`), and an array never yields missing. `$$CURRENT.acl.g`,
    `$$ROOT.acl.g` and a variable bound to a document or an array read the same
    way. Every expression used to answer missing there, in `$project`,
    `$group` and `$expr` too, a wrong answer no corpus had caught.
    `field_path_value` walks it with one frame per array instead of mongod's
    recursion; the frames are bounded by the path's segments. `$unwind` still
    does not read through an array, as in mongod.
  - A field path is checked when it is parsed, in mongod's order: `$` alone
    (16872), the variable's name (FailedToParse 9), whether it is bound
    (17276), a trailing dot (40353), more than 200 parts (15), then each
    segment: empty (15998), `$`-prefixed outside mongod's seven allowed names
    (16410), or holding a NUL (16411). So `$$PRUNE.` and `$$KEEP.` are 40353
    in `$redact` and 17276 elsewhere, over an empty input too. `$a..b` used to
    read a field named "", and `$$ROOT.` and `$` the whole document.
  - `$unionWith` over a missing collection runs its sub-pipeline over an empty
    input instead of skipping it, so `$redact: "$$NOPE"` there is 17276 and a
    `$facet` there would answer its one document. This server refuses `$facet`
    inside `$unionWith` with 40600, as before.
  - 17053 names what came back as mongod does: a string whole, a double as
    `%g` (`1e+308`, `nan`, `-0`). The message buffer is 256 bytes, so a string
    too long for it is cut at a character boundary and ends in "...". It used
    to cut at 64 bytes, possibly inside a character, and a large double
    overflowed the buffer and left the message empty.

  Deviations, each a refusal and never a different answer (A6):

  - **The walk is bounded at 178 levels** (README's limit; a top-level field's
    value is level 0). It is iterative, not mongod's recursion. 178 is the
    deepest an insert in the command body can store, but not every stored
    document fits: an insert sent as an OP_MSG document sequence is parsed
    from its own top and stores containers at levels 179 and 180 here
    (mongod refuses those at insert, "exceeds 180 levels of nesting"; that is
    the insert path's divergence and is still open). A stage can build a
    deeper tree too (`$replaceRoot: {newRoot: {w: "$$ROOT"}}` adds a level).
    When DESCEND would reach a container at level 179, the stage refuses with
    Overflow (15) before that container is judged, so the expression is never
    evaluated on it. mongod walks on and refuses only at 200, when it
    serializes. KEEP or PRUNE above a deeper tree never walks it, on both
    servers.
  - `$$CURRENT` outside `$redact` is still refused (17276); mongod reads it as
    `$$ROOT`. `$$REMOVE` and `$let` were refused before and still are, so
    `$redact: "$$REMOVE"` is 17276 here and 17053 there.
  - `$redact` after `$changeStream` is still refused (40324); mongod accepts it.
  - In an update, mongod parses the stage before refusing it (`$$NOPE` inside
    is 17276); this server answers 72 first, as it already did for `$group`
    and `$sample`.

- **`$graphLookup`, measured against mongod 8.3.7.** 143 shapes, identical on
  all 143, recorded as `tests/spec/aggregate/graphlookup.json`; the corpus runs
  143/143 against mongod too. Stages go to 26 of 39. The stage is
  `run_graph_lookup` (`src/commands.zig`), a breadth-first search kept as a
  list per level, never a call per edge. What measurement settled:

  - The array the stage writes is in no particular order on mongod (hash
    order), so every recorded case unwinds it and sorts. Here it is in the
    order found, level by level.
  - A frontier value matches as `{connectToField: {$in: [values]}}` would,
    with one difference: null reaches a null and an array holding null, but
    never a missing field. That is `$in` plus `$exists: true` on the same path
    (for `n.k`: `{n: [{k: 1}, {}]}` is reached by null, `{n: {}}`,
    `{n: [{}, {}]}` and `{n: 5}` are not). A regex matches strings by pattern
    and an equal regex, from `startWith` and from `connectFromField` alike; an
    array value matches an equal array or an array holding it; `1`, `1.0` and
    `NumberLong(1)` are one value.
  - `startWith` is an expression evaluated per input document: an array starts
    from each element, one level deep (`[[4]]` starts from `[4]`), and missing
    starts from nothing. `connectFromField` is read like a query path, through
    documents inside arrays but not arrays inside arrays; a terminal array
    gives its elements, not itself, and a null is followed. It is read after
    `depthField` is written, so `depthField: "to"` with
    `connectFromField: "to"` walks on the depth.
  - A frontier value that is a document whose first field starts with `$` is
    BadValue 2 ("cannot nest $ under $in") at the level that would search for
    it, even when `from` does not exist, and never past `maxDepth` or over an
    empty input. A later `$` field is a plain value.
  - Each document is found once, at the smallest depth (a diamond's bottom is
    depth 2, a cycle closes without repeating); `depthField` is a long.
    `maxDepth` takes any number, made a long the way `safeNumberLong` makes one:
    a string or null is 40100, negative 40101 (-1.5 included), and a long that
    is not the number given 40102 (1.5, -0.5, NaN, infinity).
  - `as` and `depthField` are written as mongod's `setNestedField` writes
    them: an existing field keeps its place, and a part on the path holding a
    scalar or an array is replaced by a document.
  - Parsing runs in mongod's order. The specification and its first `from`
    are checked before any stage is parsed (`[{$match: {$bogus: 1}},
    {$graphLookup: 1}]` answers 9), so `cmd_aggregate` makes that check while
    it builds the lock set. Then each field where it stands: unknown 40104,
    a second occurrence of any field 12735700 before its value is read,
    strings 40103, `depthField`'s path and `restrictSearchWithMatch` (40185,
    then the filter's own codes) and `startWith` (17276) and `maxDepth`. Then
    the required fields, 40105, where an empty string counts as missing; then
    the paths of `as`, `connectFromField` and `connectToField`, in that order.
    An empty `from` is 73. All of these hold over an empty input.
  - A second `from` is 12735700 here and on mongod, not the 40413 `$lookup`
    answers. Authorization and the lock set read the first one, so this is
    what keeps the stage from reading a collection neither checked.
  - A stage document with more than one field, or none, is 40323 in the same
    early pass, in pipeline order. This server used to run the first field and
    drop the rest, and `{}` was skipped. Worse, the lock set skipped such a
    stage while the walk ran its first field, so
    `{$lookup: {...}, x: 1}` read its `from` without holding its lock. It is
    now refused where the lock set is built, before anything is read; the
    pinned and admin corpora fail the same cases before and after. Inside
    `$facet` and a `$unionWith` pipeline it is 40323 too (measured, `{}`
    included); the sub-pipeline runner used to read the first field and drop
    the rest, and to skip `{}`.
  - A result document past 16 MiB and 16 KiB (16793600 bytes,
    `BSONObjMaxInternalSize`) is BSONObjectTooLarge (10334) when it is
    answered, on both servers, and a later stage that shrinks it (`$unwind`,
    a `$project` of the array's `$size`, `$unset`, `$group`) keeps the
    pipeline answering (measured with 20 documents of 1 MiB). This server
    answered the oversized document. The check is where every aggregate
    result is serialized for the reply (`buffered_source`), so it holds for
    any stage that builds one, not only this one.

  How it reads `from`, decided before it was written (team chat decision 5)
  and measured after:

  - **Live**, outside a snapshot: each level is one `$in` of at most
    `index.max_combos` (100) values per index search, with every candidate
    re-checked against the exact filter (the index invariant). When a chunk has
    no narrowing plan (no index on `connectToField`, a regex value, a null
    against a sparse index), the level is one scan of the collection with the
    whole frontier. Measured A/B on one harness (ReleaseFast, 100,000
    documents chained through a string `k`, median of three; the B binary is
    this one with the `level_indexed` call turned off, one line):

    | | no index | index on `k` | index, path turned off |
    |---|---|---|---|
    | chain, `maxDepth: 100` (101 found) | 3973 ms | **1.5 ms** | 3993 ms |
    | 2,000 starts, `maxDepth: 3` (8,000 found) | 11244 ms | **39 ms** | 10678 ms |

    The answers are equal in every column.
  - **Snapshot and transaction**: `ForeignInput` once per stage, the merged
    view, scanned per level. The version index answers a scan, not a key
    lookup, so no index is used there. A transaction reads its own buffered
    writes (unit test).
  - Visited documents are keyed by the encoded `_id`, and values already
    searched for by their encoded value, so a value reached twice is looked up
    once.

  Deviations, each a refusal and never a different answer (A6):

  - **Inside `$facet` and a `$unionWith` pipeline it is refused** (BadValue
    2); mongod runs it there. The lock set holds up to eight collections and is
    built from the top level only, so a nested `from` would be read unlocked.
  - **A memory bound over the whole stage, 100 MiB.** It counts what the
    stage allocates, as allocated: the found documents' trees (borrowed
    spines, whose pairs are several times the stored bytes for a document of
    many small fields), `depthField`, the `as` arrays, the joined documents'
    new spines and `startWith`'s values; the stored bytes those trees point
    into, because the reply serializes them; and the current search's scratch
    (visited and queried keys, frontiers, filters). It used to count only the
    stored bytes and the keys, so it held several times its bound before it
    refused. Not counted: the snapshot list a transaction or snapshot read
    takes of `from` (`ForeignInput`, as for `$lookup`). mongod's bound is the
    same size but per search, and past it mongod spills to disk unless
    `allowDiskUse: false`, when it refuses with 292. This server cannot spill
    and keeps every stage's output, so it refuses with 292 where mongod would
    spill.
  - **A result past 178 levels is refused with Overflow (15)** when the stage
    finds the document that would put it there, before anything copies,
    compares or serializes the tree: a found document sits one level under
    `as`'s last part, and `depthField` and the stored document nest from
    there; an empty `as` array is checked at its own level. mongod builds such
    a tree and refuses with 15 only when it serializes a result past 200
    levels (measured: an `as` of 198 parts holding a document is answered, 199
    is refused, and 199 followed by `{$project: {_id: 1}}` is answered). So a
    result between 179 and 198 levels, or one a later stage would have cut
    down, is refused here and answered there. The bound is `$redact`'s; before
    it such a result came out as InternalError (1) once it passed what the
    parser reads back.
  - **A frontier regex this server's engine cannot run exactly** (`\b`,
    back-references, an option other than `imsu`, a pattern past 32764 bytes)
    is refused with the filter path's refusal (BadValue 2), at the level that
    would search for it and not over a missing `from`; mongod matches it. The
    matcher answers "no match" for such a pattern, so this used to answer a
    shorter `as` array.
  - `connectFromField` and `connectToField` of more than 8 parts are refused:
    `query.collect_values_bytes` and the matcher skip values past eight levels,
    so a longer path would connect nothing silently. mongod allows 200.
  - A decimal `maxDepth` is refused, because this server does not decode
    decimal128; mongod accepts one.
  - `$$CURRENT` in `startWith` is refused (17276) as everywhere outside
    `$redact`; mongod reads it as `$$ROOT`.
  - A pipeline holding an unknown stage before a malformed `$graphLookup`
    answers the `$graphLookup` refusal here (9), and 40324 on mongod, which
    checks stage names in the same early pass. Both are refusals.

  Found on the way and **not fixed** (outside this stage): `$project:
  {_id: 0, n: <expression>}` answers every field of the document plus `n`
  here, where mongod answers only `n` (measured on a plain collection, no
  `$graphLookup` involved). It is a wrong answer, not a refusal, and needs its
  own change; the corpus case that met it is written as two projections.

- **The aggregation tail, counted.** PLAN §3's P3 row makes counting the first
  task. Every name was probed against both servers with an operand that cannot
  evaluate, so nothing runs and nothing can block:

  | | mongod 8.3.7 | here |
  |---|---|---|
  | pipeline stages | 39 of 39 probed | **19**, and **24** with `$sortByCount`, `$bucket`, `$bucketAuto`, `$sample` and `$unionWith`; **25** with `$redact`; **26** with `$graphLookup` |
  | expression operators | 151 of 154 probed | **19**, and **117** since the string, array, arithmetic, conversion and date families |

  The missing 20 stages are `$bucket`, `$bucketAuto`, `$densify`, `$documents`,
  `$fill`, `$geoNear`, `$graphLookup`, `$indexStats`, `$listSessions`,
  `$listLocalSessions`, `$redact`, `$sample`, `$search`, `$setWindowFields`,
  `$sortByCount`, `$unionWith`, `$vectorSearch`, `$listSearchIndexes`,
  `$queryStats`, `$shardedDataDistribution`. The last five are Atlas or
  sharding features that have no meaning on a single node. Every missing name
  is refused with 168 `Unrecognized expression` or the stage equivalent, so the
  gap never produces a wrong answer.

- **The pinned scorecard's remaining failures, measured against the
  reference.** The same corpus and the same runner were run against mongod
  8.3.7 in a container. **mongod scores 309 pass / 11 fail; this server scores
  267 / 32.** Diffing the two failing sets explains the number:

  | | |
  |---|---|
  | fail here **and** on mongod | 11, caused by the runner or the driver, not this server. `bypassDocumentValidation` is five of them: the driver omits the field when it is `false`, and the corpus asserts the command carries it |
  | fail here only | 21 |
  | …of which **collation** | 14, the refusal M8 chose |
  | …genuinely open | **7** |

  The seven open cases are:
  - two `$listLocalSessions` cases (a stage this server does not have);
  - two database-level `$out`/`$merge` read-preference event assertions;
  - `rawData` ignored on a pre-8.2 server;
  - the two `comment` cases §6 already records as deliberate (they ask this
    server to emulate a bug fixed in 4.4.14).

  So a scorecard of 267/32, against a reference that scores 309/11 with the
  same harness, is not thirty-two missing features. It is eleven harness
  artefacts, fourteen instances of one decision, and seven small rows.

- **`readConcern: linearizable` is refused with a write stage, and only with
  one.** Measured: mongod accepts a plain pipeline under `linearizable` and
  refuses one carrying `$out` or `$merge` with `Command aggregate does not
  support { readConcern: { level: "linearizable", provenance: "clientSupplied"
  } } :: caused by :: $out cannot be used with a 'linearizable' read concern
  level`, InvalidOptions (72). Linearizable promises that nothing read is
  stale, and a stage that writes back what it read cannot keep that promise.
  The three-phase read-concern judgement could not see this: it knows the
  command, and this depends on the pipeline. All three shapes are now
  byte-identical.

- **Dollar-prefixed field names were stored, and the version this server
  reports may not store them.** `{_id: 1, $a: 1}` was accepted and could then
  never be addressed: `{$a: 1}` in a filter is an operator position, not a
  field. A document that cannot be queried is a wrong answer that shows up much
  later. This one was found by counting a corpus, not by a user.

  MongoDB relaxed this rule in 5.0. This server reports 4.4.0, so it follows
  the older, stricter rule. **Insert and replacement differ, and the difference
  is mongod's, not a simplification here:**
  - **an insert** refuses a `$`-prefixed name at the *top level*, and any
    inside `_id`. A nested document may hold one: `{a: {$b: 1}}` is
    accepted, and so is the DBRef-shaped `{a: {$db: "x"}}`.
  - **a replacement** refuses one at *any depth*, DBRef trio excepted. Before
    5.0 a replacement went through the update machinery, which cannot tell a
    field named `$b` from an operator.
  - dots are legal everywhere in both. One might expect dots to follow the
    dollar rule; they do not.

  Unacknowledged writes are refused too, silently. The corpus asserts that the
  collection ends up *empty*, so the rule is about what is stored, not about
  what is answered. Neither the code nor the sentence could be measured,
  because mongod 8.3.7 accepts all of these. Both follow the documented shape
  (`BadValue`, "The dollar ($) prefixed field ... is not valid for storage."),
  and the corpus asserts only that the error came from the server.

  **Seven cases. The pinned scorecard reaches 266 pass / 33 fail**, from 243/56
  before `let`.

- **`let` was accepted and discarded by `aggregate`**, and not recognised by
  the four commands beside it. A client that parameterised a pipeline got it
  evaluated without the parameters: documents it did not ask for, with `ok: 1`.
  The other four commands refused nothing because they did not check.

  `let` is now refused on `find`, `aggregate`, `update`, `delete` and
  `findAndModify`, **with four different sentences for one option**. mongod's
  IDL names the field differently per command, and the crud corpus asserts the
  text:
  - `Unrecognized field 'let'` for `find`;
  - `unrecognized field 'let'` for `aggregate` (the lower case is mongod's,
    not a typo here);
  - `BSON field 'update.let' is an unknown field.` and the `delete` twin;
  - a bare `BSON field 'let' is an unknown field.` for `findAndModify`.

  These were recorded, not measured: mongod 8.3.7 *supports* `let`, so these
  are the answers a pre-5.0 server gives. This server reports that version, so
  it gives those answers. The code is `IDLUnknownField` (40415), and the corpus
  does not assert it.

  **The pinned scorecard moved 243 -> 259 pass, 56 -> 40 fail.** It was the
  first time the scorecard moved in this stretch, by sixteen cases.

- **`$expr` is implemented** on the conjunctive spine of a filter: the top
  level and any `$and` under it, at any depth. Both are conjunctions, so a
  clause lifted out of one still has to hold. `$or` and `$nor` are **not** on
  the spine, and a `$expr` inside one is still refused. Lifting a clause out of
  a disjunction turns "either" into "both", which gives a wrong answer; a
  refusal does not. mongod accepts it there. The divergence is deliberate and
  visible.

  Seventeen shapes compared against mongod 8.3.7, identical on every one:
  - the comparison operators;
  - truthiness (`{$expr: ""}` matches everything and `{$expr: 0}` nothing);
  - `$and`/`$not`;
  - `$$ROOT` and `$$ROOT.path`;
  - `$expr` beside an ordinary field;
  - a `$expr` nested two `$and`s deep;
  - a missing field against null.

  The eighteenth is the `$or` refusal above.

  The implementation settled three points:
  - **Where it is compiled.** Every command that takes a filter already passes
    through `refuse_filter`, so the compile happens there and no handler has to
    remember it. The `$expr` is *removed* from the filter it was compiled out
    of, not left for the matcher to ignore. Ignoring it would save a line but
    would match everything if a later change dropped the check.
  - **`$$ROOT`** compiles to the empty path, which `stream_path` reads as the
    document itself. Any other `$$NAME` is `Location17276` "Use of undefined
    variable". Before, it became a field literally named `$NAME`.
  - **An expression that fails fails the command**; it does not exclude the
    document. Measured: mongod errors on `{$expr: {$eq: [{$add: ["$a",
    "$b"]}, 10]}}` over a collection holding a string. It does not return the
    documents that happened to evaluate.

- **The arithmetic refusals do not match, and that is a separate row.**
  Measured beside `$expr`: `{$add: ["$a", "$b"]}` over strings answers `14` and
  "Executor error during aggregate command on namespace: <ns> :: caused by ::
  $add only supports numeric or date types, not string" on mongod. Here it
  answers `7157723` with this server's own sentence. The gap predates `$expr`
  and affects every arithmetic operator; each sentence needs to be measured
  separately.

- **What a filter still refuses**, where mongod returns documents and a client
  here sees an error: the `$bits*` family, `$where`, `$text`, `$jsonSchema`,
  the geo family, `$alwaysTrue`/`$alwaysFalse`, `$rand`, `$sampleRate`. `$type`
  and `$mod` used to head this list, as the two a real client sends; the entry
  above covers them. The rest are features. The authoritative list is
  `query.zig`'s `unsupported_top_level` and `unsupported_field_ops`; if this
  paragraph and the code disagree, the code wins. Amendment A6 makes them
  refusals: the alternative is the empty result that hid this whole class.

- **NaN sorts above every number here and below every number on mongod.**
  Measured beside the bracketing work and left alone. It is a `compare`
  question, not a matcher one, and `encode_key` depends on `compare`, so the
  index's byte order would have to change with it. The matcher no longer
  depends on it: an inequality against NaN is false whatever the rank.

- **M4.5 transactions: the first cut is in.** The implementation follows the
  lock model review without changes:
  - `Engine.LockSet` makes the `(db, coll)` ordering structural. An unordered
    acquisition cannot be written, and the always-on assertion between
    neighbours is the mechanical check.
  - The state lives in the session table, not in a separate registry.
  - Writes are buffered, because §3 is right that there is nothing here to
    undo.

  **The state machine was measured again and gained five rows the review did
  not have.** All of them were measured over raw OP_MSG, because the driver
  owns `lsid` and `txnNumber`:
  - the two control commands only run against `admin` (13);
  - *no* transaction number is CommandFailed (125), while a number naming
    nothing is NoSuchTransaction (251);
  - **abort is not idempotent and commit is**;
  - `commitTransaction` accepts only `local` as a read concern, while
    `abortTransaction` accepts the three a transaction can be opened with;
  - TransactionTooOld has two sentences for one code, depending on whether the
    command was a transaction or a retryable write.

  The gate moved from **8 pass / 75 fail to 18 pass / 9 fail** of the cases
  that reach the server. The nine failures are:
  - about five from the deferred conflict detection this design chose (mongod
    raises WriteConflict and DuplicateKey *at the write*, from its snapshot;
    here they arrive at the commit);
  - one write concern on `commitTransaction`;
  - one case of two concurrent transactions seeing each other without a
    snapshot;
  - two single cases not yet measured.

  A lesson from the work: for most of it the count looked like two problems
  and was one. Sixteen failures carried the Node driver's substituted "does not
  support retryable writes" sentence. The driver prints it for **any**
  IllegalOperation on a retryable write, so a refusal this server made for its
  own reasons looked like a deployment complaint.

  **Reads landed next, and the measurement changed the design.** §5 expected
  read-set validation to *produce* mongod's WriteConflict. Measurement showed
  mongod has no such conflict to produce. mongod holds a snapshot and
  conflicts only write against write, so a transaction that only *read* a
  document someone else changed **commits** there. Without a version chain to
  build a snapshot from, this server validates the read set instead and
  **refuses** that transaction. This is stricter than mongod, on purpose: "your
  read may have been stale" becomes "if it was, you do not commit".

  That is safe only because of a row the reviews did not mention:
  **`errorLabels: ["TransientTransactionError"]`**. mongod attaches it to
  WriteConflict and NoSuchTransaction, and it is the driver's retry protocol. A
  stricter server with a retrying driver is slower; a stricter server without
  the label is broken. Measured, and now sent.

  The read set records everything a scan *matched*, not the page returned. Too
  large causes an unnecessary conflict; too small misses a real one. This is
  `index.zig`'s candidate rule again. A transaction that reads past the session
  table's byte budget is refused, not committed without validation. A
  transaction that **wrote nothing** is not validated at all: no write depended
  on the read, and mongod commits those too.

  **Updates and deletes landed next**, and the overlay became a merge:
  - a buffered replace supersedes the committed document;
  - a remove hides it;
  - the filter is applied *after* the buffer, so a document the transaction
    changed matches on its new value.

  An update applies its operators immediately and buffers the *result*.
  Buffering `{$inc: {n: 1}}` and re-applying it at commit would run it against
  a document that may have changed, which is a different update from the one
  the client sent.

  Eight scenarios measured against a replica set, identical including counts.
  The last to be fixed was an upsert inside a transaction. It now reports
  `n: 1` and an `upserted` entry exactly as a plain upsert does. It reported
  `n: 0` until the two were compared side by side.

  **One mistake, kept in the record.** For one commit `findAndModify` was
  allowed inside a transaction, because it looks like an update. It has its own
  write path, so it wrote directly to the engine, answered `ok`, and
  **survived the abort**. The allowed list states which paths go through the
  buffer. Adding a name to the list does not make that true. This is the
  general way a transaction stops being atomic without anyone noticing.

  **`findAndModify` landed after that**, with all three of its write points
  buffered and its target taken from the transaction's view. The comparison
  also found a reply-shape bug outside transactions: a `findAndModify`
  **remove sends no `updatedExisting` at all**, and this server always sent
  one. The rule is about the field's presence, not its value: an update that
  matches nothing still sends `updatedExisting: false`. So a remove does not
  send the field. The plain path had been wrong since M1. It was found only
  when the transaction work compared the two replies field by field.

  **`distinct` and `aggregate` landed last**, and measuring that row changed
  the scope of the work three times. **`count` is refused, not implemented**:
  mongod answers 263 for the legacy `count` inside a transaction, and a
  driver's `countDocuments` sends an `aggregate`, which is allowed. The refusal
  *code* was also wrong for the whole class. This server sent IllegalOperation
  where mongod sends **263 OperationNotSupportedInTransaction**. mongod also
  sends 263 for `ping`, `hello`, `listCollections`, `killCursors` and
  `collStats`. The code is not about DDL; it means "this command does not run
  in a transaction".

  Two more holes closed there, both like the `findAndModify` one:
  - **`$out`/`$merge` inside a transaction was accepted.** Its write goes
    through `pending_write`, which the dispatch epilogue applies after the
    locks are released, whether or not the transaction commits.
  - The pipeline's buffered documents **skipped the pushed-down `$match`**. A
    leading `$match` is pushed into the candidate scan and dropped from the
    pipeline. By the time the buffer was merged, the filter existed nowhere, and
    an aggregate returned documents its own `$match` excluded.

  `getMore` is allowed inside a transaction and works. A transaction's `find`
  answers from a snapshot source holding serialized documents, so the cursor
  is self-contained and resuming it needs neither the buffer nor the slab.

  **The gate stands at 70 pass / 3 fail** (measured 2026-08-14,
  `--suite-dir tests/spec/specifications/source/transactions/tests/unified`),
  up from 18/9 when this entry was written. Two of the three also fail against
  mongod and are the driver's.

  The open items this entry listed, in order of importance, and how each
  ended. Five of the six have closed. Three of those closed for reasons that
  contradicted why they were opened, so they are struck through here, not
  deleted:
  - **five cases where mongod refuses what this server accepts**, still
    unmeasured. This is the only row nothing has touched.
  - ~~**no snapshot, so reads are not repeatable**~~ **Closed.** There is a
    snapshot. `src/versions.zig` names the versions the slab already keeps, a
    transaction takes one when it opens, and `readConcern: "snapshot"` is
    accepted, no longer refused. `tests/spec/concerns/` went 53/4 to 57/0, and
    the four reds that carried this divergence are gone. The reclamation
    horizon ships with it, in a coarse form: while a transaction is open no
    slab window is released, because a version index full of offsets must
    never point into a released window. See `docs/M4_5_MVCC_DESIGN_REVIEW.md`.

    What it does not provide: a snapshot at a client-chosen `atClusterTime`
    stays refused, and a snapshot older than the retained window answers
    SnapshotTooOld (239), not the present.

    The row also created one divergence and then removed it. `fullDocument:
    "updateLookup"` could now be answered as of the event, but mongod answers it
    with the **current** document. The more precise answer was the wrong one.
    The lookup matches mongod, and the version index is not used for it.
  - ~~**an error inside a transaction does not abort it here.** mongod aborts
    on WriteConflict; this server leaves the transaction open and lets the
    client abort.~~ **Closed**, and the rule is wider than the row stated. It
    counts a failed *statement*, not only a failed command. An insert that
    reports a duplicate key as a `writeErrors` entry beside `ok: 1` ends the
    transaction too, and that is the case the rule exists for. It lives in
    dispatch, after the handler, so no handler has to remember it. A
    write-write conflict is now answered **at the write**, not at the commit,
    with WriteConflict (112) and a TransientTransactionError label. It needed
    no MVCC: every open transaction's buffer is already in the session table
    under one mutex, so the check walks the other buffers. It lives in
    `txn_buffer`, not at the seven call sites that buffer a write. The
    *read*-write half is still judged at the commit and is still stricter than
    mongod. That is the entry above, and it is deliberate.
  - ~~**`readConcern: snapshot` on `abortTransaction`** answers NotAReplicaSet
    (123) here and 125 there. This is the same deliberate snapshot refusal the
    concerns corpus is red on, reached through a command that does not read.~~
    **Closed with the snapshot itself.** Probed on 2026-08-14 over raw OP_MSG:
    `abortTransaction` with `readConcern: {level: "snapshot"}` against an open
    transaction answers `{ok: 1}`. `commitTransaction` with the same refuses
    with InvalidOptions (72) "read concern snapshot not supported", which is
    the measured mongod rule that a commit takes `local` and nothing else.
    Neither command answers 123 any more.
  - ~~**`create` inside a transaction**, which needs the catalog lock
    exclusively. It is the one lock a design built on deferring writes cannot
    defer.~~ **Closed, and the reasoning was backwards**: a transaction buffers
    *intent*, and the commit already holds that lock. See the DDL entry below.
  - ~~**`dbStats`/`collStats`** answer CommandNotFound here where a transaction
    answers 263 there, because this server does not implement them at all.~~
    **Closed by M6.** Both exist now and both are absent from the allowed list,
    so they answer 263 with mongod's sentence. Also measured: the `$collStats`
    *stage* answers 263 with a **different** sentence ("Stage not supported
    inside of a multi-document transaction: $collStats"). This engine needs
    that answer too. A pipeline inside a transaction reads the merged view, and
    a `count` that reported the committed number while the transaction held
    unapplied writes would be wrong in a way nobody checks.

- **Two `find` divergences recorded since M4 are closed**, because the
  transaction suite finally sent them. A missing `filter` defaults to `{}`
  instead of answering BadValue. A `filter` that is not a document is
  TypeMismatch (14) naming `FindCommandRequest.filter`. Both had been measured,
  written down and left. They were fixed only when a corpus happened to
  exercise them.

- **`zig build test -Doptimize=ReleaseSafe` had not compiled since the pager
  gained its second backing.** `std.c.mprotect` takes a
  `*align(page_size_min) anyopaque`, and `protect_range` passed it an
  `*anyopaque`, which has alignment 1. Pointer arithmetic also drops the
  reservation's alignment, so the annotation alone was not enough. The fix was
  one line, but the cost was larger. `protect_stable` is on only in the builds
  that could not compile. So the check that makes a missed copy-on-write
  segfault in the suite (ground rule 6, the mechanical half of Amendment A1)
  was missing from every ReleaseSafe run in between. This is a process
  problem: a gate that does not build is a gate nobody runs, and nothing in the
  repository reported it.

- **A descending index answered every sorted read backwards.** Found while
  measuring the key-direction row below, but a separate bug: a wrong answer,
  as old as `-1` support. `createIndex({a: -1})` followed by
  `find({}).sort({a: 1})` returned the documents in *descending* order, with
  `ok: 1` and none missing. The compound case does not even need a descending
  index overall: `{a: 1, b: -1}` answered `sort({a: 1, b: -1})` by reading
  forwards, which orders `b` the wrong way.

  The cause was a rule borrowed from a layout this codebase does not have.
  `index_provides_sort` compared each sort key's direction against the
  component's, as mongod's planner does. mongod's leaves are laid out per
  component; these are not. `encode_key` never applies a direction, and the
  header over `entry_less` says so. Every tree is ascending in every
  component, so `{a: 1, b: -1}` has the same byte layout as `{a: 1, b: 1}`. The
  rule now follows the layout: the sort's own directions decide and must agree
  with each other, and a mixed sort falls back to sorting in memory.
  `tests/spec/indexes/sorting.json` has 14 cases; 8 go red against the old
  rule. The pinned scorecard did not move: 39 of its files sort, and none
  creates a descending index first.

  Measured at the same time and deliberately not pinned: **tie order**. When
  several documents share a sort key, mongod returns them in the order of the
  index it walked, and this server returns them in `_id` order. MongoDB does
  not define the order, so every value in that corpus is distinct and neither
  answer is recorded.

- **A key-pattern direction is any non-zero, non-NaN number. Closed.** The
  row below predicted the shape and the cost correctly. It did not say that
  keeping the number matters for more than the echo: mongod keeps `{a: 1}`
  and `{a: 2}` on one path as **two indexes**. So the raw number is part of the
  key pattern, and `dropIndexes` naming one must not find the other. The
  catalog stores it as a **fourth value of the per-component kind byte**. This
  needs no format change and no `catalog_version` bump, for the same reason as
  the third value (hashed), the free list and the partial filter. Two
  divergences remain:
  - mongod keeps the client's BSON *type* (a `long` 3 echoes as a long there,
    an int here);
  - the default index name comes from the **driver**. mongod refuses a raw
    `createIndexes` with no `name`, so this server's name generator is a
    fallback that no client reaches.

- ~~**An update's refusal is a command error here and a `writeError` there.**
  Measured while implementing the array-filter operators, and it is not about
  them: mongod answers a malformed update with `ok: 1` and a per-statement
  `writeErrors` entry, where this server answers a top-level command error.
  Same code, same message, different shape, and the shape decides whether the
  rest of a batch runs.~~ **Closed; this entry stayed open after the fix.**
  Re-measured on 2026-08-14 against a two-statement `ordered: false` batch
  whose first statement is a malformed `$pop`. The reply is
  `ok: 1, n: 1, nModified: 1` with a `writeErrors` entry at index 0, and the
  *second* statement ran. The remaining documents confirm it, and that
  matters more here than the reply's shape. The `ordered`/`writeErrors` work
  earlier in this section closed it, and this row was not struck at the time.

- **mongod counts a no-op `$sort` as a modification.** `{$each: [], $sort:
  {x: 1}}` over an already-sorted non-empty array answers `nModified: 1`
  there and 0 here. `$slice` keeping everything and `$position` with an empty
  `$each` answer 0 on both. Here `nModified` is the storage layer reporting
  whether the bytes changed. Matching mongod would mean logging a write that
  changes nothing, which is the worse trade.

- ~~**Only `$push`'s operands are judged before the scan.** mongod parses the
  whole update document before looking for a match; this server now does the
  same for `$push`'s modifiers and still defers the rest, so `{$pop: {a: 5}}`
  against a filter matching nothing answers ok: 1 here and FailedToParse
  there. One walk in `validate` would close the class.~~ **Closed by the
  "eight more operands" entry above**, which is the walk this row asked for.
  Re-measured on 2026-08-14 against a filter matching nothing: `$pop` 9,
  `$inc` 14, `$mul` 14, `$pullAll` 2, `$currentDate` 2, `$rename` 2. That is
  six refusals where the row predicted `ok: 1`. Two rows in this section
  described the same work, and only one had been struck.

- **An unbounded recursive parser allowed a remote denial of service from an
  ordinary insert.** `bson.zig`'s document parser is the repository's standing
  exception to TigerStyle's ban on recursion. AGENTS.md records the exception
  and calls bounding it "tracked work", and the parser had no bound at all.
  Measured on 2026-08-14 over raw OP_MSG: a document nesting ~20,000 levels was
  accepted, and one nesting ~30,000 **killed the server process**. There was no
  panic and no log line, and every other connection dropped with it. Any
  unauthenticated client could send that command. Nothing was stored, so
  nothing came back on reopen. The cost was availability, which no other bug in
  this file has affected since the M0 lock leak.

  The depth was bounded at 200 levels, checked on entry to both the document
  and the array path. Both checks are needed: a chain of `[[[...]]]` never
  passes through a document and would skip a check on the document path alone.
  Each guard was mutation-checked separately. 400,000 levels is now an error and
  the server stays up.

  ~~Two things were recorded, not fixed. **200 where mongod has a
  documented 100** ... And **the refusal closes the connection instead of
  answering**~~ **Both measured and closed.** mongod 8.3.7 was run in a
  container and binary-searched with the same probe as this server. It accepts
  **178** levels under `{_id, v: ...}` and refuses 179 with **Overflow (15)**,
  "BSONObj exceeds maximum nested object depth in element with field name
  '<path>'", and the connection survives. The documented 100 is not the limit
  it enforces. `max_nesting_depth` is now 181, the constant that puts this
  server's boundary at exactly 178. This was verified by re-running the search,
  not by arithmetic. The refusal is now answered instead of dropped: the header
  parsed, so there is a `requestID` to respond to. A client can now tell "your
  document is too deep" from "the server died". A message too short to hold a
  header is still closed, because there is nothing to answer with.

  What remains is the field path in the sentence. mongod names the path to the
  deep element. This parser knows the depth where it stopped, not the path, and
  a sentence naming the wrong field is worse than one naming none.

- ~~**Refusal messages that name the offending value.**~~ **The renderer
  exists and the first sentence is byte-identical.** `bson.render_element`
  prints a value the way mongod prints one in an error. Every rule in it was
  read off 8.3.7, because none can be derived:
  - a document is tight (`{a: 7}`) and an array is loose (`[ 1, 2 ]`) *in the
    same sentence*;
  - a whole double drops its fraction;
  - a string takes double quotes and an ObjectId single ones;
  - a date is `new Date(0)`.

  `PathNotViable` now answers "Plan executor error during update :: caused by
  :: Cannot create field 'b' in element {a: 7}". Compared against mongod across
  six value shapes, identical on all of them.

  ~~**What is left is the second sentence and a second spacing rule.**~~
  **Both landed.** `createIndexes` answers "Error in specification { key: { x:
  "bogus" }, name: "x_1" } :: caused by :: Unknown index plugin 'bogus'",
  byte-identical to the measurement. It needed `render_doc_spaced`, a *second*
  renderer, not a flag on the first. The spacing applies at every level, so the
  nested `{ x: "bogus" }` is spaced, while the update sentence's nested
  document is tight. The same server and release use two rules. The sentence
  quotes the spec the *client* sent, which the handler already has, so no
  diagnostic had to carry it.

  The row is closed. No sentence here reproduces a rendered value in a message
  nobody has measured. The rule from this row: a third renderer cannot be
  inferred from the first two.

- **The index corpus found a bug outside indexes: `{a: null}` did not match a
  missing field.** `find({a: null})` must match a document with no `a` as well
  as one holding an explicit null. This server matched only the explicit one,
  with or without an index, and `{"a.b": null}` matched nothing. Two layers
  already handled it correctly; only the matcher did not.
  `index.build_entries` stores a missing field as null under a non-sparse
  index. `evaluate_index`'s sparse guard exists to stop this query from reading
  an index that skipped those documents, so the guard protected a behaviour
  that did not exist. The fix is narrow: `$eq`/`$in` and their negations only.
  A missing field is not null to `$lt`, `$exists` or `$type`. The pinned
  crud+aggregate scorecard did not move (228/63/196): it does not cover the
  question.

  Three related behaviours were measured at the same time and left as separate
  items:
  - **Comparison operators are not type-bracketed.** mongod's `$lt`/`$gt`
    family only matches values in the same type bracket as the operand; this
    server compares across the whole BSON order. So `{a: {$lt: 5}}` matches
    `{a: null}` here and not there, `{a: {$lte: null}}` misses the documents
    it should match, and `{a: {$not: {$gt: 5}}}` excludes `{a: []}` and
    `{a: {b: 1}}`. One root cause, four visible divergences, and it is in the
    shared query path so it is one fix for every command. **Closed.** All
    four were confirmed, and the measurement added three more:
    - `minKey`/`maxKey` operands are *outside* the brackets and compare
      against every type (which is what `{a: {$gte: MinKey()}}` is for);
    - a missing field is a null to `$lte` and `$gte` as well as to `$eq`, so
      the M3 rule was one line too narrow;
    - NaN follows IEEE, not the canonical order, so every inequality against
      it is false and only the two equality-inclusive operators match a stored
      NaN.

    The planner needed one matching change, and it is the only part that could
    have lost documents. A sparse index must be declined for a `minKey`/`maxKey`
    bound, as it already was for a null one, because both reach a document that
    has no field at all. `tests/spec/operators/brackets.json`, 25 cases.
  - ~~**A dotted path through an empty array is treated as absent.**
    `{"a.b": null}` now matches `{a: []}` here and does not on mongod: an
    array traversed with no elements yields no values, which mongod does not
    read as a missing field.~~ **Closed.** The row asked the collector to
    report that it stepped through an array. The fix needed was narrower and
    cheaper. `query.path_absent` is a second walk that asks only "was this path
    *missing*, or did it distribute onto nothing". It runs **only when the
    collector came back empty**. Threading a flag out of both collectors would
    have added an out-parameter to the hot path of every filter field of every
    scanned document, for a question that matters only when the result is
    empty. It is written for both layers, because a rule in one and not the
    other gives a filter that changes its answer after a checkpoint.

    The measured table is now a unit test:
    - `{a: 7}` and `{a: [{}]}` match `{"a.b": null}` (missing, and an element
      missing it);
    - `{a: []}` and `{a: [1, 2]}` do not (nothing to descend into);
    - `$exists: false` is unchanged, since "has no `a.b`" is a different
      question from "counts as null";
    - `{"a.5": null}` matches an array of two. A numeric segment addresses one
      element and does not distribute, and past the end is missing.

    Mutation-checked in both walkers separately.

    ~~**And the fix's own measurement found a narrower gap.** `{"a.b": null}`
    against `{a: [{b: 1}, {}]}` matches on mongod and does not here, because the
    first element yields a value and `path_absent` is never consulted.~~
    **Measured and closed.** The inference was right: mongod 8.3.7 answers
    `[1, 3, 5, 7]` where this server answered `[1, 3, 7]`. The fix is not the
    per-element collector the row expected. The missing null is **added** to
    what the path yielded, not substituted for nothing. The operator runs twice
    (once over the values, once over a lone null) and the results are combined:
    `.any` for `$eq`/`$in`/the inequalities, `.all` for `$ne`/`$nin`, because
    the negations must hold for every candidate. It allocates nothing. The
    second walk runs only for a **dotted** path; a single segment cannot
    distribute, so the common case costs nothing. Six queries over eight
    documents, identical on both servers.
  - **A key-pattern direction may be any non-zero, non-NaN number.** mongod
    accepts `{a: 2}` and `{a: -0.5}`, takes the sign as the direction and
    echoes the value back verbatim from `listIndexes`; `{a: 0}` and `{a: NaN}`
    are 67. This server accepts only ±1 and answers 2 for the rest. Echoing
    the value back means `IndexKey` would have to carry the raw number, which
    is why this is not folded into the hashed commit. **Closed; see the
    entry above for what the implementation added.**

- **M3's second corpus is `tests/spec/operators/`.** The eight operators PLAN
  §3 names all answered `bad update` with code 2, one message for every
  error. `$push`'s `$slice`, `$position` and `$sort` were parsed, accepted and
  *dropped*. `{$each: [3, 4], $slice: -3}` appended both values, sliced nothing
  and answered ok: 1 with modifiedCount: 1. That is the same class of wrong
  answer as the positional operators had. 102 cases, recorded red at 18/84 and
  driven green.

  It found one bug outside the operators: **an upsert never reported the `_id`
  it generated**. `Engine.insert` writes a generated `_id` into the bytes and
  leaves the caller's tree without it. So `upsertedId` came back null, and
  `findOneAndUpdate` with `returnDocument: after` returned a document with no
  `_id`, the only name the client has for a new document. Fixed in
  `build_upsert_doc`. The pinned crud corpus did not catch it because its
  upsert cases match `upsertedId` loosely.

  Pipeline-style updates went into the same corpus, not an eighth directory.
  They are another shape of update document and share the recorder and the
  masking. 23 cases. The one that decides the design: **the `_id` survives
  every stage**, including `$replaceRoot` and `$project: {_id: 0}`. A pipeline
  update rewrites a document; it does not replace it with another one. A stage
  that sets `_id` to something else gets ImmutableField (66). The shared stage
  compiler also gave `aggregate` `$replaceWith`, which it did not have before.

  Left open, measured and deliberate: ~~`$bit` is not implemented (mongod has
  it, no driver in `tests/` sends it, and it is not in the M3 row)~~.
  **Implemented**, with every rule read off mongod 8.3.7, not the
  documentation. Two rules differ from what the documentation suggests:
  - a missing field is *created* from 0, so `{$bit: {gone: {or: 4}}}` writes
    4;
  - a `long` operand *widens* the field, so an int32 under `{or: <long>}`
    comes back an int64.

  All four refusals are `BadValue` with four different sentences. Three are
  byte-identical to mongod's. The fourth needed a third rendering shape: it
  names the document as `_id: 1`, without braces, where the update sentence
  writes `{a: 7}` and the index one writes `{ key: ... }`. Compared side by
  side on values and refusals, identical on every shape tried.

  ~~And the conflict check stops after 64 distinct paths in one update rather
  than refusing a legal wide update.~~ **Closed; the reasoning was the bug.**
  "Refusing a legal wide update would be worse than missing a conflict" trades
  a visible refusal for a silent wrong answer. 64 harmless paths followed by
  `{$set: {"f0.inner": 2}}` was *accepted*, and an update that applies two
  operators to one path is wrong in the data, not in the reply. Amendment
  A6 exists to refuse that trade. The bound moved to 512 (8 KiB of frame, more
  than any driver sends). Reaching it is now `BadValue` with a sentence naming
  the limit. mongod has no such limit, so this is a divergence, but it is a
  refusal and not a wrong answer, which is what A6 requires. Mutation-checked:
  restoring the silent stop makes the new test fail.

  **`$push`'s `$sort` was on that list and is closed.** It was larger than
  "accepts only a one-field key document":
  - a pattern may name any number of fields, dotted ones included, with ties
    falling through to the next key and then to sort stability;
  - a direction is exactly 1 or -1 in any numeric type. That is *not* a key
    pattern's rule: `$sort: 2` is refused where `createIndex({a: 2})` accepts
    it;
  - mongod has six distinct sentences for a bad `$sort`, two of which differ
    by a single `$`.

  The modifiers are also **judged before the scan**. mongod parses the whole
  update document before it looks for a match, so a malformed `$sort` against
  a filter matching nothing is still an error. This server answered ok: 1 with
  n: 0. `push-modifiers.json` 21 → 36.

- **M3 update operators**: *closed*. This entry records what the row found on
  the way. `distinct` landed first, because it was a whole missing command with
  no dependencies. Measuring it found three issues, none of them in
  `distinct`:
  - **An unknown query operator matches nothing instead of erroring.**
    `{x: {$bogus: 1}}` answers `ok: 1` with an empty result on `find`, `count`
    and `aggregate` alike, where mongod answers `BadValue` (2) "unknown
    operator: $bogus" on all three. Measured on both servers side by side.
    This is the same class as M2's six silent wrong answers: a mistyped
    operator reads as "no matches". It lives in the shared query path, so it
    is one fix for every command. It predates `distinct`, so it is not in that
    commit. **Closed. It was three bugs with one symptom:**
    - an unknown *name*;
    - an operand the operator cannot take (`$in: 5`, `$size: "x"`, `$and: []`,
      a regex passed to `$lt`);
    - a real MongoDB operator this server lacks.

    Twelve of sixteen probe rows answered "no documents match". Now
    `query.validate_filter` judges them at parse time, as mongod does: an
    unknown operator is an error over an empty collection too. It is wired into
    every command that takes a filter, the `countDocuments` fast path included.
    The unimplemented operators are *refused*, per amendment A6, as a
    deliberate, visible divergence. `tests/spec/operators/filters.json`
    therefore records the refusals and leaves those operators to this list. The
    measurement settled three rules:
    - **the first key decides** whether a document is operators or data, as it
      already does for an update document;
    - `{a: {}}` is a *value*. Read as an empty operator list, it matched every
      document in the collection;
    - `$comment` is parsed and ignored.
  - **A non-string collection name is `BadValue` where mongod says
    `InvalidNamespace` (73).** Dispatch refuses it while resolving the lock
    target, before any handler runs, so one answer covers the whole command
    table. It needs its own commit, with the codes measured per command. Three
    `db.aggregate()` cases in the corpus fail on the same message for an
    unrelated reason (they name no collection at all, M4).
  - ~~**`distinct` is unbounded in memory**, holding every value at the key
    before deduping. mongod caps the reply at 16 MB.~~ **The cap is measured
    and implemented.** 20 MB of distinct values answers **17217**, codeName
    `Location17217`, "Executor error during distinct command on namespace: <ns>
    :: caused by :: distinct too big, 16mb cap", now byte-identical here. The
    check is on the **deduped** set, which is the important part. 20 MB of one
    repeated value is one value; refusing it would be a wrong answer where
    mongod returns a one-element array. Both cases are asserted. The memory
    used while collecting is still proportional to the documents matched, as
    with `$group` and `$sort`. The cap is on the answer, which is also what
    mongod bounds.

  Left deliberately:
  - `distinct-comment.json`'s "pre 4.4, server error" case wants a
    *document*-valued `comment` refused, because this server reports 4.4.0 and
    mongod only accepted one from 4.4.14. `estimatedDocumentCount` already has
    the same standing failure. Emulating a bug fixed in 4.4.14 for one command
    would make the two disagree.
  - `distinct-collation` was waiting on M8 and failed with "expected 1
    elements, got 2". Since M8 it fails with the refusal, the same shape as
    every collation row in the scorecard.
- **M4, the standalone row**: *done.* `commitTransaction`/`abortTransaction`
  answer IllegalOperation instead of CommandNotFound. `startSession` and
  `refreshSessions` are implemented. `readConcern`/`writeConcern` are judged
  instead of discarded. `tests/spec/concerns/` is 57/57, recorded from a
  standalone mongod 8.3.7 and driven green. The whole measured matrix (16
  commands × 5 levels, 9 read-concern shapes, 26 write-concern shapes) diffs
  byte-identically against the real server, messages included.

  **The pinned scorecard did not move, by any case or byte.** 39 crud files
  name a `writeConcern` and 8 name a `readConcern`. Every one asks for
  something a standalone supports, so they were passing with the right answer
  for the wrong reason. The prediction had been that they would move.

  Four facts the corpus measured that reasoning would not have given:
  - **Read concern is judged in three phases**: shape, then a per-command
    table of the levels that command supports at all, then the deployment. So
    `count` refuses `snapshot` with InvalidOptions (72) and `find` refuses it
    with NotAReplicaSet (123). `count` supports every level *except* that one,
    so the second phase answers before the third is reached.
  - **A fractional `w` is truncated toward zero before anything is judged.**
    `{w: 1.9}` is one acknowledgement and is accepted; `{w: 2.0}` is not.
  - **`wtimeout` is never type-checked**: a string, a bool and a null are all
    accepted. `j` is type-checked, and `w` follows a rule of its own.
  - **`txnNumber` must be an int64**; this server also accepted an int32.

  Two deliberate divergences, recorded and left:
  - **`writeConcern` is judged after the session fields, not between them.**
    mongod answers a `w: 2` beside a malformed `lsid` for the `w`, and a `w: 2`
    beside a bad `txnNumber` for the number. Write-concern parsing sits
    *between* mongod's two session checks, which are one check here. A client
    sends one malformed field at a time, so every realistic request gets the
    same answer.
  - **The two transaction commands judge concern *shapes* and skip concern
    *verdicts*.** That much is reproduced (measured: a bogus level is
    BadValue, an unsupported one is IllegalOperation), and it is what
    `Command.refuses_regardless` exists for.

  One divergence found along the way belongs to `find`, not to this row:
  **`find` with no `filter` answers BadValue (2)** where mongod defaults it to
  `{}`, and `filter: null` answers BadValue where mongod answers TypeMismatch
  (14). Measured on both servers side by side.
- **M4.5 transactions**: *reviewed, see amendment A7 and
  `docs/M4_TRANSACTIONS_DESIGN_REVIEW.md`.* The row split: M4 is the
  standalone row, M4.5 is the advertisement and the transactions. The review
  settled three open points:
  - **COW vs undo is not the choice.** The COW is for the checkpoint, not for
    readers, so there is no MVCC either way. The choice is whether writes
    buffer until commit or the log grows an abort record. That is a log-format
    question, not a command-layer one, and the write path's stated order
    (`db.zig:1510`: log and fsync, *then* publish) forces it.
    *Half wrong, and the wrong half is the conclusion.* Buffering was the right
    answer and still is. But "no MVCC either way" came from looking at the
    pager, and the versions were in the **slab**. A replace writes the new
    document at a new offset and leaves the old bytes in place until a rebuild
    or a window reclamation takes them. So the engine already had the versions
    and lacked only a way to *name* them. `src/versions.zig` provides that
    name. It is not a version chain, which the record format (no header,
    amendment A3) could not have carried anyway.
  - **Snapshot isolation is not available cheaply.** A serialised design gives
    something stronger, minus a stable read snapshot against non-transactional
    writers. Measured against mongod, which does hold one. *Overturned by
    `docs/M4_5_MVCC_DESIGN_REVIEW.md`*: it was available, and the price was
    the reclamation horizon. While a transaction is open, no slab window is
    released. `tests/e2e/soak-horizon.js` measures that price.
  - **Retryable writes come first**, because advertising `setName` turns them
    on for every write whether or not anyone asked.

  ~~Still open at M4.5: the collection-lock model. A transaction spanning two
  collections needs two collection locks, against `Collection.lock`'s stated
  one-at-a-time invariant (`db.zig:199`). The same objection kept
  `$lookup` out of M2.5's first cut, and `$out`/`$merge` raised it in A6.
  Three milestones have now hit it; it is one decision, not three.~~
  **Settled as one decision**: `docs/M4_LOCK_MODEL_DESIGN_REVIEW.md`,
  implemented as `Engine.LockSet`. The `(db, coll)` ordering is structural, an
  unordered acquisition cannot be written, and the always-on assertion between
  neighbours is the mechanical check. `$lookup` is the third caller. It needed
  nothing new beyond `Command.own_coll_locks`, which lets a handler build the
  lock set from its own pipeline; see the `$lookup` entry near the end of this
  section.
- ~~**A virgin database reports no `operationTime` at all.** The clock starts at
  zero and only a write moves it, so a database that has never been written to
  sends neither field where a real replica set always has a value:
  `rs.initiate()` is itself a write. A driver reads the absence correctly (it
  does not enable causal consistency yet) and the first write starts the
  clock, so this is consistent.~~ **Consistent, but it cost a
  transaction case.** "A driver reads the absence correctly" was true and
  incomplete. A driver with no `operationTime` for a session cannot attach
  `afterClusterTime` to its next transaction, and the upstream `abort` case
  asserts that the second transaction's first command carries one. Dumping
  what the driver sent showed the cause. Against this server the whole first
  transaction went out with no `$clusterTime` either, because nothing had moved
  the clock: the collection is created by the transaction's own *buffered*
  insert, and a transaction that aborts applies nothing.

  The clock is now seeded from the wall clock at `open`. It cannot go further
  backwards than before: it used to restart at **zero**. The seeding is
  monotonic against a *restored* clock by construction. The checkpoint's catalog
  section carries the time, so it may already be ahead of the wall clock (a
  client may gossip up to a year ahead). `tick` then takes the next ordinal for
  an earlier wall second, not the earlier second.

  **The upstream transactions gate is now 71 pass / 2 fail on both servers, with
  identical failing sets**: "abort with majority" and "multiple commits in a
  row", which mongod fails too. Measured side by side against mongod 8.3.7.
- **M4.5 the cluster clock**: *reviewed, see
  `docs/M4_5_CLUSTER_CLOCK_DESIGN_REVIEW.md`.* Measured against a replica set
  and a standalone side by side. The measurement contradicted three
  expectations of the review:
  - **A future `afterClusterTime` is refused at once, not waited for**:
    InvalidOptions (72) at 0 ms, even one second ahead. On a primary there is
    nothing to catch up to. Waiting is a secondary's job, and a single-node set
    has none.
  - **The clock does not tick on its own.** After three idle seconds,
    `$clusterTime` had not moved. A clock driven only by writes is not an
    approximation of mongod here; mongod does the same.
  - **A client can push the clock forward by up to a year** by gossiping a
    time. So the refusal above is a consistency check, not an authorization
    check: a client that wants a future timestamp accepted only has to gossip
    the clock there first.

  The row is therefore *protocol, not mechanism*. Causal consistency already
  holds on this engine, because a write is published before it is acknowledged
  and there is one node. What has to be built is a monotonic number that is
  emitted on every reply including errors, accepted back with a drift bound,
  and compared, with no waiting anywhere. It cannot land in parts: emitting
  `operationTime` is what makes a driver start sending `afterClusterTime`.

- **M4.5 retryable writes**: *reviewed, see
  `docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md`.* Measured over raw OP_MSG. The
  driver replaces `lsid` with its own implicit session and owns `txnNumber`,
  so the feature cannot be observed through it at all.

  The review settled four points, each of which changes what has to be built:
  - **They cannot land before the advertisement.** M4's review put them first
    in a sequence. Measured: a standalone refuses `txnNumber`, so the only
    client that could use them is one the handshake already told not to try.
    They are one change with the `hello` change, not two.
    *Partly retracted during the build:* the constraint holds in one direction
    only. Advertising `setName` makes every driver attach a transaction number
    to every write, so the advertisement cannot come before the feature. But
    the feature can come before the advertisement and be measured: the raw-wire
    corpus the review asked for in §5 is exactly a client the handshake has not
    spoken to. §5's answer removed the basis for §1's conclusion, and the
    review missed it.
  - **The key is `(lsid, txnNumber, stmtId)`, and the command's content is not
    part of it.** The same pair carrying a *different command* (a `delete`
    where the first was an `insert`) replays the insert's result. A retry is
    not recognised; it is assumed from the key. `findAndModify` is the one
    exception: it checks compatibility and answers Location40608.
  - **mongod stores a pointer into the oplog, not the results**, reaped by
    session age (30 minutes). That is why its table is bounded by live
    sessions, not by writes. The equivalent here is a catalog section, not a
    log-only record. This log is truncated at each checkpoint, so a log-only
    table would lose a session's record at a checkpoint boundary. That would be
    a correctness failure disguised as a performance parameter.
  - **A failed statement is not recorded**, and a `txnNumber` below the
    highest seen is TransactionTooOld (225) whether or not it was ever used.

  The gate is harder than the transaction row's. **31 of the 35 upstream
  files need `configureFailPoint`**, and none runs on `single`. A retryable
  write is about a lost acknowledgement, and producing one requires injecting
  the failure. The wire-level fact (the same key arriving twice) can be
  reproduced by hand, but not through `run.js`, which drives the real driver.
  So this row needs a raw-wire corpus, a fifth harness beside the four
  recorded ones. It is the largest unestimated item in M4.5.
### M6: admin command measurements

The row is closed: `dbStats`, `collStats`, the `$collStats` aggregation stage
and `listDatabases`' options. `serverStatus`, `ping`, `buildInfo` and
`dropDatabase` durability were already in place. The last of these came with
the fix that stopped dropped collections from reappearing.

**The row began with a bug outside its scope.** `collStats` takes a
collection name, so the first question was what a collection-targeting command
answers when the name is invalid. The answer was that `{insert: "",
documents: [...]}` **created a collection whose name was the empty string**.
`listCollections` then reported it, and no driver call could address it again.
mongod refuses such a name, and refuses it the same way across thirteen
commands, where this server sent a generic BadValue.

There are two rules, and only a side-by-side comparison showed the split:

- A name that is the command's *own value* goes through namespace parsing:
  InvalidNamespace, naming the type it got or the database it managed to parse.
- A *named field* (only `getMore.collection`) goes through the IDL first. An
  absent field is IDLFailedToParse, a non-string is **TypeMismatch** (not
  InvalidNamespace), and only the empty string reaches the namespace check,
  with yet another message.

**The same quotient is computed two ways, twice.** `dbStats` and `collStats` over
one collection disagree about `avgObjSize` (33.333333333333336 versus 33) and
about a scaled size (89 bytes at `scale: 1024` is 0.0869140625 versus 0). One
keeps the remainder, the other integer-divides. They also disagree about a bad
scale: `dbStats` refuses anything above 2^50, while `collStats` parses an int
and *saturates* at 2147483647. The unit test asserts both together, because
merging them into one number path would make one of them wrong.

**`nameOnly` changes what the filter can see**, not only what comes back:
`{nameOnly: true, filter: {empty: false}}` answers an empty list, because the
entry being matched has only a `name` at that point. `listDatabases` had been
accepting and ignoring `nameOnly`, `filter` and `authorizedDatabases`, and
answering from any database. `{filter: {name: "orders"}}` returned every
database. Like the reappearing drops, this looked correct and was hard to
detect.

**`db.c.stats()` is not the `collStats` command.** In `mongosh` 2.x it is
`[{$collStats: {storageStats: {}}}]`, so implementing only the command left
one of the first shell commands people use broken. The stage and the command
share one emitter for that reason. The gate is `tests/e2e/mongosh-smoke.js`,
run by the shell, not the driver. It passes 28/28 against mongod and 28/28
here.

Recorded in `tests/spec/admin/` (58 pass, 1 deliberate red). Its README
explains what a corpus over storage figures can and cannot assert.

**What still differs, and why:**

- **`fsTotalSize` and `fsUsedSize` are not sent.** They report the
  filesystem's free space. Zig 0.16 has no portable `statfs` (only the Linux
  syscall number, no darwin binding). A hand-declared struct with a wrong
  layout would report a plausible but wrong amount of free disk, and a client
  cannot detect that. One corpus case asserts the divergence, so fifteen cases
  do not have to carry it.
- **`wiredTiger` is not sent** inside `collStats` or `storageStats`. This
  server does not use that storage engine, so naming it would be false.
  `indexDetails` is sent empty, which states that accurately.
- **`latencyStats` and `queryExecStats` are refused** (A6). There is no
  per-collection latency histogram and no scan counters, and zeros would
  claim that nothing has ever read the collection.
- **A `decimal128` scale is refused** with this server's own message. mongod's
  message lists `decimal` among the accepted types, and sending that while
  refusing one would contradict itself. decimal128 is stored but never decoded
  here, as `$mod` already records.
- **A bare `$collStats` over a namespace that does not exist, followed by other
  stages**, is refused instead of being answered without those stages: the
  walk reads documents through a collection that does not exist. This is a
  rare case, and refusing is better than silently dropping a stage.
- **Unknown top-level fields are tolerated** where mongod answers
  IDLUnknownField (40415). This is this server's standing policy. It is
  documented in the `distinct` test, and the upstream CRUD corpus depends on it
  (`comment` and `rawData` arrive that way). Being strict on three commands and
  lenient on twenty would be worse than either. Ignoring a known option is a
  different problem, and that is what this row fixed.
- **`{aggregate: 1}` with a stage this server does not implement** answers
  "Unrecognized pipeline stage name" where mongod would run it. `$documents` is
  the real case. The database-level refusal names the stage that needed a
  collection only when the stage is one this server implements, so it does not
  blame a missing collection when that was not the problem.

### M9: the framing landed first, and then the codec

OP_COMPRESSED's wire format landed in one commit ahead of any codec. It
included:

- the wrap/unwrap round trip;
- restoring the *original* opcode, so the rest of the server never sees that
  a message arrived compressed;
- treating the uncompressed size as a **claim**, not a fact (a header naming
  more than `max_message_size` is refused before anything is allocated);
- refusing a compressor the handshake never offered.

At that point the row was groundwork, and this section said so: `noop` (id 0)
round-tripped, but no driver offers `noop`, so nothing real could reach it.

**The choice of codec was forced, and it closed the row.** Of MongoDB's
three codecs, `snappy` is not in Zig's standard library at all, and
`std.compress.zstd` only *decompresses*. Accepting either would promise a reply
this server cannot produce, so both are refused **symmetrically**: not offered
in the handshake, and an error if a client sends one anyway. That leaves
`zlib`, which `std.compress.flate` handles in both directions and every driver
supports.

The codec took two commits. **Both halves failed on the same kind of assert,
and only in one build mode.** `Compress.init` asserts that its output writer
has a buffer, and the `Allocating` writer it was given starts with none. Fixing
that exposed the same bug in `Decompress.init`, whose window buffer was 4096
where the algorithm requires `max_window_len`. Both aborted in ReleaseSafe and
passed in ReleaseFast. This was the third time in this project that only
ReleaseSafe caught a bug, and it is why both modes are gates. The output buffer
is sized to zlib's documented worst case (input + 0.1% + 12, plus header and
footer), because deflate can exceed its input on incompressible data.

**Negotiated in `hello`/`isMaster` and applied by the transport**, so no
command handler knows compression exists. That separation is the main value of
the row. `offered zlib+snappy -> ["zlib"]`, `offered snappy+zstd -> []`, and in
the second case the connection uses plain OP_MSG. The gate is the official
driver with `compressors=zlib`: it inserts, counts, reads by `_id` and
round-trips a 2 KB field over OP_COMPRESSED in both directions. This section
required a real driver to use the protocol before the row could be called done.

### M8 collation was accepted and thrown away

This section used to say that collation was still refused on every command
that takes one, and that this was correct and not a regression. Both claims were
wrong. Measurement showed that `{locale: "en_US", strength: 2}` answered `ok`
and compared bytes. A client asking for case-insensitive matching got a
case-sensitive answer with no indication. The bug survived eight milestones
because this section described the intent instead of the behaviour. The M8 row
in §3 had the same problem, and both were rewritten together.

The refusal is now in the **dispatch**, which sees every command, including
the per-statement collations in `update`, `delete` and `createIndexes` that a
top-level check missed. `{locale: "simple"}` is accepted because it *is* the
byte comparison this server already does, and no other field may accompany
it: a `strength` or a `caseLevel` beside `simple` is also refused, because
those fields would change the answer. The pinned scorecard went 244 -> 243.
The one lost case counts an exact match where the collation could not have
changed the result.

Everything beyond `simple` (`strength`, case folding, locale tailoring) needs
the comparator, the sort and the index key encoder to agree. It is
**declined, not deferred**: it would be a full row, not a parameter, and
nothing in the plan schedules it.

### M7's gate could not grade a server

The row's gate was written as "auth spec suite (subset) green". Once fetched,
the suite turned out to be two files: `mongodb-oidc-no-retry.json`, which
needs an OIDC provider, and `connection-string.json`, which tests how a
*driver* parses a URI. Neither tests whether this server authenticates anyone.

This is the third time an upstream suite could not test the row it was
assigned to (after M3's three features and retryable writes' 31-of-35
failpoint files). The answer is the same: a local gate that drives the real
driver. `tests/e2e/auth.js` has 23 checks. It asserts the properties that would
otherwise fail silently:

- the *only* commands that answer without credentials are `ping`, `hello` and
  `isMaster`;
- a wrong password and an unknown user are indistinguishable;
- `usersInfo` never carries a credential;
- `logout` de-authenticates;
- a user survives a restart. Without this, `--auth` would lock everyone out
  of a database they can no longer open.

### `$lookup` and `$facet`, and the lock set the first one needed

Both landed. `$facet` was self-contained. `$lookup` was not, and the hard part
was not the join.

**A lookup reads a second collection while dispatch holds the source's lock.**
`Collection.lock`'s rule is one lock at a time, relaxed by M4.5 only for a
*sorted* set. Taking the foreign lock ad hoc allows the `a -> b` / `b -> a`
deadlock cycle. Reading the foreign collection unlocked is not an option
either: a concurrent writer moves B+tree pages under copy-on-write, so that is
a race, not merely a stale answer. So `aggregate` gained
`Command.own_coll_locks`. Dispatch still resolves and validates the namespace
but no longer takes its lock. The handler builds an `Engine.LockSet` from
**the pipeline** (the source plus every `$lookup`'s `from`) and acquires it in
order before reading any document. A pipeline naming more collections than the
set holds is refused, not partly locked.

Measured semantics that the documentation does not state clearly:

- an array `localField` joins **by element**;
- a **missing** `localField` is null and joins to a foreign `null`;
- `as` overwrites and may be dotted;
- a `from` naming a collection that does not exist joins to an empty array
  instead of failing.

Refused and recorded: `$lookup` with a `pipeline` or `let`, which needs a
sub-pipeline per input document. Ignoring those fields would join on everything
and return a longer array than requested. `$facet` refuses `$facet`, `$out` and
`$merge` inside itself with mongod's own Location40600.

*The `$lookup` sub-pipeline shape was measured on 2026-08-15, so it is on
record even though the feature is not built.* Correlated: `{$lookup: {from,
let: {kk: "$k"}, pipeline: [{$match: {$expr: {$eq: ["$k", "$$kk"]}}}], as}}`
runs the pipeline once per input document with `$$kk` bound to that document's
value. Uncorrelated: the same without `let` names no outer field, and every
input document gets the *same* array. The blocker is not the loop. It is
`$expr`, which this server refuses and which the correlated form is written
in, so this row depends on the `$expr` row.

- **M5 change streams:** *reviewed, see
  `docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md`.* The review dropped this row's
  original assumption: **the feed cannot be based on the log seq**, and the
  reason is not performance. An insert, an update and a replace are all
  `upsert` in the log, carrying the resulting document and nothing else. The
  log does not record which of the three happened, or what an update
  *changed*. A feed rebuilt from the log would emit every update as a replace
  with no `updateDescription`: plausible, wrong and hard to detect. Events are
  published by the write path instead, so the TTL sweeper, `$out` and a
  transaction's commit publish events with no extra work.

  The cost: the feed is held in memory, so a restart empties it. mongod's
  window is its oplog, and it answers ChangeStreamHistoryLost (286) for a token
  outside it. This server answers the same code for the same reason, with a
  smaller window.

  Measured facts that shaped the design, none of them in the documentation:
  - a change stream is an **ordinary `aggregate` and an ordinary `getMore`**,
    with no `tailable` flag and no new command; tailability means the cursor
    id survives an empty batch;
  - `postBatchResumeToken` is in every cursor reply, including empty ones;
  - `invalidate` closes the stream and carries no `ns` at all;
  - projecting out `_id` is ChangeStreamFatalError (280) at getMore time, not
    at parse time, because an event without a resume token cannot be resumed
    past.

  **All of that landed**: `$changeStream` and the cursor source behind it, a
  `getMore` that waits without holding a lock, `postBatchResumeToken`
  advancing past events a `$match` filtered out, and drop → invalidate through
  the ring, so a waiting reader is woken by the same mechanism that delivers
  events to it.

  Two of the four items this entry listed as remaining have since closed,
  neither as its own row:
  - **`fullDocument: "updateLookup"`** was refused for lack of a snapshot. The
    snapshot arrived with MVCC. The obvious implementation, returning the
    document *as of the event*, turned out to be wrong: mongod returns the
    **current** document and documents that, because the version at the time
    of the change is what 6.0's pre- and post-images are for. So the lookup
    reads the current document and does not consult the version index.
  - **`renameCollection`** now exists, and with it the change-streams gate
    went **20 pass / 0 fail -> 22 / 0**: the two `rename` cases were the last
    reachable ones. A rename publishes `rename` carrying `to` (the only way a
    watcher of the old namespace learns where the documents went), then
    `invalidate`, which closes every stream on the old name.

  ~~What is still left: **`updateDescription` reports top-level paths** where
  mongod reports the dotted path inside a subdocument. The answer is coarser
  but never wrong.~~ **Closed.** `build_update_description` descends while both
  sides are documents, so `$set: {"a.b": 5}` reports `{"a.b": 5}` instead of
  the whole `a`. The reported value was never wrong, which is why the problem
  went unnoticed: a client re-reading the field saw the same value, but a
  client *diffing* `updatedFields` was told every sibling of the changed field
  had changed too. Removals are dotted the same way. An array is still
  reported whole, because this engine does not track changes element by
  element. A subdocument replaced by a scalar reports the field without
  descending. Mutation-checked. The change-streams gate stays 22/0: the
  upstream suite's dotted-path cases are gated above 4.4, so it could not have
  caught this either way.

  ~~Still left: **the ring's capacity is a constant**, `feed.zig`'s
  `capacity = 1024`, which is a policy nobody has data for and should become a
  flag.~~ **Closed.** The lack of data is the reason for the flag: the right
  window depends on the deployment (how fast its writers are and how far its
  watchers may fall behind), and only the deployment can measure that.
  `--change-stream-events` and `--change-stream-bytes` override the defaults.
  There are two bounds because they guard against different mistakes. Zero
  means the default, not "no history", because a flag that disables change
  streams while looking like a small number is easy to misuse.
  `Engine.reconfigure_feed` refuses with an assertion after the first event:
  `head` is an index modulo the capacity, so resizing a non-empty ring would
  not lose history but *misread* it, handing a reader another event's bytes.
  The setting is per feed, not global, because the C API and the browser
  front-end each open their own engine.
- **C API**: exact surface (open/close, command exec, cursor iteration,
  error reporting), after the compat milestones, on the D1 seam.

- **Phase two's designs, none of them written yet.** D8 requires a deferred
  design to be reviewed with the human before it is relied on. These are the
  questions each row must answer before it has code. They are listed now to
  give that review an agenda, not to settle it in advance.

  - **P0, the advertisement.** *Answered by amendment A9.* `hello` says what it
    already said. The qualification did not need a field, because the gap is a
    list of namespaces and commands, not a property. Each of them now answers
    correctly or refuses.
  - **P1, TLS.** Zig 0.16's std has no TLS *server*. The options: link one
    (which dependency, and what that does to `build.zig.zon`'s single-file
    approach), or terminate TLS outside the process and document that. The
    second is a smaller change and a worse product. Its cost should be
    estimated, not assumed away.
  - **P2, authorization.** Where the check goes is settled by structure: the
    dispatch already resolves every namespace and sees every command, which is
    what `drop`'s lock bug showed. Open questions: whether roles are stored in
    the user's log record (M7's shape, and a format change) or in a catalog
    section, and what `usersInfo` shows of them.
    **Design approved and implemented, 2026-10-13:**
    - Start with `read`, `readWrite`, `dbAdmin`, `userAdmin` on a named database
      and `root` on `admin`. Refuse custom roles and unsupported built-ins
      instead of storing a grant that does nothing. `userAdmin` includes the
      ability to grant roles on its database. Granting `root` requires an
      admin-scoped grant privilege. This is a security-sensitive permission,
      not a data role.
    - Normalize grants to `{role, db}` documents, serialize them as BSON inside
      the existing user record's `roles` binary field, and echo the normalized
      grants in `usersInfo` and `connectionStatus`. Both the table and the
      durable record already have an opaque role field, so no page or WAL
      framing change is needed. Verify retention across checkpoint,
      compaction, clean restart, and kill -9 before calling persistence
      complete.
    - With `--auth`, check privileges before any command side effect, including
      session/retry checkout. A new command has no grant by default. Check every
      namespace a pipeline reads or writes (`$lookup`, `$unionWith`, `$facet`,
      `$out`, `$merge`), rename source and target, and protected `system.*`
      namespaces. A command lock class is not a privilege classification.
    - Record an authenticated principal independently of the in-flight SCRAM
      conversation. Bind cursors and sessions/retry history/transaction state
      to that principal, not to a socket, so pooled connections of one user work
      and another user cannot reuse an id. Recheck permissions after role/user
      changes. Revocation must also cover a pending transaction at commit.
    - Empty roles mean no data or administrative privileges, including for
      existing pre-P2 users. Do not silently convert old users to root. Upgrades
      need a documented local maintenance step, with the listener isolated and
      authentication disabled, to assign an explicit admin grant. Creating the
      first user over loopback remains the existing bootstrap exception. Warn
      about or refuse a first user that would leave the operator without an
      admin.
    - `--auth` off keeps its current trusted-host semantics. Beta is the
      standalone deployment defined by the v0.1.0 bar, with TLS at a
      gateway, bounded operations, and tested backup/restore and deployment
      paths. P4 replication and the P3 aggregation tail stay outside that bar.
    - The gate is a role/command/database matrix recorded from mongod 8.3.7,
      plus cross-namespace, cursor/session isolation, revocation, durability and
      unauthorized-write-no-side-effect cases. Mutation-check the enforcement
      and isolation checks, then run the existing fast/safe/e2e/spec gates and
      the performance comparison. Unsupported reference features are disclosed,
      not counted as passes.
      The initial 522-case command/role/database matrix is recorded in
      `tests/spec/authorization/commands.json` from **mongod 8.3.9 standalone**.
      8.3.7 refuses to start on this host's kernel (SERVER-121912); 8.3.9 carries
      the corrected startup check. Existing 8.3.7 corpora are unchanged.
      P2 passes all 522 cases. Security adds 21 standalone and 31 replica-set
      observations: 27 matches and 4 intentional differences. In those four,
      mongod commits after all/partial revocation, while this engine rechecks
      every predicate, including empty reads, answers 13 and leaves the
      document absent. Fixed, ephemeral predicates leave WAL/catalog framing
      unchanged. SCRAM escaping and missing-account rejection are verified.
      Unicode SASLprep is deferred; new/changed passwords outside printable
      ASCII are refused. Auth-catalog collection views, arbitrary usersInfo
      selectors and privilege expansion are explicit refusals.
  - **P3, `$expr`.** It is an expression evaluated *per document* inside a
    filter, and this server already has an expression evaluator (M2.5's). The
    question is whether the two paths share it or the filter gets its own. The
    answer decides whether the query planner can ever use an index for an
    `$expr` predicate (mongod can, for a narrow class).
  - **P4, replication.** The first question decides the rest: the log is a
    **WAL, not an oplog**. Its records are physical (`upsert` carries the
    resulting document; §6's change-stream review measured that an update and
    a replace cannot be told apart in it), while an oplog is logical and
    ordered by a term. Either the log gains a second, logical stream, or the
    feed becomes that stream and gains durability. Both are format changes,
    and one of them is most of the milestone.
  *Reviewed, see `docs/C_API_DESIGN_REVIEW.md`; written before any code and
  awaiting review with the human.* Two decisions were taken at the start:
  - The surface takes a **BSON command document**, not a wire frame.
    (`wasm.zig` takes a frame because its host was already building frames for
    the byte diff. A C caller has no such reason.)
  - A **handle is single-threaded**, and the reply is borrowed until the next
    call on it.

  The review found three things by reading the code:
  - `wire.Message` needs no frame to be built, so the bare-document surface
    costs one parse and no synthesised header.
  - The reply body is rendered one step *earlier* than `wire.finish` renders
    it. That is a third rendering path, and the gate has to target it.
  - **The TTL and cursor sweeps are `server.zig`'s fibers, not engine state.**
    A C API that ignored them would ship a database where TTL indexes never
    expire, so they become host-driven calls.

  `wasm.zig` had the same gap, and **it was closed in the same pass**:
  `mfdb_sweep_ttl` and `mfdb_sweep_cursors`, the tutorial worker calling them
  once per snippet, and a `tests/wasm/smoke.js` case that mutation-checks red.
  Neither export takes a `now_ms`, although the review's first draft had both
  taking one. A host-supplied clock is easier to test, but it is also the one
  thing on that surface that could make a front-end delete documents the server
  would have kept. The *cursor iteration* in the C API entry above is
  overruled: a cursor here is a `getMore`, and a typed iterator would be a
  second command layer to keep in step with the first.

  **Built, and the four questions the review left open are answered.**
  - Linkage is static with a hand-written header (`include/multiforadb.h`).
    The library is linked into its host, and ten functions do not need a
    generator.
  - `mfdb_version` reports the *library's* version, not the 4.4.0 this engine
    tells clients. These are two different questions, and one string answering
    both would let a host compare the wrong one. `buildInfo` still answers the
    other. The 4.4.0 stays as it is: it makes a driver skip features this engine
    lacks, and the C library does not change that.
  - The fourth was answered differently from either option offered:
    **`mfdb_open` does not get an options struct**. `mfdb_configure_cursors` is
    the narrower answer for the one pair of settings a host needs, and it
    commits to no struct layout in the ABI.

  `mfdb_configure_cursors` refuses with `CursorsOpen` instead of reaching
  `reconfigure_cursors` while a cursor is live. This is mutation-checked, and
  it matters: with the guard removed, the gate does not fail, it *crashes*,
  because the engine's always-on assert aborts the host process. A library
  must not abort its host over an argument.

  One problem the byte diff hit on its first run, recorded because it recurs:
  **the server defaults to `--repl-set multifora`**, so every reply carried
  `$clusterTime` and `operationTime`, and all 24 comparisons differed by exactly
  125 bytes. Running both sides standalone does not weaken the test:
  `add_cluster_time` returns early with no set name, so a reply then contains
  nothing volatile, and the comparison is against the exact bytes, not against
  a mask.

### P4: decisions left after closing it

Recorded at the close of P4 (2026-10-25). `docs/P4_CLUSTER_DESIGN_REVIEW.md`
§6–§7 has the reasoning.

- **Journal compaction with a snapshot base.** The journal is retained from
  index 1. That makes rollback (rebuild from the journal) and initial sync
  (Raft catch-up) one code path. The cost is that both scale with history, and
  `--repl-journal-max` bounds the set: at the bound, writes are refused and
  history is not dropped. The candidate design is the pinned-COW base of the
  recovery review §5, together with snapshot+tail initial sync and the
  incomplete-history markers that the mongod reference showed are required
  after one (217 for a retry whose reply the snapshot cannot reconstruct).
  Current state of the active follow-up in §3, in the worktree:
  - base-aware journal, archive, private Engine recovery, durable local
    publication, a protected-prefix builder and test-triggered member
    integration;
  - a received-image generation installer with atomic image/journal/voter
    selection and snapshot-aware startup;
  - authenticated peer sessions that drive asynchronous validation and member
    adoption, with bounded image/tail leases, safe orphan cleanup and a live
    interrupted-transfer/leader-change gate;
  - a 60-check live gate for member startup/rollback and repeated local
    compaction;
  - automatic retention/configuration, with a small sustained-write/lease-expiry
    gate and passing mutation/regression gates;
  - a native checkpoint worker. Its first corrected gate passes 32/32 after
    local commit-reply and post-retirement maintenance fixes.

  Whole-member native WAL/materialization accounting, scale/representation and
  benchmark measurements are still open. The full follow-up is not closed.
- **Dynamic membership.** `replSetReconfig` is refused (115). Arbiters, hidden
  and delayed members, `votes: 0` and priority ordering among electable members
  are refused in the config. Joint consensus needs its own design.
- **Peer transport encryption.** Peers prove a shared key with an HMAC challenge
  in both directions. The traffic itself is unencrypted, under the same
  gateway / private-network model P1 documents for clients.
- **One write gate.** The leader serializes every mutation for a verifiable
  total order. Concurrency is increased only after equivalent ordering and
  publication gates are measured (`tests/e2e/cluster-bench.js` is the harness).
- **Change-stream history across a restart.** A member's stream positions by
  the journal (`(entry, ordinal)`, the same on every member) and shows only
  committed entries, so a token resumes on the new primary after a failover.
  The window is still each member's in-memory ring. A token older than the ring,
  or any token after every member restarted, answers ChangeStreamHistoryLost
  (286). The retained journal holds what a durable window needs. Reading events
  back out of it is the design candidate.
- **What still applies through redo.** Since 2026-10-26 a member applies
  entries of document actions through the prepared path (`Gate.apply_durable`,
  design review §8). Everything is prepared before the redo record, a shortage
  defers the entry instead of rebuilding, and publication cannot fail part way.
  Three things stay outside it, by the human's choice:
  - entries with catalog or security actions (they redo under the exclusive
    catalog, and a failure rebuilds);
  - startup recovery (a private Engine);
  - the leader's own writes, which are captured as they run and are visible
    before the journal fsync, like a mongod `local` read.

  Preparing catalog actions (an index built privately and swapped in) and
  running a leader's command into an overlay each need their own design.
- **History that cannot be allocated.** A change event or a prior version the
  Engine cannot allocate is dropped so the write does not fail. A dropped
  version raises the version horizon (a snapshot below it is told it is too
  old). A dropped event is still silent to a stream reading past it.
- **The streaming `hello`.** `topologyVersion` stays absent, so drivers poll. A
  failover is noticed at the next poll or at the first state-change code.
- **A full disk on a copy-on-write file system (2026-11-05).** The pager no
  longer preallocates data-file blocks on btrfs, bcachefs or ZFS
  (`pager.copy_on_write_fs`). On those file systems, rewriting a page that was
  already written back needs a fresh block anyway, so `fallocate` never turned
  a full disk into an error instead of SIGBUS. What it did do was make every
  log fsync wait on extent conversion, measured at 7.2 of 11.4 s of a 1 GiB
  bulk load. The same check gates `Pager.punch_free`, which returns a dropped
  collection's blocks once neither image can reference them. ext4, xfs and
  tmpfs keep both behaviours unchanged. `tests/e2e/diskfull.js` runs on tmpfs.
- **The two-phase insert covers the plain case only (2026-11-05).** An insert of
  at least 1 MiB is checked and logged whole, its commit is started, and its
  documents are published while the fsync runs (`db.Engine.InsertBatch`). A
  unique secondary index, a transaction, a replica set member or a retry with
  recorded statements keeps the one-pass path. Covering a unique secondary
  index requires a staged key set per index.
