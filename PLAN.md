# PLAN — from MVP to a full-fledged embedded MongoDB-compatible database

Status (code, commit history and existing gate reports reviewed 2026-10-31):
**M0–M9, the C API and P0/P2/P4 are complete.** P3 is mostly done;
native P1 TLS is deferred to the documented gateway model. Claude's replication
implementation is committed: `cd311ec` adds Raft members and `7102b8e` integrates
prepared member application. Both carry Claude co-author trailers. The recorded
cluster gate passes **81/81**. P4 does not need to be restarted.

**The active major step is operationally bounded snapshot-based journal
compaction.** The uncommitted worktree implements snapshot bases, private
committed-prefix reconstruction, durable publication, authenticated snapshot-plus-tail
resync, automatic retention, native WAL maintenance and durable session epochs.
The private-reuse baseline's Fast/Safe each pass **613 tests / 1 skip**;
the extended Safe 128 MiB
lifecycle passes **89/89**. Private page reuse preserves the fixture's image
checksum/sequence while reducing its scratch-file length **120.9 -> 50.3 MB**.
These are verified implementation steps, not closure of the full objective.
Follower batch packing and upfront command-history-list reservation have now
passed their focused Fast/Safe and runtime mutation checks and are adopted into
the worktree. Combined Fast/Safe each pass **619 tests / 1 skip**, both server
builds succeed, and the local v2 4,097-ID/4,096-capacity gate passes. Current
live/crash/storage gates pass; upstream per-file scores match the preceding run.
The combined Safe 128 MiB lifecycle passes **89/89**; original controller
**49210** now owns the clean Fast 2 GiB comparison. Its result remains pending.

The preceding contact candidate completes a clean **2 GiB lifecycle, 89/89**,
but peaks at **30.78 GB allocated fixture files** with snapshot foreground write
latency reaching **17.85 s**. Private reuse's clean Fast 2 GiB comparison also
completes **89/89**, reducing peak allocation to **28.71 GB** and post-churn
scratch-file length **4.65 -> 2.30 GB**. Its maximum foreground latency reaches
**21.27 s**; storage progress does not establish acceptable operating costs.
The older 20 GiB run failed at the **24 GiB disk reserve**, reaching **355.7 GB**
allocated. No tens-of-GB lifecycle is accepted. Remaining acceptance includes
legacy/capture-fault history safety, native and temporary space bounds,
foreground costs, default automatic/concurrent-job measurements, the persistent
committed-COW versus portable-image comparison, scorecard and benchmark evidence.
See §3's active-step table and completion sequence for the current order.

**Stable v0.1.0 remains open** on its separate release track. After snapshot
acceptance, the recommended next major step is the installed-service lifecycle,
an accessible distribution channel chosen by the human, and a freshly gated,
signed stable candidate. The toolchain is **Zig 0.17.0**, pinned in `mise.toml`.
This document is the single source of truth for direction and milestone gates.

**v0.1.0-beta.1 was published on 2026-10-13** for controlled embedded/single-node
testing. Its SSH-signed tag points to `43cd4f7`; hosted CI 1935 passed. Four
archives, their manifest and hardware SSH signature were downloaded from Gitea,
verified, and the Linux archive installed in a temporary prefix. This is a
prerelease in the existing private repository and predates P4. Stable v0.1.0
remains open; **P4 closed on 2026-10-25**, with the prepared member-apply
integration committed on 2026-10-26. A fresh build and cluster gate on
2026-10-29 passed **81 checks / 0 failures** at `acc382b`.
Evidence: `tests/e2e/results/beta-release-20261013.txt` and
`tests/e2e/results/p4-progress-20261029.txt`.

Navigation: [documentation and design index](docs/README.md),
[compatibility suites](tests/spec/README.md), [e2e gates](tests/e2e/README.md).

The current engine is documented in [README.md](README.md); the completed
performance work (B+tree, ordered `_id` index, compressed log, byte
storage, decomposed locks) is written up in [ROADMAP.md](ROADMAP.md).
Both stay current; this file adds the *forward* plan.

---

## 1. Goal and constraints

Build on the existing MVP a **full-fledged embedded document database that
is maximally MongoDB-compatible**, holding **tens of GB with excellent
performance** on ordinary machines.

- **Embedded** means: a host application runs the engine in-process; real
  MongoDB drivers (`mongosh`, Node driver, PyMongo, …) connect over TCP (or
  a unix socket) to a server the host starts. The engine is a library
  (`src/lib.zig` already is one); `src/server.zig` is a thin front-end. A
  stable C API is a later layer — the architecture must keep that seam
  clean (D1).
- **Maximally compatible** is measured objectively: the official MongoDB
  JSON specification test suites are the semantic gate, layered on top of
  the existing hand-written e2e suites, which cover what the spec tests do
  not (crash durability, compaction, TTL, lifecycle) (D2).
- **Tens of GB** forces a disk-backed engine: the current all-in-RAM model
  costs ~1.5-2x data size in RSS (5 GB → 6-7 GB RAM), which is out of scope
  for the target. Storage must therefore move to disk while keeping the
  engine's behavior identical (D3, D4).
- **Excellent performance** is guarded by a benchmark-parity gate: no
  existing benchmark row may regress against the recorded phase8 baseline
  (D7).

### Out of scope for "full-fledged v1" (explicit, reconsidered only later)

- Sharding, Atlas Search, time-series collections. Replica sets were originally
  excluded here; phase two added and completed them for MultiforaDB members (P4).
- Text and geo indexes (2d / 2dsphere). Unique / sparse / TTL / compound /
  hashed / partial are the index surface.
- Full ICU collation — only the `simple` locale and a hand-rolled subset.
- OP_COMPRESSED was originally deferred to the last milestone; M9 completed
  zlib compression. Snappy and zstd remain refused.
- Multi-process access to one data directory (like MongoDB, single-process
  only; the server takes an exclusive lock on `<db>.lock` and refuses to start
  when another process holds it. The C API does not take it).
- GridFS needs no engine work: it is client-side and works over the wire
  protocol once cursors/aggregation are in place.

---

## 2. Decision record

### D1 — Embedding model: in-process server now, architected as a library + C API later

The engine stays a library; the server is a thin front-end (177 lines
today). A host app starts the engine and runs the accept loop on its own
thread (or a unix socket). Compatibility is exercised through real drivers.
A stable C API is deliberately a *later* layer, not a current requirement —
a bespoke API can never be "MongoDB-compatible" anyway; only the wire
protocol can. The engine's public surface must stay clean enough that the
C API can be bolted on without a redesign.

### D2 — Compatibility yardstick: official spec tests + own e2e (hybrid)

- **Gate for command semantics**: the official MongoDB JSON spec tests
  (github.com/mongodb/specifications) — crud, aggregate, sessions,
  transactions, change streams, gridfs, collation (subset). This turns
  "maximally compatible" into a concrete list of test files.
- **Runner**: Node-based (the official `mongodb` driver is already a dev
  dependency). Pin both a specific commit of `mongodb/specifications` and a
  specific driver version (lockfile).
- **Scorecard**: a committed file — **`tests/spec/scorecard.txt`**, with the
  runner and its pin in `tests/spec/` (see `tests/spec/README.md`) — holding
  per-file pass/fail/skip counts and every non-passing case with its reason,
  updated every milestone. Objective progress, mirroring how benchmark
  results are already recorded.
  Two properties it must keep, or the number flatters the engine: nothing
  unimplemented is ever counted as a pass (it is a SKIP with a reason), and
  the one assertion class the runner does not yet check — `expectEvents`,
  i.e. command monitoring — is disclosed at the top of the file, so `pass`
  reads as an upper bound until M1 wires events up.
- **Own e2e stays**: crash pair, kill -9, compaction, TTL, concurrent
  clients, lifecycle (e2e.js … e2e6.js). The spec tests do not cover these.

### D3 — Target scale: tens of GB → disk-backed engine required

All-in-RAM is ruled out at the target scale. The spec tests do not require
bounded memory — **MongoDB itself is not memory-bounded** (WiredTiger
caches ~50% of RAM) — but the *embedded* product requirement does. This
decision drives D4 and the milestone order (D5).

### D4 — Storage architecture: mmap data file + existing log as WAL

*Amended 2026-08-03 (see "Amendment A1" below): the checkpoint requires
copy-on-write. The rest of this decision stands as written.*

The data file holds the engine's structures as mmap'd regions; the
existing append-only log remains the **source of truth** (WAL) with a
**lagging checkpoint**:

- Documents live in a slab; B+tree nodes live in a flat u32-addressed
  arena with an overflow slab for long keys. u32 addresses are *file
  offsets*: **on-disk format == in-memory format**, no serialization on
  page-in. (The ROADMAP chose the flat node array and the slab precisely so
  this checkpoint story works.)
- Caching and eviction are the OS page cache's job (LMDB-style). RSS =
  working set, not data size.
- The log keeps its exact record framing, torn-tail handling, group commit
  and fsync-before-ack. The checkpoint may lag: on open, map the data file
  and replay log records with seq > watermark. `Engine.apply_record` is
  already idempotent.
- **No page below the last watermark's allocation mark is ever stored
  into.** A mutation that would dirty such a page copies it to a freshly
  allocated page first, and the watermark write is the atomic switch to the
  new set of pages (Amendment A1). This is the premise the crash-recovery
  invariant below actually rests on.
- **The in-memory docs hashmap is dropped.** At tens of GB it costs ~64-100
  bytes/doc (10+ GB of RAM at 100M docs). The ordered `_id_` B+tree becomes
  the primary lookup; scans become index-ordered. Trap: the B+tree leaf has
  nowhere to put a document's slab offset — see Amendment A3, which
  supersedes the "entries must own their key bytes" framing.
- Crash-recovery invariant, to hold absolutely:
  **the checkpoint (data file) never describes a state ahead of the
  durable log tail** (D6).

### D5 — Sequencing: narrow mmap foundation first, compatibility after

Milestone 0 is the riskiest technical piece (it touches every data
structure) and everything later — cursor internals (offsets vs pointers),
transactions (undo/COW), change streams (oplog tagging) — is built on top
of it. Building compatibility on the in-memory engine first would mean
writing those features twice. Therefore: **M0 = narrow mmap+WAL
foundation**, scoped tightly (below), with the spec-test runner built in
parallel (it is independent); all compatibility features land on the final
substrate.

### D6 — Foundation internals (agreed details for M0)

1. **One data file + the existing log.** Regions inside the data file:
   header/metadata, B+tree node arena (+ overflow), doc slab (8 MiB
   segments, as today). One file keeps backup/UX simple; growth is
   ftruncate + remap (see 4).
2. **Page allocation: a free list is a prerequisite** (amended — see
   Amendment A2; this item previously said "start with abandon semantics,
   a freelist is defense-in-depth"). Copy-on-write abandons every node page
   it touches in an epoch, *every* epoch, so a write-heavy workload grows
   the file by `epochs × touched_set` without bound. The free list releases
   pages with a **two-generation delay**, which also keeps generation N-1's
   image intact and usable as a recovery fallback.
   The **churn gate stays**, retargeted at *document* garbage in the slab:
   after a 10-20 GB load with an index and ~50% churn (delete+reinsert),
   the data file must be ≤ ~1.3x the live data. Dead document bytes are
   reclaimed only by a full rebuild (D6.6/§5), never by a checkpoint,
   because index leaves hold physical slab offsets.
3. **Watermark: double-buffered header slot** (two 4 KiB slots,
   generation + checksum; pick the newer valid one) so a torn header write
   can never advance the watermark past the durable log tail. Checkpoint
   protocol, given the COW premise of D4 (*no page below the last
   watermark's allocation mark has been stored into*): snapshot collections
   (existing compaction machinery) → msync + fsync data regions → write the
   catalog into freshly allocated pages, fsync → write watermark → fsync →
   truncate log → advance the stable mark and rotate the free lists. The
   watermark equals the group-commit sealed seq; it **never** moves past
   the durable log tail. The single load-bearing ordering edge is that the
   watermark write happens strictly *after* the data-page msync/fsync: the
   watermark is a promise that every page it describes is on disk.
4. **File growth = ftruncate + remap.** u32 offsets are file offsets, not
   pointers: even if remap moves the base, structures are unaffected.
   Reserve address space for tens of GB (64-bit, MAP_NORESERVE).
5. **Single-process only** (the server holds `<db>.lock` exclusively; added 2026-11-06).
6. **Backup story** (a feature milestone, but the layout must not block
   it): a `backup` command (checkpoint → consistent snapshot → copy),
   like `sqlite3_backup`. Raw file copies are *not* consistent while the
   checkpoint lags.

### D7 — Milestone 0 acceptance gate

1. Unit tests green in ReleaseFast **and** ReleaseSafe (existing
   discipline).
2. All existing e2e green unchanged: e2e.js, e2e2.js (concurrent +
   crash pair), e2e3.js, e2e4.js, e2e6.js — the mmap engine is a drop-in
   replacement; no semantic regression.
3. Large smoke: 20-30 GB load via big.js; RSS ≈ working set, not data
   size; reopen in seconds (replay from checkpoint must beat today's full
   replay); kill -9 mid-write + reopen safe.
4. Churn gate (D6.2).
5. **Benchmark parity**: no phase8 row regresses (compare-run.sh +
   concurrent.js) — the guardrail for "excellent performance".
6. The spec-test runner exists and runs the crud + aggregate suites
   (red is fine at M0; it is the harness), scorecard file committed.

### D8 — Deferral policy

Deep design of cursors, the aggregation expression engine, transaction
snapshot isolation, and change-stream resume tokens is **deferred to their
own milestones**, when the substrate (mmap engine) is real — designs on
paper now would be for the wrong data model. Each such milestone gets its
own design review before implementation.

### D9 — Working mode

This plan is the shared context. Milestones proceed one at a time; each
starts by re-reading this document; the scorecard and benchmark results are
committed per milestone so progress is verifiable by any agent in any
session.

---

## 2.1 Amendments

Decisions D1-D9 were agreed before the M0 implementation review. That review
found three of them wrong or incomplete. The originals are left in place
above with pointers here, so a future session can see what changed and why
rather than reading a rewritten history.

### Amendment A1 — the checkpoint requires copy-on-write (amends D4, D6.3)

D4 as written is unsound. The doc slab and the overflow slab are
append-only, so replaying the log over them repairs whatever the checkpoint
missed. **B+tree node pages are mutated in place.** After a crash the file
holds an arbitrary mix of written-back and not-written-back pages; a tree
with half its dirtied pages persisted is not a tree, and replaying `upsert`
records into it does not repair it. There is no fallback either, because
D6.3's protocol truncates the log — below the watermark the data file is the
*only* copy.

So the data file must be a *consistent* snapshot at the watermark, which
forces shadow paging: **copy-on-first-touch above a stable mark, with the
watermark write as the atomic root switch.** LMDB's scheme, minus MVCC, plus
this project's WAL.

Recovery is then `image_G + replay(seq > W_G)` at every crash point, and it
holds *only* because no page in `image_G` was ever stored into. Consequence
for the hot path: **zero msyncs between checkpoints** (dirty pages may sit
in the page cache indefinitely; the kernel may write any of them back at any
time, and both outcomes are fine), so the write path keeps exactly one
fsync — the WAL's, in `Engine.commit`. Exactly one msync per checkpoint,
ordered strictly before the watermark write.

A knock-on: **node ids cannot be page numbers.** `Node.parent`, `next`,
`prev` and `Slot.extra` are back-pointers *by id*, so COWing a page would
force its siblings and its whole subtree to COW as well. A small in-RAM
`id -> page` table per index, written wholesale at each checkpoint, keeps
every persisted id at its exact current width and meaning and gives COW a
single pointer to fix. It costs one dependent load per node access and
4 B/node (~5.6 MB at 100M docs) against the 64-100 B/doc hashmap being
deleted. Dropping the back-pointers for an LMDB-style cursor path stack is
the better long-term shape and hands M1 its cursor stack for free — it is
the right post-M0 A/B, not an M0 prerequisite.

Alternative considered and rejected: a dirty flag plus a full rebuild on
unclean shutdown (no COW, no free list, much less code). Rejected because
every `kill -9` would then cost a full log replay — minutes at 20-30 GB,
against D7.3's "reopen in seconds" — and the log could never be truncated,
since a full rebuild must always remain possible.

### Amendment A2 — the page free list is a prerequisite (amends D6.2)

Follows from A1; D6.2 is rewritten in place. The "abandon semantics are
fine, a freelist is defense-in-depth" analysis was about *document*
garbage, where it is correct. COW garbage is different in kind.

### Amendment A3 — the trap is the leaf payload, not key ownership (amends D4, §5 step 4)

"When the map goes away, entries must own their key bytes" describes work
that does not need doing: `Index.store_record` already copies both the key
and the payload into the node page or the overflow slab, and `Entry.key` is
already an owned dupe. The real problem is that a leaf record has **nowhere
to put a document's slab offset** — `Slot.extra` is the payload length for a
leaf and the child node id for an internal separator.

Resolution: a leaf record becomes `key ++ offset_le`, so `extra` is always
8 and every byte-accounting site (`fits`, `record_cost`, `slot_cost`,
`balanced_cut`, `repack_keep_prefix`) is unchanged. `Entry.id` is **deleted**
rather than re-owned: every entry one document contributes shares one
payload, so the offset belongs on the mutation call, which also makes it
impossible to confuse the old offset (unique-check self-exclusion, entry
removal) with the new one. Records get *smaller*, and `lookup_eq` /
`lookup_range` come to yield `u64` values that are immune to tree mutation
instead of byte slices that alias tree pages.

Do this for **secondary** indexes too, not just `_id_`: it deletes the
`_id`-to-offset hash lookup on every index-driven query outright instead of
replacing it with a B+tree descent, and it is free on the write path because
a replace already removes and reinserts every entry in every index. The
price is the invariant now recorded in §4: a checkpoint may never renumber
slab offsets.

### Amendment A4 — `_id` uniqueness becomes canonical

`_id` uniqueness is enforced today by the docs hashmap, keyed on
`bson.serialize_value`, under which int32 `1`, int64 `1` and double `1.0`
are three distinct documents. The `_id_` B+tree is keyed on
`bson.encode_key`, which *is* canonical, so those three collide — as they do
in real MongoDB. Making `_id_` a `unique` index is therefore a
**compatibility improvement**, and it is what the guard comment at the top
of `src/index.zig` anticipated when it fenced off the old map fast path.

Migration hazard, accepted deliberately: a database written by the current
code may legitimately hold two such documents. Agreed with the human rather
than assumed.

*Corrected while implementing:* the hazard does **not** bite when `_id_`
becomes unique, and the reason matters for sequencing. Replay does not
maintain `_id_` entries — `apply_record` evicts through the docs map, keyed on
`serialize_value`, and the tree is bulk-built afterwards by
`build_all_indexes`. That build calls `finish_bulk` with enforcement off,
which tolerates duplicate keys and already warns ("unique index '_id_' has
duplicate keys in existing data"), honouring the "database must always open"
rule. So such a database reopens with both documents intact and a loud
warning, and new colliding inserts are rejected from then on.

The document *loss* arrives only with the commit that drops the docs hashmap,
because eviction then goes through the canonical tree and the second document
takes the first one's place. That commit is where this needs handling — a
pre-flight scan for compare-equal `_id`s, refusing to drop the map silently
while any exist — not here.

### Amendment A5 — the doc-level free list, and what it did not fix (amends A2, closes D7.4)

D7.4 left M0 with a bound rather than a target: 1.65× delete-heavy, 2.47×
update-heavy against a hoped-for ~1.3×, and the stated conclusion that
doc-level free lists were an M1 item. They are built. The mechanism is
measured, it works, and **the steady-state ratio did not move**. Both halves
of that are the amendment.

**What was built.** A collection's slab carries a dense map of dead bytes per
`map_align` window — two bytes per window, so 2.7 MB for a 21 GB slab — and a
checkpoint hands back every window with nothing live left in it, splitting the
runs around what is kept. The window is the unit because it is the smallest
thing that can be given back at all: `mark_appendable` refuses an unaligned
start and `protect_stable` rounds outwards. Counting is the whole liveness
test, because `evict_doc` removes a document's index entries before marking its
bytes dead, so "no live bytes in this window" and "nothing references these
bytes" are the same statement. Reclamation lives inside `checkpoint` rather
than beside it so that the run split and the `free_pages` become durable under
one `publish`; there is no new record type, no new catalog version and no
replay path. `alloc_slab_run` is a second policy in the same allocator, because
`take_free`'s best fit — which exists to stop one-page copy-on-write requests
dismantling the extents — can never match a request for 2048 pages against
runs that come back a few windows at a time.

**What it does not fix, and why no threshold reaches it.** The data file never
shrinks, so `file / live` is a high-water mark, and the mark is set once by the
one thing reclamation cannot avoid: a rebuild needs a whole second copy of the
live data before the first can be freed. Live + garbage-at-trigger + copy is
the peak, and it is reached in the first round, before any free pool exists to
build the copy out of. Rebuilding earlier lowers the garbage term and nothing
else; rebuilding later raises it. So ~2× is the floor of a rebuild-based
design, and tuning is the wrong instrument. Measured occupancy tells the other
half of the story: 1.06–1.26× in use against a 2.46× file, with 934 MB
reclaimed over the run.

**The successor, named here so the next session does not re-derive it.**
Incremental compaction through a doc-id → offset indirection layer, which is
rejected option (b) of the M1 design, promoted. It is the only thing that
removes the second copy: a rebuild becomes a move of one document at a time
with the map updated behind it. The cost is the one that got it rejected — the
map has to be persistent and crash-safe, i.e. a second copy-on-write B+tree per
collection and a second random read on the point-lookup path — and it undoes
A3. That is a milestone, not a knob. Second and cheaper: return free space to
the filesystem, since 52% of the steady-state file is space the database owns
and is not using; it needs the file never to shrink below what the fallback
generation references, which is its own crash-safety design pass.

**One planned commit was declined on the measurement.** A same-length replace
could be written in place when the document's bytes are on an unpublished page,
and the plan made it conditional on the update line still being the worst. It
is the worst — but the measurement says why, and it is not write amplification:
the peak is set by the first rebuild's second copy, so generating less garbage
moves the number by nothing. It would buy a write-path change, on the path that
runs after the log record is durable, for no gate movement. Left undone with
the reason, rather than done because it was listed.

**Small documents behave exactly as forecast**, and the forecast being written
down in advance is what makes it a result. 200-byte documents reclaim nothing
at all — a 16 KiB system page holds ~70 of them and they never all die at once
— and the counters show a mechanism correctly doing nothing rather than one
misfiring. The payoff scales as `doc_size / map_align`, so 4 KiB pages read
four times better on the same code.

**One thing the gate found that the design had not.** A checkpoint is what
reclaims and a checkpoint is armed by log volume, but a delete logs only an
`_id`. Deleting half a 190 MB collection moved the log by a couple of megabytes
so no checkpoint ran, the garbage sailed past the rebuild threshold, and the
rebuild reset the window map it would have used — six rounds, six rebuilds,
1 MB reclaimed. `compact` now checkpoints before it copies, which is also the
right order on its own terms: the cheap half of the job first, and the
per-collection gate judges what reclamation left. Same six rounds, 256 MB.
Numbers and reproduction in `tests/e2e/results/m0-gates.txt` under `[M1.1]` and
`[M1.2]`.

### Amendment A6 — M2 splits in two, and its gate did not exist (amends the M2 row)

The M2 design review (`docs/M2_DESIGN_REVIEW.md`) found that the milestone's
gate names a corpus that is not there. `mongodb/specifications` has no
aggregation suite: the thirteen `aggregate-*.json` files this project runs live
inside `crud` and test the aggregate *command* — cursor and `batchSize`,
`readConcern` routing, the write semantics of `$out`/`$merge`, `collation`,
`let`. They touch stages barely and expressions not at all; `$lookup`,
`$unwind`, `$facet`, `$addFields` and `$replaceRoot` appear nowhere in the
pinned corpus. A literal "green" is unreachable besides: all 19 skips are
version- or topology-gated and none can pass on a standalone, so the gate is
stated as *0 fail* rather than *all pass*.

So one milestone name was covering two milestones, and they are split.

**M2 is the command surface**, gated on the corpus that already exists: `$out`,
`$merge`, `db.aggregate()`, collation, `let`. That is 8 of the 13 current
failures in the write stages alone. It is small and fully measurable today.

**M2.5 is the engine**, gated on a corpus this project has to write, in the
unified format the runner already reads, with every expectation measured
against mongod 8.3.7 rather than recalled — the discipline that corrected three
assumptions in M1's session work. The tiers, in dependency order: the
expression evaluator, then a per-stage document iterator (the stream is a
materialized window today, which cannot express 1→N), then the accumulators.
`$unwind` is in the first cut because it falls out of the iterator for free.
`$lookup` is out: a stage that takes a second collection's lock while the
pipeline holds one is a lock-order question that should not ride along.
`$facet` is out: sub-pipeline execution should be allowed to settle after the
iterator exists.

**Sequencing: command surface first, engine second** — chosen deliberately, and
with the cost stated rather than glossed. The engine is what gives wrong
answers *now*: measured against a live server, `$avg`, `$max` and `$push` all
return `0`, a compound `_id` collapses every document into one group keyed by
the unevaluated expression, `$literal` is echoed back, and a `$match` after a
`$project` still sees the projected-away field. Six of eight probed pipelines
answer `ok: 1` with a wrong result; only `$addFields` fails honestly. Doing the
command surface first leaves those alive for a further milestone.

*Measured after Tier 0 landed, and it corrects this amendment:* pricing the 13
failures one by one shows **6 of them cannot turn green in M2 at all** — three
need `$listLocalSessions` (M4) *and* `$addFields` (M2.5), two need the
expression engine, one needs a collation. The gate reads "0 fail among the
seven reachable", not "0 fail". And the seven that remain, `$out` and `$merge`,
need a lock-model decision this amendment did not anticipate: they write to a
collection the pipeline is not reading, which the dispatch contract, the static
lock table and `Collection.lock`'s one-at-a-time invariant all stand against.
It is the same objection that kept `$lookup` out of M2.5's first cut, and the
review failed to apply it to the write stages. Both options are set out in
`docs/M2_DESIGN_REVIEW.md` §7; nothing past Tier 0 is implemented until one is
chosen.

**Which is why M2 carries the refusals.** Every construct the engine does not
implement stops answering `0` and starts answering an error, with the code
measured against mongod: unknown accumulators, non-path expressions where a
path is expected, `$project` anywhere but last. This is the same move
`expectEvents` made before the free list in M1 — it will push the scorecard
*down*, and that is the point. An unrecognised stage is a bug report; an `$avg`
that returns `0` is a corrupted report nobody files. Without this the sequencing
above would be trading a measurable milestone for a year of silent wrong
answers, and the trade is only acceptable because the lie is removed first.

---

### Amendment A7 — M4 splits in two, and its gate cannot run (amends the M4 row)

The M4 design review (`docs/M4_TRANSACTIONS_DESIGN_REVIEW.md`) measured three
servers side by side — standalone mongod 8.3.7, a single-node replica set, and
this server — and found the row is two milestones with different gates, the
second of which is unreachable until the first is done.

**A standalone mongod has no transactions.** Every transaction command answers
IllegalOperation (20), "Transaction numbers are only allowed on a replica set
member or mongos", and with retryable writes at their default the driver
refuses client-side before the command is ever sent. So parity with what we
advertise being, and transactions, are two different projects.

**The gate cannot run, twice over.** The suites are not in `fetch.sh` — the
third milestone in a row to discover its gate was never fetched — and fetching
them would not help: of the 54 transaction files upstream, **zero** declare
topology `single`, and `run.js:479` answers topology questions with a hardcoded
`single`. The one sessions file written for a standalone requires server 5.0
and we report 4.4, so it skips as well.

**M4 is an honest standalone**, gated on a recorded `tests/spec/concerns/`
corpus. `commitTransaction`/`abortTransaction` answer IllegalOperation instead
of CommandNotFound; `startSession` and `refreshSessions` are implemented (§6
below argued CommandNotFound was honest because no driver calls them — honest
about us, wrong about mongod, which answers `{id, timeoutMinutes: 30, ok: 1}`);
and `readConcern`/`writeConcern` stop being accepted and ignored. That last
pair is the M2 class of lie and the larger half of the work: a client asking
for `readConcern: snapshot` is currently told it got one, and a client asking
for `w: 2` is told two nodes acknowledged. There is one node. Expect the pinned
scorecard to move — 39 crud files mention `writeConcern` and 8 mention
`readConcern`, all of them passing today partly because we ignore it.

**M4.5 is the replica-set advertisement and transactions**, and its ordering is
forced rather than chosen. Advertising `setName` makes the driver attach
`txnNumber` to *every* write, because only the topology was holding retryable
writes back — and `reject_bad_session_fields` refuses `txnNumber`, correctly.
So the first consequence of the advertisement is that every write to this
server fails. Retryable writes (a persisted `(lsid, txnNumber) → result` map,
35 upstream files) must land first, then the cluster clock, then the
advertisement, then transactions, then the suites plus a `--topology` option
for the runner. 24 of the 44 transaction files (104 cases) need no failpoint
and are the reachable target; the other 20 and 6 of the 10 convenient-api files
need `configureFailPoint`, which this server does not have.

**And the isolation on offer is not mongod's.** The COW in this engine is for
the checkpoint, not for readers — `page_mut` rewrites the node's page id in
place, so there is one live version of the tree and readers are excluded by the
collection lock rather than by versioning. There is no MVCC to build snapshot
isolation on. What a single-node engine can offer instead is *stronger and
narrower*: serialise write transactions behind one mutex, buffer their writes,
apply at commit. Conflicts then cannot occur, so WriteConflict and the
`TransientTransactionError` retry loop are implemented and never needed. What
it does not give is a stable read snapshot against concurrent
non-transactional writers, which is measurably what mongod does give. Recorded
as a divergence to be measured against `isolation.json`, not papered over.

**Overturned, 2026-08-13, and the amendment is left standing to say so.** Two
paragraphs above are written in the present tense about a server that no longer
exists: `readConcern: snapshot` is accepted rather than told a lie, and there
*is* MVCC to build it on — `src/versions.zig` names the versions the slab was
already keeping, a transaction takes a snapshot when it opens, and
`isolation.json`'s "two transactions" case is green. A conflict is likewise not
"never needed": a write-write one is answered at the write with WriteConflict
and its retry label. `docs/M4_5_MVCC_DESIGN_REVIEW.md` is what replaced this
reasoning, and §6's M4.5 entry tracks where each row of it ended. What survives
unchanged is the *ordering* argument, which was the amendment's actual subject.

### Amendment A8 — the pager grows a second backing, for a browser (amends D4, adds to the C API row)

Not a milestone and not on the M5–M9 path. A demonstration surface: the engine
compiled to `wasm32-wasi` and driven from a browser tab, with a tutorial over it
(`web/`). Recorded here because D8 and D9 say a decision gets written down before
it is relied on, and because it changed `src/pager.zig`, which D4 pins.

*2026-11-05: the browser tutorial is removed* (`web/`, `zig build tutorial`,
`zig build wasm`). The `.buffer` backing and `src/wasm.zig` stay: they are the
single-node simulator's engine (`zig build sim`), and the WASI host moved to
`tests/wasm/`. The demonstration surface is now the cluster simulator's
`--viz` page (`tests/sim/README.md`). The paths below are as they were then.

**The engine needed one change, and its shape is the decision.** `src/pager.zig`
now has two backings. `.mmap` is unchanged and remains the only supported
deployment. `.buffer` stands one heap allocation in for the mapping and pwrites the
range that `msync` would have published — for wasm32, which has neither mmap nor an
MMU, because linear memory *is* the address space. Eight `std.posix`/`std.c` call
sites went behind five seam functions; `default_reserve_bytes` drops from 64 GiB to
256 MiB there, since under `.buffer` the reservation is a real allocation inside a
4 GiB linear memory rather than free address space.

**The substitution is exact rather than approximate, and that is why it was worth
doing this way.** Nothing in the pager depends on writeback of a range it never
flushed: `sync` flushes `[0, allocated_bytes)`, `publish` flushes the watermark slot
explicitly, and recovery is `image + replay(seq > watermark)` under either backing.
If anything `.buffer` is the stricter of the two — losing the process loses every
page no `publish` covered, which is exactly the power-loss case `publish`'s ordering
exists for and exactly the case a `kill -9` cannot produce.

**One place they were not interchangeable, found by measurement.** Under `.mmap` a
`MAP_SHARED` store is visible to anything that later reads the file with no `msync`
at all, so the data file's header was legible from the moment it was written. Under
`.buffer` it was not, and a database created and then killed before its first
checkpoint reopened as `error.InvalidDataFile` — a direct breach of ground rule 4,
the database must always open. `write_header` now flushes its one page. The guard
lives in `web/tools/shim-test.js` rather than in `pager.zig`, because the test in
`pager.zig` is mutation-checked *vacuous* on a native target: with the flush removed
the native suite stays green, since under `.mmap` the header is in the file either
way.

**Two 32-bit portability bugs also surfaced**, latent because nothing had ever built
this for a 32-bit target: `usize` is `u32` on wasm32, and `commands.zig` was adding a
`u64` skip to a `u64` limit and assigning to a `usize`, and slicing by a `u64`. Both
only type-checked because the two widths happened to be equal. Neither was a
behavioural bug on a 64-bit target and neither is now.

**The gate is byte-for-byte, not behavioural.** `web/tools/wire-diff.js` sends the
same command documents to the wasm engine and to `zig-out/bin/multiforadb` over a
socket and compares the reply *frames*, masking only `cursor.id` — the one field that
must differ, since `cursor.Store.init`'s random nonce is what stops a stale `getMore`
from reading a recycled slot — while asserting that it did differ. 24 commands,
including the error replies, are identical.

**Explicitly not a deployment.** The browser target is a demonstration surface and
carries no durability guarantee; `.buffer` must never be cited as one. And
`src/wasm.zig`'s export surface is a *preview* of the C API row at the end of §3,
deliberately shaped so that row can reuse it — a handle, bytes in, bytes out.

---

## 3. Milestones and gates

| # | Milestone | Scope | Gate |
|---|---|---|---|
| M0 | **mmap + WAL foundation** | data file format, page/extent allocator, mmap slab + B+tree arena, copy-on-write + page free list (A1/A2), watermark/replay, checkpoint (= compaction repurposed), leaf payload → slab offset (A3), drop docs hashmap, churn measurement | D7 (6 items) |
| M1 | **Cursors + wire polish** | getMore / killCursors / batchSize; server-side cursor state with idle timeout; sessions plumbing (lsid accepted) as drivers send it; hello advertisement updates; **`moreToCome` on requests** (see the bug below); command-monitoring assertions in the spec runner | crud spec suite green; e2e green |
| M2 | **The `aggregate` command surface** | `$out` and `$merge` (7 of the 13 failures), and refusing every pipeline construct the engine does not implement instead of answering `0` (amendment A6). The other 6 failures are blocked on M2.5, M4 and M8 — see `docs/M2_DESIGN_REVIEW.md` §7 | `aggregate-*.json`: 0 fail among the 7 reachable cases |
| M2.5 | **The aggregation engine** | expression evaluator, per-stage document iterator, the accumulators, `$unwind`; `$lookup`/`$facet` explicitly out of the first cut (amendment A6) | a purpose-built stage corpus, every expectation measured against mongod |
| M3 | **Update operators + index types** | `distinct` (**done**); positional paths refused rather than destructive (**done**); `$`/`$[]`/`$[<ident>]` + `arrayFilters`, logical operators inside a filter included (**done**); $setOnInsert, $addToSet, $mul, $min/$max, $pop, $pullAll, $currentDate + `$push`'s modifiers, `$sort`'s full grammar included (**done**); pipeline-style updates (**done**); partial indexes (**done**); hashed indexes (**done**); the implication test that lets a partial index serve a read (**done**); the update path's creation rules (**done**); key-pattern directions (**done**) — **the row is closed** | `tests/spec/positional/` 0 fail (69), `tests/spec/operators/` 0 fail (275, re-measured 2026-08-14 — the corpus grew past the 167 this row first recorded) and `tests/spec/indexes/` 0 fail (78), all recorded from mongod — **green**; the named gate could not see any of the three, see below; remaining crud coverage; e2e3/e2e4 green |
| M4 | **An honest standalone** | `commitTransaction`/`abortTransaction` refused as mongod refuses them (**done**), `startSession`/`refreshSessions` implemented (**done**), `readConcern` and `writeConcern` validated instead of accepted and ignored (**done**) — amendment A7, **the row is closed** | `tests/spec/concerns/` **57/57**: re-recorded against a replica set once M4.5's advertisement landed, and carried four deliberate reds — `readConcern: snapshot` — until M4.5's MVCC row gave them something to snapshot. The pinned scorecard did not move either time, and §6 says why that was a surprise |
| M4.5 | **Replica-set advertisement + transactions** | retryable writes first (the advertisement turns them on), then the cluster clock, the `hello` change, transactions, and the suites (amendment A7); the retryable-write half is reviewed in `docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md` and lands *with* the advertisement, not before it | a **raw-wire corpus** for retryable writes — 31 of the 35 upstream files need a failpoint and none runs on `single`, and the driver owns `txnNumber` so `run.js` cannot express a retry — then the 104 failpoint-free cases in `source/transactions/` |
| M5 | **Change streams** | the harness first, because the suite could see nothing (**done**); the design review that retired this row's own parenthesis (**done**); the feed, published by the write path (**done**); `$changeStream`, the cursor that survives an empty batch, the waiting `getMore`, `postBatchResumeToken`, drop→invalidate, `$match`/`$project` over events and `updateDescription` (**done**) — **the row is closed** | change-streams suite **22 pass, 0 fail**, from 0 pass / 21 fail; it stood at 20/0 until `renameCollection` landed and closed the last two reachable cases. Runner validated at 44/0 against mongod 8.3.7 first, 47/0 once it learned the `rename` operation |
| M6 | **Admin/ops commands** | dbStats (**done**), collStats (**done**) and the `$collStats` stage beside it, which is what `db.c.stats()` actually sends (**done**); listDatabases' `nameOnly`/`filter`/`authorizedDatabases`, which were accepted and ignored (**done**); serverStatus, ping, buildInfo and dropDatabase durability were already in place — **the row is closed** | `tests/e2e/mongosh-smoke.js` **28/28, and 28/28 against mongod**; `tests/spec/admin/` 58 pass with one deliberate red (the filesystem fields, see §6); e2e green |
| M7 | **Auth** | SCRAM-SHA-256 (**done**), `createUser`/`dropUser`/`usersInfo` durable through their own log record (**done**), `--auth` and the dispatch check (**done**); roles are **refused** rather than stored unenforced, and SHA-1 is derived but not offered — **the row is closed** | `tests/e2e/auth.js` **23/23**, and it is local because the upstream suite cannot grade a server: `source/auth/tests/` is an OIDC file needing a provider and a connection-string file testing how a *driver* parses a URI |
| M8 | **Collation** | this row's own claim was the bug: it read "refused", and the measurement said collation was **accepted on every command and thrown away** — `{locale: "en_US", strength: 2}` answered `ok` and compared bytes. Now refused in the dispatch, which sees every command, including the per-statement collations in `update`/`delete`/`createIndexes` that a top-level check missed. `{locale: "simple"}` is accepted because it *is* byte comparison, and nothing may ride along with it. A real ICU subset is **not** in this row and is not planned: the comparator, the sort and the index key encoder would each have to carry it | the scorecard's collation rows now record a refusal with a reason instead of a wrong count; 244 → 243 pass, and the one lost case counts an exact match where the collation could not change the answer |
| M9 | **OP_COMPRESSED** | zlib, negotiated in `hello`/`isMaster` and applied by the transport rather than the dispatch, so no handler knows compression exists (**done**); snappy and zstd are **refused symmetrically** — not offered in the handshake, and an error rather than a guess if a client sends one anyway — **the row is closed** | the official driver on `compressors=zlib` inserts, counts, reads by `_id` and round-trips a 2 KB field over OP_COMPRESSED both ways; `offered zlib+snappy -> ["zlib"]`, `offered snappy+zstd -> []` |
| — | **C API** (after M9 or when demanded) | stable C surface over the engine, the seam preserved since D1: ten functions, a BSON command document in and a BSON reply document out (**done**); the handle single-threaded and the reply borrowed (**done**); the TTL and cursor sweeps handed to the host, because they are `server.zig`'s fibers and not engine state (**done**); `renameCollection`-style typed helpers and a cursor iterator **refused** — a cursor here is a `getMore`, and a second command layer would drift from the first. Reviewed in `docs/C_API_DESIGN_REVIEW.md` before any code — **the row is closed** | the row said "C smoke tests" and that is the smaller half: `tests/capi/smoke.c` is **38 checks** on what a diff cannot see (handles, the borrowed reply, the two error channels, TTL, cursor reaping), and `tests/capi/diff.c` sends **24 commands** through the library and through a real `zig-out/bin/multiforadb` over TCP and compares the reply *bodies* byte for byte, masking only `cursor.id` while asserting it differed. Both mutation-checked |

### Amendment A9 — the advertisement stands, and is made true rather than qualified (answers P0)

P0 asked whether `--repl-set` should keep being advertised by default. The
question was framed around a claim this plan made and did not check: that a
client is told "your write will survive a failover" by a server that cannot have
one. **Measured against mongod 8.3.7, that framing is wrong.** A single-node
replica set — which is exactly what the reference container in this repository
runs, and the standard way to get transactions and change streams on one machine
— cannot fail over either. `setName` does not promise redundancy. What it
promises, in driver-visible terms, is five things:

| what the advertisement implies | here |
|---|---|
| sessions carrying a `txnNumber`, and retryable writes deduplicated by it | implemented, and durable since the statement key landed on the log record |
| transactions | implemented (M4.5) |
| change streams | implemented (M5), over an in-memory feed |
| causal consistency: a cluster clock and `afterClusterTime` | implemented (M4.5) |
| the introspection surface: `replSetGetStatus`, `replSetGetConfig`, `local.oplog.rs`, `local.system.replset` | **was missing entirely** |

**Why not option B — drop the claim.** It would remove features that *work*.
Measured against a standalone mongod started for this purpose: a `txnNumber` is
refused with **20** ("Transaction numbers are only allowed on a replica set
member or mongos"), `$changeStream` with **40573**, and `afterClusterTime` with
**20**. Four of the five rows above would go dark to buy nothing: the claim is
not false about any of them.

**Why not option A — build the set.** That is P4, larger than M0 through M9
together. P0's job is to say whether it is wanted, not to do it. It is wanted,
it is not next, and the advertisement does not depend on it.

**Why option C, and how its objection is answered.** This plan's objection to
"keep the claim and qualify it" was: *there is no field for "I am a set of one
that cannot fail over", so the qualification can only live in documentation a
driver never reads.* The measurement answers it. **The gap is not a property, it
is a list of namespaces and commands** — and each one either answers truthfully
or refuses. The qualification lives in behaviour, where a client meets it,
instead of in prose nothing parses.

**What the answer made obligatory, and what measuring found on the way:**

- **`local.oplog.rs` answered zero documents.** A namespace nobody created reads
  empty, and this one is *defined* by the advertisement. A monitoring tool
  measuring replication lag from the newest oplog entry read an empty collection
  as no lag; a client tailing it waited forever for operations that never come;
  and an insert into it was **accepted**. mongod cannot be in this state — a set
  always has an oplog and a standalone does not advertise one — so there is no
  answer to copy for the read, and A6 decides it: refused, with a sentence saying
  which kind of gap it is. The *write* refusal is mongod's exactly, **73** and its
  sentence. Under `--repl-set ""` the namespace goes back to being ordinary and
  reading it empty is honest, which is what a standalone mongod does too.
- **`replSetGetStatus` and `replSetGetConfig` answered 59, CommandNotFound.**
  Both are answerable truthfully for a set of one: one member, that member the
  primary, state 1. Implemented. What is deliberately absent is anything needing
  an oplog — `optimes`, `lastHeartbeat`, `syncSourceHost` — because a fabricated
  `optime` reading zero is a monitoring tool's "no replication lag", the same
  silent wrong answer as the empty oplog. Under `--repl-set ""` they answer
  **76**, "not running with --replSet", measured from a standalone.
- **`--repl-set ""` gated nothing.** The flag changed `hello` and stopped there,
  so a client could open a transaction against a server that had just told it
  there was no set. The constant `not_a_replica_set_txn` had been in
  `commands.zig` since M4 and **unused since M4.5 removed the gate with it**. It
  is used again: 20 for the transaction surface, 40573 for `$changeStream`, and
  `afterClusterTime`'s 20 was already there and already right.
- **Eight unit tests were exercising set-only features against a context that
  said it was not a set.** `test_ctx` left `repl_set` null, so the tests modelled
  a standalone while testing transactions and retryable writes; they passed
  because nothing enforced the claim in that direction. The context now defaults
  to what the binary starts as, and the three tests that mean to test a
  standalone say so explicitly.

**What is still not true about the advertisement, stated rather than implied.**
There is no oplog, so a change stream cannot resume across a restart and
`startAtOperationTime` before the feed's window is refused (§6 has the
change-stream review that established a feed cannot be rebuilt from a WAL). There
is no secondary, so `w: 2` is refused — with **100**, "Not enough data-bearing
nodes", which is what mongod answers on the same configuration. There is no
election, and `replSetStepDown` and the rest of the reconfiguration surface are
absent. Named time zones aside, this is the shortest the list has been, and every
item on it is a refusal rather than an empty answer.

**Sequencing, unchanged by this.** P1 → P2 → P3, with P4 last. The answer to P0
does not schedule P4; it removes the reason to schedule it *first*.

### Toolchain migration — Zig 0.17.0

*Requested 2026-10-12.* The checkout uses mise to select Zig 0.17.0;
CI, Docker, the source installer, and the package manifest use that version
too. Earlier design notes and benchmark records retain their original 0.16
references as historical evidence. The deployment decisions remain unchanged;
moving the compiler does not by itself implement P1, P2, or P4.

The migration replaces the removed array-repeat operator with `@splat`, uses
the new enum backing conversions, build argument forwarding, formatter paths,
and `BufferFirstAllocator`, and spells optimization modes `fast`, `safe`,
`small`, and `debug`. Raw POSIX operations use the system layer so the Linux
server remains static and safety builds still protect the stable mmap image.
The concurrent gate exposed an existing catalog/collection lock inversion:
`lock_collection` held the collection while reacquiring a shared catalog lock,
so another creator could hold the catalog and wait for that same collection.
Creation now keeps the catalog exclusive until the command releases the
collection, with the actual lock mode returned to dispatch for cleanup. The
regression test fails when the old downgrade is restored in an isolated mutant.
The Node WASI host also translates absolute virtual paths relative to its
preopen; Zig 0.17's opening flags no longer permit the old absolute spelling.
Verification results are recorded in
`tests/e2e/results/zig-0.17-migration.txt`; the beta release goal remains
separate from this compiler migration. Source installation reads the archive's
compiler pin before downloading Zig, preserving builds of the earlier 0.16 tags.

### Phase two — what the compatibility work did not build

**Current status, 2026-10-31:** P0, P2 and P4 are complete; snapshot-based journal
compaction is the active follow-up. Member recovery and test-triggered local
compaction and authenticated snapshot-plus-tail initial sync are implemented in
the worktree. Automatic retention/configuration has a first live gate; its final
acceptance gates remain open.
P3's tail and stable v0.1.0 remain open, with native P1 deferred to the gateway model. The introductory
argument below records why phase two was opened; its missing-subsystem claims
describe that starting point. The milestone table is the current authority.

Every row above is closed and the pinned corpora are green, which measures one
thing: *does this server answer what mongod answers*. It measures nothing about
whether the result is a database anyone may run. Three subsystems are missing
rather than incomplete, each the size of several closed rows, and two of them
block a network deployment on their own.

**The first decision is not which to build. It is whether the advertisement
stands.** This server calls itself a replica set (`--repl-set`, default
`multifora`), and that claim is load-bearing: it is what makes every driver turn
on retryable writes and offer transactions. Behind it there is one node, no
oplog, no secondary, and no election.

*This paragraph used to continue: "A client is therefore told 'your write will
survive a failover' by a server that cannot have one." **That was wrong on a
point of fact**, and amendment A9 records the measurement that corrects it: a
single-node replica set cannot fail over in mongod either. P0 is answered
there — the advertisement stands.*

| # | Milestone | Scope | Gate |
|---|---|---|---|
| P0 | **The advertisement, decided** | **Answered: the advertisement stands, and everything it implies that a set of one can deliver is delivered rather than qualified.** See amendment A9 for the reasoning and for what the answer made obligatory — `replSetGetStatus`/`replSetGetConfig` implemented, `local.oplog.rs` refused instead of read as empty, and `--repl-set ""` gating the set-only surface the way a standalone mongod gates it. **The row is closed** | the decision, recorded as amendment A9 with the measurements behind it; the enforcement carried by a mutation-checked test |
| P1 | **TLS** | **Deferred, with the deployment model documented in its place — see the v0.1.0 row below.** Two claims in this row's original text were wrong and are corrected there: "every credential crosses the wire in clear" (SCRAM sends a proof, not a password; `createUser`'s `pwd` is the one credential that does), and the gate's demand for channel binding (mongod offers no `SCRAM-SHA-256-PLUS` at all, so `src/auth.zig:232-237` refusing `p=` is already parity, not a gap). What remains true and is the reason the row stays open: every document and every query crosses in clear. Server-side certificates first; client certificates and `MONGODB-X509` are their own row | a driver connecting with `tls=true` and a self-signed CA, and the same e2e matrix over TLS. The channel-binding clause is **struck**: it asked for a mechanism the reference does not implement |
| P2 | **Authorization — done, 2026-10-13** | Five built-ins, durable normalized grants, updateUser, fail-closed dispatch, pipeline namespaces, principal-owned cursors/sessions and fresh transaction privilege checks including empty reads. Legacy empty grants are not promoted; local maintenance migration is documented. Unsupported roles and auth-catalog collection views are refused | tests/spec/authorization: 522/522 role/command/database outcomes from mongod 8.3.9; 21/21 standalone security observations; replica-set 27 reference matches + 4 intentional stricter revocation outcomes; 10 persistence checks; fast/safe, existing e2e/spec, mutation and A/B evidence in tests/e2e/results/authorization-20261013.txt |
| P3 | **`$expr` and the aggregation tail** | **Most of the way.** `$expr` is implemented and shares the aggregation evaluator, and the tail has been counted and then closed family by family: **117 of mongod's 154 expression operators and 24 of its 39 stages**, up from 19 and 19 — the string, array, arithmetic/trigonometry, conversion and date families, plus `$sortByCount`, `$bucket`, `$bucketAuto`, `$sample` and `$unionWith`. §6 records what measuring settled in each, and it was not small: the arithmetic operators had been accumulating in an `f64`, `$switch`'s refusals were wrong in eight of ten shapes, and **every `$expr` refusal inside a `$match` answered "internal error"**. What is left: `$graphLookup`, `$setWindowFields`, `$redact`, `$documents`, `$densify`/`$fill`, `$geoNear` (which wants geo indexes), `$indexStats`, `$listSessions`/`$listLocalSessions`, and the five Atlas or sharding names a single node has no meaning for | done: the count, then a corpus per family recorded from mongod on the M2.5 pattern — `tests/spec/aggregate/` is **840 cases, 0 fail**, from 70 |
| P4 | **Replication** | **Done, 2026-10-25, for MultiforaDB members** (`docs/P4_CLUSTER_DESIGN_REVIEW.md`). `--repl-set NAME --key-file FILE` makes a real member: `replSetInitiate`, Raft over the retained journal (persistent term/vote, exact `(index, term, checksum)` log matching, a current-term no-op before writes), authenticated peer transport, a follower applier that applies committed outcomes, rollback by rebuilding the Engine from the journal, resync of a wiped member, a primary that steps down without a majority, `replSetStepDown`/`replSetFreeze`, `w: N`/`majority` waits with `wtimeout`, `majority` reads at the commit point, `linearizable` and `afterClusterTime` on any member, primary-only TTL, change streams on every member, and the driver-facing `hello`/state-change codes/error labels. The original row asked for an oplog, secondaries, initial sync, elections, read preference routing and a `w: 2` that waits: all of them, with the journal as the oplog. Without `--key-file` the single-node advertisement is unchanged | **met.** `configureFailPoint` (`failCommand`, `onPrimaryTransactionalWrite`, `failGetMoreAfterCursorCheckout`, `stopReplProducer`) behind `--enable-test-commands`; `node tests/spec/run.js --topology replicaset` on three members. Retryable writes **109 pass / 1 fail** (34 of 35 files clean) and transactions **132 / 15**, against a three-member mongod 8.0.4 under the same runner at 110 / 1 and 132 / 15 **with identical failing-case lists** -- the failures are the driver's own command shapes. `tests/e2e/cluster.js`: **81 pass / 0 fail across 17 sections**, reverified at `acc382b` on 2026-10-29; its invariants were mutation-checked in the recorded implementation gates |

**P4 implementation history, 2026-10-13 through 2026-10-26.** The paragraphs
below retain the intermediate gates and limitations at each step. Claims that
transport, consensus or live application remain open are historical, superseded
by the closure and member-apply integration recorded at the end of this history.
Pinned snapshot bases and journal compaction remain open in §6.

**P4 entered preparation on 2026-10-13**, at the human's request after beta.
The P3 tail remains open. `docs/P4_REPLICATION_DESIGN_REVIEW.md` is a proposal,
not an approved consensus protocol. The human selected **only MultiforaDB
members** on 2026-10-13; real mongod is a reference, not a peer.
`tests/spec/replication/reference.js` records
twenty groups on three mongod 8.3.9 members, including driver failover, rollback,
majority retry/transaction history, losing-branch history replacement, stream
resumption and initial sync with concurrent data/index/grant changes;
these are reference observations, not MultiforaDB replication passes. The
durable/apply pause probe remains inconclusive; the majority-survival check is
fault-injection checked. The isolated version-one journal framing now lives in
`src/repl_journal.zig`: bounded buffers/files, identity, ordered term/index,
checksummed complete outcomes, fsync coverage and torn-tail recovery. Its twelve
unit tests, two SIGKILL cases and two invariant mutations are the foundation gate,
not multi-node replication passes. On 2026-10-14 `src/repl_outcome.zig` added a
versioned resolved-outcome codec: twelve mutation kinds, stable UUIDs, per-operation
times, post-images/update descriptions, catalog/security changes and complete
retry/transaction results. Thirteen codec tests and four combined SIGKILL cases
guard its validation and atomic framing. These layers remain isolated from
the wire surface; outcome capture/application, dual-file
recovery, transfer, initial sync and quorum remain open. `src/repl_state.zig` now
persists term/vote and a nominated commit anchor through atomic 128-byte snapshot
replacement: eleven unit tests, three more SIGKILL cases (seven combined), and two
mutations guard vote uniqueness and fsync-before-publication. `src/repl_ledger.zig`
now couples those files: exact locally durable commit binding, anchor validation
before torn-tail repair, protected suffix truncation and fail-closed reopening.
Five more journal tests and eight ledger tests cover the local invariants; three
more suffix SIGKILL cases bring the combined crash gate to ten. A derived sparse
index bounds lookup reads without changing either disk format. Elections, quorum
proof, Engine application/rollback and peer transfer remain open. The state commit
`3bfcee4` is SSH-signed, pushed and fully green in CI 1951. Evidence for the state
and coupling layers: `tests/e2e/results/p4-state-20261014.txt` and
`tests/e2e/results/p4-ledger-20261014.txt`.
Existing beta database formats are unchanged.
`docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md` now proposes the concrete Engine protocol:
one atomic outcome redo unit, a checkpoint-bound applied anchor, pinned committed
base and staged branch repair. The human approved this direction on 2026-10-14
("yes, go ahead"); Engine integration now proceeds under that protocol.
New recovery observations are in `tests/spec/replication/recovery-reference-20261014.json`;
they are reference measurements, not MultiforaDB multi-node passes.
The expanded snapshot/stream reference is in
`tests/spec/replication/snapshot-stream-reference-20261014.json`: the freshly
synced node retains UUIDs, indexes, credentials and committed transaction state,
but answers 217 for the older retry result and 286 for the older stream token.
Snapshot migration must preserve incomplete history safely rather than reexecute
it or silently return an empty stream. Initial sync/history retention and index
build commit quorum remain implementation work.

The first Engine integration now persists collection UUIDs in an explicitly opened
experimental materialization (WAL/catalog v2), bound to cluster/member/generation
and the pager's generation UUID. Eight unit tests and three Engine SIGKILL cases
cover WAL-only restore, durable checkpoint before WAL truncation, post-truncation
restore, rename/recreate and physical rebuild. Combined crash gate: thirteen cases.
The CLI/C API retain v1; no follower serving mode is enabled. Full outcome redo,
applied-anchor binding, strict history/index restoration, committed rollback roots
and journal-driven recovery remain open.
Evidence: `tests/e2e/results/p4-engine-identity-20261014.txt`, including invariant
mutations and same-harness standalone A/B against `2fc45b2`. The benchmark now
requires a loaded ObjectId hit and real changes; historical miss/no-op rows are
not treated as equivalent to these measurements. No new phase8 baseline is claimed.

The next integration slice is `Engine.open_recovery`: journal-bound startup recovery
in an explicitly opened experimental WAL/catalog v3. Each redo record carries one
complete outcome, its exact journal anchor and generation. All twelve action kinds
apply their resolved effects; retry results and committed transaction replies are
restored strictly. The applied anchor is part of the same checkpoint catalog as
documents, indexes, UUIDs, users and history. A handle is returned only after the
entire locally durable journal prefix is recovered. Unsupported catalog options,
conflicting history, foreign generations and missing/mismatched journal anchors
prevent opening. Ordinary live mutations in this mode are refused.
Three additional SIGKILL boundaries cover a torn transaction redo, its completed
WAL fsync before private application, and checkpoint/truncation; the combined gate
has sixteen cases. This is startup visibility atomicity: application may allocate
and fail while the Engine is private. That slice left live publication,
pinned rollback roots, staged generations, directory durability,
outcome capture, transport and consensus remain open. Default server/C API v1 and
the earlier identity-only v2 are unchanged. No multi-node pass or quorum claim is
made. Evidence: `tests/e2e/results/p4-engine-redo-20261014.txt`; format and scope are
specified in `docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md` §8.

On 2026-10-15 `src/repl_apply.zig` adds experimental serialized **live document
application** under the approved protocol. All four document actions and complete
retry/transaction history are prepared before journal fsync, followed by one whole
redo/fsync and infallible publication behind a reader barrier. Sequential unique
constraints, repeated document effects, sticky multikey state, slab/index/COW and
history capacity are resolved first; existing session rows and buffers are reused.
Uncertain persistence fences reads, writes and checkpoints until reopen; a different
journal branch cannot reuse an applied Engine. Catalog/security actions and open
transactions are refused before persistence. This library API is not enabled by the
server or C API and does not capture commands, publish MVCC/change-feed history,
acknowledge quorum or repair branches. Experimental v3 compaction is refused.
Eleven new tests bring Fast/Safe to 445 pass / 1 skip; five live SIGKILL boundaries
bring the combined crash gate to 21/21. Fourteen runtime mutations guard durability,
preallocation, history, uniqueness, fencing and reader visibility. Evidence and
same-harness measurements: `tests/e2e/results/p4-engine-live-20261015.txt`;
protocol and limitations: recovery review §9. General catalog/security publication,
command integration, pinned rollback roots, generation installation, peer transfer
and consensus remain open. This does not close P4 or change the beta release.

**P4 closed on 2026-10-25**, under the human's instruction to do the whole row
("do the whole of P4"). The choices the earlier reviews left open -- Raft as the
consensus, the empty Engine at genesis as the rollback base, Raft catch-up from
index 1 as the initial sync, a shared key file with an HMAC proof as the peer
credential, static membership fixed by `replSetInitiate`, and outcome capture at
`Engine.log_append` under one write gate -- are recorded with their reasons in
`docs/P4_CLUSTER_DESIGN_REVIEW.md` §1, for review after the fact rather than taken
silently. Its §7 lists what was measured and the deviations: the leader publishes
before it journals (acknowledgment still waits for both fsyncs), rollback costs
the whole retained history, and the journal is retained whole until snapshot
compaction exists. Measuring it found two engine bugs older than P4: a `find`
that streamed a whole collection ignored a `readConcern: snapshot`, and `$regex`
with a BSON regular expression operand matched nothing. Both are fixed.
Evidence: `tests/e2e/results/p4-cluster-20261025.txt`.
The serialized live-apply API above (2026-10-15) was built in parallel; its member
integration was committed on **2026-10-26** (`7102b8e`, recorded by `acc382b`).
Document-only entries use `Gate.apply_durable`, with MVCC versions, change events
and retry/transaction history prepared before redo persistence and publication.
Resource shortages defer application instead of rebuilding the Engine. Catalog
and security entries, startup recovery and the leader's own writes retain their
separate paths (design review §8 and §6 below).
Evidence: `tests/e2e/results/p4-member-apply-20261026.txt`.

**Reverified on 2026-10-29 at `acc382b`:** `zig build` succeeded and the full
`node tests/e2e/cluster.js` gate passed **81/81 across 17 sections**. This includes
elections/failover, majority reads and writes, losing-branch rollback, wiped-member
resync, full-cluster restart, prepared-apply resource deferral, transactions,
credentials, TTL and change streams. This run did not repeat the earlier unit,
upstream-reference, mutation or benchmark gates; their dated evidence remains
above. `tests/e2e/results/p4-progress-20261029.txt` records the check and remaining
code limits. P4's original scope is complete.

**Original sequencing, and the argument for it.** P1 before P2, because authorization
over a clear channel protects nothing an attacker on the path cannot take
anyway. P2 before P4, because a replica set multiplies whatever the security
model is across more machines. P3 is independent of all three and was the row taken
first for that reason — it is the only one that improves the product without
deciding what the product is. P4 last: it is the row that would make the
advertisement true, and A9 records that the advertisement does not depend on it,
so it is wanted rather than owed. It remains larger than M0 through M9 together.

**What this phase is not.** Sharding, `$text`/geo indexes, wildcard indexes, an
ICU collation, and a query profiler are all real gaps and none of them is here.
They are features of a database that is already safe to run, and this phase is
about the "safe to run" part. §6 keeps them.

Cross-cutting in every milestone: **error-code parity** with MongoDB for
the commands touched (the spec tests assert codes), scorecard + benchmark
results committed.

### Active major step — snapshot-based journal compaction

*Requested for implementation 2026-10-29 after the progress review. This is
follow-up to the completed P4. The full snapshot publication/transfer design is
in progress in `docs/REPLICATION_SNAPSHOT_DESIGN_REVIEW.md`.*

**Progress reviewed 2026-10-31:** the snapshot work below is uncommitted on top of
`acc382b`; it does not change P4's completed status. Members now open snapshot
bases, load retired config from the image and rebuild/roll back from image plus
tail. A serialized worker performs automatic live compaction; `mfSnapshotNow`
behind `--enable-test-commands` also exercises that publication path. Authenticated image transfer now
handles wiped/lagging members, including interrupted installation and leader changes.
Automatic retention/configuration is implemented with a first small live gate. The journal
cap still refuses writes instead of discarding required history. The newer
`repl_snapshot_generation.zig` implements private received-image validation and
atomic directory selection. The member adoption API drains Engine users and
rebuilds before serving; authenticated peer commands now invoke it through bounded
sessions and an asynchronous receiver worker. All of this remains uncommitted.
The subsequent native-WAL checkpoint worker is connected to member startup;
its first corrected live gate passes 32/32 after fixing local commit-reply
retention and requesting a native checkpoint after prefix retirement. The operational follow-up
therefore remains open even though P4's original replication scope is complete.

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

**Implementation started:** `src/repl_journal.zig` now supports a version-two
header with an exact nonzero snapshot base and a separately created tail that
preserves retained entry indices, bytes and checksums. Version-one genesis
journals remain unchanged. Focused tests cover protected recovery, every torn
tail cut, base corruption, sparse lookup and target I/O failure; removing the
commit guard or breaking the checksum link turns the tests red. This primitive
does not itself publish snapshots or retire the active journal. The local Store
below now supplies publication; member recovery/rollback and small repeated live
compaction and authenticated snapshot transfer are implemented as recorded below.
The policy below now adds automatic retirement; final scale measurements remain owed before the requested
implementation is complete.

On 2026-10-30 `src/repl_snapshot.zig` adds an immutable framed archive codec with
cluster/snapshot identity, exact base anchor, Engine sequence and cluster time.
Readers validate the complete archive before exposing any frame, using a caller's
bounded buffer. Five tests cover round trips, every byte cut/corruption, pending
files, size limits, foreign identities and failed final fsync; removing complete
body validation turns the corruption gate red. This codec supplies framing;
Engine import and publication are separate layers described below. Foundation verification
(Fast/Safe, format mutations, cluster 81/81, lifecycle 72/72 and crash pair) is in
`tests/e2e/results/snapshot-foundation-20261030.txt`; the server gates still use
genesis journals and do not claim snapshot integration passes.

**Private Engine images implemented, 2026-10-30:**
`src/repl_snapshot_engine.zig` and `src/repl_snapshot_history.zig` export and
restore a portable committed image, including UUIDs, live data, index definitions
and sticky multikey state, credentials/grants and exact or incomplete session
history. A fresh recovery Engine can start from the matching snapshot base and
replay only its retained tail; a checkpointed image can reopen without the old
journal entries. Eight focused tests include another member identity, a
100,001-statement history through a 64 KiB buffer, late import I/O failure and
covered old WAL records after retirement. They exposed and fixed a native
checkpoint reader limit that confused an entire session with one command's batch.
Five invariant mutations went red. This is a library image/recovery path; automatic
member publication, peer transfer and the full scale gates remain open.
Evidence: `tests/e2e/results/snapshot-engine-20261030.txt`, including Fast/Safe,
cluster 81/81, lifecycle/crash gates and upstream three-member regression totals
unchanged at retryable writes 109/1/32 and transactions 132/15/111.

**Durable local publication implemented in the worktree, checked 2026-10-30:**
`src/repl_snapshot_store.zig` fsyncs and durably names the immutable archive,
copies the exact durable tail, then replaces and directory-fsyncs the active
journal before switching its live handle. It preserves term, vote and nominated
commit unchanged; uncertain publication fences the owner until reopen. Opening
validates the selected image before torn-tail repair. Archive pruning preserves
the active base and prepared candidates; owned open readers remain usable after
an old pathname is retired. Archive v2 records the base's applied operation time
separately from the cluster clock; publishing a legacy image with unknown applied
time is refused.

Fresh focused verification: **11/11 ReleaseSafe Store tests**, including an actual
injected directory-fsync failure, and **7/7 publication crash/control cases**.
These exercise the local library protocol with a private Engine, not a running
replica set or simulated power loss. Invariant mutations and full Fast/Safe,
cluster/upstream and benchmark gates for the newest Store changes were still owed
at that progress check; the builder verification below supersedes it where stated.
Evidence: `tests/e2e/results/snapshot-publication-progress-20261030.txt`.

**Protected-prefix builder implemented, 2026-10-30:**
`src/repl_snapshot_builder.zig` captures owned journal/base-image handles and the
exact protected commit end offset under the ledger lock. Its initial builder
copied that prefix into a new private scratch ledger; the 2026-10-31 read-only
view follow-up below removes that copy. It restores a private Engine and exports
an image at the captured commit. Later live appends, term/vote
changes, suffix replacement, publication and archive pruning do not change the
captured input. Config and applied time come from durable history; memory-only
session intent and client gossip on the live Engine cannot enter the image.

Seven focused ReleaseSafe cases pass, including a pinned image whose pathname is
pruned before building, a clock ahead of the last applied operation, corruption,
and exclusive scratch/output ownership. Seven runtime mutations went red and
were restored: speculative-prefix copying, gossip substituted for applied time,
omitted pre-repair validation, omitted uncertain-publication fencing, omitted
post-rename directory fsync, and active/prepared archive pruning. These are
library interleavings; automatic member scheduling and concurrent cluster/scale
evidence remain open. Fast/Safe and C API pass; the detailed ReleaseFast summary
is 502 pass / 1 skip. Rebuilt-server regressions pass cluster 81/81, lifecycle
72/72, the crash pair and local publication crash/control 7/7. Upstream
three-member totals remain retryable writes 109/1/32 and transactions 132/15/111;
these are baseline totals, not a new mongod or failing-case-list comparison.
Evidence: `tests/e2e/results/snapshot-builder-20261030.txt`.

**Member integration implemented, 2026-10-30:** `src/repl_member_storage.zig`
validates an image before journal repair, retains that reader across config and
Engine opening, and reconstructs applied/committed times independently of gossip.
Missing components or images never reset a voter or delete surviving history.
`Node.compact_journal` runs a bounded background job: private building and full
archive validation hold no foreground write gate; publication requires the live
applier to cover the selected base. An exact Prepared handle permits pruning
without rescanning the full image under the gate. Peer refusal carries the base
anchor, and a leader checks it exactly before raising its retry floor.

The live gate exposed a prerequisite bug: nomination ran only after applier work,
so a primary accepting client writes could leave durable C behind indefinitely.
Nomination now runs on the timer and rechecks the captured point under the ledger
lock. Nine focused member tests and six runtime invariant mutations pass.
`tests/e2e/cluster-snapshot.js` passes **60/60**: three cycles per member with
concurrent writes, full restart, failover, live losing-branch rollback, retained
indexes/retry/transaction history, auth-required grants and three real-member
publication SIGKILL boundaries. These are small process-recovery fixtures, not
power-loss or scale evidence. Fast/Safe both pass **511 tests / 1 skip**, C API
included; existing cluster remains 81/81 and lifecycle 72/72.
Upstream three-member totals remain retryable writes 109/1/32 and transactions
132/15/111. Evidence: `tests/e2e/results/snapshot-member-20261030.txt`.

**Received-image generation installer implemented in the worktree, code checked
2026-10-30:** `src/repl_snapshot_generation.zig` accepts sequential chunks capped
at 256 KiB, checks exact-byte retries, validates the archive/config and restores a
private Engine before publication. A new `g-<uuid>` directory holds the image,
based journal and a copy of the receiver's voter. Its directory entry is synced
before an atomic version-two `member.meta` replacement selects the whole pair.
The receiver retains its own identity, term and vote; committed history cannot
regress or change anchor at an equal index. Uncertain pointer installation fences
the old ledger until reopen. Legacy metadata remains readable; member startup
follows the selected directory and Engine rebuild preserves its storage UUID.

This initial storage slice was checked before member adoption and network transfer
below were added. At this point the worker only compacted locally and peer
dispatch/transport had no snapshot-transfer RPC; those limitations are historical.
The generation tests cover copied authority, new receivers, chunk retries,
semantic validation, stale terms/commits, directory-sync faults, reopen and local
compaction after installation. At this slice, member adoption, transfer
leases/orphan cleanup and real-process interrupted-install gates were still owed;
the adoption slice below supersedes it where stated. See the progress review for checks rerun
against this newer worktree; earlier 511-test totals predate this installer.

**Progress-review verification, 2026-10-30:** a fresh server build, metadata
tests (**5/5**), generation/dependency tests (**295 pass / 1 skip**), the live
snapshot gate (**60/60**) and the existing cluster gate (**81/81**) pass against
the current worktree. Full ReleaseFast and ReleaseSafe gates each pass **525
tests / 1 skip**, including the C API gate. Results and the limits of this review
are recorded in `tests/e2e/results/plan-progress-20261030.txt`. No fresh upstream
reference, scale or benchmark result is claimed by this review.

**Member adoption API and received-generation crash gate implemented, 2026-10-30:**
`Node.prepare_received_snapshot` privately validates an image without blocking
Engine borrowers. `install_received_snapshot` takes exclusive Engine ownership,
rechecks receiver/config/leader/term authority, protects the current volatile
commit as well as its lagging nominated copy, then selects and adopts the new
ledger/Store and rebuilds before serving. Existing static config/peer clients
remain allocated. New receivers recheck that standalone files have not appeared.
Uncertain pointer I/O or post-publication recovery failure exits for recovery.
Initialization/join share the job/Engine barriers so they cannot race this switch.
A timer nomination captured before installation now skips points already covered
by the newly installed base instead of reading a retired entry.

The focused generation gate has **22 cases**, including real reader interleavings
and application of a following tail through the member's running applier. The new
`generation-crash.js` passes **32/32** storage/member process-recovery cases,
covering new and existing receivers from partial input through the pointer switch,
with two native reopens each. These are small fixtures and SIGKILL, not power loss
or network transfer. Eighteen runtime invariant mutations went red and were
restored. Final Fast/Safe gates each pass **536 tests / 1 skip**, C API included;
cluster remains **81/81**, live local compaction **60/60**, lifecycle **72/72** and
the owned write-crash pair passes. Upstream three-member totals remain retryable
writes **109/1/32** and transactions **132/15/111**, with no new reference or
failing-case-list comparison claimed. First config binds preinitialized outbound
clients once without replacing atomics read by the timer; the following-tail test
starts the member's background work before validation/adoption. Full evidence is in
`tests/e2e/results/snapshot-generation-20261030.txt`.

At that adoption-only slice no peer command or production transfer worker called
these owner APIs. The network integration below supersedes that limitation;
its newer changes are not covered by the earlier 536-test/mutation evidence.

**Authenticated snapshot-plus-tail transfer implemented, code reviewed
2026-10-30:** `repl_commands.zig` routes Begin/Chunk/Finish/Status only after
cluster-key authentication. SCRAM root is not peer authority.
`repl_snapshot_transfer.zig` owns one incoming session, bound to the cluster,
leader/term, exact base, image identity and length, with a receiver-generated token.
Chunks are capped at 256 KiB and retries compare exact bytes. Finish queues private
validation on a concurrent worker; short status polls maintain leader contact
through validation/adoption. Engine-free control replies use a nonblocking clock
borrow so they stay responsive while the exclusive Engine rebuild is running.

The sender owns its immutable image handle and pins the required tail through
installation and catch-up. Idle leases default to 30 seconds, with a one-hour
absolute lifetime; leadership loss/expiry revokes them. Retirement checks run
before building and again at publication. Only durable completed installation
advances match to B; ordinary AppendEntries then applies B+1 onward. Higher terms
revoke incoming permits, including late checks before pointer publication. Worker
ownership prevents timeout/supersession from freeing a validating generation.
Validated selection permits cleanup of unreachable owned generations and legacy
files; missing authority never permits resetting a surviving voter. Cleanup of
unreachable garbage is best effort after a valid member has opened.

`tests/e2e/cluster-snapshot-transfer.js` exercises the live path: behind-window and
wiped members under majority writes, partial-chunk and post-selection SIGKILL,
restart, responsive control polling during rebuild, tail pinning, subsequent
election and forwarding from a received member, leader changes before adoption,
retry/transaction answers, indexes and auth-required grant restoration.
Fresh review results and remaining verification limits are recorded in
`tests/e2e/results/snapshot-transfer-review-20261030.txt`. Earlier dated evidence
remains the authority for its own implementation slice; the full snapshot
objective is still open.

**Historical review blocker, resolved below:** the fresh full ReleaseFast unit gate reported **547 pass /
1 skip / 1 fail**. The compacted-peer retry test constructs a one-member config
and sends AppendEntries with leader slot 0 to that same member; the newer
`note_append_leader` guard rejects self-origin authority. Reconcile that fixture
with valid peer authority while preserving its exact-base assertions, then rerun
the full gates. The live transfer gate passes **60/60**, the existing cluster gate
passes **81/81**, and the nine focused transfer/session/cleanup tests pass in
ReleaseSafe. These passes do not erase the full-suite failure.
The full ReleaseSafe run reports **546 pass / 1 skip / 1 fail / 1 crash**:
the same authority failure, plus exit 70 in the running-worker adoption test with
`commit nomination failed (Canceled)` during cancellation. Treat the shutdown/
nomination interaction as unresolved; this review did not establish its frequency
or a fix. Both full gates still pass formatting and the C API smoke checks.

**Transfer integration verification and review fixes, 2026-10-30:** the peer
fixture now uses a real second member while asserting self/out-of-range authority
is refused. Nomination defers cancellation through its small durable voter update
and restores prior protection. Its focused injected-fsync test goes red if that
protection is removed. Full Fast/Safe each pass **549 tests / 1 skip**, C API and
format included. Fifteen focused runtime mutations and three live protocol
mutations went red and were restored: source-tail retirement, engine-free polling
during rebuild, and peer-key authentication. Existing cluster **81/81**, local
compaction **60/60**, network transfer **60/60**, generation crash **32/32**,
lifecycle **72/72** and the write-crash pair pass. Upstream three-member totals
remain retryable writes **109/1/32** and transactions **132/15/111**, with no new
mongod or failing-case-list comparison. These totals predate the automatic-policy
changes below. Evidence: `tests/e2e/results/snapshot-transfer-20261030.txt`.

**Automatic retention/configuration implemented, first live gate 2026-10-30:**
`repl_snapshot_policy.zig` drives the existing committed-prefix job without test
commands. Its default minimum threshold is 256 MiB, scaled by current image size
and clamped to journal headroom; zero disables automatic jobs. Eligibility counts
exact nominated committed bytes beyond B and requires the applier to cover C.
Pressure may trigger earlier work, but cannot discard speculative/required history.
Failed/deferred jobs use bounded backoff up to one minute. The hard write-refusal
cap remains. A due job defers replacement source leases while preserving existing
ones and ordinary append/refusal contact, so repeated disconnected-peer offers
cannot continually replace expired pins and starve retirement.

CLI/config exposes `--repl-snapshot-threshold`, `--repl-snapshot-max` (128 GiB
default), `--repl-snapshot-idle-ms` (30 seconds default) and
`--repl-snapshot-lifetime-ms` (one hour default, at most seven days). Effective
values are reported by `getCmdLineOpts` under `replication.multifora`. Invalid
limits are refused before opening storage; tightening the image limit never
resets existing authority. Sender and receiver both use the configured leases.

`cluster-snapshot-retention.js` passes **51/51** on small fixtures: automation
without test commands, more than twice a 128 MiB cap in acknowledged update payload
while a member is offline, repeated retirement, lease expiry/priority and catch-up,
restart/election, retained versions/indexes, zero-threshold disable, config/CLI
overrides and a tighter-limit startup preserving voter/history. The measured run
acknowledged **304,087,040 payload bytes**, with a peak retained journal of
**68,076,128 bytes**; apparent/allocated per-member peaks were **603,079,127 /
547,528,704 bytes**, including materialization and temporary files. These are
sampled small-fixture measurements, not a tens-of-GB or foreground-latency gate.
Focused policy **4/4**, sender **2/2** and retirement-priority **1/1** tests pass.
These first measurements predate the final verification below.

**Automatic-policy final small gates, 2026-10-30:** seven focused runtime mutations
and two live-server mutations went red and were restored. In particular, dropping
retirement priority on a pin deferral stalls progress at the hard cap. Startup now
reclaims durably named unpublished archives after the selected member opens,
preserving active journal/voter bytes; member write epilogues no longer repeatedly
attempt the deliberately unsupported standalone rewrite. The CLI rejects a journal
bound that cannot fit its write reservation plus 1 MiB (68,419,584 bytes minimum).

The final automatic gate passes **54/54**. It acknowledges **304,087,040 update
payload bytes** with a **68,076,128-byte** maximum retained journal. Sampled
per-member apparent/allocated peaks are **601,961,424 / 549,638,144 bytes**; maximum
image names/storage generation directories are **2 / 1**. This includes native
materializations, MVCC and temporary files and is not a whole-member 1.3x bound.
Fast/Safe each pass **555 tests / 1 skip**, C API/format included; cluster **81/81**,
local compaction **60/60**, network transfer **60/60**, generation crash **32/32**,
lifecycle **72/72**, limits **65/65** and the write-crash pair pass. Upstream totals
remain retryable writes **109/1/32**, transactions **132/15/111** (no new mongod or
failing-case comparison). CI is wired to the snapshot gates; no hosted run is
claimed. Evidence: `tests/e2e/results/snapshot-retention-20261030.txt`.

**Code progress review, 2026-10-30:** P4's implementation is present in commits
`cd311ec` (Raft members) and `7102b8e` (prepared member apply), both with Claude
co-author trailers. A fresh build and `cluster.js` run still pass **81/81** on
the current worktree; Fast/Safe each pass **556 tests / 1 skip**, with format and
C API checks included. This confirms the replication work is already implemented;
snapshot compaction is the active follow-up, not an unstarted P4.

`Node.start` now launches `checkpoint_main`, which rechecks actual native WAL
bytes, uses the existing Engine checkpoint protocol and rearms failed I/O with
bounded retries. The new `cluster-checkpoint.js` exercises all three members with
TTL disabled, incompressible update payload, prefix retirement and crash/restart
checks for documents, indexes, retry/transaction replies and credentials. Its
first run passes **31/32**, failing the primary's WAL bound. A second run after
`cluster.js` exits passes **30/32**, also failing one follower's Engine-generation
preservation on restart. The primary retains **171,971,784 bytes** after
**167,772,160 payload bytes** despite a **96-byte** settled replication journal;
the two followers' native WALs are **80 / 16,985,676 bytes**. Documents, indexes,
retry/transaction replies and authenticated restart pass in both runs. These
failures prevent marking native maintenance or the whole snapshot objective
complete. The earlier **555/1** unit and snapshot gates
above predate this worker; their dates and scope must not be read as final gates
for the latest source. Current review evidence and measurements are recorded in
`tests/e2e/results/replication-progress-review-20261030.txt`.

**Native member WAL maintenance fixes, 2026-10-30:** the failures above were
diagnosed and fixed. The primary kept committed transaction state without its
local commit-reply bytes, making native checkpoints refuse `InvalidCommitReply`.
It now reserves reply room before applying writes and publishes the owned reply
and committed state under the session mutex before releasing the cluster gate.
Followers already restored those bytes from the journal.

Retirement could also advance B beyond the last native checkpoint while the WAL
was below threshold. A restart then safely rebuilt from the committed image
(`SnapshotTargetNotEmpty`), changing the Engine generation. Successful local
retirement now requests asynchronous native checkpoint maintenance regardless of
size. A crash before that maintenance may still rebuild; the disposable native
checkpoint is never used to certify committed B. Finally, checkpoint eligibility
uses retained sealed WAL bytes, including replayed bytes, rather than a counter
which resets on open. The strengthened I/O test went red under the old calculation
and passes after the fix.

The first corrected live run passes **32/32**, with all three native WALs at
their **80-byte** headers after 160 MiB of update payload. Six explicit mutations
(four focused, two live) went red and source/server were restored. These fixes
close the identified small-fixture maintenance failures; final regression and
large-scale storage/cost evidence remain separate requirements.

**Native-maintenance final small gates, 2026-10-30:** the restored final source
passes **557 tests / 1 skip** in each of Fast/Safe, with format and C API checks.
The native checkpoint gate passes **32/32** against both a Fast and a separate
Safe server; every native WAL settles at **80 bytes** and all three Engine
generations survive restart. Cluster **81/81**, local compaction **60/60**,
transfer **60/60**, automatic retention **54/54**, generation crash **32/32**,
lifecycle **72/72**, limits **65/65** and the write-crash pair pass. Upstream
three-member totals remain retryable writes **109/1/32**, transactions
**132/15/111**, without a fresh mongod/failing-case-list comparison. CI includes
the native checkpoint gate; no hosted run is claimed. File-class measurements,
mutation results and exact server hashes are recorded in
`tests/e2e/results/snapshot-checkpoint-20261030.txt`. These are small fixtures;
the full snapshot objective remains open.

**Scale harness and pilots, 2026-10-31:** `cluster-snapshot-scale.js` now measures
the three members on the project disk, with an index, two 50% churn rounds,
repeated serial snapshot creation, restart, rollback, wiped resync and retained
history/credentials. Majority counter writes continue during background work.
Accounting separates apparent/allocated native WAL/data, journal/images,
builder/validation/staging files, deleted open inodes and RSS. Hardlinks are
deduplicated; unreadable metrics are errors. Three accounting mutations and three
harness mutations (reserve, revision verification and actual loaded bytes) go red,
then restored tests pass. CI includes the accounting unit; the large run is opt-in.

The **128 MiB and 2 GiB pilots pass 80/80**. The 2 GiB run loads
**2,147,547,984 BSON bytes**, reaches **35,747,303,424 allocated bytes** across the
three-member fixture, and measures **39.7 seconds** to reopen the cluster,
**120.4 seconds** for rollback rebuild/catch-up and **278.8 seconds** for wiped
resync. First/post-churn per-member image creation takes **75.7–122.7 /
177.2–220.3 seconds**. Counter writes continue without errors, but their measured
maximum during snapshot creation is **11.3 seconds**. These costs remain part of
the evidence despite the green correctness score. These pilots predate paired
foreground baselines, Engine counters, observer timing and asynchronous report
writes added to the current harness. See
`tests/e2e/results/snapshot-scale-pilot-20261031.txt` for scope and exact hashes.

The **20 GiB run has failed** with the same server, three members, serial
forced jobs, automatic scheduling disabled and a 24 GiB free-space reserve. Its
JSON report is `.zig-cache/snapshot-scale/20g-20261031.json`: **23 pass / 1 fail**,
reserve breach during post-churn snapshots, **355,710,803,968 peak allocated
fixture bytes**. Restart/rollback/resync/auth phases were unreached. Its fixture
was removed by that original harness, without external termination or restart.
The final report hash and component inventory are in the progress evidence;
its failure is not current-source scale acceptance. Default automatic/concurrent-job peaks, the
pinned-committed-COW comparison, scorecard and benchmark parity remain owed.

**Session-history recovery investigation, 2026-10-31:** focused runtime probes
found two failures beyond the small lifecycle fixtures. Reusing an expired ID
with a lower transaction number failed `StaleReplicationHistory`, because recovery
validated the old floor before the table applied that ID's recorded expiry. The
worktree now performs strict history validation/restoration under the session
mutex and prepares an expired replacement privately until durable publication.
This also removes recovery's unlocked session-row lookup. Focused recovery,
prepared-publication, checkpoint/reopen and mutation results are recorded in
`tests/e2e/results/snapshot-history-progress-20261031.txt`; final broader gates
for this newer source are separate from the 2026-10-30 evidence above. Fast/Safe
now each pass **562 tests / 1 skip**, with format and C API checks; five focused
mutations go red and the restored units pass. The newer server was built into a
separate installation so the ongoing scale run keeps its original binary.
Fresh live cluster/upstream gates for this source remain pending.

The **legacy historical-session capacity failure remains open**: a live server reaps
idle IDs, while private journal reconstruction accumulates different IDs until
`TooManySessions`. `src/repl_snapshot_history_probe.zig` keeps the deliberately
failing reproduction outside the normal suite. Sweeping every old row against
current wall time is not an accepted repair: cached retries refresh the live row
without necessarily recording that refresh, and discarding retained replies can
permit duplicate execution. The fix needs an explicit durable retirement/history
rule, including pending retirement across native checkpoints and crashes, and
exact or incomplete-history replies. Review the long scale harness's fixed
history-seed age against the advertised idle timeout as well; an expired seed
must not be misclassified as snapshot data loss or silently excluded.

**Durable session protocol primitives, 2026-10-31:** `repl_sessions.zig` now
supplies bounded lease/retirement metadata. Version-two data retains an epoch
until explicit retirement; version-one recovery keeps legacy per-ID expiry.
Private recovery validates owners before native redo and publishes under the
session mutex after sync, fencing uncertain errors. Prepared history preserves
retained replies, and builder/image tests cover committed-C retirement and leases.
Eight invariant mutations go red and all sources are restored. That primitive
slice's producer still used legacy mode; the live integration below supersedes
its wiring limitation. It does not close legacy replay. Evidence:
`tests/e2e/results/snapshot-session-metadata-20261031.txt`.
The final full Fast and Safe gates each pass **579 tests / 1 skip**, including
format and C API checks. These supersede the earlier 562-test unit count above;
the earlier live cluster/upstream gates retain their older source scope.
Legacy reconstruction also needs a bounded migration/recovery path: retirement
records appended after an already over-capacity prefix cannot prevent replay
from exhausting its table before reaching those records.

**Live session integration, 2026-10-31:** member Capture now emits retained
epochs. Admission and the leader's monitor persist retirement in journal and
native redo before removing rows; every retry/transaction checkout emits a
lease without promoting a memory-only floor. Waiters release the cluster gate,
busy follower metadata defers, and cancellation is blocked only across durable
publication. Retirement batches fit the retained file's payload bound.
The production-path lifetime gate accepts **4,097 identities at capacity 4,096**,
then recovers the exact final reply through private replay and checkpoint reopen.
The current-v4 repeat also passes at final anchor **8,199**; it uses forced
local leadership and does not replace the real cluster gate.

A real step-down reproduction exposed another boundary: local-only intents
could fill a follower forever after local reaping was disabled. A sticky
per-ID canonical marker now permits only never-journaled intents to expire
locally. It survives a higher memory-only transaction number and is set by
durable capture, recovery, prepared publication and portable history restore.
Native member catalog **v4** persists the marker; v3 reads conservatively, while
standalone catalogs and portable image layout stay unchanged. It does not make
a working checkpoint a committed snapshot. **14 focused Safe checks** pass;
controller and provenance mutation evidence is recorded, with all sources
restored. Current full Fast/Safe each pass **596 tests / 1 skip**, including
format and C API checks, and the freshly built server passes **81/81 cluster
checks**. The native-v3 to v4 process upgrade passes **9/9**: exact retry reply,
no double execution, index, credentials and grants survive, and the Engine
generation stays unchanged. Removing the owned old checkpoint produces the
expected generation assertion failure (**8/1**), distinguishing checkpoint
compatibility from journal rebuild. Other current-v4 snapshot, upstream and
crash/lifecycle regressions remain pending; earlier runs retain their dated
source scope. Evidence: `tests/e2e/results/snapshot-session-live-20261031.txt`.

The promised **snapshot migration 217 boundary also remains unverified**. Current
per-statement incomplete flags route to the legacy native-torn-history code
5637601. A distinct migration marker/wire gate must preserve that legacy behavior
and prevent re-execution where snapshot history is incomplete. Retry-capture
allocation and partial-flush paths need negative/crash evidence as part of this
audit; successful exact-cache checks do not cover those paths.

The original **20 GiB job completed its first snapshot round and both churn
rounds, then failed the reserve guard in post-churn snapshots**. Member creation times in the first
round are **817.9 / 1,119.5 / 1,442.6 seconds**. Its
35,165 counter calls record no errors, but maximum latency is **103.2 seconds**;
baseline/during-round rates are **22.29 / 10.38 calls per second**. Compilers and
other tests overlap this round, so these are descriptive costs, not a clean A/B.
The largest observer call is 602 ms and the largest sample gap 4.275 seconds,
which do not explain the entire long call by observer blocking alone. The original
process and binary were preserved until that original harness exited and cleaned
up. No completed tens-of-GB lifecycle pass is claimed.

**Sequential private recovery, 2026-10-31:** the missing-journal suffix in
`Context.finish` now uses one exact starting-anchor validation followed by a
sequential frame scan, replacing two sparse-boundary rescans per entry. On one
2,048-entry diagnostic, point/sequential traversal reads **1,872,864 / 6,144**
times with identical ordered contents; this is traversal evidence, not total
snapshot cost or the representation comparison. Four journal cases plus a real
checkpoint-recovery read bound pass, and five mutations go red with sources
restored. Full Fast/Safe each pass **584 tests / 1 skip**. Fresh cluster, local
snapshot, transfer, retention, checkpoint and crash gates pass; upstream totals
remain **109/1/32** retryable and **132/15/111** transactions. Lifecycle initially
fails its sampled compaction-size check, then passes 72/72 on a fresh-file repeat;
an unchanged-binary control also passes. That initial observation is retained in
the evidence. These results predate the live session producer integration.
The ongoing scale job keeps the older binary. Evidence:
`tests/e2e/results/snapshot-sequential-recovery-20261031.txt`.

**Why finish this before more replication features:** default operation now
retires committed history automatically; its operational cost and large-scale
bounds still need the remaining measurements.
`Node.begin_write` refuses near `--repl-journal-max` (default 64 GiB). Enabling
automatic retirement therefore needs sustained-space and regression evidence.
Snapshot-plus-tail transfer supplies the catch-up path while required history
and the hard cap remain protected.
`Engine.compact` is still separate and refuses replication materializations.

**Read-only builder journal prefix, 2026-10-31:** the builder no longer copies
the journal into scratch. `Journal.open_prefix` borrows Source's independently
owned descriptor and verifies every frame through exact captured C without
repair, source fsync or reads beyond the captured boundary. Mutation APIs and
ledger voter changes refuse before IO; the view leaves descriptor ownership with
Source. Existing capture/replacement/pruning interleavings remain covered.
On one same-fixture A/B, copied journal writes fall from **2,103,793 bytes to 0**,
with identical image checksum and Engine sequence. This is journal IO evidence;
the observed build times do not establish a latency improvement. It does not
remove private native WAL/data, supply persistent COW pins, or establish a
whole-member bound. Thirteen initial invariant mutations and two follow-up
runtime checks fail as intended, with sources restored.

Current full Fast/Safe each pass **602 tests / 1 skip**, including format and C
API smoke. Fresh server gates pass cluster **81**, local snapshots **60**,
transfer **60**, retention **54**, checkpoint **32**, lifecycle **72**, the
concurrent/crash pair and crash probes **21/7/32**. Native-v3/v4 upgrade repeats
**9/9**. Upstream three-member totals remain retryable **109/1/32** and
transactions **132/15/111**, with all **35/44** files run and zero file errors;
no fresh mongod or case-by-case reference comparison is claimed. A current
128 MiB three-member lifecycle completes **82/82**, including restart, rollback,
wiped resync and auth, with no builder-journal files in its 438 samples.
Its peak allocated fixture is **2,174,873,600 bytes**; this small correctness run
overlaps other workloads and does not establish a scale or performance bound.
The current 4,097-ID repeat also passes at unchanged capacity 4,096, retaining
the exact final reply through private recovery and native checkpoint reopen at
anchor **8,199**. The legacy no-retirement reproduction remains open.
Evidence: `tests/e2e/results/snapshot-prefix-view-20261031.txt`.

**Disposable builder and scale-gate follow-up, 2026-10-31:** only the protected
prefix builder now skips native redo during private reconstruction. An exclusive
file-version-4 scratch marker is synced, then its directory, before data creation;
normal opens and scratch reuse refuse it. Commands, ordinary catalog entry,
mutation, commit, redo and checkpoint APIs refuse the mode. Logical sequence and
applied C are preserved while native `committed_seq` and watermark remain zero;
archive export and publication keep their durable protocol. This does not change
the real members' native WAL or received-generation validation. Same-fixture A/B
changes native bytes/syncs from **2,105,053 / 71** to **80 / 1**, with identical
image checksum/sequence. Scratch data, live native/MVCC and pinned inputs remain.
Nine invariant mutations go red and sources are restored.

Current Fast/Safe each pass **605 / 1 skip**, format and C API included. Fresh
cluster/local/transfer/retention/checkpoint/lifecycle/upgrade and crash gates pass;
three-member upstream totals remain **109/1/32** and **132/15/111**, with no file
errors. The **4,097-ID / 4,096-capacity** recovery/checkpoint repeat also passes.

The scale harness now cancels driver/socket waits and sleeps at the reserve,
bounds failed disposal and retains complete hashed member logs before cleanup.
It preserves the first abort timestamp. Its original three and three new abort/
log invariant mutations fail, with restored controls passing. Long runs renew
the original retry/transaction sessions through cached requests; idle expiry is
not mistaken for snapshot loss. A stale-fixture budget and three controller
mutations guard that scope. History is checked after rollback and on the resynced
member after promotion, including the actual stored counter. The extended current
128 MiB run passes **89/89**, with three successful renewal rounds, no renewal
errors and maximum gap **60,163 ms** against the advertised **1,800,000 ms**.
Its promoted-receiver data assertion is fault-injected and mutation-checked.

A clean current **2 GiB** pilot ran without competing project compilers or heavy
gates, using serial forced jobs, three members and the unchanged **24 GiB** reserve.
The original run terminated **1 pass / 1 fail** during load after **25,600 rows**,
before any snapshot phase, with `Primary stepped down while waiting for
replication`. Its member logs reach term **27** with repeated rollback rebuilds.
Peak allocated fixture is **10,542,755,840 bytes**; this is not a completed 2 GiB
dataset. Its 1-second election/200-ms heartbeat settings come from the shared
harness; Node's production default is 10 seconds. Isolate the liveness fault on
one harness before changing that setting or attributing the failure to disposable
building, whose path had not run. Bulk RPCs share the heartbeat path and currently
use half an election interval as their timeout. The reduced diagnostic below
measures this path. Server.run already sets an unlimited async limit, so generic
Group.async portability concerns alone do not establish the observed cause.
All three complete log hashes and fixture cleanup are verified. One driver
disposal exceeded its bound and is recorded; the harness still saved evidence and
exited. The next scale attempt requires that investigation. Evidence:
`tests/e2e/results/snapshot-disposable-builder-20261031.txt`.

The reduced `tests/e2e/cluster-load-liveness.js` diagnostic uses the same binary,
three members on the project filesystem, 64-document/~4 MiB batches, majority
writes and the unchanged 1-second election/200-ms heartbeat settings. Automatic
snapshots are disabled. Its **256 MiB control passes 7/7**, with one election and
no rollback. Its **1 GiB attempt fails 1 pass / 3 fail** after **9,600 acknowledged
rows**, with ten elected-primary log events and one rollback before cleanup.
The first primary loses contact at roughly 110 MiB, so total dataset size alone
does not explain the difference. Process samples show filesystem waits around
the first timeout. A separate timing-only source copy captures both followers
syncing their journals for **989/1,000 ms**, while the leader's **500-ms** RPC
watchdog closes both sockets before durable replies arrive; it then steps down.
Journal-lock waits and timer-loop stalls also exceed 900 ms. This establishes
one failure sequence under the harness settings; no production fix or
default-10-second deployment result is established. The timing run finishes
**5 pass / 2 fail**: all **16,372 rows** are acknowledged and present on all three
members, but eleven elected-primary events and two rollbacks fail its liveness
assertions. Full reports/log hashes,
instrumentation scope and limits are recorded in
`tests/e2e/results/snapshot-load-liveness-20261031.txt`.

The follow-up separates authenticated stable-term contact from the durable
append/transfer workers and moves commit nomination off the timer. Contact is
accepted only for the already-known leader in the durable current term and
configured cluster, and never advances replicated/applied/committed progress.
The same 1 GiB load now passes **7/7**, with all **16,372 rows** on all members,
one election and no rollback. Election, heartbeat and RPC deadlines are unchanged.
Append RPC timeouts still occur; their retry cost remains open. A real
blocked-journal/nomination/partition gate passes **14/14** on Fast and Safe; six
focused and two live worker/timer mutations fail at runtime and are restored.
Full Fast/Safe each pass **608 / 1 skip** after initializing an existing bare-Node
test fixture's failpoint pointer. Cluster, snapshot, crash, upgrade and upstream
gates are refreshed; the rebuilt production binary is unchanged by that test fix.
Evidence: `tests/e2e/results/snapshot-heartbeat-20261031.txt`.

The clean **2 GiB** retry completes **89/89** on that exact binary, with the original
three-member workload, 1-second election/200-ms heartbeat, serial forced jobs
and 24 GiB reserve. No compiler/heavy project gate overlaps it. Both snapshot
rounds, restart, losing-branch rollback, wiped resync, exact history on a promoted
receiver and authenticated restart pass. The terminal report is
`.zig-cache/snapshot-scale/contact-history-2g-20261031.json`, SHA-256
`8cbd1f977c5e53fe6911c2e86686cda81e7a71294fca96bc515ca8e3bf2989af`.
The original exec terminates successfully and its fixture is removed. Evidence:
`tests/e2e/results/snapshot-contact-scale-2g-20261031.txt`.

Its completed load is **32,744 rows / 2,147,547,984 BSON bytes** in **304.880 s**,
and the first three snapshots finish in **76.107 / 78.221 / 77.931 s**. Foreground
writes continue without recorded errors, but their **10.553-second maximum**
during that round remains an operational-cost concern. Settled follower native
data files are **4.653 GB apparent / 4.280 GB allocated each**, versus the
primary's **2.295 / 2.165 GB**, despite near-live slab bytes and about 2 GiB free
ready on the followers. Prepared whole-batch extent reservation is a source-backed
packing hypothesis for this difference, not yet an A/B result. Preserve the
infallible publication reservation while investigating it; improving initial
packing alone would not close churn/defragmentation or the full space bound.
Evidence: `tests/e2e/results/snapshot-materialization-observation-20261031.txt`.
Both churn rounds complete **32,744 replacements** in **389.993 s**. Post-churn
snapshot builds take **121.832 / 124.834 / 120.249 s**, with a foreground maximum
of **17.853 s**. Sampled allocation peaks at **30,778,159,104 bytes** and RSS at
**8,816,877,568 bytes** across the fixture. Restart opens in **23.655 s**;
rollback/reconvergence takes **167.461 s**, wiped install/catchup **275.183 s**.
These are measured costs, not operating-cost or tens-of-GB acceptance.

The post-churn scratch data also reaches **4,653,084,672 apparent bytes**. A
disposable page-reuse implementation now reclaims dead slab windows
and promotes retired pages between complete entries, only in the private restoring
Engine with no durable root. Ordinary two-generation reclamation stays intact.
The fixture's data-file length changes **120,913,920 -> 50,331,648 bytes** with
identical portable checksum and sequence. Eighteen focused Safe checks, ten runtime
mutations and full Fast/Safe **613 / 1 skip** pass; current live/crash/upstream
gates are refreshed. The extended Safe **128 MiB** lifecycle also passes **89/89**,
including promoted-receiver history and authenticated restart. The clean Fast
**2 GiB** comparison now completes **89/89**, original exec **2746**, report
`.zig-cache/snapshot-scale/private-reuse-history-2g-20261031.json`, on binary
`0936511c28938fe829794ac5d54ecbfc551d3d532d42c606932ebb4c2368ce04`.
Report SHA-256 is `513687e2b6dc05272b199a2e0460075c4198580646b462238e6b8d608b94da68`;
the fixture is removed and no cleanup timeout is reported. Post-churn scratch
maximum falls **4.65 -> 2.30 GB**, fixture peak allocation **30.78 -> 28.71 GB**,
but foreground maximum rises **17.85 -> 21.27 s** in this single-run pair.
An open unlinked-image peak of **2.156 GB** is included in sampled allocation.
All lifecycle phases and receiver history pass; native layout, costs and full
scale/fragmentation acceptance remain open. Details:
`tests/e2e/results/snapshot-private-reuse-scale-2g-20261031.txt`.
See `tests/e2e/results/snapshot-private-reuse-20261031.txt` and the design review.
This is a continuation of the space/cost work, not completion of it.

**Next completion step: history safety, storage bounds and operational acceptance.**
The remaining order is:

The load-liveness fix has passed its partition gate and the clean contact-candidate
2 GiB lifecycle. The private-reuse run also completes 89/89 under the same
workload/timings; the comparison above establishes storage savings while leaving
foreground pauses unresolved. The queued packing verification starts only after
the original measurement process exits.
The follower batch-packing candidate now passes focused Fast/Safe and three
runtime mutations and is adopted into the worktree. Initial-load fixture file
length falls **75.5 -> 41.9 MB**, including checkpoint/reopen checks. Upfront
retry-command payload reservation also passes its focused controls and pre-fix
runtime mutation. Combined Fast/Safe each pass 619/1 skip and both server builds succeed. Current
CRUD/index/TTL, crash, cluster, snapshot and disk-full gates pass; upstream file
scores match the preceding run. The combined Safe 128 MiB lifecycle passes
**89/89**; scale controller **49210** now owns the clean Fast 2 GiB comparison,
PID/start **1232262 / 108436978**. Preserve that job. Details:
`tests/e2e/results/snapshot-packing-capture-gates-20261031.txt`. New scale
measurements, fragmented churn and remaining capture/history safety remain owed.

1. Verify and measure the follower-packing candidate, then address remaining
   scratch/live native layout, foreground pauses and append retry costs. The
   completed private-reuse comparison closes its pending 2 GiB observation;
   the lifecycle passes alone do not establish operational acceptance.
2. Finish bounded legacy recovery/migration, with live crash/rollback/resync
   and capture-fault checks. Establish the distinct migration
   incomplete-history 217 boundary. Preserve retained exact/incomplete replies;
   neither raising capacity nor guessing expiry from current wall time closes it.
3. Address the failed 20 GiB run's space/foreground disruption and obtain a complete
   current-source lifecycle measurement. Inspect file-by-file peaks,
   live data, native materialization/MVCC, retained/pinned tail, deleted inodes,
   temporary generations, RSS and foreground costs. Investigate the multi-second
   pauses and build/reopen costs exposed by the 2 GiB pilot before claiming the
   operational cost acceptable.
4. Measure default automatic/concurrent-job peaks and close the representation
   comparison on one harness. Finish the scale, compatibility and benchmark gates
   below; passing a serial portable-image run alone does not close the objective.

This is the continuation of the active snapshot work, not a new replication
milestone. Dynamic membership and additional aggregation stages remain separate.

**Progress review and recommended next major step, 2026-10-31:** source and git
history confirm that Claude's replication work is already present: `cd311ec`
implements Raft members and `7102b8e` connects prepared document application; both
commits carry Claude co-author trailers. The current worktree also connects
automatic snapshot creation, asynchronous received-image installation and native
checkpoint maintenance in `Node.start`. The remaining task is to **finish and
accept operationally bounded snapshot replication**, rather than start P4 again.

At **2026-10-31 02:57 Moscow time**, the same existing 20 GiB job was running
post-churn snapshots with no reported failure. It loaded **21,474,889,566 BSON
bytes / 327,431 rows** and completed **327,430 replacement rows** across two
churn rounds in **2,247.751 seconds**. Its sampled peak allocated fixture space
was **280,477,736,960 bytes across three members** at that observation. Its
harness PID/start identity and all three child parent identities were verified
in the native process namespace; binary, harness and metrics hashes still match
the launch record. This is partial evidence, not a completed lifecycle gate.
No server rebuild or competing heavy runtime gate was started for this review.
Evidence: `tests/e2e/results/plan-progress-20261031.txt`.

That earlier observation is superseded by the original job's terminal result at
**2026-10-31 04:04 Moscow**: **23/1**, reserve breach, **355.7 GB** peak allocated
fixture files, with later lifecycle phases unreached. The original harness
cleaned its fixture; `snapshot-scale-20g-progress-20261031.txt` records the final
report hash and the preserved component inventory. A subsequent run must fix
the excessive copies/temporary materializations and measure its cost rather
than lower the reserve or count the partial run as acceptance.

Acceptance for this next major step requires durable session-history integration
and legacy recovery, the distinct incomplete-history boundary, the completed 20 GiB lifecycle,
default automatic/concurrent-job space and foreground-cost measurements, the
same-harness committed-COW/immutable-image comparison, and refreshed compatibility
and benchmark evidence. The 2 GiB pilot's **11.3-second** and the current 20 GiB
first round's **103.2-second maximum write latency** make investigation of pauses
part of that work; the latter overlaps other workloads and needs a clean follow-up.
Once these gates close, the
recommended next major step is the **stable v0.1.0 release track** below: verify
the installed service lifecycle, resolve the accessible distribution channel with
the human, and gate/sign a release candidate. P3's remaining aggregation stages
can follow; they do not resolve the measured replication operating costs.

**Design and measurement still owed**, building on
`docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md` §5 and
`docs/P4_CLUSTER_DESIGN_REVIEW.md` §6. Compare a pinned committed COW root against
an immutable snapshot generation on one harness; the existing pager does not
already provide persistent snapshot pins. Specify the exact committed anchor,
base publication and directory-fsync order, safe prefix retirement, restart and
rollback recovery, snapshot transfer, concurrent catch-up and lagging-member
resync policy in the implementation above, then close the remaining representation
and scale measurements. A working checkpoint containing
uncommitted writes must never become the committed base.

The proposed scope and acceptance gates are:

- **Safe base and prefix retirement.** Crash and mutation checks at every
  publication/retirement boundary prove that the committed base and retained
  tail always reconstruct required committed state. No page reachable from a retained
  base may be reused; required history is never discarded to satisfy a limit.
- **Snapshot plus tail for recovery and initial sync.** A wiped member and a
  member behind the retained window install a validated base, then catch up while
  writes continue. Preserve collection UUIDs, indexes, credentials/grants, the
  cluster clock and safe retry/committed-transaction history. Interrupted installs
  and losing branches must recover before serving.
- **Honest history boundaries.** Retain exact retry replies where available and
  explicit incomplete-history markers otherwise: the reference's 217 must replace
  reexecution of an old successful write. Stream tokens outside available history
  still answer 286. A durable change-stream window is separate work unless the
  review explicitly includes and gates it.
- **Measured bounds and regression gates.** Demonstrate repeated compaction under
  sustained writes without journal growth proportional to total lifetime history;
  account for live data, retained tail, pinned pages and temporary generations.
  Measure snapshot creation, rollback and resync at tens-of-GB scale, plus the
  same-harness write-throughput/latency cost. Run Fast/Safe, the applicable e2e and
  crash gates, cluster.js, upstream replica-set retryable writes/transactions,
  scorecard and benchmark comparisons. Commit the measurements with the work.

**Close-out, 2026-11-05/06** (measured on `ada38ee` plus this work, binary
`c5ef7ee0...` built as `.zig-cache/ab/d`; re-gated after rebasing onto `1d8f105`:
Fast unit suite, cluster 84, cluster-snapshot 60, cluster-retry-flush 8):

- **History safety closed.** A command flushed in several journal entries lost its
  completed statements if the leader died between entries, and the successor ran
  them again (E11000 on an ordered `insertMany`, reproduced). Flushes now carry them.
  A capture failure in cluster mode rolls the member back and answers 11602 instead
  of journaling writes without history. v1 legacy history at capacity reaps as
  a v1 member did. No path loses history any more, so the distinct 217 has nothing to
  mark; the legacy torn statement keeps 5637601. Gate
  `tests/e2e/cluster-retry-flush.js`; details in the design review, "History safety
  closed".
- **Pauses attributed and reduced.** The checkpoint gate is not the cause (≤1.4 s);
  journal fsyncs wait behind other members' unsynced image writes on the shared
  disk. Paced image fsyncs and write-back before the checkpoint gate are adopted on a
  four-way A/B (all 89/89): first-round write maximum 22.9 -> 3.9 s, post-churn
  23.6 -> 11.0 s, ≥500 ms gate holds 179 -> 22. The builder's unpaced scratch
  write-back and ~1 s follower fsyncs remain.
  `tests/e2e/results/snapshot-pauses-ab-20261106.txt`.
- **Default automatic jobs measured, not solved:** 89/89 and 19 installs, but
  +35% peak space, a 24 s checkpoint fsync and a 22.9 s write maximum while all
  three members build at once on one disk.
  `tests/e2e/results/snapshot-automatic-2g-20261106.txt`.
- **Representation decided: the immutable image stays.** On the same run a pinned
  COW root would withhold ~2.03 GB against the 2.15 GB image, so space does not
  decide. A leader cannot take a pin, and a wiped member still needs an exporter.
  `tests/e2e/results/snapshot-representation-20261106.txt`.
- **Gates refreshed on that binary:** Fast/Safe unit suites, cluster 84,
  snapshot/transfer/retention/checkpoint 60/60/54/32, crash and generation gates, cfo
  16/16 and 17/17, e2e and crash pair, retryable 22. Upstream is unchanged:
  retryable 109/1/32, transactions 132/15/111, change streams 23/21. The scorecard
  is identical at 272/33/182, and the benchmark shows no MultiforaDB regression.
  `tests/e2e/results/snapshot-history-closeout-20261106.txt`,
  `bench-20261106-004355.txt`. mongosh-smoke was not run (no mongosh on the host).
- **20 GiB lifecycle completed: 89/89.** Every phase ran on that binary in 7.3 h:
  load, both rounds, churn, restart, rollback from image plus tail, and wiped resync,
  where the receiver installs the leader's image, is promoted and keeps exact
  history. Then authenticated restart. Peak allocated space was 238.6 GB across
  three members (~3.7x live per member) with 133.5 GB still free over the reserve;
  the 2026-10-31 run breached at 355.7 GB. Write p50 was 68-134 ms; maxima during
  builds were 5.7-9.0 s, all journal fsyncs on the shared disk. The first attempt
  stopped on the harness's own sample cap (now thinned, not fatal).
  `tests/e2e/results/snapshot-scale-20g-20261106.txt`.

**Acceptance, item by item** (the list above, unchanged). Durable session history
and legacy recovery: done. The 217 boundary: settled, no path produces it. Capture
faults and partial flushes: gated. The 20 GiB lifecycle: completed. Default
automatic/concurrent-job space and foreground cost: measured. Committed-COW vs
image: compared on one harness and decided. Scorecard and benchmark: refreshed.
The multi-second pauses: investigated, which is what the list asks. They are
attributed to journal fsyncs behind other members' I/O on the shared disk, and
the two largest causes are fixed. What that investigation leaves
is measured, not solved, and is recorded here without being called acceptable:
concurrent automatic builds (+35% space, 24 s fsync stalls on one disk), the
scratch builder's unpaced write-back, ~1 s follower fsyncs during builds, write
maxima of 5.7-9.0 s during 20 GiB builds, and the ~0.5 s journal-fsync-bound
4 MiB majority batch that predates this work. Every item was re-measured on the
committed source `01865a2` (this work rebased onto the database lock): the 20 GiB
lifecycle 89/89 again, all regression and upstream gates, the scorecard
byte-identical and the disk benchmark within run spread
(`snapshot-scale-20g-20261106.txt`, `bench-20261106-225922.txt`).
The human decides whether those costs block the stable v0.1.0 track that PLAN
recommends next.


**Stable v0.1.0 is a separate release track:** the exact installed systemd
system-account lifecycle remains unverified, an accessible distribution channel
needs the human's decision, and the stable candidate needs its own fresh gates
and signed artifacts. P4 and this follow-up were not requirements of the original
standalone/embedded release bar. P3's aggregation tail remains open; dynamic
membership, concurrent leader writes and native TLS are not silently added to
the snapshot scope.

### v0.1.0 — the release bar, and what the version number is for

*Decided 2026-08-17, when the question "what besides TLS does v0.1.0 need"
turned out to have no document to answer it from.*

**The finding that came first: v0.1.0 was not defined anywhere.** Every
occurrence of `0.1.0` in this repository is a placeholder in an example —
`install.sh`'s `--version 0.1.0` usage line, `AGENTS.md`'s
`tools/release.sh 0.1.0`, the symlink illustration in
`docs/DISTRIBUTION_DESIGN_REVIEW.md` §5. Nothing said what the version would
contain. Version numbers had been running as release-engineering patches
(0.0.1 shipped the installer, 0.0.2 fixed an error message and a stray
literal) on a track entirely separate from M0–M9 and P0–P4, and nothing tied
the two together. So the number could not mean anything to a reader, and this
section exists to give it a meaning before it is published.

**The bar: v0.1.0 is the first version that may be deployed.** Not
feature-complete against mongod — the compatibility rows measure that
separately and will keep moving for a long time. Deployable: a server that can
be bound to something other than loopback and left running, by someone who is
not its author. That is this phase's own stated subject, "the safe to run
part", so the bar is the phase's, applied to a version number.

**Why the bar is not "TLS".** Because the compatibility work measured one
thing — *does this server answer what mongod answers* — and answered it well,
which makes it easy to mistake for readiness. Audited against the deployment
bar instead, TLS is roughly a sixth of the work, and three of the gaps beside
it each block a network deployment on their own:

- **P2, authorization, is not a refinement of P1 — it is half the point.**
  M7 refused roles rather than storing ones it would not enforce, which was
  right, and leaves every authenticated client root. TLS without it secures
  the channel to a server where the distinction between users does not exist.
- **One client can wedge the server, and nobody can see it or stop it.**
  `server.zig`'s accept loop takes `async_limit = .unlimited` — deliberately,
  for a reason its comment records, and with no cap the consequence is a
  thread per connection and no bound on connections. There are no socket
  timeouts, so a connection that sends nothing holds a thread forever.
  `maxTimeMS` is accepted and ignored. There is no `currentOp` and no
  `killOp`. Each of those is reachable *before* authentication.
- **There is no way to take a backup.** D6.6 named a `backup` command as a
  thing the layout must not block, and it was never built. D6.6 also records
  why the absence is not neutral: *raw file copies are not consistent while
  the checkpoint lags*. So the obvious procedure is quietly wrong, and the
  README does not mention backups at all.

**And the class of bug this project already has a rule for, found in its own
operational surface.** Amendment A6 says an unimplemented construct is refused
rather than answered with a plausible-looking nothing, and it has been applied
to collation, to the aggregation accumulators, to `let`, to
`readConcern`/`writeConcern`, to `local.oplog.rs`. It has never been applied to
the commands an *operator* asks. `getCmdLineOpts` answers a hardcoded
`dbpath: "multiforadb.log"` and `port: 27017` whatever was passed.
`serverStatus` answers a hardcoded `host` and a `connections.current` that is
the monotonic connection counter rather than the live count, so it only ever
rises. `hint`, `allowDiskUse`, `comment` and `bypassDocumentValidation` are
accepted and dropped — appearing nowhere in `src/` at all. These are the same
lie the milestones spent themselves removing, told to whoever is holding the
pager at 3am, and v0.1.0 is where they stop.

**What is in, grouped by what it buys rather than by subsystem.** The full
breakdown, with file references and the gate each owes, is the working
document; the rows are: LICENSE and the release hygiene around it; P1 TLS;
P2 authorization; the peer address the server never learned; connection caps,
socket timeouts, `maxTimeMS`, `currentOp`/`killOp`; a signal handler and a
clean shutdown, which the server has never had; structured logging in place of
108 `std.debug.print` calls; the honest operational answers above; a backup
procedure; and a written statement about on-disk format compatibility.

**Done so far, and two of them cost a correction each.** The connection ceiling
and the handshake timeout (`--max-connections`, `--handshake-timeout-ms`); the
live connection gauge, which fixed `serverStatus.connections.current` reporting
the monotonic total; the abandoned-transaction abort and the idle-session reap,
the latter calling a `sweep` that had existed since M4.5 with no production
caller at all; the refusal to start with `--auth`, no users, and a network bind;
and `maxTimeMS`, honoured across sixteen sites with every refusal code measured
against mongod 8.3.7 side by side.

Two things that argument got wrong, recorded because the reason is the useful
part. **The ceiling cannot go on `async_limit`**: past it `groupAsync` runs the
handler inline on the accept fiber, and an inline task is additionally invisible
to the group and not cancelable at all, so the bound would have cost more than
it bought. And **`SO_RCVTIMEO` is unusable** with `std.Io`, which treats the
`EAGAIN` it produces as a programmer bug and panics in Debug — the idle reaper
is a fiber calling `shutdown(2)` instead. A third: the plan predicted the pinned
scorecard would move once `maxTimeMS` stopped being ignored. It did not move, by
a single byte, because the runner rewrites `maxTimeMS` from CSOT `timeoutMS` and
§6 already records that as the one assertion it declines to make.

**Two of those are done, and the smaller one was hiding the larger.**
`client_desc` was the literal `"127.0.0.1:0"` on every connection, which made
`whatsmyuri` answer a fixed string — a cosmetic bug, and the reason a real one
could not be seen. mongod's first-user exception is the *localhost* exception:
with `--auth` and an empty user table, `createUser` is allowed without
credentials, from loopback and nowhere else. This server had implemented every
part of that except the localhost, because the dispatch had no address to test
— so `--auth --bind 0.0.0.0` gave its first admin account to whichever client
on the network connected first. `server.zig` now calls `getpeername` on the
accepted socket (a `std.posix` reach against the house style, with the same
"there is no `std.Io` way to ask" justification `pager.zig` records for its
own), and dispatch tests `ctx.client_is_loopback`. Loopback is the whole of
`127.0.0.0/8`, `::1`, and the v4-mapped form a dual-stack listener sees; a
`getpeername` that fails is *not* loopback, so an unidentifiable peer gets no
privileges. Covered by a unit test that asserts the refusal, the loopback
success, and that the exception is spent once a user exists — mutation-checked
by deleting the conjunct, which turns the first assertion from 13 to null.

**That last one is a decision, not a task, and it is the one most likely to be
skipped.** `pager.zig` checks its format byte for strict equality and answers
`InvalidDataFile` otherwise — the same error as corruption, through an
`open_failed` path that only knows how to explain `FileNotFound`. There is no
migration tool and no dump/restore, so the first format bump strands every
database written before it. Below 0.1.0 that was fine because nothing was
promised. At 0.1.0 it has to be one of: the format is stable from here, or
there is an upgrade path, or the release says in plain words that it is
neither. Saying nothing is the option that is not available, because a version
number that reads as a commitment is itself a claim.

**What is explicitly out, named so it does not resurface as a surprise.**
P4 replication (larger than M0–M9 together, and A9 recorded that the
advertisement does not depend on it). Windows (§6's one remaining `(open)`
row; a compile failure, not a packaging gap). P3's tail. `explain`, which is
not implemented and — alone among the gaps — is not even listed in the
README's own "Not (yet) implemented". `collMod`, tailable cursors, ICU
collation, geo/text/wildcard indexes, snappy and zstd, a query profiler. And
per-page data checksums: the header and both watermark slots are hashed,
B+tree pages and the document slab are not, so corruption inside an extent is
undetected — a real gap, recorded here rather than fixed here.

### The TLS decision: a gateway, and why the objections to it did not hold

*Decided 2026-08-18, after being asked how TigerBeetle solves the same problem.*

**TigerBeetle does not solve it — it scopes it out.** Measured from the source
rather than from reputation: no TLS code in the repository, no TLS issue by
title, TLS between clients and replicas sitting on the roadmap (issue #259). The
documentation is explicit — *"You should never allow untrusted users or services
to interact with it directly"*, *"TigerBeetle does not support authentication"* —
and the recommended architecture puts a stateless gateway in front to do authN,
authZ and TLS, with the database behind it on a trusted network.

**Two objections to copying that were raised here and neither survived checking.**
Recorded because the checking is the useful part:

- *"Without TLS, passwords cross in clear."* **Not so.** SCRAM does not transmit
  the password — `src/scram.zig:8-12` says so and it is correct. An eavesdropper
  gets the salt, the iteration count and a nonce-bound proof, which is an offline
  dictionary attack, not a handed-over credential. The one place a password does
  cross is `createUser`'s `pwd` (`src/commands.zig:3913`). This row's own P1 text
  said "every credential", and that was this plan overstating its own gap.
- *"MongoDB drivers require TLS."* **They do not.** Plain `mongodb://` is
  ordinary; only `mongodb+srv://` defaults it on. A driver connects with
  `tls=true` to the gateway and the gateway speaks clear to the database, which
  is how pgbouncer fronts Postgres.

**What genuinely does not transplant is one specific interaction, and it is with
something built two commits earlier.** `client_is_loopback` is what restricts the
first-user exception, and a gateway on loopback makes *every* client look like
loopback — so the hole closed by the `getpeername` work reopens through exactly
the deployment being recommended. Detecting the proxy is not available: the
MongoDB wire protocol carries no forwarded-for. So the dependency on the address
is removed instead — the plan is `--bootstrap-user` at startup, and the shipped
stopgap was a **refusal to start** with `--auth`, an empty user table and a
non-loopback bind. That did not close the window: the recommended gateway runs on
the same host and forwards to loopback, which the refusal allowed.
**`--bootstrap-user` landed (2026-11-02)** for the standalone server: with
`--auth` and no users it creates the named user (root on `admin`, password from
`MULTIFORADB_BOOTSTRAP_PASSWORD`) before listening, refuses to start without
it, and no unauthenticated `createUser` remains. A replica set member, whose
first user is a replicated write it cannot make before the set exists, takes the
same flag as a *login*: root on `admin` while the set has no users, held by the
server rather than the Engine so it works before `replSetInitiate`. Neither
`replSetInitiate` nor `createUser` is accepted unauthenticated any more.

**Why in-process TLS was deferred rather than built.** Three reasons, in order of
weight. The only pure-Zig candidate, `ianic/tls.zig`, declares
`minimum_zig_version = 0.17.0-dev` on main and has **no tags at all**; a
compatible window exists (`fe60069`, 2026-04-15, "upgrade to zig 0.16.0";
`5452baf`, 2026-05-11, still min 0.16) but adopting it means vendoring an
unlabelled three-month-old commit and maintaining the fork. It would be the
project's first external dependency, and cryptography is the worst category for a
first. And `install.sh --build-from-source` fetches a source archive from Gitea
and runs `zig build`, so a `build.zig.zon` dependency would add github.com to the
install path. The row returns when the project moves to 0.17, or when tls.zig
lands in std — its author is upstreaming it.

**What ships instead**: the deployment model stated in `README.md` and
`SECURITY.md` rather than implied, and a startup warning on a non-loopback bind
naming what crosses in clear. A supported configuration is only supported if the
person running it knows they are in it.

### What the v0.1.0 row still owes, and why each is not simply unwritten

The operational pieces and **P2 authorization are implemented**. Deployment
verification was revisited on 2026-10-13:

- **Docker is exercised on Linux x86_64**: 25 checks cover a fresh named volume,
  the non-root writer, clean drain, crash recovery, data and unique indexes.
  `/data` ownership and a build context containing local data/cache files were
  corrected. The systemd unit passes `systemd-analyze verify` with a staged
  executable. A disposable user service using the shipping hardening/limits
  passed restart/checkpoint, SIGKILL recovery and clean stop; the exact named
  system-account installation remains unverified. TLS termination through a
  restricted HAProxy container passed trusted-CA SCRAM/CRUD and rejected an
  untrusted connection. Stopped-file backup/restore retained data, indexes,
  credentials and grants. The launchd plist passes `plutil -lint`.
- **CI has a registered runner**: run 1873 executed commit `6bb1ee5` and failed
  downloading Zig, before running tests. Compiler downloads now have bounded
  retries and caching. Run **1908**, commit `b276ade`, completed successfully:
  fast/safe units, server build, C API differential, driver e2e and crash
  recovery. Run 1894 exposed an eager `Group.async` dependency deadlock on the
  unit runner; the concurrency tests now require `Group.concurrent` and test
  with an async pool limit of zero. This closes the hosted-CI verification item.
- **Signing is exercised for beta**: the human selected the existing hardware
  SSH key. The tag and `SHA256SUMS` are signed, with the manifest bound to the
  `multiforadb-release` namespace. `install.sh` accepts one independently
  configured SSH public key and refuses a missing signature/verifier, another
  signer, another namespace or tampering. Minisign and GPG remain available.
  A public key served by the release host is not an independent trust anchor;
  obtaining it by another route remains the operator's job.

- **The repository is now private**, confirmed through authenticated Gitea API
  access. Anonymous repository/release API requests return 404. The installer
  instructions' public-distribution assumption needs an accessible release
  channel; repository visibility is a human decision, not an automatic fix.

**A release-blocking authentication bug was reproduced and fixed in this audit.**
The M7 user table never reached the checkpoint catalog, despite its design
requiring that. Checkpoint truncated its only durable log records; a clean
restart could therefore erase every account and reopen the first-user exception.
The new optional trailing catalog section stores credentials and role bytes
inside the catalog checksum. User mutations exclude checkpoint through both the
WAL append and the table update. Empty collection catalogs also restore their
watermark sequence; testing for `dbs.count() > 0` was not a valid loaded-image
test. The regression fails before the fix and when the user section is omitted;
the real-driver auth gate adds clean checkpoint/restart checks. Already-truncated
user records cannot be reconstructed by this fix.

*Both of the two things this paragraph used to say were not built now are.*
`--config` reuses the argument parser over the file's tokens, so the file and
the command line cannot drift apart; and SIGTERM/SIGINT drain, checkpoint and
exit, which took a 1.35 MB log to 16 bytes in the measurement and left all
40,000 documents intact. A `shutdown` *command* was considered and declined:
until P2 exists, a wire command that stops the database is one any client can
send.

**Sequencing, where it differs from the P-row order and why.** Resource
control comes *before* the TLS code, not after. The server is already
exhaustible by an unauthenticated client, and a TLS handshake makes a
connection more expensive to establish, not less — landing P1 first makes that
row worse before it makes it better. The peer address and the loopback gate
come next because they are small and the gate closes a live hole. Then P1,
then P2 in the order this plan already argued for. The rest is independent.

### Bug found by the spec harness: `$sort` in an aggregate crashes the server

**Severity: remote, client-triggerable heap corruption. Present at `86c6283`.**
Fix this before anything else in M0.

In `commands.cmd_aggregate`'s `$sort` stage, the branch that materializes a
not-yet-materialized stream builds its list with the *reply arena* and then
hands it to `trees`, whose `defer trees.deinit(ctx.gpa)` frees it with the
**gpa**:

```zig
var all: std.ArrayListUnmanaged(*const bson.Document) = .empty;
for (offs.items) |off| try all.append(arena, try doc_tree(arena, coll, off));
trees.deinit(ctx.gpa);
trees = all;            // arena-owned buffer, gpa-freed at scope exit
```

So the list buffer is freed by an allocator that never owned it. macOS malloc
catches it and aborts (SIGTRAP, exit 133) with no panic text, which is why the
symptom reads as "the connection closed":

```
  faulting thread:  mfm_free  <-  Allocator.rawFree
                    <- array_list.Aligned(*const bson.Document).deinit
                    <- commands.cmd_aggregate
```

Trigger: **any pipeline with `$sort` and no preceding `$group`** — e.g.
`aggregate([{$sort: {x: 1}}])`. With a `$group` first, the stream is already in
tree form, the branch is skipped, and nothing happens. Every existing e2e
aggregate case happens to sort *after* grouping, which is exactly why this
survived: `e2e.js` and `e2e6.js` both use `$match + $group + $sum + $sort`.

Fix: allocate the list with `ctx.gpa` (the `*const bson.Document` values may
stay in the arena — it outlives the command; it is only the ArrayList's own
buffer whose allocator has to match its `deinit`). Add an e2e case for a bare
`$sort` pipeline, and mutation-check it by restoring `arena` on the append.

### Bug found by the spec harness: a nameless command leaked the catalog lock

**Fixed. Severity: permanent denial of service, remotely triggerable by an
ordinary query.** This one blocked the M0 scorecard outright and cost three
invalid baselines.

`dispatch` resolved the namespace *after* taking the catalog lock and bailed
with `orelse return` when the collection name was missing. A plain return runs
neither the `errdefer` nor the explicit unlocks, so the lock was held — shared —
for the life of the process. `db.aggregate(...)` reaches it: that sends
`{aggregate: 1}`, whose value is not a string.

Worth understanding how it hid, because the shape recurs: a leaked *shared* lock
is invisible to readers. `ping` and `listDatabases` kept answering in
microseconds and an external prober saw `ok 15ms` straight through the hang, so
the server looked healthy. Only a write needing the catalog exclusive to create
a collection blocked — so the damage appeared one command later, on a different
connection, as a client-side timeout with nothing linking it to the cause.

What actually found it: the driver's own command log, showing an insert sitting
for exactly `socketTimeoutMS` against an idle engine.

Namespace resolution now happens before any lock is taken. Two lessons kept in
`tests/spec/README.md`: a responsive server does not exonerate the engine, and
probe with the operation that is stuck rather than with `ping`.

### Bug found by the spec harness: unacknowledged writes corrupt the connection

**Fixed** (in M0 rather than M1 as originally recorded — it is a correctness
bug, not a missing feature, and it is a handful of lines).

`wire.Message.flags` is parsed and stored but **never read**. A driver sending
an unacknowledged write (`writeConcern: {w: 0}`) sets `moreToCome` (bit 0x2)
on the *request* and does not wait for a reply; the server replies anyway, so
that reply sits unread in the socket and every later command on that
connection reads the wrong one. Reproduced end to end:

```
acknowledged insert:                     ok
unacknowledged insert returned:          {"acknowledged":false,"insertedId":2}
next command on same connection FAILED:  MongoUnexpectedServerResponseError:
                                         BSON element "cursor" is missing
```

`countDocuments` read the stale `insert` reply. So `w: 0` — a normal
performance choice — breaks a connection on first use, and it is invisible to
the existing e2e suites because none of them use it.

Fixed by suppressing the reply when `flags & 0x2` is set on an OP_MSG request:
the command still runs. The e2e case pins `maxPoolSize` to 1, since with a
larger pool the driver may hand the next operation a different connection and
hide it.

### What the harness was worth

Its first honest run — after the two bugs above and two genuine leaks in the
runner itself — reports **131 pass, 161 fail, 195 skip** over 175 files, with
zero timeouts. Before the catalog-lock fix the same suite reported 45 passes:
that gap is the measure of what one leaked lock was hiding, and of why a
scorecard is only worth committing once it disagrees with nothing that passes in
isolation.

The remaining failures are real work, and they cluster usefully: update-operator
gaps (`bad update`, `update must be a document` — M3), unimplemented commands
(`distinct`, `$merge`, `$out` — M2/M3), and result-shape mismatches in
`bulkWrite`/`insertMany`. That list, not the total, is the milestone backlog.

All three named commands have since landed: `$out`/`$merge` in M2, `distinct`
as M3's first commit, and the `arrayFilters` cluster (14 cases) with M3's
positional operators. The backlog the same grouping gives today is the
`findOneAndUpdate`/`findOneAndReplace` shapes (~10), pipeline-form updates
(~10), and `create-null-ids` (6).

---

## 4. Ground rules (inherited and new)

From ROADMAP.md, still binding:

- **Measure A/B on one harness. Do not trust the model.**
- **Mutation-check any test guarding an invariant** — break it and confirm
  it goes red.
- **The index invariant is absolute**: an index only generates candidates;
  the full filter is re-applied afterwards. Over-approximating is slow;
  under-approximating is a wrong answer.
- **The database must always open**: replay never refuses to start over
  recoverable damage.

New for the mmap era:

- **The checkpoint never describes a state ahead of the durable log
  tail.** Watermark advancement is the last step of the checkpoint
  protocol, after the data-file fsync.
- **No page below the stable mark is ever stored into.** Everything else in
  the crash story is downstream of this one rule (Amendment A1). It is
  enforced structurally by routing every writable page access through a
  copy-on-write accessor, and mechanically by `mprotect`-ing the stable
  prefix read-only in ReleaseSafe and test builds so a missed COW segfaults
  in the suite instead of corrupting a database silently.
- **A checkpoint never renumbers slab offsets.** Index leaves hold physical
  offsets; only a full rebuild may move documents, and it rebuilds every
  index in the same pass.
- **Index entries carry a slab offset, not a document id** once the docs
  map is dropped (Amendment A3).
- **Write-then-extend discipline** for mmap: ftruncate before touching new
  pages; never fault past the end of the mapped file (SIGBUS protection).
- Replay idempotence of `apply_record` is a *tested invariant*, not an
  assumption — it is what makes a lagging checkpoint safe.
- **`Engine.seq` is restored on open** as `max(watermark.seq, max replayed
  record.seq)`. M0 fixed the earlier restart-at-zero behavior; without that
  restoration a watermark would silently discard later records.
- **A log rewrite never emits a record whose seq is ≤ the data file's
  watermark**, or the next open discards it. The pre-M0
  `compact_snapshot_coll` stamped every re-emitted record with the live
  `self.seq`; M0 replaced that path with a rebuild and an empty log.

---

## 5. Milestone 0 — work breakdown (where the next session starts)

The original eight-step list is refined into the ordered commit sequence
below (same work, sequenced so that **`zig build test` in ReleaseFast *and*
ReleaseSafe plus the e2e matrix stay green at every commit**). Steps 2-5
exist to shrink step 11, which is otherwise the one unavoidably large
change.

The data file's own format is recorded in `src/pager.zig`'s header comment,
in the style of the log format at the top of `src/storage.zig`. Its shape:
an array of 4 KiB pages with a single tail-bump extent allocator — page 0
the file header, pages 1-2 the watermark double buffer, pages 3.. data. D6.1
called for a region table, but the region count is dynamic and unbounded
(one node arena per index, one slab per collection), and N contiguous
regions cannot all grow at the tail. With extents there is exactly one
growth path, therefore exactly one place where the write-then-extend
discipline lives, and `ls`/`du` stay honest for D6.6's backup story.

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
| 10 | the doc slab lives in the data file | offsets become absolute; the reservation moves ahead of the log append. **First measurable point: A/B bulk-insert throughput and RSS here, before the rest depends on it** |
| 11 | node arena and overflow live in the data file | 11a overflow, 11b node pages + the id→page table |
| 12 | copy-on-write above the stable mark; two-generation free list | inert while the stable mark is 0, so testable in isolation first |
| 13 | checkpoint + watermark; open from the checkpoint; restore `Engine.seq` | log **not** yet truncated, so full replay stays a live safety net and both paths are exercised |
| 14 | truncate the log after a durable checkpoint | the safety net comes out in its own small commit |
| 15 | `compact` becomes a data-file rebuild | `compact_snapshot_coll` deleted; same tmp+rename+retry shape |
| 16 | drop the docs hashmap | original step 7 |
| 17 | gates | D7's six items; churn gate per amended D6.2 |

All seventeen commits are landed. Both harness fixes that were prerequisites
for the gate rather than the work are in: `bench-run.sh` no longer copies its
report over `bench-latest.txt` after a degraded run (it used to, so the
baseline being defended could be clobbered), and the four B+tree dev harnesses
(`spill.zig`, `spill2.zig`, `stress.zig`, `fuzz_split.zig`) now have a
`zig build fuzz` step — they were in no build step, so `zig build test` could
not notice an API break in the one place that fuzzes splits and >1 KB keys.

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

Two of those need reading rather than a tick.

**D7.4** hoped for ~1.3x of live data and settles at 1.65x (delete-heavy) to
2.47x (update-heavy), flat in both cases. Before the gate's own findings were
fixed it was 4.1x and *climbing linearly* — nothing was being reclaimed at
all. The gate's stated purpose (amendment A2) was to decide whether doc-level
free lists are needed after M0, and the answer is yes, in M1: a rebuild needs
a whole second copy of the live data before the first can be freed, so
rebuild-only reclamation cannot reach 1.3x however it is tuned. What M0 owed
was a bound, and there is one.

**D7.5** says "no phase8 row regresses". Bulk insert throughput regresses
24%, reproducibly (732 → 555 MB/s). That is risk 1 as written: document bytes
now reach the disk uncompressed in the data file on top of the LZ4 log, and
that writeback bandwidth is new. Every other row is inside this machine's
run-to-run spread, which two consecutive runs of the same binary showed to be
27-51% on the sub-10 ms rows — so the gate is met for the read and latency
rows and not for bulk load. `createIndex` improves 62%, also reproducibly,
from the same change.

### What the gates found

Five bugs, none of which any unit test or e2e suite had reached, and four of
which need either a long-running workload or a second concurrent writer to
appear at all:

1. The compaction trigger had been dead since commit 14 — it gated on
   `log.data_bytes`, and truncating the log at every checkpoint zeroes that.
2. `page_mut_cow` asked `p >= stable_pages`, which is false for a recycled
   page, so every write to one copied and freed it again.
3. First fit let copy-on-write's one-page requests shave the extents the doc
   slab needs, so the free list drained every generation.
4. A rebuild's freed space took two unrelated checkpoints to become reusable,
   so the next rebuild grew the file instead of reusing it.
5. `reserve_pages`' promise was a single counter on the pager, and two upserts
   on different collections release it independently — so the first to finish
   revoked the second's promise mid-write. This aborted the server at four
   concurrent clients on the first concurrent benchmark since the data file
   landed. Risk 3, whose mitigation (private pre-allocated runs) was listed in
   this document and never built.

The lesson worth carrying into M1 is the shape of 1-4: every one is a
*reclamation* bug, invisible to any test that does not run long enough to
reach a steady state. The unit suite proved each mechanism works once. Only
the churn gate showed that none of them worked twice.

A compatibility gap also surfaced, out of M0's scope: `update.apply` rejected
any update document whose first key was not `$`, so `replaceOne`,
`findOneAndReplace` and `bulkWrite`'s `replaceOne` all failed with "bad
update". Fixed straight after the gate rather than deferred to a milestone,
since it was small and the scorecard put a number on it (below).

### After the gate, before M1: two CRUD corrections

Not milestone work — both came out of the gate run and were cheap enough that
deferring them would have cost more in explanation than in code.

**Replacement-style writes.** MongoDB decides operator-vs-replacement on the
update document's first field; a replacement replaces every field except `_id`,
which is immutable. Also refuses two options rather than ignoring them: `multi`
with a replacement, and `sort` on an update spec (a MongoDB 8.0 addition —
ignoring it would silently write a *different* document than the client asked
for). Took the scorecard from 131 pass / 161 fail to 161 / 131, sixteen files
improved, none regressed.

**`nModified` counted every write.** MongoDB counts a document as modified only
if the update altered it, and writes nothing when it did not. Decided in the
engine, where the document is already serialized and the check lands before the
log append, so a no-op now costs no log record, no fsync and no garbage. That in
turn exposed `_id` not being stored first: MongoDB moves it to the front
whatever order it arrives in, and the Node driver appends a generated `_id`, so
replacing a document with itself was a byte-level change. 163 pass / 129 fail.

The pattern worth noting for M1: both were found by *running* the suites, not by
reading them, and the second was only visible because the first stopped masking
it.

### Before the free list: eight bugs the M1 design work turned up

The doc-level free list multiplies traffic through exactly the reclamation
paths, so those paths were read closely before anything was built. Three of the
eight were found that way, by reading. Five were found by the tests written for
the other three — the same lesson M0's gate taught, arriving one milestone
early: a reclamation bug is invisible until something runs long enough, or
concurrently enough, to reach the state that exposes it.

1. **`write_freelist` counted its entries before allocating its own pages.**
   The allocation goes through `take_free`, which `swapRemove`s an exact-fit
   entry, so the loop wrote one entry fewer than the count it had already
   committed to and the hash landed eight bytes short. `read_freelist` then
   declared the list corrupt and dropped all of it. A one-page freelist stream
   and a one-page hole are both the common case, so this fired at essentially
   every reopen: the free list has been discarded on restart since it existed.

2. **The free lists were read and written with no lock.** `free_pages` appended
   to `free_pending` while `publish` rotated the three lists under `alloc_lock`,
   and `write_freelist` walked all three while a concurrent `free_pages` could
   reallocate them. Found by the test written for (1).

3. **A checkpoint never gave back the generation it replaced.** The catalog
   stream and the freelist stream are allocated fresh every publish and were
   never freed, so an idle server grew forever.

4. **A checkpoint could publish a watermark above the durable log tail.** The
   snapshot's `seq` check does not catch a writer that appended *before* the
   walk started and has not committed yet; the window is as wide as an fsync.
   This was an assertion, so the failure mode was a server abort under exactly
   the load that makes checkpoints frequent — and without the assertion it is
   the loss of an acknowledged write, since the truncation that follows a
   checkpoint would discard the record. Now a retry: seal and re-snapshot.

5. **A document append could land in the published image.** `slab_reserve`
   checks that the append cursor is writable; `publish` can clear the
   unpublished set between that check and `slab_append`'s copy, because the log
   append and its fsync sit in between. SIGBUS where `protect_stable` is
   compiled in, a silent overwrite of durable data in ReleaseFast, where it is
   not. Fixed with a pager-level append lock, held shared by appenders and
   exclusively by `publish`; measured at no cost on the write path (8 clients ×
   1500 inserts at `{w:1,j:true}`: 23779–24879 docs/s before, 23823–24452
   after).

6. **`write_catalog` read `slab_extents` under only the shared catalog lock**,
   while `slab_reserve` appended to that ArrayList under the collection's.

7. **The engine's counters were shared by writers holding no lock in common.**
   `live_docs`, `dead_docs`, `live_bytes` and `dead_bytes` are updated by a
   writer holding its own collection's lock and the catalog's shared — so two
   writers on different collections lose each other's updates, and a reader had
   no way to see the totals consistently with the per-collection figures they
   are supposed to equal. Now `counter_lock`, a leaf, with a `Counters`
   snapshot for the two readers that compare them. The only one of the eight
   that is **not** mutation-checked: it aborted three of eight ReleaseSafe runs
   once (8) made the checkpoint's consistency check reachable, and then would
   not re-trigger in 34 further runs, on the reverted fix and on the pre-fix
   revision alike. The rate depends on machine load. It stands on inspection,
   and the concurrency test now asserts the identity once everything is quiet
   rather than relying on catching the race in the act.

8. **The slab did not count what the appender skips.** `slab_used` only ever
   grew by a document's length, so the gap left when a checkpoint pushes the
   append cursor up to a system page, and the tail of an extent abandoned for a
   document that no longer fits, were counted nowhere — real garbage,
   invisible to the trigger that decides whether a rebuild is worth doing, and
   part of the 1.65×/2.47× the churn gate measured.

Accounting is now an identity rather than four independent counters:
`dead_bytes` is the sum of `slab_used - live_bytes` over the collections that
exist. `read_catalog` recomputes it on open instead of trusting the watermark's
hint, `compact` recomputes it from what a rebuild leaves behind instead of
zeroing it, and `write_catalog` returns both sums for the checkpoint to assert
under the quiescence condition it already had. That assertion is what surfaced
(7) and what mutation-checks (5) and (8).

Two of the eight — the drop that charged a dropped collection's live bytes to
`dead_bytes`, and the counters — also changed what the watermark is for: its
`dead_bytes` field is now a hint for anything inspecting the header, not a
source of truth, because a collection dropped after the last checkpoint is gone
from the catalog and would still be charged for in the hint.

**Still open, deliberately.** `rebuild_collection` frees the pages it abandoned
while holding only the collection's lock, and a concurrent `checkpoint` may
already have snapshotted a catalog that claims them. The `seq` retry does not
see it, because a rebuild appends no log record. The fix is mutual exclusion
between `compact` and `checkpoint`; it is out of this scope because it wants
its own design pass, and because the free list must not add a second instance
of the same shape.

*Where this stands after the free list.* It did add a second instance —
reclamation frees pages as a checkpoint phase, and two checkpoints can be in
flight — so that half is closed: `checkpoint` takes a lock of its own. Two
things came out of doing it. The publish was never the exposure, because it
already runs under `log_lock`; and the whole class is now *detectable* rather
than only arguable, because `write_catalog` asserts per run that the pager has
not already been given it, in test and Debug builds. That assertion is proven
to fire. The original instance — `compact`'s rebuild walk against a concurrent
checkpoint — is unchanged and still wants the design pass.

### The spec runner starts reading `expectEvents`

354 of the 487 cases declare `expectEvents` and the runner read none of them,
so a case could send the wrong command entirely and still be counted a pass as
long as the result came back right. The old `pass` column was an upper bound by
construction and said so; it is now an assertion that the engine answered
correctly **and** was asked the right question. **Scorecards recorded before
this are not comparable with ones recorded after.**

The totals moved 168/124/195 → 194/97/196 across the commits, but the path
matters more than the endpoints: turning the assertion on cost 34 passes, and
every one of them was a defect the result column could not see.

What it found, in the order it found them:

1. **The runner dropped `collectionOptions`.** Every collection entity was
   built as `db.collection(name)`, so the 15 entities declaring
   `writeConcern: {w: 0}` never got it — **every "unacknowledged write" case in
   the corpus was running an acknowledged write.** They passed because the two
   produce results a `$$unsetOrMatches` expectation accepts either way. Only
   the command on the wire distinguished them, and nothing read the command.
2. **The wire version disagreed with the version string.** `buildInfo` said
   4.4.0, the handshake said maxWireVersion 8, which is 4.2. A driver believes
   the wire version: it refused *client-side* to send `hint` on an
   unacknowledged delete or findAndModify, and withheld `comment` from
   getMore, listCollections and listDatabases. 16 cases. The 8 was not
   arbitrary — it was tied to keeping drivers off the streaming hello protocol
   — but that turned out to rest entirely on omitting `topologyVersion`, which
   is checked in the driver and is the whole mechanism. A test now asserts the
   two numbers agree, since drifting apart silently was the actual defect.
3. **`$$unsetOrMatches` was changing root-ness.** The operator wraps a value,
   it does not reposition it; the runner matched what stood behind it as a
   nested document. 25 cases, all of them results the engine had right.
4. **An event's command is not the shape the driver sends.** A sort is held as
   a JS `Map`, so `Object.keys` on it is empty and every expected key read as
   missing. It hides well: EJSON prints a Map exactly like a document, so the
   event dump reads as evidence the matcher is wrong about something else.

Two assertions are declined, both enumerated in the runner and in
`scorecard.txt`, and neither can hide anything the engine did:

- **`maxTimeMS`** — the harness's own doing. Every client carries CSOT
  `timeoutMS`, which overwrites `maxTimeMS` with the remaining budget, so the
  value on the wire is ours. Refused unconditionally rather than only when it
  would fail, so it cannot become a pass by coincidence. One case, and dropping
  `timeoutMS` instead would cost far more — it is what replaced the outer race
  that once produced ~190 phantom timeout FAILs.
- **`cmap`/`sdam` event types, `ignoreExtraEvents`, `hasServiceId`,
  `hasServerConnectionId`** — none occurs in this corpus; reported unsupported
  where asserted rather than waived.

**Left failing on purpose: `bypassDocumentValidation: false`, 4 cases.**
mongodb@7.5.0 strips the field unless it is exactly `true` on the bulk and
findAndModify paths (`lib/bulk/common.js:292`,
`lib/operations/find_and_modify.js:19`) while sending it correctly for single
-document operations, so 4 sibling cases pass and 4 fail on a difference that
is entirely the driver's. The field is built client-side and never reaches the
engine. A refusal was written and thrown away: made unconditional it also
skipped the 4 that legitimately pass, and made conditional it would be a
skip-when-it-would-fail rule, which is the shape that turns a scorecard into
flattery. Four undeserved entries in the fail column is the cheaper error, and
this note is the correction. Revisit when the driver is bumped — which already
has to be its own commit with its own re-recorded scorecard.

---

## 6. Deferred designs (grill each at its milestone)

*Swept on 2026-08-14, when §3's last row closed.*

**What the remaining rows are waiting on, stated once so it is not rediscovered
per row: a running mongod.** Seven of the entries below are "this server answers
X where mongod answers Y", and D2 plus ground rule 1 say the fix is recorded from
the reference rather than reasoned from the documentation. A session without
`mongod 8.3.7` on the path can close a row whose target behaviour a *previous*
measurement already wrote down here, and cannot close one whose target is a
sentence nobody has read off the wire — the BSON-value renderer, `$bit`,
`distinct`'s 16 MB cap and the five unmeasured transaction refusals are all in
the second group. Guessing at them is how a divergence gets replaced with a
different divergence and a green corpus recorded against it. One design is still deferred —
the **Win32 pager backing**, the entry directly below, the C API having since
landed — and the rest of this section is a record of what the delivered
ones settled, plus the divergences and leftovers each left behind. A row that
has since closed is struck through with what closed it rather than deleted,
because the reason a prediction was wrong is the part worth keeping; a row that
is still open says so in bold and names where in the source it was last checked.
Where a number appears without a date it is the number at the time that entry
was written — §3's gate column and the corpus READMEs are the current ones.

- **(open) There is no Windows build, because the pager has no Win32 backing.**
  Surfaced by the distribution work (`docs/DISTRIBUTION_DESIGN_REVIEW.md`), which
  needed a target list and found this one unbuildable rather than unpackaged.
  `src/pager.zig:90` selects the backing as `.mmap` for every non-wasm target and
  those arms call `std.posix.mmap`, `munmap` and `msync`, none of which Windows
  has, so `-Dtarget=x86_64-windows` does not compile at all.

  The `.buffer` backing added by amendment A8 is **not** the answer, and the file
  itself says why (`src/pager.zig:72-88`): one heap allocation stands in for the
  mapping, and "It is not a deployment... nothing about `.buffer` is a durability
  guarantee." Routing Windows through it would advertise a tens-of-GB database
  capped by RAM that survives nothing — the empty answer dressed as a real one
  that A6 exists to forbid. So Windows is *refused*: `install.sh` refuses on
  `MINGW*|MSYS*|CYGWIN*` naming this reason, `install.ps1` is a refusal pointing
  at WSL2, and the shipped targets are the four POSIX ones.

  What a real design owes, per D8, before any of it is relied on:
  `CreateFileMapping`/`MapViewOfFile` against the `.mmap` contract this file is
  written to, `FlushViewOfFile` where `msync` publishes a range, and an
  address-space reservation story — `grow_to`'s reserve-then-commit has no direct
  Win32 equivalent, and A1's copy-on-write checkpoint depends on that reservation.
  Two further unknowns are not the pager's: the data file is little-endian host
  pages, which is fine on x86_64 and aarch64 Windows but is another platform
  assumption to state, and the server's `std.Io` networking path has never been
  compiled for Windows, so the pager may not be the only thing in the way.

- **(closed) The advertisement made three concern answers wrong, and `tests/spec/concerns/`
  now passes for the wrong reason.** That corpus recorded a *standalone* mongod,
  and its answers were right while this server was one. Measured side by side
  against a single-node `rs0` on the day the advertisement landed:

  | | rs0 | here |
  |---|---|---|
  | `readConcern: linearizable` on `find` | ok | NotAReplicaSet (123) |
  | `readConcern: snapshot` on `find` | ok | NotAReplicaSet (123) |
  | `writeConcern: {w: 2}` | ok, then `writeConcernError` 100 after the timeout | BadValue (2) up front |

  `majority` already agreed, so the gap is three cells rather than the whole
  table. `linearizable` on a set that cannot have a stale primary is trivially
  satisfiable and should simply be accepted. `snapshot` is not: it needs MVCC,
  which this engine does not have, and accepting it would be the same lie M4's
  review refused for transactions — so that cell is a *refusal to fix*, not a
  gap, until there is something to snapshot. The `w: 2` difference is failing
  fast where mongod fails slow, which is defensible but is still a difference.
  *Re-recorded on 2026-08-11.* `linearizable` is accepted now; `snapshot` stays
  refused as above; the `w` row turned out to be a semantics difference and is
  the separate entry above. Re-recording also found two things that were not
  about concerns at all: the transaction commands' admin-database rule (fixed)
  and `commitQuorum` (above).

  *And the snapshot cell closed two days later.* The MVCC row gave it something
  to snapshot, so `readConcern: "snapshot"` is accepted rather than refused and
  `tests/spec/concerns/` is **57/57** — measured again on 2026-08-14. What the
  refusal above said is still true of `atClusterTime`, which is a snapshot at an
  instant the client names and stays refused. Anything in this file still
  reading "the four deliberate reds" predates that and is wrong.
- ~~**A torn commit can leave a retryable write applied but not recorded.**~~
  **Closed.** The statement key is on the write record now, which is what the
  row asked for and what mongod's oplog carries for the same reason. What the
  design settled that the row did not say:

  - **The trailer goes after the document, and that is what makes it a
    compatible change in both directions.** `bson.Document.parse` reads its
    length prefix and ignores trailing bytes, so a reader that knows nothing
    about the key parses exactly the record it always did -- no file version
    bump, no refusing an older log, nothing to migrate. A header bit that was
    reserved and zero in every record ever written says whether the trailer is
    there. 28 bytes: lsid, `txnNumber`, `stmtId`.
  - **The key is the identity and not the outcome, and that decides what a retry
    is told.** A statement can produce several write records -- a `multi` update
    writes one per document it changed -- so summing per-record outcomes gives
    `nModified` and cannot give `n`, which counts documents that matched and did
    not change. And a `findAndModify`'s pre-image fits in no trailer. So replay
    notes only that the statement *ran*, and a retry of it answers
    **IncompleteTransactionHistory** rather than re-executing (a duplicate the
    client never asked for) or inventing an `n` (a number nobody measured).
    mongod answers the same way when an oplog entry survives and its image does
    not. ~~**The code, 89, is taken from mongod's source rather than off the
    wire**~~ — **and it was wrong in the direction that mattered.** Measured
    against mongod 8.3.7 in a container and against the Node driver's own
    `MONGODB_ERROR_CODES`: **89 is `NetworkTimeout`, and it is in the retryable
    set**. Answering it would have told every driver to retry the write *again*,
    which is the exact duplicate the statement key exists to prevent — a guessed
    code did not merely fail to match mongod, it inverted the fix. The code is
    now **5637601**, which is what mongod answers for the nearest loss it can
    suffer (a retryable `findAndModify` whose stored pre-image is gone:
    `Location5637601`, "image collection no longer contains the complete write
    history of this transaction"), measured by deleting `config.image_collection`
    under a recorded write and retrying it. A Location code is a site marker
    rather than a name, which is what makes borrowing one defensible: same class
    of loss, not in any driver's retry list, and the sentence this server sends
    says what *it* lost.
  - **The session record still wins.** It is appended after the writes, so
    replay meets the key first and the record second; `supersede` replaces the
    provisional entry with the outcome. The two never disagree, one of them
    simply knows more.
  - **The key is ambient on the engine rather than a parameter.** The statement
    id belongs to the command layer, which loops over a batch; `log_append` is
    four calls deep in the write path. `Engine.stmt_key` is set per statement and
    cleared where the handler returns, which is also what stops the `$out`
    epilogue -- a write with no statement of its own -- inheriting the last one.

  Staged in a test rather than by crashing a server: the tear *is* "the session
  record never reached disk", and truncating the log after the write and before
  the record is that state exactly and every time. Mutation-checked twice --
  drop the key from the write record, and drop `supersede` -- and each reds on
  its own. The original text of this row:

  **A torn commit can leave a retryable write applied but not recorded.** The
  session record is appended after the writes it describes and lands in the same
  fsync, so the only exposure is a command whose records span more than one
  256 KiB log block *and* a crash inside its own commit: the earlier block is
  durable, the block holding the record is not, and the retry re-executes. The
  other order — record first — trades this for a retry answering success for a
  write that is not there, which is silent data loss rather than a duplicate on
  a write the client never saw acknowledged. Closing it properly means putting
  the statement key on each write record so the two cannot separate, which is
  what mongod does and what its oplog is shaped for; it is a log-format change
  and it is not M4.5's. `tests/spec/retryable/crash.js` covers the ordinary
  case, both from the log and from the catalog section.
- **Two refusal messages are deliberately shorter than mongod's.**
  `InvalidLength` on a mismatched `stmtIds` quotes the whole command back,
  including defaults the client never sent (`bypassDocumentValidation`,
  `ordered`); `TransactionTooOld` names the session as `<uuid> - <uid> -  - `,
  where the uid is a base64 SHA-256 of the credentials — on a server with no
  authentication, the hash of the empty string. Both are reproduced up to the
  part that carries meaning. No corpus compares them: `strip` drops `errmsg`
  precisely because it quotes a session id that varies per run.

- **M1 cursors** — *settled and implemented.* The design lives in
  `src/cursor.zig`'s module comment; the decisions it records, and how each
  was reached:
  - **Cursor ids** are `(nonce << 20) | slot`, always positive, never 0. The
    nonce is not decoration: without it a recycled slot serves one client
    another's documents, which is the worst failure this feature could have.
  - **batchSize semantics** were *measured against mongod 8.3.7*, not
    recalled, and three assumptions were wrong: a bare `getMore` does **not**
    inherit the find's batchSize (4998 of 5000 documents come back), a
    namespace mismatch is `Unauthorized` (13) rather than `CursorNotFound`,
    and `CursorInUse` is 143 rather than the 12051 an earlier note claimed.
    `internalQueryFindCommandBatchSize` is 101, `cursorTimeoutMillis`
    600000, `clientCursorMonitorFrequencySecs` 4.
  - **Never look ahead**: a batch that met its target leaves the cursor open
    even when the source is in fact exhausted, so four documents at
    `batchSize: 2` take three commands. The pinned suites assert that count.
  - **Idle expiration** is a second monitor fiber, separate from the TTL one:
    the cadences differ by an order of magnitude, and a TTL sweep failure
    must not stop cursors being reclaimed. The registry is fixed-capacity and
    evicts the least recently used cursor, whose client sees the same
    `CursorNotFound` an idle timeout gives.
  - **Against a lagging/compactable engine**, what survives depends on what
    the cursor remembers, so the check is per-source: a repack changes no
    key, so a streaming cursor resumes; slab offsets all move, so an offsets
    cursor is killed with `QueryPlanKilled`; a snapshot needs no collection at
    all. `Collection.layout_epoch` and `Index.epoch` are the tokens.
  - **Resume** anchors on `(key, off)` plus a position hint gated on
    `Index.epoch`, with an exact-order band walk bounded by
    `resume_walk_max`. Two hazards found while implementing: a deleted anchor
    must resume at its band position or the rest of an equal-key band is
    silently dropped, and on a *unique* index a same-key entry can only be
    the anchor rewritten — resuming at it returned updated documents twice,
    caught by draining a collection being updated underneath.

  The doc-level free list is built; see amendment A5 for what it did and did
  not achieve, and `[M1.1]`/`[M1.2]` in the results file for the numbers. The
  eight reclamation bugs above were cleared first, as preconditions for it
  rather than as work of their own; command-monitoring (`expectEvents`) landed
  next, so that what followed is measured by an instrument no longer known to
  overstate.
  **The prerequisite it had to honour** — *an offset that was ever a record
  start must remain a record start*, because `doc_bytes` reads a `u32` length
  prefix in place and an offsets cursor holds exactly such offsets — is met
  structurally rather than by checking: a window is handed back only when every
  byte in it is dead, which means every document touching it has already been
  through `evict_doc` and out of every index. What remains is the cursor
  holding a *saved* offset list, and that is answered the way a rebuild answers
  it, by bumping `layout_epoch` when and only when a collection actually gave
  something back.
- **M1 sessions** — *settled and implemented.* `lsid` is parsed, validated and
  deliberately acted on in no way; `txnNumber`, `startTransaction` and
  `autocommit` are refused; `endSessions` validates the array it discards.
  Every code and message was **measured against mongod 8.3.7** with a raw
  OP_MSG probe, because the driver overwrites `lsid` with its own session and a
  malformed one cannot be sent through it. Three measurements contradicted the
  design they were checking:
  - **Unknown fields inside `lsid` are rejected** (IDLUnknownField 40415). The
    design said to tolerate them, reasoning that the server tolerates unknown
    fields everywhere. It does not, here.
  - **`uid` is accepted** — the hash of the credentials owning the session,
    which a driver sends as soon as authentication is on. Rejecting it would
    have broken every command in M7.
  - **An unknown command with a malformed `lsid` answers CommandNotFound**, so
    command lookup precedes session validation, which is where the check sits.

  The refusals, so M4 does not reopen them:
  - **No session registry.** A session here would own nothing: no transactions
    to scope, no retryable writes (a driver disables them for a standalone),
    and cursors that outlive their connection for reasons of their own. It
    would be a mutex on the dispatch path guarding state nothing reads. M4's
    transaction state machine gets to say what shape it needs.
  - **`lsid` is not echoed.** Measured: mongod answers a well-formed one with
    exactly `{ok: 1}`. A driver reads only `$clusterTime` and `operationTime`
    back, and a standalone sends neither — correctly, since without
    `operationTime` there is nothing for `afterClusterTime` to attach to and
    causal consistency stays off.
  - **`startSession` and `refreshSessions` are not implemented.** Both are real
    mongod commands, but a driver calls neither — it generates session ids
    locally — so CommandNotFound is the honest answer. Candidates for M4.
    *Overtaken by amendment A7:* honest about us, wrong about mongod. Measured,
    a standalone answers `{id: {id: UUID}, timeoutMinutes: 30, ok: 1}` and
    `{ok: 1}`, from any database, and neither needs the registry refused above.
    Both are in M4.

  Five divergences from mongod remain, all deliberate. Three share one cause:
  mongod keeps a per-command table of which commands accept `txnNumber` at all
  and answers Location50889 or OperationNotSupportedInTransaction 263 for those
  that do not, *before* reaching the standalone refusal. We have no such table
  and give the standalone answer uniformly, so replies are identical for every
  CRUD command — everything a driver would send these fields on — and differ
  only on things like `ping`, where mongod is more specific rather than
  differently right. The other two are `startSession`/`refreshSessions` above,
  with `commitTransaction` alongside them, reachable only by a client whose
  write this server has already refused.

  **Effect on the scorecard: exactly zero, and that was the prediction.**
  194/97/196 before and after. The corpus has no `session` entity, no operation
  taking a `session` argument, and no `lsid` assertion. The value here is
  protocol hygiene, not a number — and after Stage 1 a wrongly-refused command
  would have shown up as a changed event stream rather than silently.
- **M2 aggregation** — *settled, see amendment A6 and `docs/M2_DESIGN_REVIEW.md`.*
  The three questions this entry held are answered: the tiers, the gate (the
  named one does not exist), and the first cut ($unwind in, $lookup and $facet
  out). What the review did *not* settle and the engine milestone must:
  `$out`/`$merge` durability semantics, whether the expression evaluator is
  shared with M3's pipeline updates, and whether `allowDiskUse` has to stop
  being a lie.
- **`drop` unlocked the collection it had just freed** — *fixed.* Found while
  writing the positional-refusal tests and not caused by them; it reproduced
  at `a7a08a4` with that work stashed.

  A use-after-free, not an allocator quirk. Dispatch held `drop`'s collection
  lock across the handler, the handler freed the `Collection` the lock lives
  in, and dispatch then ran `unlock_collection` on freed memory — an atomic
  read-modify-write inside `Io.RwLock.unlock`. One insert and one drop was
  enough.

  The wire path not faulting was luck, not safety: 25 insert/drop cycles
  against a live server pass because the general allocator leaves the freed
  page mapped, so the atomic write lands somewhere harmless. It was the same
  undefined behaviour either way, and `testing.allocator` is what made it
  visible. **`drop` had no unit test at all**, which is why it went unseen.

  Fixed by giving `drop` no collection lock. The catalog lock is what actually
  excludes: every collection lock in the engine — dispatch, the TTL sweep,
  `compact`'s rebuild, `write_catalog`, `slab_stats`, reclamation — is taken
  while holding the catalog at least shared, so `drop` holding it exclusively
  already keeps all of them out. The collection lock bought exclusion that was
  already there and paid for it by locking an object about to cease existing.

  That change also made the dispatch epilogue's predicate wrong, and it turned
  out to have been wrong already: it fired on `locks.coll == .exclusive` as a
  stand-in for "this was a write", and **`dropDatabase` is the one write that
  never held a collection lock**, so it had never reached the commit and
  checkpoint epilogue at all. Now keyed on `kind == .write`.

  Two things were left open here, and only one of them still is. ~~`drop_collection`
  writes no log record, so a dropped collection resurrects on reopen unless a
  checkpoint happened to run~~ — **closed**; record types 6 and 7 are the entry
  further down this list, and `$out`'s replace logs its drop with them.
  ~~**Still open:** `apply_pending_write` (`$out`/`$merge`) calls `drop_collection`
  under `engine.rwlock` rather than the catalog lock, so it is not excluded by
  the reasoning above; it holds no collection lock, so it is not this crash, but
  the two drops disagree about which lock protects the namespace and that wants
  one answer.~~ **Closed, and it was worse than this entry priced it.**
  `engine.rwlock` is not a coarser lock than the catalog one — `db.zig`'s field
  comment says it is *legacy*, taken by the unit tests' explicit `lock()` calls
  and by **no other production path**. So `apply_pending_write` excluded nobody
  at all: it dropped a collection (freeing a `*Collection` other fibers hold
  pointers to), created one, and wrote documents and index entries, while every
  other command was reading those maps under the catalog lock. An `$out`
  concurrent with a `drop`, a `create`, or a write to the target is the same
  use-after-free `drop` itself had at `a7a08a4`, reachable from any pipeline.
  The fix is `lock_catalog(true)`, and exclusive on the catalog is enough for
  the reason `cmd_drop` already gives: every collection lock in this engine is
  taken while holding the catalog at least shared.

  **The comment was the thing that failed, so the rule is now an assertion.**
  `drop_collection` takes no lock of its own and never did — it says in its own
  header that the caller must hold the catalog exclusively, and one caller did
  not for five milestones. `Engine.catalog_exclusive` is a flag written only
  under the lock it describes, and `drop_collection` asserts it. Mutation-checked:
  restore `engine.lock()` and `commands.test.$out and $merge write through the
  epilogue` does not fail, it *aborts*.

  ~~**Half of it is deliberately not closed, and here is the audit.** The same
  assertion belongs on `get_or_create_collection`'s two *creating* branches — a
  lookup that finds its collection is fine under the shared lock, a create is
  not. Every production creator was checked and all four hold the catalog
  exclusively: `lock_collection`'s upgrade window, `cmd_create`,
  `apply_transaction`, and now `apply_pending_write`; replay holds nothing and is
  correct to, since the engine it is building is a local no other fiber can
  reach. What stops the assertion landing is the *tests*: **51 of them** build a
  bare `Engine` and create collections through `insert`/`upsert` with no lock at
  all, and teaching them the protocol is a diff that would bury this one.~~
  **Closed in the next commit**, and the way the tests were accommodated is the
  part worth keeping. Wrapping 51 tests in a lock they do not need would have
  been ceremony; weakening the assertion until they passed would have removed
  the only check that catches the bug it exists for. `Engine.single_fiber` is
  the third option: a *declaration* that this engine has one fiber and no
  server, made by `open_single_fiber`, which only a unit test can say truthfully.
  `Engine.open` makes the same claim about itself for its own duration, because
  reading the catalog out of the data file and replaying the log both create
  collections while the engine is still a local nothing else can reach.
  Mutation-checked through the gap that revealed the need: swap
  `apply_transaction`'s `lock_catalog(true)` for the legacy lock — which the
  suite accepted in silence before this — and it now aborts.
- **M3's gate is `tests/spec/positional/`, not the one named in §3.** The row
  said "remaining crud coverage; e2e3/e2e4 green". `e2e3` and `e2e4` contain
  zero positional paths, and the pinned crud corpus covers `$[<identifier>]`
  only — no `$[]` case, no bare `$` case anywhere in it. Both would have been
  green through the worst version of the array-destroying bug. So M3 brings
  its own corpus, built exactly like M2.5's: 51 cases, inputs authored in
  `sources/`, every expectation recorded from mongod 8.3.7, run through the
  shared runner with `--suite-dir`.

  It stood at 15 pass / 36 fail against the refusal, which was the intended
  shape — `expressions.json` was 1/26 before the evaluator and is green now.
  Recording it settled a dozen things, and the first contradicts what the
  design review assumed: `y.$[i].c.$[i].d` reusing one identifier at two
  levels is **accepted**, not a duplicate-identifier error. Also: `$[]` over
  an empty array is a no-op; `$[]` over an array with a non-document element
  is error 28 where every other path failure is 2; a positional segment never
  creates, so a missing or non-array path is an error where `$set: {'a.b': 1}`
  would construct; and an upsert gets no special case.

  **Green as of the two implementation commits**, 51/51, and the pinned crud
  scorecard moved 204 → 218 with it. Three divergences from mongod were
  measured on the way and left in place rather than guessed at; **two of the
  three have since been closed** (see the two entries after this list), and
  the corpus is now 69/69:
  - **`$` with two predicates on one array.** `{"y.b": 3, "y.c": 2}` matches
    `[{b: 3, c: 1}, {b: 1, c: 2}]` without either element satisfying both, and
    the document still matched. mongod writes element 1; this writes element 0.
    mongod's answer is an artefact of which predicate last wrote its match
    position — the same query with the two predicates *reversed* still gives 1
    — so there is no rule here to copy, only a behaviour to record.
  - **An array filter with a top-level `$and`/`$or`.** mongod accepts
    `[{$or: [{"i.b": 3}]}]` and finds the identifier inside it; this refuses
    with 9, the same answer it gives `[{}]`. The identifier is read off
    top-level field names, and an operator is not one. — **Closed.** The
    conclusion did not follow from the premise: an array filter *is* a query,
    and mongod descends through `$and`, `$or` and `$nor`, at any depth, to the
    field names inside. Both halves moved, the binding and the rewrite that
    re-points the predicate onto the element wrapper, so `{$or: [{"i.b": 3}]}`
    reaches the matcher as `{$or: [{"e.b": 3}]}` — which `query.zig` has
    always known how to answer. The refusals around it are not uniform and
    were measured one by one: a logical operator's argument must be a
    non-empty array of documents (three sentences), `$expr` is **224** where
    `$where` and `$text` are 2, `$comment` is *ignored*, and anything else
    `$`-prefixed is "unknown top level operator" with `$not` getting its own
    sentence pointing at `$nor`. 18 cases in `filtered.json`.
  - **A literal index into a scalar element.** `$set: {"y.0.b": 1}` on
    `y: [null]` is PathNotViable (28) on mongod; here it replaces the null
    with `{b: 1}`. The positional walk refuses this — `Walk.element` is where
    the corpus measures it — but the plain indexed path still takes
    `set_path`'s creating branch. One rule, reached two ways, and only one way
    agrees. Worth one commit, and it needs its own measurements first: the
    padding case (`y.3.b` past the end) is a *legal* creation on mongod, so
    the fix is not "refuse a non-document element". — **Closed, and the
    measurement it asked for turned up a second bug in the same twenty
    lines.** A path descends into a document or an array and through nothing
    else, at any depth, for every operator that creates (`$unset` and
    `$setOnInsert`-on-an-update do not create, so they do not refuse); the
    padding exception is handled by testing whether the *index existed* rather
    than what type the element is. The second bug: **a path never creates an
    array.** `$set: {"z.0.b": 1}` with no `z` writes `{z: {"0": {b: 1}}}` on
    mongod and wrote `{z: [{b: 1}]}` here — a different shape, in the data,
    from the first write, and a unit test asserted the wrong one. And a third
    the measurement added: an array inside an array is *indexed*, not
    replaced. `tests/spec/operators/paths.json`, 27 cases, filed under no
    operator because the walk belongs to none.
- **`partialFilterExpression` was accepted and ignored**, and that made
  `unique` mean the wrong thing. An index built over every document instead of
  the filtered subset still answers reads correctly -- it holds a superset,
  never a subset -- but a *unique* one then rejects inserts mongod accepts:

  ```js
  createIndex({a: 1}, {unique: true, partialFilterExpression: {t: true}})
  insertMany([{a: 1, t: false}, {a: 1, t: false}])
  // mongod: accepted, neither document is in the index
  // ours:   E11000 duplicate key error
  ```

  Unique-within-a-subset is the whole point of the option, so every use of it
  was a legal insert refused. Refused at creation now, on the same judgement
  `cmd_update` already makes about an update spec's `sort`. Nothing in the
  repository covered this row: the pinned suite is crud and aggregate, and
  neither `e2e5.js` nor `e2e6.js` writes a partial or hashed spec. Hashed, by
  contrast, was honestly missing -- refused, with the wrong code (2 where
  mongod says 67) but the right answer.

  **Partial indexes landed**; `partial.json` is 24/24. The filter is consulted
  in one place, `build_entries`, so the insert and the remove path cannot
  disagree about which documents the index holds -- and `unique` then comes
  out right for free. Persisted through a fifth flag bit in
  `write_index_catalog` with `catalog_version` still 1. **The planner declines
  to read from a partial index**: it holds a subset, so answering a query from
  it is only correct when the query implies the filter, and that implication
  test is the last step of the row. Too few documents is worse than no index.
  (That step has since landed; see the implication entry below.)

  **Hashed indexes landed**; `hashed.json` is 18/18, so `tests/spec/indexes/`
  is 42/42. A hashed component stores a tag byte and a 64-bit hash of the
  value's *ordinary encoded* bytes — hashing the encoding rather than the
  value is what makes `{a: 5}` and `{a: 5.0}` one entry for free, because
  `bson.encode_key` already normalizes numerics through f128 so that the tree
  can be a memcmp. Collisions are harmless under this file's governing
  invariant (an index generates candidates; the full filter is re-applied to
  every one); the single place that would not survive one is uniqueness, which
  is why `unique` is refused rather than approximated. The planner is the
  mirror of the partial rule: equality only, because a range or a sort would
  read a band of leaves ordered by hash, which is an arbitrary set of values.

  **The review's catalog guess was wrong and cost nothing.** It proposed a
  sixth flags bit for "this key is hashed". Hashed is a property of a *key
  component*, not of an index — a compound index may hold one hashed
  component beside range ones — and the per-component direction byte has
  always been written and has only ever held 0 or 1. A third value costs no
  format change and `catalog_version` stays 1.

  Recording corrected three more assumptions. `{a: "bogus"}` is 67 with
  codeName `CannotCreateIndex`, while the two hashed-specific refusals are
  bare location numbers (31303, 16764) whose codeName is `Location<n>`. An
  array at a hashed path is 16766 as a per-document **writeError beside
  `ok: 1`** on an insert or update, and a command error only from
  `createIndexes` over data that already holds one. And it is refused for a
  *one-element* array through the path too, which is the case a value count
  cannot tell apart from a plain subdocument — so the check walks the path
  rather than counting what it yields.

  **`tests/spec/indexes/` is the gate**, recorded red at 3/39 across 42 cases
  and since grown to 48 by the implication work.
  A case there is a *sequence* -- create, insert, read, list -- because an
  index outlives a `deleteMany` and every case is about which indexes exist.
  Recording it corrected two of the review's own guesses: `$in` in a partial
  filter is **allowed** (the review grouped it with `$ne` and `$regex`, which
  are 67), and the same key with a different filter and no explicit name is
  **IndexKeySpecsConflict (86)**, not 67.

  `docs/M3_INDEX_TYPES_DESIGN_REVIEW.md` measures both features' rules and
  argues the planner rule that decides the design: a partial index may only
  answer a query whose predicates *imply* its filter, so until that test
  exists the safe rule is to maintain the index and never read from it. Too
  few documents is the one failure worse than no index at all.

- **The implication test closes M3's row, and the two gates see opposite
  halves of it.** A partial index may answer a query that cannot match a
  document its filter left out. Two routes: the query pins a value at the
  filter's path and the *real matcher* is run against a stand-in document
  holding it (sound because every operator the partial grammar admits is
  existential, so more values at a path can only satisfy it more easily), or
  the query's bounds are at least as tight as the filter's. An array value and
  a null value are refused rather than approximated — `{a: [1, 2]}` matches
  `{a: [[1, 2], 3]}`, whose values at `a` do not include 1 or 2, and
  `{a: null}` matches a document with no `a` at all, which has no values there
  rather than more of them.

  Soundness is judged against **this server's** matcher, not mongod's:
  `query.matches_bytes` decides the index's contents in `build_entries` and
  re-filters every candidate. Where this server's comparison differs from
  mongod's — the type-bracketing item below — both halves are wrong together,
  which is a matching bug and not a lost document.

  Measured with two mutations, and worth keeping because the answer is not
  symmetric. Forcing the test to `true` takes `partial.json` to 23/7 and every
  failure reads "expected N, got N-1" — the exact shape of the bug. Forcing it
  to `false`, which is the behaviour it replaced, leaves the corpus **30/30**:
  no client can observe *that* an index was used, only that an answer went
  missing. So the corpus guards soundness and the unit test on `plan()` is the
  only thing that can see the feature work at all. A read path with no
  `explain` has no third option.

- **A dropped collection came back on the next open, with its documents.**
  Neither `drop` nor `dropDatabase` wrote a log record, so replay rebuilt the
  namespace from the records that preceded the drop. The README listed it as a
  known limitation and a unit test asserted it, citing the README -- which is
  how a bug this size survives in a repository that measures everything else:
  it had been written down, so it stopped being looked at. Two record types
  (6 and 7) carrying only their header's namespace; replay applies them in log
  order, so a collection re-created after a drop keeps what was written after
  it and loses what came before.

- **`ordered` was read by nobody, and a malformed statement failed the whole
  batch.** Two rules a write batch has. `ordered` defaults to true -- every
  driver's `insertMany` and `bulkWrite` send it -- and means the batch stops
  at its first failing statement; this server ran the rest, which is a
  difference in the data an application keeps. And a malformed statement was
  answered with a command error where mongod answers `ok: 1` with a
  per-statement `writeErrors` entry, so the good statements were lost with the
  bad one. Both measured by diffing the surviving *documents*, not the replies.

- **`$type` and `$mod` are implemented.** They were the two operators on the
  refused list that a real client actually sends. `$type`'s alias table is
  mongod's, and the numbers in it are the BSON tag bytes, so the table is the
  implementation; its refusals do not share a code (an empty array of types is
  FailedToParse, a bool operand is TypeMismatch). `$mod` truncates both sides
  toward zero and takes the remainder's sign from the dividend. Implementing
  `$type` moved the pinned scorecard 234 -> 237, the first movement in this
  stretch. Still refused, and now the whole list: `$expr`, `$where`, `$text`,
  `$jsonSchema`, the `$bits*` family, the geo family, `$alwaysTrue`/`False`,
  `$rand`, `$sampleRate`.

- **Eight more operands are judged before the scan**, finishing the class
  `$push`'s modifiers started: `$pop`, `$pullAll`, `$addToSet`'s `$each`,
  `$currentDate`, `$inc`, `$mul` and `$rename`'s destination. The split is
  mongod's and it is the interesting part -- `$inc` by a non-numeric *operand*
  is wrong before anything is read, `$inc` against a non-numeric *field* is
  not. `$rename` to a non-string turned out to be accepted and silently do
  nothing.

- **Four more silent wrong answers, found while closing the two query rows.**
  Each was `ok: 1` with an answer no client could tell from the truth, and
  none of them was what the probe went looking for:
  - **`{a: MinKey()}` dropped the connection.** minKey and maxKey had a rank
    in `compare` and no way through the parser, so a document holding either
    answered InvalidBson — and the server's answer to a message it cannot
    parse is to close the socket. They are values a client sends, not
    sentinels the engine invents for its own comparisons.
  - **`$pull: {a: {$gt: 1}}` removed nothing.** The operator branch required
    the element to be a document and then looked up a field named after the
    operator with its `$` cut off, so `$gt` read as the field `gt`. The
    documented form of `$pull` over an array of numbers matched no element.
  - **`{projection: {_id: 1}}` returned every field *except* `_id`.** The kind
    of projection was decided from the non-`_id` fields alone, and with none
    it fell through to "exclusion" — where `_id`, being named, was then
    excluded. The exact complement of what was asked for, on the projection
    every id-only read uses.
  - **`{a: {}}` matched every document.** Read as an empty list of operators
    it had nothing to check; it is a value to compare against.

  Worth stating as a class rather than four bugs: all four were found by
  running the same request against both servers and diffing, three of them
  while building a probe for something else. None was reachable from the
  pinned corpus, and the corpora that now cover them are the ones this
  repository writes itself.

- **An `aggregate` any client could send killed the server**, and finding it was
  an accident of counting. `{$project: {r: {$eq: "x"}}}` -- a string where an
  array of two operands belongs -- compiled to *one* argument, and the evaluator
  reads `args[1]` for all six comparisons unconditionally. In ReleaseFast that is
  not a panic, it is the process. `$ifNull` had the same shape by a different
  route: it reads `args[args.len - 1]`, which underflows on an empty list.

  `op_arity` existed and the six were simply not in it. The rule it encodes is
  now a test rather than a comment: **an operator whose evaluation indexes `args`
  at a fixed position owes an entry**, and the ones that iterate must not have
  one. Mutation-checked -- remove the comparisons again and the test names `eq`.

  `$ifNull` is variadic with a floor and carries its own code and sentence,
  `Location1257300` "needs at least two arguments, had: N" -- measured, because
  the obvious guess is that it shares 16020 with the fixed-arity operators and it
  does not. Nine arity shapes compared against mongod 8.3.7 and identical on all
  nine.

- **The string family, seventeen operators, every rule measured.** `$toUpper`,
  `$toLower`, `$concat`, `$strLenCP`, `$strLenBytes`, `$substrCP`,
  `$substrBytes`, `$substr` (which *is* `$substrBytes` — measured, its error
  reports itself under that name), `$split`, `$trim`, `$ltrim`, `$rtrim`,
  `$strcasecmp`, `$indexOfCP`, `$indexOfBytes`, `$replaceOne`, `$replaceAll`.
  **58 shapes compared against mongod 8.3.7 and identical on all 58** — values,
  codes and sentences.

  **The family has five different answers to a null operand and no rule
  connecting them**, which is the finding worth keeping and the reason this had
  to be measured one operator at a time rather than implemented from a
  description:

  | | null / missing operand |
  |---|---|
  | `$toUpper`, `$toLower`, `$strcasecmp` | read as `""` — and a *number* is read as its text, so `{$toUpper: 42}` is `"42"` |
  | `$concat`, `$split`, `$trim`, `$replace*` | one null makes the whole result `null` |
  | `$strLenCP`, `$strLenBytes` | a **type error**, and the two have different codes (34471, 34473) |
  | `$indexOfCP`, `$indexOfBytes` | answer `null` |
  | `$substrCP`, `$substrBytes` | answer `""` |

  An implementation that picked one policy would be wrong four times. Two more
  that no description gives: `$substrBytes` refuses a *negative start* and
  accepts a negative *length* as "to the end", and its UTF-8 refusal has **two
  spaces** after the colon.

  What this needed structurally: `ExprDiag`, because the older evaluator errors
  each stand for one fixed sentence and this family names types, indices and
  values. It lives on the `Context` and carries a **fixed buffer**, not an
  allocation — the evaluator runs inside a per-document arena that is freed
  before the reply is built, so an allocated message dangles exactly when it is
  needed.

- **The array family, twenty-three operators, and the first variables this
  server binds.** `$size`, `$isArray`, `$arrayElemAt`, `$first`, `$last`, `$in`,
  `$indexOfArray`, `$slice`, `$concatArrays`, `$reverseArray`, `$range`,
  `$objectToArray`, `$arrayToObject`, `$allElementsTrue`, `$anyElementTrue`,
  `$setUnion`, `$setIntersection`, `$setDifference`, `$setEquals`,
  `$setIsSubset`, `$filter`, `$map`, `$reduce`. **194 shapes compared against
  mongod 8.3.7 and identical on all 194**, and the shapes are committed as
  `tests/spec/aggregate/array-expressions.json` rather than left in a scratch
  file — 87 of them refusals, recorded from mongod by `record.js`.

  **The family disagrees with itself about a null input, the same way the string
  family did, and the split does not follow from what the operators do:**

  | | null / missing input |
  |---|---|
  | `$slice`, `$concatArrays`, `$reverseArray`, `$objectToArray`, `$arrayToObject`, `$indexOfArray`, `$filter`, `$map`, `$reduce` | answer `null` |
  | `$setUnion`, `$setIntersection`, `$setDifference` | answer `null` |
  | `$setEquals`, `$setIsSubset` | **raise**, 17044 and 17042 |
  | `$size`, `$in` | **raise**, 17124 and 40081 |
  | `$allElementsTrue`, `$anyElementTrue` | **raise**, 17040 and 17041 |
  | `$arrayElemAt`, `$first`, `$last` | `null`, but a non-array *value* raises 28689 |

  Five of the `$set*` operators, three policies between them. And the refusals
  distinguish **missing from null in the sentence** — `$size` of an absent field
  says "of type: missing" where `$size` of a null says "of type: null" — so a
  `?bson.Value` collapsed to null before formatting prints the wrong one.

  Three more that no description gives. `$reduce` names the offending *value*
  where the rest of the family names its type ("found: 42", not "found: int").
  `$reduce` accepts an `as` and **it binds**, renaming `$$this` while `$$value`
  keeps its name — undocumented, and found only because the shape was in the
  comparison rather than reasoned about. And two mongod sentences are missing a
  space (`$range`'s step, `$indexOfArray`'s start index); both are reproduced,
  because a client matching on the text would otherwise see two servers.

  **What this needed structurally: a compile-time scope.** `$filter`, `$map` and
  `$reduce` bind a variable for the length of their body, and the choice is
  where the binding is resolved. A runtime lookup is simpler and wrong in a way
  that matters here: a pipeline naming a variable nobody bound would answer an
  *empty result* over an empty collection, because nothing would ever evaluate
  the name — which is A6's silent zero exactly. So `compile_expr` carries the
  list of bound names and refuses `$$q` before a document is read, and
  `$reduce`'s `initialValue` is compiled outside that list because the
  accumulator does not exist until the fold starts (mongod agrees: 17276).
  At evaluation the bindings are a slice on a context copied per call, so scope
  is enforced by the shape rather than by remembering to pop; an inner `$map`
  shadows an outer `$$this` by being found first when scanned backwards.

- **An absent collection stopped the pipeline being judged at all.** Found by
  the test written for the array family's variable scope, which is the only
  reason it was found: `aggregate` over a namespace that does not exist returned
  an empty cursor *before compiling the pipeline*, so every refusal in this
  section became `[]` there. Measured against mongod 8.3.7, six shapes, all six
  refused by mongod and all six answered `[]` here:

  | | mongod | here, before |
  |---|---|---|
  | `{$project: {r: "$$q"}}` | 17276 | `[]` |
  | `{$project: {r: {$eq: "x"}}}` | 16020 | `[]` |
  | `{$nosuchStage: {}}` | 40324 | `[]` |
  | `{$project: {r: {$nosuchOp: 1}}}` | 31325 | `[]` |
  | `{$project: {r: {$add: [1], $size: [1]}}}` | 16410 | `[]` |
  | `{$limit: -1}` | 5107201 | `[]` |

  It hid because every corpus creates its collection before aggregating over it,
  and because "no such collection is an empty result" is *true* -- it is the
  answer, but only after the question has been read. The fix makes the
  collection optional through the stage walk rather than returning early: the
  stream is empty, every stage still parses, no stage reads a document because
  there are none. Four of the six now match mongod exactly; the codes for an
  unknown operator and for two operator fields in one expression differ here for
  reasons that predate this and diverge over an existing collection identically,
  so they are unchanged rather than quietly patched at one call site.

  `{$limit: -1}` was the sixth and a second bug: `stage_count` **clamped a
  negative to zero**, so a nonsense count answered an empty result over any
  collection. `$skip` and `$limit` have different codes for the same mistake
  (5107200, 5107201), `{$limit: 0}` has a third (15958) and a sentence naming
  neither stage nor value, and `{$skip: 0}` is simply legal. Eleven shapes
  compared and identical on all eleven; they are in the corpus.

- **Arithmetic and trigonometry: twenty-seven operators, and the numeric tower
  the first five never had.** `$abs`, `$ceil`, `$floor`, `$trunc`, `$round`,
  `$sqrt`, `$pow`, `$exp`, `$ln`, `$log`, `$log10`, `$isNumber` and the fifteen
  trigonometric functions, plus a rewrite of `$add`, `$subtract`, `$multiply`,
  `$divide` and `$mod`. **142 shapes compared against mongod 8.3.7 and identical
  on all 142** (one deliberate exception below), recorded as
  `tests/spec/aggregate/arithmetic.json`.

  **The old five accumulated in an `f64` throughout, and that was wrong in two
  directions at once.** `{$divide: [6, 3]}` came back int32 where mongod answers
  a double, and `{$add: [<two large longs>]}` lost low bits of a value both
  servers represent exactly. The three BSON numeric types are a *tower*, and the
  measured rule is that a result **widens one step rather than failing**:

  | | |
  |---|---|
  | int32 + int32 | int32, or **int64** when it will not fit |
  | int64 + int64 | int64, or **double** when it will not fit -- not an error |
  | anything + double | double |
  | `$divide` | **always** a double, even dividing exactly |
  | `$mod` | the wider of the two integer types |
  | `$abs`, `$ceil`, `$floor`, `$trunc`, `$round` | the type they were given, so `$ceil` of `2.5` is the **double** 3 |
  | `$sqrt`, `$exp`, the logarithms, all trigonometry | always a double |
  | `$pow` | multiplication's widening, and a double once the exponent goes negative |

  Also measured rather than assumed: `$round` is **half to even** (2.5 rounds
  *down*, 3.5 up), `$mod` truncates toward zero (-7 mod 3 is -1), `{$add: []}` is
  0 and `{$multiply: []}` is 1, and `$add` accepts **one** date and any number of
  numbers while two dates is 16612.

  **The finding worth keeping: the error code depends on which of mongod's two
  query engines ran the expression.** A `$group` evaluates its `_id` and its
  accumulator arguments in the slot-based engine, and that engine has its own
  codes *and its own wording* for a **type** error while agreeing exactly on
  every **domain** error. Measured across `$project`, `$match`'s `$expr` and
  `$group`:

  | | `$project` / `$expr` | inside `$group` |
  |---|---|---|
  | `{$add: ["x", 1]}` | 14, "$add only supports numeric or date types, not string" | 7157723, "only numbers and dates are allowed in an $add expression" |
  | `{$divide: [1, 0]}` | 2 | **4848401**, same sentence |
  | `{$mod: [1, 0]}` | 16610 | **4848403**, same sentence |
  | `{$abs: "x"}` | 28765 | 7157700, and the type is no longer named |
  | `{$sin: "x"}` | 28765, "only supports numeric" | 7157802, "**supports only** numeric" |
  | `{$sqrt: -1}` | 28714 | 28714 -- *domain*, so unchanged |
  | `{$ln: 0}`, `{$asin: 2}`, `{$abs: <long min>}` | 28766, 50989, 28680 | the same, all three |

  The split is type-versus-domain, not operator-by-operator, and it is
  reproduced rather than smoothed over: a client switching on the code sees both
  numbers from one real server, so a server answering one of them everywhere
  would be wrong half the time. The trigonometric functions also split across
  two codes (7157800 and 7157802) on a line nothing in their names explains, so
  that part is a list and not a rule.

  **`decimal128` is refused, not computed.** mongod does decimal arithmetic and
  lets the type infect the result (`{$add: [NumberDecimal("2.5"), 1]}` is a
  decimal `3.5`); this server keeps a decimal as sixteen opaque bytes and has no
  arithmetic for it, so an operand of that type is refused rather than read as
  something else.

  **One shape is deliberately left out of the corpus: `{$exp: 1}`.** macOS libm
  answers `2.7182818284590455` where the glibc mongod is built against answers
  `2.718281828459045`; checked against exact arithmetic, glibc is correctly
  rounded and macOS is one ULP high. It is the *platform*, not the
  implementation -- Zig's `std.math.exp`, the `@exp` builtin and macOS's own
  `exp(3)` all agree with each other and differ from glibc -- so recording it
  would make the corpus red on one machine and green on another. Every other
  transcendental value checked, 43 of 45, is bit-identical.

- **Re-recording the aggregate corpus in extended JSON found three wrong
  expectations and two runner bugs.** The corpus recorder read its sources with
  plain `JSON.parse` and wrote results with plain `JSON.stringify`, so it could
  not express an int32, a long or a double at all -- which this family needs,
  because `int32max + 1` is a long and the same arithmetic on doubles is not.
  Fixing that surfaced four separate faults:

  1. `EJSON.parse` in **relaxed** mode turns `{"$numberLong": "..."}` into a JS
     double, so every typed operand was silently widened -- `$abs` of long-min
     *answered* instead of refusing. `run.js` had always used
     `{relaxed: false}`; the recorder now uses the same call.
  2. Without `promoteValues: false` the driver hands back a plain JS number,
     which carries no type, and `EJSON.stringify` guessed: an integral double
     past int32 range was written into the corpus as a **`$numberLong`**, and
     `9223372036854776000` is not a long -- it wrapped to negative when the
     runner replayed it. Three expectations were wrong that way.
  3. `run.js` compared a recorded `NaN` as *differing* from the identical `NaN`
     beside it -- "expected NaN, got NaN" -- because NaN is not `===` itself.
  4. `$addToSet`'s element order is not defined by mongod: two recordings of one
     case against one server disagreed. That case now sorts its result through
     `$setUnion`, so it asserts the set rather than an accident of iteration.

  What the corpus still cannot hold: the unified format compares numbers **by
  value**, widening an Int32, a Long and a Double to one JS number before
  comparing, so no corpus case can tell an int32 `3` from a double `3`. The
  return-type table above is therefore pinned by a unit test against the BSON
  tag, which is the only place it can be.

- **Type inspection and conversion: `$type`, eight `$to*` shorthands and
  `$convert`.** **119 shapes compared against mongod 8.3.7 and identical on all
  119**, recorded as `tests/spec/aggregate/conversions.json` -- 32 of them
  refusals. A `$to*` *is* a `$convert` with a fixed target and no fallbacks, and
  mongod says so: every conversion failure names `$convert` whichever spelling
  the client used, so both spellings run through one engine here too.

  **The matrix is asymmetric in places nothing would predict**, which is why all
  of it was measured:

  | | |
  |---|---|
  | date → long, date → double | fine |
  | date → **int** | refused, 241 |
  | **int** → date | refused, 241 -- but long, double, string, objectId and timestamp all reach a date |
  | `""` → bool | **true**. Only a numeric zero is false |
  | `" 42"` → int, `"2.5"` → int | refused: "Did not consume whole string." |
  | `"+42"` → int | 42 |
  | `"0x10"` → int | its own sentence, "Illegal hexadecimal input" |
  | `""` → int | "No digits", a third tail |
  | `"Infinity"`, `"NaN"` → double | accepted |

  **The nine shared words sit in the middle of the sentence**, not at the end:
  `<reason> in $convert with no onError value: <detail>`. Getting that wrong put
  the phrase at the end of all fifteen conversion refusals at once, and **no
  corpus case would have caught it** -- the unified format asserts `errorCode`
  and lets the message be whatever the server says. One unit assertion now pins
  the sentence, added because the mutation that moved the phrase back survived
  every other gate.

  The overflow refusal names the offending value **as a double, in C++'s `%g` at
  six significant digits**: `$toInt` of the long `99999999999` says "1e+11", and
  `1234567890123` says "1.23457e+12" -- so `format_g6` reproduces `operator<<`
  rather than printing the integer it was handed.

  `onError` and `onNull` are recorded **by presence, not by value**, because
  `{onError: null}` turns a failed conversion into null while no `onError` at all
  lets it refuse -- the same distinction `$switch`'s missing default needed.

  **Four targets are refused rather than converted**, and this is a deliberate
  divergence: `decimal` needs decimal128 arithmetic where this server keeps a
  decimal as sixteen opaque bytes; `array` and `object` are parsed out of JSON by
  mongod 8.3.7, which would need a JSON reader nothing else here wants; `binData`
  needs a `format` argument that is its own small design. Each refuses with 241
  and a sentence saying *this server* has not implemented it, rather than with
  mongod's words -- answering in mongod's words would claim we had. A `$convert`
  carrying `onError` still works over them, so a pipeline with a fallback is
  unaffected.

  **What this brought that the date family will need: a civil calendar.** There
  was no ISO-8601 parser and no formatter in the tree. `days_from_civil` /
  `civil_from_days` are Hinnant's, and `Broken.of` divides with `@divFloor`
  throughout -- truncating division gives a *negative* time of day before 1970,
  so `-1000` renders as 1970-01-01 with a negative clock instead of
  1969-12-31T23:59:59Z. A test round-trips every day from 1900 through 2099 and
  pins that anchor; the mutation to `@divTrunc` fails it.

- **The date family: twenty-one operators, and three rules that are the opposite
  of the obvious one.** The thirteen extractors, `$dateToParts`,
  `$dateFromParts`, `$dateToString`, `$dateFromString`, `$dateAdd`,
  `$dateSubtract`, `$dateDiff`, `$dateTrunc`. **193 shapes compared against
  mongod 8.3.7 and identical on all 193**, recorded as
  `tests/spec/aggregate/dates.json`.

  Each of these three is a *choice between two plausible behaviours*, and the
  wrong one reads as correct in review:

  | | |
  |---|---|
  | `$dateAdd` | **clamps** a month end: 31 January plus one month is 29 February, not 2 March |
  | `$dateFromParts` | **rolls over**: month 14 is next February, month 0 the December before, day 0 the day before the first |
  | `$dateDiff` | counts **boundary crossings**: 2019-01-31 to 2020-03-15 is 14 months and 1 year, where elapsed time says 13 and 1 |

  Two adjacent operators disagree on the same number, twice. `$isoWeekYear`
  answers a **long** while every other extractor answers an int32 -- and
  `$dateToParts` writes that same `isoWeekYear` as an **int32**. Both measured;
  neither follows from anything.

  `$dateTrunc` counts its bins from a reference of 2000-01-01, and for `week` it
  snaps that reference **forward** to the next start-of-week -- 2000-01-01 was a
  Saturday, so a Sunday-based week counts from 2000-01-02 and not from the
  1999-12-26 a backward snap gives. Only a `binSize` above 1 can show the
  difference, which is why the corpus carries one.

  `$dateToString`'s default format **loses its trailing `Z` when a timezone is
  given**: the instant is no longer in UTC, so `"...789Z"` becomes `"...789"`.
  `%Z` is the offset **in minutes** where `%z` is the `+HHMM` text, `%w` counts
  Sunday as 1 while `%u` counts Monday as 1, and `%U` is the Sunday-based week
  where `%V` is the ISO one -- `$week` of 2021-01-01 is **0** and its `$isoWeek`
  is **53, of 2020**.

  **Named time zones are refused, and this is a deliberate divergence.** mongod
  carries the IANA database and resolves `America/New_York` per instant; this
  server has no zone database, so a named zone other than UTC or GMT is refused
  with 40485 and a sentence saying which kind of gap it is. Reading it as UTC
  would be hours wrong with nothing to show it -- the quietest possible failure,
  and exactly what A6 forbids. The cost is that a zone that genuinely does not
  exist gets our sentence rather than mongod's "unrecognized time zone
  identifier": without the database the two cases are indistinguishable. All
  three offset spellings mongod accepts are supported (`+02:00`, `+0200`, `+02`),
  and so is the fact that **`Z` is not one of them**.

- **`$sortByCount` and `$bucket` are desugarings, and desugaring them found two
  bugs.** Neither is implemented as a stage. `$sortByCount` **is** a `$group`
  plus a `$sort`, and `$bucket` **is** a `$group` whose `_id` is a `$switch` over
  the boundaries — and that is not an inference: mongod's own refusal for a
  `$bucket` with no `default` is `$switch`'s error, so the desugaring leaks
  through the message. Reproducing the desugaring reproduces the message for
  free instead of by transcription, and the expansion runs before the walk so
  that the write-stage scan, the lock set and the count fast path all see a
  `$group` where the client wrote a `$bucket`.

  **What reproducing that error found: `$switch`'s refusals were wrong in eight
  of ten shapes.** Seven answered a generic `BadValue` where mongod has seven
  distinct Location codes, and **two were silently accepted** — an unknown
  argument at the top level and an unknown key inside a branch, both of which A6
  forbids being ignored:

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

  The last two rows are one finding: mongod has *two* errors here, and this
  server had them fused. A switch whose cases are all constant `false` is refused
  before a document is read — mongod constant-folds — while a case depending on a
  field is a runtime error with a different code and a different sentence. And
  the runtime one takes the same two-engine split the arithmetic family has.

  **And the larger of the two: every expression refusal inside `$match`'s `$expr`
  answered code 1, "internal error".** Measured across eight refusals — `$divide`
  by zero, `$add` over a string, `$size`, `$sqrt`, `$toInt`, `$abs`, `$filter`,
  `$year` — and all eight said the same useless thing where mongod says 2, 14,
  17124, 28714, 241, 28765, 28651 and 16006. The cause is structural: the
  aggregate walk reports its own evaluator errors, but a `$match` carrying
  `$expr` runs the evaluator from inside the *read* paths — `find`, `delete`,
  `update`, `count` — and none of them had a reply to report to. **Every family
  added to the evaluator since had been widening this**, invisibly, because every
  comparison harness used `$project`. Fixed in the dispatcher's own error handler
  rather than at six call sites, because the set of paths that can reach the
  evaluator is the thing that keeps growing.

  The date family's `$group` codes were measured while there: the thirteen
  extractors share **5157904** and name themselves *without* the `$`
  ("year parameter 'date' must be coercible to date"), while `$dateToString` is
  4997901 and `$dateTrunc` is 7157932 and both keep the sigil — a third sentence
  shape for the same split.

  One thing left unpinned on purpose: **`$sortByCount`'s order among equal
  counts is unspecified.** Two runs against the same mongod disagreed, so the
  corpus gives its documents three distinct group counts rather than asserting a
  tie order neither server promises.

- **`$bucketAuto`, `$sample`, `$unionWith`, and a distribution rule recovered
  from thirty-two measurements.** 71 shapes compared against mongod 8.3.7 and
  identical on all 71, recorded as `tests/spec/aggregate/stages2.json`. Stages go
  to 24 of 39.

  **`$bucketAuto`'s bucket sizes are not documented anywhere and the obvious
  model is wrong.** Measured across eight collection sizes (5 to 12) and four
  bucket counts, the rule is:

  1. the target size is **`round(n / k)` computed once**, rounding half *away
     from zero* — so 5 documents in 2 buckets is 3 and 2, not 2 and 3;
  2. every bucket takes the target; the last takes whatever remains;
  3. a bucket **may not split equal values**, so after the target it keeps
     taking while the next value equals the last one taken;
  4. buckets that would be empty are dropped — **6 documents in 4 buckets is
     three buckets of two**, not four.

  The near-miss is why this is written down: a *per-bucket*
  `round(remaining / remaining_buckets)` fits every 7-document case exactly and
  fails at 9. Mutating the implementation to it costs 11 corpus cases; the first
  version of this note had that model and the measurement at n=9 refuted it.

  `granularity` is **refused**, not ignored: it rounds every boundary to a
  preferred-number series and measurably changes the answer (`R5` moved a
  boundary from 1 to 0.63), so accepting and dropping it would answer a different
  question. The refusal says which of the two it is.

  `$bucketAuto`'s `output` runs through `run_group` unchanged rather than through
  a second accumulator implementation: the bucket's `_id` is a constant for the
  documents in it, so a `$group` over a `$literal` key is exactly what it needs.

  **`$sample` truncates a fractional size** — `{size: 2.9}` is two documents, not
  three — and a non-positive size is refused (28747) rather than answered with an
  empty batch. Its output order is random and therefore unpinnable; the corpus
  pins every refusal, the counts, and that sampling the whole collection and
  sorting it gives the collection back.

  **`$unionWith` found two things.** Its collection was **not in the pipeline's
  lock set**, which is built from `$lookup`'s `from`: the stage read a second
  collection whose lock nobody held — the shape of the bug `drop` taught this
  file. Both spellings (`"o"` and `{coll: "o"}`) now add it, so the lock does not
  depend on which the client used. And the union **appended past the stream's
  window**, so `$sort`, `$limit: 2`, `$unionWith` answered nine documents where
  mongod answers four: the documents a `$limit` had removed came back. The stream
  is now collapsed to its window before anything is appended to it.

  Two additions to the corpus recorder came out of this. It can now seed
  **other collections** beside `coll` (`"collections": {"o": [...]}`), which
  `$unionWith` needs and `$lookup` will want. And the eight collection sizes live
  in *one* collection behind a discriminator, reached by a leading `$match`,
  because the unified format seeds `initialData` per **file** — a per-test
  `initialData` is not in the format and the runner is right not to read one.

- **The aggregation tail, counted at last.** PLAN §3's P3 row says counting is
  the first task; probing every name against both servers with an operand that
  cannot evaluate (so nothing runs, and nothing can block):

  | | mongod 8.3.7 | here |
  |---|---|---|
  | pipeline stages | 39 of 39 probed | **19**, and **24** with `$sortByCount`, `$bucket`, `$bucketAuto`, `$sample` and `$unionWith` |
  | expression operators | 151 of 154 probed | **19**, and **117** since the string, array, arithmetic, conversion and date families |

  The missing 20 stages are `$bucket`, `$bucketAuto`, `$densify`, `$documents`,
  `$fill`, `$geoNear`, `$graphLookup`, `$indexStats`, `$listSessions`,
  `$listLocalSessions`, `$redact`, `$sample`, `$search`, `$setWindowFields`,
  `$sortByCount`, `$unionWith`, `$vectorSearch`, `$listSearchIndexes`,
  `$queryStats`, `$shardedDataDistribution` -- of which the last five are Atlas
  or sharding surface that a single node has no meaning for. Every missing name
  is *refused* with 168 `Unrecognized expression` or the stage equivalent, which
  is the one thing the count does not put at risk.

- **What the pinned scorecard's remaining failures actually are, measured
  against the reference rather than counted.** The same corpus, the same runner,
  against mongod 8.3.7 in a container: **mongod scores 309 pass / 11 fail where
  this server scores 267 / 32.** Diffing the two failing sets is what makes the
  number mean something:

  | | |
  |---|---|
  | fail here **and** on mongod | 11 — the runner's or the driver's, not this server's. `bypassDocumentValidation` is five of them: the driver omits the field when it is `false`, and the corpus asserts the command carries it |
  | fail here only | 21 |
  | …of which **collation** | 14 — the refusal M8 chose, not a gap |
  | …genuinely open | **7** |

  And those seven are individually named rather than a class: two
  `$listLocalSessions` cases (a stage this server does not have), two
  database-level `$out`/`$merge` read-preference event assertions, `rawData`
  ignored on a pre-8.2 server, and the two `comment` cases §6 already records as
  deliberate (they ask this server to emulate a bug fixed in 4.4.14).

  Worth stating plainly because the raw number invites the wrong conclusion: a
  scorecard of 267/32 against a reference that scores 309/11 with the same
  harness is not thirty-two missing features. It is eleven harness artefacts,
  fourteen instances of one decision, and seven small rows.

- **`readConcern: linearizable` is refused with a write stage, and only with
  one.** Measured: mongod accepts a plain pipeline under `linearizable` and
  refuses one carrying `$out` or `$merge` — `Command aggregate does not support
  { readConcern: { level: "linearizable", provenance: "clientSupplied" } } ::
  caused by :: $out cannot be used with a 'linearizable' read concern level`,
  InvalidOptions (72). The reason is the promise: linearizable says "nothing
  stale read this", and a stage that writes back what it read cannot be given
  it. The three-phase read-concern judgement could not see this — it knows the
  command, and this depends on the *pipeline*. Byte-identical on all three
  shapes now.

- **Dollar-prefixed field names were stored, and the version this server reports
  may not store them.** `{_id: 1, $a: 1}` went in and could then never be
  addressed: `{$a: 1}` in a filter is an operator position, not a field. A
  document nothing can query again is a wrong answer that only surfaces much
  later, which is why it survived to be found by counting a corpus rather than by
  anybody hitting it.

  MongoDB relaxed this in 5.0; this server reports 4.4.0 and now owes the older,
  stricter rule. **The two halves of it differ by path, and that asymmetry is
  mongod's rather than a simplification here:**
  - **an insert** refuses a `$`-prefixed name at the *top level*, and any inside
    `_id`. An embedded document may hold one -- `{a: {$b: 1}}` is accepted, and so
    is the DBRef-shaped `{a: {$db: "x"}}`.
  - **a replacement** refuses one at *any depth*, DBRef trio excepted, because
    pre-5.0 a replacement travelled through the update machinery, which cannot
    tell a field named `$b` from an operator.
  - dots are legal everywhere in both, which is the half a reader expects to
    mirror dollars and does not.

  Unacknowledged writes are refused too, silently -- the corpus asserts the
  collection ends up *empty*, so the rule is about what is stored and not about
  what is answered. Neither the code nor the sentence could be measured: mongod
  8.3.7 accepts every one of these, so both are its documented shape (`BadValue`,
  "The dollar ($) prefixed field ... is not valid for storage."), and the corpus
  asserts only that the error came from the server.

  **Seven cases, and the pinned scorecard reaches 266 pass / 33 fail** — from
  243/56 before `let`.

- **`let` was accepted and thrown away by `aggregate`**, and unrecognised by the
  four commands beside it. A client parameterising a pipeline got one evaluated
  without the parameters -- documents it never asked for, with `ok: 1` over them.
  The other four refused nothing because nothing looked.

  Refused now on `find`, `aggregate`, `update`, `delete` and `findAndModify`,
  **with four different sentences for one option**, because mongod's IDL names
  the field differently per command and the crud corpus asserts the text:
  `Unrecognized field 'let'` for `find`, `unrecognized field 'let'` for
  `aggregate` (the capital is mongod's, not a typo here), `BSON field
  'update.let' is an unknown field.` and the `delete` twin, and a bare `BSON
  field 'let' is an unknown field.` for `findAndModify`. Recorded rather than
  measured: mongod 8.3.7 *supports* `let`, so these are the answers a pre-5.0
  server gives -- which is the version this server reports and therefore the
  answer it owes. The code is `IDLUnknownField` (40415) and the corpus does not
  assert it.

  **The pinned scorecard moved 243 -> 259 pass, 56 -> 40 fail**, the first time
  it has moved in this stretch and by sixteen cases.

- **`$expr` is implemented**, on the conjunctive spine of a filter: the top
  level and any `$and` under it, at any depth. Both are conjunctions, so a
  clause lifted out of one still has to hold. `$or` and `$nor` are **not** on
  the spine and a `$expr` inside one is still refused -- lifting a clause out of
  a disjunction turns "either" into "both", which is a wrong answer where a
  refusal is not. mongod accepts it there; the divergence is deliberate and
  visible.

  Seventeen shapes compared against mongod 8.3.7 and identical on every one:
  the comparison operators, truthiness (`{$expr: ""}` matches everything and
  `{$expr: 0}` nothing), `$and`/`$not`, `$$ROOT` and `$$ROOT.path`, `$expr`
  beside an ordinary field, a `$expr` nested two `$and`s deep, and a missing
  field against null. The eighteenth is the `$or` refusal above.

  Three things the implementation had to settle:
  - **Where it is compiled.** `refuse_filter` is the one gate every command that
    takes a filter already passes through, so the compile happens there and no
    handler has to remember. The `$expr` is *removed* from the filter it was
    compiled out of rather than left for the matcher to ignore -- ignoring is a
    line cheaper and answers "matched everything" the day a reader forgets.
  - **`$$ROOT`** compiles to the empty path, which `stream_path` reads as the
    document itself. Any other `$$NAME` is `Location17276` "Use of undefined
    variable", where it used to become a field literally named `$NAME`.
  - **An expression that fails fails the command**, and does not quietly exclude
    the document. Measured: mongod errors on `{$expr: {$eq: [{$add: ["$a",
    "$b"]}, 10]}}` over a collection holding a string, rather than answering the
    documents that happened to evaluate.

- **The arithmetic refusals do not match, and that is its own row.** Measured
  beside `$expr`: `{$add: ["$a", "$b"]}` over strings answers `14` and "Executor
  error during aggregate command on namespace: <ns> :: caused by :: $add only
  supports numeric or date types, not string" on mongod, and `7157723` with this
  server's own sentence here. It predates `$expr` and reaches every arithmetic
  operator; the sentences want measuring one by one.

- **What is still refused rather than answered in a filter**, and therefore
  what a client sees as an error where mongod returns documents: the `$bits*`
  family, `$where`, `$text`, `$jsonSchema`, the geo family,
  `$alwaysTrue`/`$alwaysFalse`, `$rand`, `$sampleRate`. `$type` and `$mod` used
  to head this list — they were the two a real client actually sends — and the
  entry above is where they landed; the rest are features. The list is
  `query.zig`'s `unsupported_top_level` and `unsupported_field_ops`, which is
  the authority when this paragraph and the code disagree. Amendment A6 is why
  they are refusals: the alternative is the empty result that hid this whole
  class.

- **NaN sorts above every number here and below every number on mongod.**
  Measured beside the bracketing work and left alone, because it is a
  `compare` question rather than a matcher one and `encode_key` is downstream
  of `compare` — the index's byte order would have to move with it. The
  matcher no longer depends on it either way: an inequality against NaN is
  false whatever the rank says.

- **M4.5 transactions — the first cut is in.** The lock model's review was
  followed rather than re-argued: `Engine.LockSet` makes the `(db, coll)`
  ordering structural (an unordered acquisition cannot be written, and the
  always-on assertion between neighbours is the mechanical half), the state
  hangs off the session table rather than a registry of its own, and the writes
  buffer because §3 is right that there is nothing here to undo.

  **The state machine was measured again and gained five rows the review did not
  have**, all over raw OP_MSG because the driver owns `lsid` and `txnNumber`:
  the two control commands only run against `admin` (13); *no* transaction
  number is CommandFailed (125) where a number naming nothing is
  NoSuchTransaction (251); **abort is not idempotent and commit is**;
  `commitTransaction` accepts only `local` as a read concern while
  `abortTransaction` accepts the three a transaction can be opened with; and
  TransactionTooOld has two sentences for one code depending on whether the
  command was a transaction or a retryable write.

  The gate moved from **8 pass / 75 fail to 18 pass / 9 fail** of the cases that
  reach the server, and the nine are individually named rather than a class:
  about five are the eager-versus-deferred conflict detection this design chose
  (mongod raises WriteConflict and DuplicateKey *at the write*, from its
  snapshot; here they arrive at the commit), one is a write concern on
  `commitTransaction`, one is two concurrent transactions seeing each other
  without a snapshot, and two are single cases not yet measured.

  Worth keeping from the way there: for most of it the count looked like two
  problems and was one. Sixteen failures wore the Node driver's substituted
  "does not support retryable writes" sentence, which it prints for **any**
  IllegalOperation on a retryable write — so a refusal this server made for its
  own reasons arrived wearing a deployment complaint.

  **Reads landed next**, and the measurement changed the design's meaning. §5
  expected read-set validation to *produce* mongod's WriteConflict; measuring
  mongod says it does not have one to produce — mongod holds a snapshot and
  conflicts only write-against-write, so a transaction that merely *read* a
  document someone else changed **commits** there. With no version chain to
  build a snapshot from, this server validates the read set instead and
  **refuses** that transaction. It is stricter than mongod, on purpose, and the
  honesty is in the trade: "your read may have been stale" becomes "if it was,
  you do not commit".

  That is only safe because of a row nothing in the reviews mentioned:
  **`errorLabels: ["TransientTransactionError"]`**, which mongod attaches to
  WriteConflict and NoSuchTransaction and which *is* the driver's retry
  protocol. A stricter server plus a retrying driver is slower; a stricter
  server without the label is broken. Measured, and now sent.

  The read set records everything a scan *matched* rather than the page
  returned — too large produces a conflict that need not have happened, too
  small misses a real one, and that is `index.zig`'s candidate rule again. A
  transaction that reads past the session table's byte budget is refused rather
  than committed without validation. And a transaction that **wrote nothing** is
  not validated at all: no write depended on the read, and mongod commits those
  too.

  **Updates and deletes landed next**, and the overlay became a merge: a
  buffered replace supersedes the committed document, a remove hides it, and the
  filter is applied *after* the buffer, so a document the transaction changed
  matches on what it changed it to. An update applies its operators immediately
  and buffers the *result* — buffering `{$inc: {n: 1}}` and re-applying it at
  commit would run it against a document that may have moved, which is a
  different update from the one the client wrote.

  Eight scenarios measured against a replica set and identical, counts
  included. The last to move was an upsert inside a transaction: it reports
  `n: 1` and an `upserted` entry exactly as a plain one does, and reported
  `n: 0` until the two were put side by side.

  **And one mistake worth keeping in the record.** `findAndModify` was allowed
  inside a transaction for one commit, because it looks like an update. It has
  its own write path, so it wrote straight to the engine, answered `ok`, and
  **survived the abort**. The allowed list is a claim about which paths route
  through the buffer, and adding a name to it is not the same as making that
  true — which is the general shape of how a "transaction" quietly stops being
  one.

  **`findAndModify` landed after that**, with all three of its write points
  buffered and its target taken from the transaction's view. The comparison that
  proved it also turned up a reply-shape bug that was never transactional: a
  `findAndModify` **remove sends no `updatedExisting` at all**, where this
  server always sent one. It is the shape and not the value — an update matching
  nothing still sends `updatedExisting: false` — so the rule is "a remove does
  not answer that question". Wrong on the plain path since M1, and found only
  because a transaction made someone diff the two replies field by field.

  **`distinct` and `aggregate` landed last**, and measuring that row changed
  what the work was three times over. **`count` is refused, not implemented**:
  mongod answers 263 for the legacy `count` inside a transaction, and a driver's
  `countDocuments` sends an `aggregate`, which is allowed. And the refusal *code*
  was wrong for the whole class — this server sent IllegalOperation where mongod
  sends **263 OperationNotSupportedInTransaction**, which it also sends for
  `ping`, `hello`, `listCollections`, `killCursors` and `collStats`; the code is
  not about DDL, it is "this command does not run in a transaction".

  Two more holes closed there, both the same shape as the `findAndModify` one:
  **`$out`/`$merge` inside a transaction was accepted**, and its write goes
  through `pending_write`, which the dispatch epilogue applies after the locks
  are released and whether or not the transaction commits. And the pipeline's
  buffered documents **skipped the pushed-down `$match`** — a leading `$match`
  is pushed into the candidate scan and dropped from the pipeline, so by the
  time the buffer was merged the filter existed nowhere, and an aggregate saw
  documents its own `$match` excluded.

  `getMore` belongs inside a transaction and works, because a transaction's
  `find` answers from a snapshot source holding serialized documents — the
  cursor is self-contained and resuming it needs neither the buffer nor the
  slab.

  **The gate stands at 70 pass / 3 fail** (measured 2026-08-14,
  `--suite-dir tests/spec/specifications/source/transactions/tests/unified`),
  from the 18/9 this entry was written at. Two of the three fail against mongod
  as well and are the driver's.

  What this entry listed as open, in the order it mattered, and where each row
  ended: five of the six have closed, and three of those closed by contradicting
  the reason they were opened for, which is why they are struck through here
  rather than deleted:
  - **five cases where mongod refuses what this server accepts**, still
    unmeasured. The only row here nothing has touched.
  - ~~**no snapshot, so reads are not repeatable**~~ **Closed.** There is a
    snapshot: `src/versions.zig` names the versions the slab already keeps, a
    transaction takes one when it opens, and `readConcern: "snapshot"` is
    accepted rather than refused — `tests/spec/concerns/` went 53/4 to 57/0, and
    the four reds that carried this divergence are gone. The reclamation horizon
    ships with it, coarsely: while a transaction is open no slab window is given
    back, because a version index full of offsets must never point into a window
    that was handed back. See `docs/M4_5_MVCC_DESIGN_REVIEW.md`.

    What it does not buy: a snapshot at a client-chosen `atClusterTime`, which
    stays refused, and a snapshot older than the retained window, which answers
    SnapshotTooOld (239) rather than the present.

    And one divergence the row *created* and then removed: `fullDocument:
    "updateLookup"` can now be answered as of the event, and mongod answers it
    with the **current** document. The precise answer was the wrong one; the
    lookup matches mongod and the version index is not consulted for it.
  - ~~**an error inside a transaction does not abort it here.** mongod aborts on
    WriteConflict; this server leaves the transaction open and lets the client
    abort.~~ **Closed**, and the rule turned out to be wider than the row: it
    counts a failed *statement*, not only a failed command, so an insert
    reporting a duplicate key as a `writeErrors` entry beside `ok: 1` ends the
    transaction too — which is the case it exists for. It lives in dispatch,
    after the handler, so no handler has to remember it. A write-write conflict
    is answered **at the write** now rather than at the commit, with
    WriteConflict (112) and a TransientTransactionError label, and it needed no
    MVCC: every open transaction's buffer already sits in the session table
    under one mutex, so the check is a walk of the others and lives in
    `txn_buffer` rather than at the seven call sites that buffer a write. The
    *read*-write half is still judged at the commit and is still stricter than
    mongod — that one is the entry above and is deliberate.
  - ~~**`readConcern: snapshot` on `abortTransaction`** answers NotAReplicaSet
    (123) here and 125 there — the same deliberate snapshot refusal the
    concerns corpus is red on, reached through a command that does not read.~~
    **Closed with the snapshot itself.** Probed on 2026-08-14 over raw OP_MSG:
    `abortTransaction` with `readConcern: {level: "snapshot"}` against an open
    transaction answers `{ok: 1}`, and `commitTransaction` with the same
    refuses with InvalidOptions (72) "read concern snapshot not supported",
    which is the measured mongod rule that a commit takes `local` and nothing
    else. Neither command answers 123 for anything any more.
  - ~~**`create` inside a transaction**, which needs the catalog lock
    exclusively — the one lock a design built on deferring writes cannot
    defer.~~ **Closed, and the reasoning was backwards**: a transaction buffers
    *intent*, and the commit already holds that lock. See the DDL entry below.
  - ~~**`dbStats`/`collStats`** answer CommandNotFound here where a transaction
    answers 263 there, because this server does not implement them at all.~~
    **Closed by M6.** Both exist now and both are absent from the allowed list,
    so they answer 263 with mongod's sentence. Measured on the way: the
    `$collStats` *stage* answers 263 with a **different** sentence ("Stage not
    supported inside of a multi-document transaction: $collStats"), which is
    also the answer this engine needs — a pipeline inside a transaction reads
    the merged view, and a `count` reporting the committed number while the
    transaction held unapplied writes would be wrong in the direction nobody
    checks.

- **Two `find` divergences recorded since M4 are closed**, because the
  transaction suite is what finally sent them: a missing `filter` defaults to
  `{}` rather than answering BadValue, and a `filter` that is not a document is
  TypeMismatch (14) naming `FindCommandRequest.filter`. Worth noting as a
  pattern rather than two fixes — both had been measured, written down and left,
  and what moved them was a corpus that happened to exercise them.

- **`zig build test -Doptimize=ReleaseSafe` had not compiled since the pager
  grew its second backing.** `std.c.mprotect` takes a `*align(page_size_min)
  anyopaque` and `protect_range` handed it an `*anyopaque`, which is alignment
  1; pointer arithmetic drops the reservation's alignment too, so the
  annotation alone was not enough. One line, and what it cost is not:
  `protect_stable` is on in exactly the builds that could not compile, so the
  belt that makes a missed copy-on-write segfault in the suite — ground rule
  6, Amendment A1's mechanical half — was absent from every ReleaseSafe run in
  between. Worth stating as a *process* item rather than a bug: a gate that
  does not build is a gate nobody is running, and nothing in the repository
  said so.

- **A descending index answered every sorted read backwards.** Found while
  measuring the key-direction row below, and not that row: it is a wrong
  answer, and as old as `-1` support. `createIndex({a: -1})` followed by
  `find({}).sort({a: 1})` returned the documents in *descending* order, with
  `ok: 1` and none missing; and the compound case does not even need a
  descending index overall — `{a: 1, b: -1}` answered `sort({a: 1, b: -1})`
  by reading forwards, which orders `b` the wrong way round.

  The cause is a rule borrowed from a layout this codebase does not have.
  `index_provides_sort` compared each sort key's direction against the
  component's, exactly as mongod's planner does — and mongod's leaves *are*
  laid out per component. Here they are not: `encode_key` never applies a
  direction, and the header over `entry_less` says so outright. Every tree is
  ascending in every component, so `{a: 1, b: -1}` is byte-for-byte the layout
  of `{a: 1, b: 1}`. The rule is now the layout's — the sort's own directions
  decide and must agree with each other, and a mixed sort falls back to
  sorting in memory. `tests/spec/indexes/sorting.json`, 14 cases; 8 go red
  against the old rule. The pinned scorecard did not move: 39 of its files
  sort and not one creates a descending index first.

  Measured beside it and deliberately not pinned: **tie order**. Where several
  documents share a sort key, mongod returns them in the order of whichever
  index it walked and this server in `_id` order. MongoDB does not define it,
  so every value in that corpus is distinct rather than either answer being
  written down.

- **A key-pattern direction is any non-zero, non-NaN number — closed.** The
  row below predicted the shape and the cost correctly. What it did not say is
  that keeping the number is not only about the echo: mongod keeps `{a: 1}`
  and `{a: 2}` on one path as **two indexes**, so the raw number is part of
  what a key pattern is, and `dropIndexes` naming one must not find the other.
  The catalog keeps it behind a **fourth value of the per-component kind
  byte**, which costs no format change and no `catalog_version` bump — the
  third value (hashed) made the same argument, and so did the free list and
  the partial filter. Two divergences left in place: mongod keeps the client's
  BSON *type* (a `long` 3 echoes as a long there, an int here), and the
  default index name is the **driver's** — a raw `createIndexes` with no
  `name` is refused by mongod outright, so this server's name generator is a
  fallback nothing reaches.

- ~~**An update's refusal is a command error here and a `writeError` there.**
  Measured while implementing the array-filter operators, and it is not about
  them: mongod answers a malformed update with `ok: 1` and a per-statement
  `writeErrors` entry, where this server answers a top-level command error.
  Same code, same message, different shape — and it decides whether the rest
  of a batch runs.~~ **Closed, and this entry outlived it.** Re-measured on
  2026-08-14 against a two-statement `ordered: false` batch whose first
  statement is a malformed `$pop`: the reply is `ok: 1, n: 1, nModified: 1`
  with a `writeErrors` entry at index 0, and the *second* statement ran — the
  surviving documents say so, which is the assertion that matters here rather
  than the reply's shape. It was closed by the `ordered`/`writeErrors` work
  further up this section and nobody came back to strike this row.

- **mongod counts a no-op `$sort` as a modification.** `{$each: [], $sort:
  {x: 1}}` over an already-sorted non-empty array answers `nModified: 1`
  there and 0 here, while `$slice` keeping everything and `$position` with an
  empty `$each` answer 0 on both. `nModified` here is the storage layer
  reporting whether the bytes changed; reproducing mongod's answer means
  logging a write that changes nothing, which is the worse trade.

- ~~**Only `$push`'s operands are judged before the scan.** mongod parses the
  whole update document before looking for a match; this server now does the
  same for `$push`'s modifiers and still defers the rest, so `{$pop: {a: 5}}`
  against a filter matching nothing answers ok: 1 here and FailedToParse
  there. One walk in `validate` would close the class.~~ **Closed by the
  "eight more operands" entry above**, which is the walk this row asked for.
  Re-measured on 2026-08-14 against a filter matching nothing: `$pop` 9,
  `$inc` 14, `$mul` 14, `$pullAll` 2, `$currentDate` 2, `$rename` 2 — six
  refusals where the row predicted `ok: 1`. Two rows in this section described
  the same work from opposite ends and only one of them was struck.

- **An unbounded recursive parser was a remote denial of service, and it was
  reachable from an ordinary insert.** `bson.zig`'s document parser is the
  repository's standing exception to TigerStyle's ban on recursion -- AGENTS.md
  records the exception and calls bounding it "tracked work" -- and it had no
  bound at all. Measured on 2026-08-14 over raw OP_MSG: a document nesting
  ~20,000 levels was accepted, and one nesting ~30,000 **killed the server
  process**. No panic, no log line, every other connection gone with it, from one
  command any unauthenticated client could send. Nothing was stored, so nothing
  came back on reopen; what it cost was availability, which no other bug in this
  file has been able to reach since the M0 lock leak.

  Bounded at 200 levels, checked on entry to both the document and the array
  path -- separately, because a chain of `[[[...]]]` never passes through a
  document and would have walked past a check on the document path alone.
  Mutation-checked one guard at a time. 400,000 levels is now an error and the
  server stays up.

  ~~Two things left recorded rather than fixed. **200 rather than mongod's
  documented 100** ... And **the refusal closes the connection rather than
  answering**~~ — **both measured and closed.** mongod 8.3.7 in a container,
  binary-searched with the same probe against both servers: it accepts **178**
  levels under `{_id, v: ...}` and refuses 179 with **Overflow (15)**, "BSONObj
  exceeds maximum nested object depth in element with field name '<path>'" — and
  the connection survives. The documented 100 is not the limit it enforces.
  `max_nesting_depth` is now 181, which is the constant that puts this server's
  boundary on 178 exactly, verified by re-running the search rather than by
  arithmetic. The refusal is answered rather than dropped: the header parsed, so
  there is a `requestID` to respond to, and a client can now tell "your document
  is too deep" from "the server died". A message too short to hold a header is
  still closed, because there is nothing to answer with.

  What is left is the field path in the sentence. mongod names the chain that got
  there; this parser knows the depth it stopped at and not the path, and a
  sentence naming the wrong field is worse than one naming none.

- ~~**Refusal messages that name the offending value.**~~ **The renderer exists
  and the first sentence is byte-identical.** `bson.render_element` prints a
  value the way mongod prints one in an error, and every rule in it was read off
  8.3.7 because none of them is derivable: a document is tight (`{a: 7}`) and an
  array is loose (`[ 1, 2 ]`) *in the same sentence*; a whole double drops its
  fraction; a string takes double quotes and an ObjectId single ones; a date is
  `new Date(0)`. `PathNotViable` now answers "Plan executor error during update
  :: caused by :: Cannot create field 'b' in element {a: 7}", compared against
  mongod across six value shapes and identical on all of them.

  ~~**What is left is the second sentence and a second spacing rule.**~~
  **Both landed.** `createIndexes` answers "Error in specification { key: { x:
  "bogus" }, name: "x_1" } :: caused by :: Unknown index plugin 'bogus'" —
  byte-identical to the measurement. It needed `render_doc_spaced`, a *second*
  renderer rather than a flag on the first: the spacing goes all the way down, so
  the nested `{ x: "bogus" }` is spaced where the update sentence's nested
  document is tight. Same server, same release, two rules. It also quotes the
  spec the *client* sent, which the handler has in hand, so no diagnostic had to
  carry it.

  The row is closed. What no sentence here reproduces is a rendered value in a
  message nobody has measured — and the rule that produced this row twice is
  that there is no third renderer to be inferred from the first two.

- **What the index corpus caught that was not about indexes: `{a: null}` did
  not match a missing field.** `find({a: null})` has to match a document with
  no `a` as well as one holding an explicit null. This server matched only the
  explicit one — with or without an index — and `{"a.b": null}` matched
  nothing at all. Two layers already believed otherwise and only the matcher
  did not: `index.build_entries` stores a missing field as null under a
  non-sparse index, and `evaluate_index`'s sparse guard exists specifically to
  stop this query reading an index that skipped those documents, so the guard
  was defending a behaviour that did not exist. Fixed narrowly, for
  `$eq`/`$in` and their negations only — a missing field is not null to
  `$lt`, `$exists` or `$type`. The pinned crud+aggregate scorecard did not
  move (228/63/196): it does not cover the question.

  Three neighbours were measured at the same time and left alone, each its own
  item:
  - **Comparison operators are not type-bracketed.** mongod's `$lt`/`$gt`
    family only matches values in the same type bracket as the operand; this
    server compares across the whole BSON order. So `{a: {$lt: 5}}` matches
    `{a: null}` here and not there, `{a: {$lte: null}}` misses the documents
    it should match, and `{a: {$not: {$gt: 5}}}` excludes `{a: []}` and
    `{a: {b: 1}}`. One root cause, four visible divergences, and it is in the
    shared query path so it is one fix for every command. — **Closed.** All
    four held up and the measurement added three: `minKey`/`maxKey` operands
    are *outside* the brackets and compare against every type (which is what
    `{a: {$gte: MinKey()}}` is for); a missing field is a null to `$lte` and
    `$gte` as well as to `$eq`, so the M3 rule was drawn one line too narrow;
    and NaN follows IEEE rather than the canonical order, so every inequality
    against it is false and only the equality-inclusive two match a stored
    one. The planner needed one matching change and it is the only part that
    could have lost documents: a sparse index must be declined for a
    `minKey`/`maxKey` bound as it already was for a null one, because both
    reach a document that has no field at all. `tests/spec/operators/
    brackets.json`, 25 cases.
  - ~~**A dotted path through an empty array is treated as absent.**
    `{"a.b": null}` now matches `{a: []}` here and does not on mongod: an
    array traversed with no elements yields no values, which mongod does not
    read as a missing field.~~ **Closed.** The row asked for the collector to
    report that it stepped through an array; what it actually needed was
    narrower and cheaper. `query.path_absent` is a second walk asking only
    "was this path *missing*, or did it distribute onto nothing", and it runs
    **only when the collector came back empty** — threading a flag out of both
    collectors would have put an out-parameter on the hot path of every filter
    field of every scanned document to answer a question that only matters when
    there is nothing to answer it about. Written for both layers, because a
    rule in one and not the other is a filter that changes its mind after a
    checkpoint.

    The measured table, now a unit test: `{a: 7}` and `{a: [{}]}` match
    `{"a.b": null}` (missing, and an element missing it); `{a: []}` and
    `{a: [1, 2]}` do not (nothing to descend into); `$exists: false` is
    unmoved, since "has no `a.b`" is a different question from "counts as
    null"; and `{"a.5": null}` matches an array of two, because a numeric
    segment addresses one element rather than distributing and past the end is
    missing. Mutation-checked in both walkers separately.

    ~~**And the fix's own measurement found a narrower gap.** `{"a.b": null}`
    against `{a: [{b: 1}, {}]}` matches on mongod and does not here, because the
    first element yields a value and `path_absent` is never consulted.~~
    **Measured and closed.** The inference was right -- mongod 8.3.7 answers
    `[1, 3, 5, 7]` where this answered `[1, 3, 7]` -- and the fix is not the
    per-element collector the row feared. The missing null is **added** to what
    the path yielded instead of substituted for nothing, by running the operator
    twice (once over the values, once over a lone null) and combining: `.any` for
    `$eq`/`$in`/the inequalities, `.all` for `$ne`/`$nin`, because the negations
    have to hold for every candidate. No allocation, and the second walk is asked
    only for a **dotted** path -- a single segment cannot distribute, so the
    common case pays nothing. Six queries over eight documents, identical on both
    servers.
  - **A key-pattern direction may be any non-zero, non-NaN number.** mongod
    accepts `{a: 2}` and `{a: -0.5}`, takes the sign as the direction and
    echoes the value back verbatim from `listIndexes`; `{a: 0}` and `{a: NaN}`
    are 67. This server accepts only ±1 and answers 2 for the rest. Echoing
    the value back means `IndexKey` would have to carry the raw number, which
    is why this is not folded into the hashed commit. — **Closed; see the
    entry above for what the implementation added to this.**

- **M3's second corpus is `tests/spec/operators/`.** The eight operators PLAN
  §3 names all answered `bad update` with code 2, one message for every
  question — and `$push`'s `$slice`, `$position` and `$sort` were parsed,
  accepted and *dropped*. `{$each: [3, 4], $slice: -3}` appended both values,
  sliced nothing and answered ok: 1 with modifiedCount: 1, which is the same
  class of wrong answer the positional operators were. 102 cases, recorded red
  at 18/84 and driven green.

  It found one thing that was nobody's operator: **an upsert never reported the
  `_id` it generated**. `Engine.insert` writes a generated `_id` into the bytes
  and leaves the caller's tree without it, so `upsertedId` came back null and
  `findOneAndUpdate` with `returnDocument: after` returned a document with no
  `_id` — the only name the client has for a document it has never seen. Fixed
  in `build_upsert_doc`; the pinned crud corpus never noticed because its
  upsert cases match `upsertedId` loosely.

  Pipeline-style updates went into the same corpus rather than an eighth
  directory -- another shape of update document, sharing the recorder and the
  masking. 23 cases, and the one that decides the design: **the `_id` survives
  every stage**, including `$replaceRoot` and `$project: {_id: 0}`, because a
  pipeline update rewrites a document rather than replacing one document with
  another. A stage setting it to something else is ImmutableField (66). That
  work also gave `aggregate` `$replaceWith`, which it never had, since the
  stage compiler is shared.

  Left open, measured and deliberate: ~~`$bit` is not implemented (mongod has it,
  no driver in `tests/` sends it, and it is not in the M3 row)~~ — **implemented,
  every rule of it read off mongod 8.3.7 rather than the documentation, and two
  of them are not what the documentation leads you to: a missing field is
  *created* from 0, so `{$bit: {gone: {or: 4}}}` writes 4; and a `long` operand
  *widens* the field, so an int32 under `{or: <long>}` comes back an int64. All
  four refusals are `BadValue` with four different sentences, three of them
  byte-identical to mongod's and the fourth needing a third rendering shape --
  it names the document as `_id: 1`, without braces, where the update sentence
  writes `{a: 7}` and the index one writes `{ key: ... }`. Compared side by side
  on values and refusals; identical on every shape tried; ~~and the
  conflict check stops after 64 distinct paths in one update rather than
  refusing a legal wide update.~~ **The second is closed, and the reasoning in
  it was the bug.** "Refusing a legal wide update would be worse than missing a
  conflict" trades a visible refusal for a silent wrong answer: 64 harmless
  paths followed by `{$set: {"f0.inner": 2}}` was *accepted*, and an update that
  applies two operators to one path is wrong in the data rather than in the
  reply. That is the trade amendment A6 exists to refuse. The bound moved to 512
  -- 8 KiB of frame, and past anything a driver sends -- and meeting it is now
  `BadValue` with a sentence naming the limit. mongod has no such limit, so this
  is a divergence, but it is a refusal instead of a wrong answer, which is the
  whole of A6. Mutation-checked: restore the silent stop and the new test reds.

  **`$push`'s `$sort` was on that list and is closed.** It was larger than
  "accepts only a one-field key document": a pattern may name any number of
  fields, dotted ones included, with ties falling through to the next key and
  then to sort stability; a direction is exactly 1 or -1 in any numeric type,
  which is *not* a key pattern's rule (`$sort: 2` is refused where
  `createIndex({a: 2})` accepts it); and mongod has six distinct sentences for
  a bad `$sort`, two of which differ by a single `$`. The modifiers are also
  **judged before the scan** — mongod parses the whole update document before
  it looks for a match, so a malformed `$sort` against a filter matching
  nothing is still an error, where this server answered ok: 1 with n: 0.
  `push-modifiers.json` 21 → 36.

- **M3 update operators** — *closed*, and this entry is what the row cost on
  the way. `distinct` landed first because it was a
  whole missing command with no dependencies, and measuring it turned up three
  things worth keeping, none of which are `distinct`'s to fix:
  - **An unknown query operator matches nothing instead of erroring.**
    `{x: {$bogus: 1}}` answers `ok: 1` with an empty result on `find`, `count`
    and `aggregate` alike, where mongod answers `BadValue` (2) "unknown
    operator: $bogus" on all three. Measured on both servers side by side.
    This is the same class as M2's six silent wrong answers — a typo'd
    operator reads as "no matches" — and it lives in the shared query path, so
    it is one fix for every command rather than one per command. It predates
    `distinct` and is not in its commit for that reason. — **Closed, and it
    was three bugs wearing one coat**: an unknown *name*, an operand the
    operator cannot take (`$in: 5`, `$size: "x"`, `$and: []`, a regex handed
    to `$lt`), and a real MongoDB operator this server lacks. Twelve of
    sixteen probe rows, every one of them "no documents match". Judged at
    parse time by `query.validate_filter`, which is what mongod does — an
    unknown operator is an error over an empty collection too — and wired into
    every command that takes a filter, the `countDocuments` fast path
    included. The unimplemented operators are *refused* rather than answered,
    which is amendment A6's rule and a deliberate, visible divergence;
    `tests/spec/operators/filters.json` therefore records the refusals and
    leaves those to this list. Three rules the measurement settled: **the
    first key decides** whether a document is operators or data (as it already
    does for an update document), `{a: {}}` is a *value* and matched every
    document in the collection when read as an empty operator list, and
    `$comment` is parsed and ignored.
  - **A non-string collection name is `BadValue` where mongod says
    `InvalidNamespace` (73).** Dispatch refuses it while resolving the lock
    target, before any handler runs, so this is one answer for the whole
    command table. Worth correcting as its own commit, with the codes measured
    per command — three `db.aggregate()` cases in the corpus fail on the same
    message for an unrelated reason (they name no collection at all, M4).
  - ~~**`distinct` is unbounded in memory**, holding every value at the key
    before deduping. mongod caps the reply at 16 MB.~~ **The cap is measured and
    implemented**: 20 MB of distinct values answers **17217**, codeName
    `Location17217`, "Executor error during distinct command on namespace: <ns>
    :: caused by :: distinct too big, 16mb cap" — byte-identical here now. The
    check is on the **deduped** set, which is the part worth getting right: 20 MB
    of one repeated value is one value, and refusing it would be a wrong answer
    where mongod returns a one-element array. Both are asserted. The *collection*
    is still proportional to the documents matched, as `$group` and `$sort` are;
    the cap is on the answer, which is what mongod bounds too.

  Left deliberately: `distinct-comment.json`'s "pre 4.4, server error" case
  wants a *document*-valued `comment` refused, because this server reports
  4.4.0 and mongod only accepted one from 4.4.14. `estimatedDocumentCount`
  already carries the identical standing failure, and emulating a bug fixed in
  4.4.14 for one command would make the two disagree. `distinct-collation` was
  waiting on M8 and failing with the honest "expected 1 elements, got 2"; since
  M8 it fails with the refusal instead, which is the shape every collation row
  in the scorecard now has.
- **M4, the honest standalone** — *done.* `commitTransaction`/`abortTransaction`
  answer IllegalOperation instead of CommandNotFound, `startSession` and
  `refreshSessions` are implemented, and `readConcern`/`writeConcern` are
  judged instead of discarded. `tests/spec/concerns/` is 57/57, recorded from a
  standalone mongod 8.3.7 and driven green; the whole measured matrix (16
  commands × 5 levels, 9 read-concern shapes, 26 write-concern shapes) diffs
  byte-identically against the real server, messages included.

  **The pinned scorecard did not move — not a case, not a byte.** 39 crud files
  name a `writeConcern` and 8 name a `readConcern`, and every one asks for
  something a standalone honours, so they were passing for the right answer by
  the wrong route. Worth recording because the prediction was that they would
  move.

  Four things the corpus measured that no amount of reasoning would have given:
  - **Read concern is judged in three phases** — shape, then a per-command
    table of levels that command supports at all, then the deployment. That is
    why `count` refuses `snapshot` with InvalidOptions (72) and `find` refuses
    it with NotAReplicaSet (123): `count` supports every level *but* that one,
    so the second phase answers before the third is asked.
  - **A fractional `w` is truncated toward zero before anything is judged.**
    `{w: 1.9}` is one acknowledgement and is accepted; `{w: 2.0}` is not.
  - **`wtimeout` is never type-checked** — a string, a bool and a null are all
    accepted — while `j` is, and `w` is by a rule of its own.
  - **`txnNumber` must be an int64**, where this server also took an int32.

  Deliberate divergences, both recorded rather than chased:
  - **`writeConcern` is judged after the session fields, not between them.**
    mongod answers a `w: 2` beside a malformed `lsid` for the `w`, and a `w: 2`
    beside a bad `txnNumber` for the number — write-concern parsing sits
    *between* mongod's two session checks, which are one check here. A client
    sends one malformed field at a time, so every realistic request is answered
    identically.
  - **The two transaction commands judge concern *shapes* and skip concern
    *verdicts*.** That much is reproduced (measured: a bogus level is BadValue,
    an unhonourable one is IllegalOperation), and it is what
    `Command.refuses_regardless` exists for.

  And one divergence found on the way past, belonging to `find` rather than to
  this row: **`find` with no `filter` answers BadValue (2)** where mongod
  defaults it to `{}`, and `filter: null` answers BadValue where mongod answers
  TypeMismatch (14). Measured on both servers side by side.
- **M4.5 transactions** — *reviewed, see amendment A7 and
  `docs/M4_TRANSACTIONS_DESIGN_REVIEW.md`.* The row split: M4 is the honest
  standalone, M4.5 is the advertisement and the transactions. Three things the
  review settled that were open here:
  - **COW vs undo is not the choice.** The COW is for the checkpoint, not for
    readers, so there is no MVCC either way. The choice is whether writes
    buffer until commit or the log grows an abort record — a log-format
    question, not a command-layer one, and the write path's stated order
    (`db.zig:1510`: log and fsync, *then* publish) is what forces it.
    *Half-wrong, and the half that was wrong is the conclusion*: buffering was
    the right answer and still is, but "no MVCC either way" followed from
    looking at the pager, and the versions were in the **slab**. A replace
    writes the new document at a new offset and leaves the old bytes where they
    are until a rebuild or a window reclamation takes them, so the engine
    already had the versions and lacked only a way to *name* them —
    `src/versions.zig` is that name and not a version chain, which the record
    format (no header, amendment A3) could not have carried anyway.
  - **Snapshot isolation is not on offer cheaply**; a serialised design gives
    something stronger, minus a stable read snapshot against non-transactional
    writers. Measured against mongod, which does hold one. *Overturned by
    `docs/M4_5_MVCC_DESIGN_REVIEW.md`*: it was on offer, and the price was the
    reclamation horizon — while a transaction is open no slab window is handed
    back — and `tests/e2e/soak-horizon.js` is what measures that price.
  - **Retryable writes come first**, because advertising `setName` turns them
    on for every write whether or not anyone asked.

  ~~Still open at M4.5: the collection-lock model. A transaction spanning two
  collections needs two collection locks, against `Collection.lock`'s stated
  one-at-a-time invariant (`db.zig:199`) — the same objection that kept
  `$lookup` out of M2.5's first cut and that `$out`/`$merge` raised in A6.
  Three milestones have now hit it; it is one decision, not three.~~
  **Settled, and it was one decision**: `docs/M4_LOCK_MODEL_DESIGN_REVIEW.md`,
  implemented as `Engine.LockSet` — the `(db, coll)` ordering is structural, an
  unordered acquisition cannot be written, and the always-on assertion between
  neighbours is the mechanical half. `$lookup` is the third caller and needed
  nothing new beyond `Command.own_coll_locks`, which lets a handler build the
  set from its own pipeline; see the `$lookup` entry near the end of this
  section.
- ~~**A virgin database reports no `operationTime` at all.** The clock starts at
  zero and only a write moves it, so a database that has never been written to
  sends neither field where a real replica set always has *something* —
  `rs.initiate()` is itself a write. A driver reads the absence correctly (it
  simply does not enable causal consistency yet) and the first write starts the
  clock, so this is coherent rather than broken.~~ **Coherent, and it cost a
  transaction case.** "A driver reads the absence correctly" was true and
  incomplete: a driver with no `operationTime` for a session cannot attach
  `afterClusterTime` to its next transaction, and the upstream `abort` case
  asserts exactly that the second transaction's first command carries one.
  Traced by dumping what the driver actually sent — against this server the whole
  first transaction went out with no `$clusterTime` either, because nothing had
  moved the clock: the collection is created by the transaction's own *buffered*
  insert, and a transaction that aborts applies nothing.

  The clock is seeded from the wall clock at `open` now. It cannot go backwards
  by more than it already did — it restarted at **zero**, which is as far back as
  a clock goes — and the seeding is monotonic against a *restored* clock by
  construction: the checkpoint's catalog section carries the time, so it may
  already be ahead of the wall (a client may gossip up to a year out), and
  `tick`'s rule takes the next ordinal for an earlier wall second rather than the
  earlier second.

  **The upstream transactions gate is now 71 pass / 2 fail on both servers, with
  identical failing sets** — "abort with majority" and "multiple commits in a
  row", which mongod fails too. Measured side by side against mongod 8.3.7.
- **M4.5 the cluster clock** — *reviewed, see
  `docs/M4_5_CLUSTER_CLOCK_DESIGN_REVIEW.md`.* Measured against a replica set
  and a standalone side by side. Three things the review expected and the
  measurement contradicted:
  - **A future `afterClusterTime` is refused instantly, not waited for** —
    InvalidOptions (72) at 0 ms, even one second ahead. On a primary there is
    nothing to catch up to; waiting is a secondary's problem and a single-node
    set has none.
  - **The clock does not tick on its own.** Idle three seconds, `$clusterTime`
    did not move. A clock driven entirely by writes is not an approximation of
    mongod here, it is what mongod does here.
  - **A client can push the clock forward by up to a year** by gossiping one,
    which means the refusal above is a consistency check and not an
    authorization one — a client wanting a future timestamp accepted need only
    gossip the clock there first.

  The row is therefore *protocol, not mechanism*: causal consistency already
  holds on this engine, because a write is published before it is acknowledged
  and there is one node. What has to be built is a monotonic number, emitted on
  every reply including errors, accepted back with a drift bound, and compared
  — no waiting anywhere. It cannot land in halves: emitting `operationTime` is
  what makes a driver start sending `afterClusterTime`.

- **M4.5 retryable writes** — *reviewed, see
  `docs/M4_5_RETRYABLE_WRITES_DESIGN_REVIEW.md`.* Measured over raw OP_MSG,
  because the driver replaces `lsid` with its own implicit session and owns
  `txnNumber`, so the feature cannot be observed through it at all.

  Four things the review settled, each of which changes what has to be built:
  - **They cannot land before the advertisement.** M4's review had them first
    in a sequence; measured, a standalone refuses `txnNumber`, so the client
    that could exercise them is the client the handshake already told not to
    try. They are one change with the `hello` change, not two.
    *Half-retracted while building it:* the constraint holds one way only.
    Advertising `setName` makes every driver attach a transaction number to
    every write, so the advertisement cannot precede the feature. But the
    feature can precede the advertisement, and be measured doing it — the
    raw-wire corpus the review asked for in §5 is precisely the client the
    handshake has not spoken to. §5's answer dissolved §1's conclusion and the
    review did not notice.
  - **The key is `(lsid, txnNumber, stmtId)` and the command's content is no
    part of it.** The same pair carrying a *different command* — a `delete`
    where the first was an `insert` — replays the insert's result. A retry is
    not recognised, it is assumed from the key. `findAndModify` is the one
    exception, checking compatibility and answering Location40608.
  - **mongod stores a pointer into the oplog, not the results**, reaped by
    session age (30 minutes), which is why its table is bounded by live
    sessions rather than by writes. The analogous shape here is a catalog
    section rather than a log-only record: our log is truncated at each
    checkpoint, so a log-only table would lose a session's record at a
    checkpoint boundary — a correctness cliff wearing a performance
    parameter's clothes.
  - **A failed statement is not recorded**, and a `txnNumber` below the
    highest seen is TransactionTooOld (225) whether or not it was ever used.

  And the gate is worse than the transaction row's: **31 of the 35 upstream
  files need `configureFailPoint`** and none runs on `single`, because a
  retryable write is about a lost acknowledgement and you cannot produce one
  without injecting the failure. The wire fact — the same key arriving twice —
  *is* reproducible by hand, but not through `run.js`, which drives the real
  driver. So this row needs a raw-wire corpus, a fifth harness beside the four
  recorded ones. It is the largest unpriced item in M4.5.
### M6 — what measuring the admin commands settled

The row is closed: `dbStats`, `collStats`, the `$collStats` aggregation stage
and `listDatabases`' options. `serverStatus`, `ping`, `buildInfo` and
`dropDatabase` durability were already in place, the last of them with the
drops that stopped resurrecting.

**The row began by finding a bug that was not in it.** `collStats` takes a
collection name, so the first question was what a collection-targeting command
answers when the name is not a name — and the answer was that `{insert: "",
documents: [...]}` **created a collection whose name was the empty string**,
which `listCollections` then reported and no driver call could address again. A
namespace that existed and could not be reached. mongod refuses it, and refuses
it uniformly across thirteen commands where this server sent a generic BadValue.

Two rules there, and the split is what only a comparison produces: a name that
is the command's *own value* goes through namespace parsing (InvalidNamespace,
naming the type it got or the database it managed to parse), while a *named
field* — only `getMore.collection` — goes through the IDL first, so absent is
IDLFailedToParse, non-string is **TypeMismatch** rather than InvalidNamespace,
and only the empty string reaches the namespace check, with a third sentence
again.

**The same quotient, answered two ways, twice.** `dbStats` and `collStats` over
one collection disagree about `avgObjSize` (33.333333333333336 versus 33) and
about a scaled size (89 bytes at `scale: 1024` is 0.0869140625 versus 0). One
keeps the remainder, the other integer-divides. They also disagree about a bad
scale: `dbStats` refuses anything above 2^50, `collStats` parses an int and
*saturates* at 2147483647. The unit test asserts the pair together, because the
obvious tidy-up — one number path for both — would silently make one of them
wrong.

**`nameOnly` changes what the filter can see**, not just what comes back:
`{nameOnly: true, filter: {empty: false}}` answers an empty list, because the
entry being matched has only a `name` by then. `listDatabases` had been
accepting and ignoring `nameOnly`, `filter` and `authorizedDatabases`, and
answering from any database; `{filter: {name: "orders"}}` returning every
database is the same class as the drops that resurrected — right-looking and
undetectable.

**`db.c.stats()` is not the `collStats` command.** In `mongosh` 2.x it is
`[{$collStats: {storageStats: {}}}]`, so the command alone left the first thing
a person types after connecting broken. The stage and the command share one
emitter for that reason. The gate is `tests/e2e/mongosh-smoke.js`, run by the
shell rather than the driver, and it passes 28/28 against mongod and 28/28 here.

Recorded in `tests/spec/admin/` (58 pass, 1 deliberate red) with a README that
explains what a corpus over storage figures can and cannot assert.

**What still differs, and why:**

- **`fsTotalSize` and `fsUsedSize` are not sent.** They are the filesystem's
  free space, Zig 0.16 has no portable `statfs` (only the Linux syscall number,
  no darwin binding), and a hand-declared struct whose layout is wrong yields a
  plausible number for how much disk is left — the one class of wrong answer a
  client cannot detect. One corpus case asserts the divergence rather than
  fifteen carrying it.
- **`wiredTiger` is not sent** inside `collStats` or `storageStats`: naming a
  storage engine this server does not use would be the one lie in an otherwise
  measured reply. `indexDetails` is sent empty, which says exactly that.
- **`latencyStats` and `queryExecStats` are refused** (A6): no per-collection
  latency histogram, no scan counters, and zeros there would say nothing has
  ever read this collection.
- **A `decimal128` scale is refused** with a sentence of this server's own,
  because mongod's lists `decimal` among the types it accepts and sending that
  while refusing one would contradict itself. decimal128 is stored and never
  decoded here, as `$mod` already records.
- **A bare `$collStats` over a namespace that does not exist, followed by other
  stages**, is refused rather than answered without them: the walk reads
  documents through a collection it does not have. Exotic, and refusing beats
  silently dropping a stage.
- **Unknown top-level fields are tolerated** where mongod answers
  IDLUnknownField (40415). That is this server's standing stance, documented in
  the `distinct` test and depended on by the upstream CRUD corpus (`comment` and
  `rawData` arrive through that door), so being strict on three commands and
  lenient on twenty would be worse than either. It is a *different* thing from
  ignoring a known option, which is what this row fixed.
- **`{aggregate: 1}` with a stage this server does not implement** answers
  "Unrecognized pipeline stage name" where mongod would run it — `$documents` is
  the real case. The database-level refusal names the stage that needed a
  collection only when the stage is one this server has, precisely so it does
  not claim a collection was the problem when it was not.

### M9: the framing landed first, and then the codec

OP_COMPRESSED's wire format came in one commit ahead of any codec -- the
wrap/unwrap round trip, the *original* opcode being restored so the rest of the
server never sees that a message arrived compressed, the uncompressed size
treated as a **claim** rather than a fact (a header naming more than
`max_message_size` is refused before anything is allocated), and a compressor
the handshake never offered refused rather than guessed at. At that point the
row was groundwork and this section said so: `noop` (id 0) round-tripped, no
driver offers `noop`, so nothing real could reach it.

**The choice of codec was forced, and the row closed on it.** Of MongoDB's
three, `snappy` is not in Zig's standard library at all and `std.compress.zstd`
only *decompresses*; accepting either would promise a reply this server cannot
produce, so both are refused **symmetrically** -- not offered in the handshake,
and an error rather than a guess if a client sends one anyway. That leaves
`zlib`, which `std.compress.flate` does in both directions and which every
driver speaks. Two commits were spent on the codec, and what cost them is worth
keeping: **both halves failed on the same assert, in the same mode-dependent
silence.** `Compress.init` asserts its output writer has a buffer and the
`Allocating` writer it was handed starts with none; fixing that exposed the twin
in `Decompress.init`, whose window buffer was 4096 where the algorithm requires
`max_window_len`. Both aborted in ReleaseSafe and ran green in ReleaseFast --
the third time in this project that only ReleaseSafe told the truth, and the
reason both modes are gates. The output buffer is sized to zlib's documented
worst case (input + 0.1% + 12, plus header and footer), because deflate can
exceed its input on incompressible data.

**Negotiated in `hello`/`isMaster` and applied by the transport**, so no command
handler knows compression exists -- which is the seam the row is worth having.
`offered zlib+snappy -> ["zlib"]`, `offered snappy+zstd -> []` and the
connection talks plain OP_MSG. The gate is the official driver on
`compressors=zlib` inserting, counting, reading by `_id` and round-tripping a
2 KB field over OP_COMPRESSED both ways, which is the "a driver has actually
spoken it" this section demanded before calling the row done.

### M8 collation was accepted and thrown away

This section used to read "collation is still refused on every command that
takes one, which is the honest state and not a regression". It was neither: the
measurement said `{locale: "en_US", strength: 2}` answered `ok` and compared
bytes, so a client asking for case-insensitive matching got a case-sensitive
answer with nothing to tell it so. The section describing the intent instead of
the behaviour is how that survived eight milestones -- the same failure the M8
row in §3 had, and the reason both were rewritten together.

The refusal is now in the **dispatch**, which sees every command, including the
per-statement collations in `update`, `delete` and `createIndexes` that a
top-level check missed. `{locale: "simple"}` is accepted because it *is* the byte
comparison this server already does, and nothing may ride along with it: a
`strength` or a `caseLevel` beside `simple` is refused too, because those are
the fields that would change the answer. The pinned scorecard went 244 -> 243,
and the one lost case counts an exact match where the collation could not have
changed the result.

Everything past `simple` -- `strength`, case folding, locale tailoring -- needs
the comparator, the sort and the index key encoder to agree. That is **declined
rather than deferred**: it is a real row and not a parameter, and nothing in the
plan schedules it.

### M7's gate could not grade a server

The row's gate was written as "auth spec suite (subset) green". Fetched, it is
two files: `mongodb-oidc-no-retry.json`, which needs an OIDC provider, and
`connection-string.json`, which asserts how a *driver* parses a URI. Neither says
anything about whether this server authenticates anybody.

That is the third time an upstream suite could not see the row it was assigned to
-- M3's three features, retryable writes' 31-of-35 failpoint files, and now this
-- and the answer is the same one: a local gate that drives the real driver.
`tests/e2e/auth.js` is 23 checks and asserts the things that would be silently
wrong: that the *only* commands answering without credentials are `ping`, `hello`
and `isMaster`, that a wrong password and an unknown user are indistinguishable,
that `usersInfo` never carries a credential, that `logout` really
de-authenticates, and that a user survives a restart -- without which `--auth`
would lock everyone out of a database they can no longer open.

### `$lookup` and `$facet`, and the lock set the first one needed

Both landed. `$facet` was self-contained; `$lookup` was not, and what it needed
was not the join.

**A lookup reads a second collection while dispatch holds the source's lock.**
`Collection.lock`'s rule is one at a time, relaxed by M4.5 only for a *sorted*
set, and taking the foreign lock ad hoc admits the `a -> b` / `b -> a` cycle.
Reading it unlocked was never the cheaper option: a concurrent writer moves
B+tree pages under copy-on-write, so that is a race and not a stale answer. So
`aggregate` grew `Command.own_coll_locks` -- dispatch still resolves and
validates the namespace and no longer takes its lock, and the handler builds an
`Engine.LockSet` from **the pipeline** (the source plus every `$lookup`'s `from`)
and acquires it in order before a document is read. A pipeline naming more
collections than the set holds is refused rather than partly locked.

Measured semantics, none of which the documentation states plainly: an array
`localField` joins **by element**, a **missing** `localField` is null and joins
to a foreign `null`, `as` overwrites and may be dotted, and a `from` naming a
collection that does not exist joins to an empty array rather than failing.

Refused and recorded rather than hidden: `$lookup` with a `pipeline` or `let`,
which needs a sub-pipeline per input document -- ignoring it would join on
everything and answer a longer array than was asked for. `$facet` refuses
`$facet`, `$out` and `$merge` inside itself with mongod's own Location40600.

*The `$lookup` shape was measured on 2026-08-15, so it is on record even though
the feature is not built.* Correlated: `{$lookup: {from, let: {kk: "$k"},
pipeline: [{$match: {$expr: {$eq: ["$k", "$$kk"]}}}], as}}` runs the pipeline
once per input document with `$$kk` bound to that document's value. Uncorrelated:
the same without `let` names no outer field and every input document gets the
*same* array. The blocker is not the loop — it is `$expr`, which this server
refuses and which the correlated form is written in, so this row sits behind the
`$expr` row rather than beside it.

- **M5 change streams** — *reviewed, see
  `docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md`.* The review retired this row's own
  guess: **the feed cannot be log-seq based**, and not for a performance reason.
  An insert, an update and a replace are all `upsert` in the log, carrying the
  resulting document and nothing else — so which of the three happened cannot be
  recovered from it, and what an update *changed* is simply not there. A feed
  rebuilt from the log would emit every update as a replace with no
  `updateDescription`: plausible, wrong, undetectable. Events are published by
  the write path instead, which is also what makes the TTL sweeper, `$out` and a
  transaction's commit publish for free.

  What that costs, stated rather than hidden: the feed is memory, so a restart
  empties it. mongod's window is its oplog's and answers ChangeStreamHistoryLost
  (286) for a token outside it; this answers the same code for the same reason,
  with a smaller window.

  Measured facts that shaped it, none in the documentation: a change stream is
  an **ordinary `aggregate` and an ordinary `getMore`** — no `tailable` flag, no
  new command — and the tailability *is* that the cursor id survives an empty
  batch; `postBatchResumeToken` rides every cursor reply including empty ones;
  `invalidate` closes the stream and carries no `ns` at all; and projecting out
  `_id` is ChangeStreamFatalError (280) at getMore time rather than at parse
  time, because an event without a resume token is one a client cannot resume
  past.

  **All of that landed** -- `$changeStream` and the cursor source behind it, a
  `getMore` that waits holding no lock, `postBatchResumeToken` advancing past
  events a `$match` filtered out, and drop → invalidate through the ring so a
  parked reader is woken by the same mechanism that delivers to it.

  Two of the four things this entry listed as left have since closed, and
  neither closed as its own row:
  - **`fullDocument: "updateLookup"`** was refused for want of a snapshot. The
    snapshot arrived with MVCC and the obvious implementation -- answer the
    document *as of the event* -- turned out to be the wrong one: mongod
    reports the **current** document and says so, because the version at the
    change is what 6.0's pre- and post-images are for. So the lookup is a
    lookup and the version index is not consulted for it. Being more precise
    than the contract is still not the contract.
  - **`renameCollection`** exists now, and with it the change-streams gate went
    **20 pass / 0 fail -> 22 / 0**: the two `rename` cases were the last
    reachable ones in it. A rename publishes `rename` carrying `to` -- the only
    way a watcher of the old namespace learns where the documents went -- and
    then `invalidate`, which closes every stream on the old name.

  ~~What is still left: **`updateDescription` reports top-level paths** where
  mongod reports the dotted path inside a subdocument -- a coarser answer, never
  a wrong one~~ — **closed.** `build_update_description` descends while both
  sides are documents, so `$set: {"a.b": 5}` reports `{"a.b": 5}` rather than
  the whole `a`. It was never a wrong *value*, and that is exactly why it
  survived: a client re-reading the field saw the same thing, while a client
  *diffing* `updatedFields` was told every sibling of the changed field had
  changed too. Removals are dotted with it. An array is still reported whole,
  which is the honest summary of a change this engine does not track element by
  element, and a subdocument replaced by a scalar reports the field rather than
  descending. Mutation-checked; the change-streams gate stays 22/0, which is the
  point worth noting — the upstream suite's dotted-path cases are gated above
  4.4 and could not have caught this either way.

  ~~Still left: **the ring's capacity is a constant**, `feed.zig`'s
  `capacity = 1024`, which is a policy nobody has data for and should become a
  flag.~~ **Closed**, and the "nobody has data for it" is the argument rather
  than the obstacle: the right window is a property of a deployment -- how fast
  its writers are and how far behind its watchers may fall -- and nothing here
  can measure that for someone else. `--change-stream-events` and
  `--change-stream-bytes` are how a deployment disagrees with the defaults; the
  two bounds stay two because they bound different mistakes. Zero means the
  default rather than "no history", since a flag that switches change streams off
  by looking like a small number is a footgun. `Engine.reconfigure_feed` refuses
  after the first event with an assertion, for a sharper reason than tidiness:
  `head` is an index modulo the capacity, so resizing a non-empty ring would not
  lose history, it would *misread* it and hand a reader another event's bytes.
  Per feed rather than global, because the C API and the browser front-end each
  open their own engine.
- **C API**: exact surface (open/close, command exec, cursor iteration,
  error reporting) — after the compat milestones, on the D1 seam.

- **Phase two's designs, none of them written yet.** D8 says a deferred design is
  grilled before it is relied on, and these are the questions each row owes
  before it has code. They are listed now so the grilling has an agenda rather
  than to pre-empt it.

  - **P0, the advertisement.** *Answered — amendment A9.* `hello` says what it
    already said; the qualification turned out not to need a field, because the
    gap is a list of namespaces and commands rather than a property. Each one now
    answers truthfully or refuses.
  - **P1, TLS.** Zig 0.16's std has no TLS *server*. So: link one (which
    dependency, and what that does to `build.zig.zon`'s single-file story), or
    terminate outside the process and document that. The second is a smaller
    change and a worse product; it should be priced rather than assumed away.
  - **P2, authorization.** Where the check goes is settled by shape — the
    dispatch already resolves every namespace and sees every command, which is
    exactly what `drop`'s lock bug taught. What is open: whether roles are stored
    in the user's log record (M7's shape, and a format change) or in a catalog
    section, and what `usersInfo` shows of them.
    **Design approved and implemented, 2026-10-13:**
    - Start with `read`, `readWrite`, `dbAdmin`, `userAdmin` on a named database
      and `root` on `admin`. Refuse custom roles and unsupported built-ins rather
      than storing a grant that does nothing. `userAdmin` includes the ability
      to grant roles on its database; granting `root` requires an admin-scoped
      grant privilege. This is a security-sensitive permission, not a data role.
    - Normalize grants to `{role, db}` documents, serialize them as BSON inside
      the existing user record's `roles` binary field, and echo the normalized
      grants in `usersInfo` and `connectionStatus`. There is already an opaque
      role field in both the table and the durable record; no page or WAL framing
      change is needed. Verify retention across checkpoint, compaction, clean
      restart, and kill -9 before calling persistence complete.
    - With `--auth`, check privileges before any command side effect, including
      session/retry checkout. A new command has no grant by default. Check every
      namespace a pipeline reads or writes (`$lookup`, `$unionWith`, `$facet`,
      `$out`, `$merge`), rename source and target, and protected `system.*`
      namespaces. A command lock class is not a privilege classification.
    - Record an authenticated principal independently of the in-flight SCRAM
      conversation. Bind cursors and sessions/retry history/transaction state
      to that principal, not to a socket, so pooled connections of one user work
      and another user cannot reuse an id. Recheck permissions after role/user
      changes; revocation must cover a pending transaction at commit too.
    - Empty roles mean no data or administrative privileges, including for
      existing pre-P2 users. Do not silently convert old users to root. Upgrades
      need a documented local maintenance step with the listener isolated and
      authentication disabled to assign an explicit admin grant. Creating the
      first user over loopback remains the existing bootstrap exception; warn
      or refuse a first user that would leave the operator without an admin.
    - `--auth` off retains its current trusted-host semantics. Beta is the
      standalone/embedded deployment defined by the v0.1.0 bar, with TLS at a
      gateway, bounded operations, tested backup/restore and deployment paths;
      P4 replication and the P3 aggregation tail remain outside that bar.
    - The gate is a role/command/database matrix recorded from mongod 8.3.7,
      plus cross-namespace, cursor/session isolation, revocation, durability and
      unauthorized-write-no-side-effect cases. Mutation-check the enforcement
      and isolation checks, then run the existing fast/safe/e2e/spec gates and
      the performance comparison. Unsupported reference features are disclosed
      rather than counted as passes.
      The initial 522-case command/role/database matrix is recorded in
      `tests/spec/authorization/commands.json` from **mongod 8.3.9 standalone**.
      8.3.7 refuses to start on this host's kernel (SERVER-121912); 8.3.9 carries
      the corrected startup check. Existing 8.3.7 corpora are unchanged.
      P2 passes all 522 cases. Security adds 21 standalone and 31 replica-set
      observations: 27 matches and 4 intentional differences when mongod commits
      after all/partial revocation but this engine rechecks every predicate,
      including empty reads, answers 13 and leaves the document absent. Fixed,
      ephemeral predicates leave WAL/catalog framing unchanged. SCRAM escaping
      and missing-account rejection are verified. Unicode SASLprep is deferred;
      new/changed passwords outside printable ASCII are refused. Auth-catalog
      collection views, arbitrary usersInfo selectors and privilege expansion
      are explicit refusals.
  - **P3, `$expr`.** It is an expression evaluated *per document* inside a
    filter, and this server has an expression evaluator already — M2.5's. The
    question is whether the two paths share it or the filter grows its own, and
    the answer decides whether the query planner can ever use an index for an
    `$expr` predicate (mongod can, for a narrow class).
  - **P4, replication.** The first question is the one that decides the rest:
    the log is a **WAL and not an oplog** — records are physical (`upsert` carries
    the resulting document, §6's change-stream review measured that an update and
    a replace are indistinguishable in it) where an oplog is logical and ordered
    by a term. Either the log grows a second, logical stream, or the feed becomes
    it and gains durability. Both are format changes and one of them is most of
    the milestone.
  *Reviewed, see `docs/C_API_DESIGN_REVIEW.md`; written before any code and
  awaiting its grilling.* Two decisions were taken going in: the surface takes a
  **BSON command document** rather than a wire frame (`wasm.zig` takes a frame
  because its host was already building them for the byte diff; a C caller has
  no such reason), and a **handle is single-threaded**, with the reply borrowed
  until the next call on it. Three things the review found by reading rather
  than assuming: `wire.Message` needs no frame to be built, so the bare-document
  surface costs one parse and no synthesised header; the reply body is rendered
  one step *earlier* than `wire.finish` renders it, which is a third rendering
  path and is what the gate has to be aimed at; and **the TTL and cursor sweeps
  are `server.zig`'s fibers, not engine state**, so a C API that says nothing
  about them ships a database where TTL indexes never expire — they become
  host-driven calls. `wasm.zig` had the identical gap and **it is closed in the
  same pass** rather than left for the row that found it: `mfdb_sweep_ttl` and
  `mfdb_sweep_cursors`, the tutorial worker driving them once per snippet, and a
  `web/tools/smoke.js` case that mutation-checks red. Neither export takes a
  `now_ms`, and the review's first draft had both taking one: a host-supplied
  clock is the more testable shape and the one thing on that surface that could
  make a front-end delete documents the server would have kept. The word
  overruled in the line above is *cursor iteration*: a cursor here is a
  `getMore`, and a typed iterator would be a second command layer to keep in
  step with the first.

  **Built, and the four questions the review left open are answered.** Linkage
  is static with a hand-written header (`include/multiforadb.h`), because an
  embedded database is linked into its host and ten functions do not need a
  generator. `mfdb_version` reports the *library's* version and not the 4.4.0
  this engine tells clients: two questions, and one string answering both is how
  a host compares the wrong one — `buildInfo` still answers the other, and the
  4.4.0 stays as it is, since it is what makes a driver skip features this
  engine lacks and nothing about an embedder changes that. The fourth was
  answered differently from either option offered: **`mfdb_open` does not grow an
  options struct**, and `mfdb_configure_cursors` is the narrower answer for the
  one pair of knobs a host needs, which commits to no struct layout in the ABI.
  It refuses with `CursorsOpen` rather than reaching `reconfigure_cursors` with a
  cursor live — mutation-checked, and this is the sharp one: remove the guard and
  the gate does not fail, it *dies*, because the engine's always-on assert aborts
  the host process. A library that aborts its host over an argument is not an
  acceptable answer.

  One thing the byte diff cost on its first run, worth keeping because the shape
  recurs: **the server defaults to `--repl-set multifora`**, so every reply
  carried `$clusterTime` and `operationTime` and all 24 comparisons were exactly
  125 bytes apart. Both sides standalone is not a way of making the test easier —
  `add_cluster_time` returns early with no set name, so there is then nothing
  volatile in a reply at all and the comparison is against the bytes rather than
  against a mask.

### P4 — what closing it left behind, each a decision rather than a gap

Recorded at the close of P4 (2026-10-25); `docs/P4_CLUSTER_DESIGN_REVIEW.md` §6–§7
has the reasoning.

- **Journal compaction with a snapshot base.** The journal is retained from index
  1, which is what makes rollback (rebuild from the journal) and initial sync
  (Raft catch-up) one code path. Its cost is that both scale with history and
  `--repl-journal-max` bounds the set: at the bound writes are refused rather than
  history dropped. The pinned-COW base of the recovery review §5 is the candidate,
  together with snapshot+tail initial sync and the incomplete-history markers the
  mongod reference showed are owed after one (217 for a retry whose reply the
  snapshot cannot reconstruct). The active follow-up in §3 now has base-aware
  journal, archive, private Engine recovery, durable local publication and a
  protected-prefix builder and test-triggered member integration in the worktree.
  A received-image generation installer now supplies atomic image/journal/voter
  selection and snapshot-aware startup. Authenticated peer sessions now drive
  asynchronous validation and member adoption, with bounded image/tail leases,
  safe orphan cleanup and a live interrupted-transfer/leader-change gate.
  Member startup/rollback and repeated local compaction have a 60-check live gate.
  Automatic retention/configuration is now implemented in the worktree, with a
  small sustained-write/lease-expiry gate and passing mutation/regression gates.
  A native checkpoint worker has since been added. Its first corrected gate
  passes 32/32 after local commit-reply and post-retirement maintenance fixes.
  Whole-member native
  WAL/materialization accounting, scale/representation and
  benchmark measurements remain open; the full follow-up is not closed.
- **Dynamic membership.** `replSetReconfig` is refused (115); arbiters, hidden and
  delayed members, `votes: 0` and priority ordering among electable members are
  refused in the config. Joint consensus is its own design.
- **Peer transport encryption.** Peers prove a shared key with an HMAC challenge in
  both directions; the traffic itself is in clear, under the same gateway /
  private-network model P1 documents for clients.
- **One write gate.** The leader serializes every mutation for a verifiable total
  order. Concurrency expands only after equivalent ordering and publication gates
  are measured (`tests/e2e/cluster-bench.js` is the harness).
- **Change-stream history across a restart.** A member's stream positions by the
  journal -- `(entry, ordinal)`, the same on every member -- and shows only
  committed entries, so a token resumes on the new primary after a failover. The
  window is still each member's in-memory ring: a token older than it, or any
  token after every member restarted, answers ChangeStreamHistoryLost (286). The
  retained journal holds what a durable window needs; reading events back out of
  it is the design candidate.
- **What still applies through redo.** Committed on 2026-10-26, a member applies
  entries of document actions through the prepared path (`Gate.apply_durable`, design review
  §8): everything is prepared before the redo record, a shortage defers the entry
  instead of rebuilding, and publication cannot fail part way. Three things stay
  outside it, by the human's choice: entries with catalog or security actions
  (they redo under the exclusive catalog, and a failure rebuilds), startup
  recovery (a private Engine), and the leader's own writes, which are captured as
  they run and visible before the journal fsync, as a mongod `local` read is.
  Preparing catalog actions (an index built privately and swapped in) and running
  a leader's command into an overlay are each their own design.
- **History that cannot be allocated.** A change event or a prior version the
  Engine cannot allocate is dropped so the write does not fail. A dropped version
  raises the version horizon (a snapshot below it is told it is too old); a dropped
  event is still silent to a stream reading past it.
- **The streaming `hello`.** `topologyVersion` stays absent, so drivers poll; a
  failover is noticed at the next poll or at the first state-change code.
- **A full disk on a copy-on-write file system (2026-11-05).** The pager no
  longer preallocates data-file blocks on btrfs, bcachefs or ZFS
  (`pager.copy_on_write_fs`). There a rewrite of a page already written back
  needs a fresh block anyway, so `fallocate` never made a full disk an error
  rather than SIGBUS; what it did do was make every log fsync wait on extent
  conversion, measured at 7.2 of 11.4 s of a 1 GiB bulk load. The same check
  gates `Pager.punch_free`, which returns a dropped collection's blocks once
  neither image can reference them. ext4, xfs and tmpfs keep both behaviours as
  they were; `tests/e2e/diskfull.js` runs on tmpfs.
- **The two-phase insert covers the plain case only (2026-11-05).** An insert of
  at least 1 MiB is checked and logged whole, its commit started, and its
  documents published while the fsync runs (`db.Engine.InsertBatch`). A unique
  secondary index, a transaction, a replica set member or a retry with recorded
  statements keeps the one-pass path; covering a unique secondary means a staged
  key set per index.
