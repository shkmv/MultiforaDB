# Completed performance work

This is the historical design and measurement record for the five changes below.
[PLAN.md](PLAN.md) covers current work; [README.md](README.md) describes the
current engine. References to the old docs map, allocation model and Zig 0.16
describe the implementation at the time of these measurements.

Status: **all five items are done**, verified in `tests/e2e/results/phase2.txt`
through `phase6.txt`:

- updateMany 17.3 → 1.7 ms
- createIndex 62 → 51 ms
- `_id` sort+limit 6.2 → 2.4 ms
- `db on disk` 1025 → 97 MB
- `server RSS` 1979 → 539 MB, with the range scan at parity (the best run was
  faster than MongoDB)
- the global lock split into catalog + per-collection locks with
  cross-connection group commit (item 5: no regression on the
  single-connection benchmark; concurrent-write throughput 1 → 8 clients
  ~5.1k → 12.5k docs/s, 32 clients ~14.8k)

Current numbers and their meaning are in the README. The recorded baseline
is `tests/e2e/results/phase1.txt`, reproduced with
`bash tests/e2e/compare-run.sh 1g 16k`.

## Ground rules

These applied to all the work below and still apply.

- **Measure A/B on one harness. Do not trust the model.** Several predictions
  made while planning this work were wrong in both directions. CRC32 cost
  twice the estimate. One compaction fix was numerically identical to the
  code it replaced. A matcher change that measured 1.3x in isolation did not
  move its benchmark row at all. The cheap A/B: flip one line, rebuild, run,
  flip it back.
- **Mutation-check any test guarding an invariant.** Break the thing the test
  should catch and confirm it goes red. Several tests here looked reasonable
  and were only shown to catch a bug after this check.
- **The index invariant is absolute** (`src/index.zig` header): an index only
  generates candidates, and the full filter is re-applied afterwards.
  Over-approximating is slow. Under-approximating is a wrong answer.
- **The database must always open.** A unique index that finds duplicates in
  existing data logs a warning and continues. Replay never refuses to start
  over recoverable damage.

Verification for every item:

```sh
zig build test                       # unit, ReleaseFast
zig build test -Doptimize=safe        # again with safety checks on
zig build                            # NOTE: `zig build test` does not refresh the binary
node tests/e2e/e2e6.js               # 72 checks, self-contained, includes kill -9
```

Changes to the write path or the log format also need the crash pair
(`e2e2.js crash-a`, `kill -9`, restart, `e2e2.js crash-b`). Changes to
indexes need `e2e3.js` and `e2e4.js`.

---

## 1. B-tree over the encoded keys (done)

Implemented as a B+tree in `src/index.zig`:

- fixed 4 KiB slotted pages in a flat u32-addressed
  `ArrayListUnmanaged(Node)`;
- an append-only overflow slab for records longer than a quarter page (BSON
  strings reach 16 MB);
- leaves linked for ordered iteration;
- bulk bottom-up packing for `append_doc_entries` + `finish_bulk`;
- `remove_doc` regenerates entries and removes them with a descent plus a
  leaf-local edit;
- no rebalancing on delete (empty leaves are unlinked and dropped; internal
  nodes may have one child).

The flat node array is one contiguous byte range that item 4 can write into
a checkpoint. Deletes abandon dead pages instead of reusing them, so node
memory peaks at the tree's peak size, the same as the old entry array's
capacity did.

Recorded deltas vs `tests/e2e/results/phase1.txt`: `updateMany` 17.3 →
1.8 ms (from 2.8x slower than MongoDB to 3.7x faster), `createIndex` 62.4 →
50.8 ms. Verified with `zig build test` (ReleaseFast and ReleaseSafe), the
crash pair, `e2e3.js`/`e2e4.js`/`e2e6.js`, a 50k-entry stress (bulk build,
random inserts, random deletes, full drain) and a spill stress (2 KiB keys
through splits and internal nodes).

**Why.** Index entries lived in one sorted array, so inserting an entry
memmoved the tail. Building an index was fine (entries are appended and
sorted once), and so was removal (regenerated and found by binary search).
But inserting into a collection that already had an index was quadratic.
It also blocked item 2.

**What.** Replace `Index.entries` with a B+tree whose nodes live in a flat
`ArrayListUnmanaged(Node)` addressed by `u32`. Slotted 4 KiB pages. Keys
longer than a quarter of a node spill to an overflow slab (BSON strings reach
16 MB, so this is required). Leaves linked for ordered iteration.

The flat `u32`-indexed node array was chosen over pointer-linked nodes
because it makes the whole index one contiguous byte range. Item 4 can write
that into a checkpoint and read it back without rebuilding.

**Keep.** `append_doc_entries` + `finish_bulk` become bulk leaf packing
(sort, fill leaves, build interior levels bottom-up). `remove_doc`'s
regenerate-and-search approach stays the same; only the lookup underneath it
changes.

**Watch.** Deletion is where B+tree implementations usually go wrong. Not
rebalancing on delete (leaving underfull leaves for compaction to reclaim) is
a valid simplification and much easier to get right. Use it unless there is
a reason not to.

**Tests that must keep passing, unchanged:** the randomized `lookup_range`
check against a brute-force filter, and the `remove_doc`-versus-scan
differential. Both exist and both are mutation-checked.

---

## 2. Ordered `_id` index (done)

Implemented as an implicit `_id_` index on every `Collection`. It is a normal
`index.Index` with keys `[_id: 1]`, kept out of the secondary `indexes` list,
so `listIndexes`/`dropIndexes`/`createIndex` and the log format are
unchanged: no `index_create` record and no double listing.

- It is maintained in `upsert` (through the same reserve-then-insert
  protocol as the secondaries) and in `evict_doc`.
- It is rebuilt after replay by `build_all_indexes`, together with the
  secondaries.
- `index.plan` takes it as a separate argument, so `{_id: ...}` equality,
  `$in` and ranges use the tree. The old serialization-guarded docs-map fast
  path (`plan_id`, `value_fast_path_safe` and related code) is deleted.
- `sort({_id: ...})` becomes an index-ordered full scan with an early stop.

A full `_id` scan cannot miss a document. Every doc has an `_id`, the index
is not sparse, and its keys are canonical (`bson.encode_key` gives int32 1,
int64 1 and double 1.0 identical bytes).

Recorded deltas vs `tests/e2e/results/phase2.txt`: `sort({_id:-1}).limit(20)`
6.2 → 2.4 ms (from 2.3x slower than MongoDB to parity). Integer/string `_id`
point lookups, `$in` and ranges no longer do a full scan.

**Why.** `sort({_id: ...})` materialized every candidate, and integer `_id`s
fell back to a full collection scan on every `findOne`, `updateOne` and
`deleteOne`.

**What.** Give `Collection` an index over the encoded `_id`, maintained in
`upsert`, `evict_doc` and `apply_record`. Every document has an `_id` and the
index is not sparse, so the entry count equals the document count and a full
index scan cannot miss a document. The sort planner's full-scan plan requires
this.

Then delete `value_fast_path_safe` and related code (`src/index.zig`). It
exists only because `serialize_value` gives `int32 1`, `int64 1` and
`double 1.0` different bytes although they compare equal. `bson.encode_key`
already gives them identical bytes, so the guard is obsolete.

**Why it depends on item 1.** This index updates on every insert. With a
sorted array, each insert is a tail memmove: roughly 51 GB of memmove over
65,536 documents. It only looks acceptable because ObjectIds increase
monotonically and so append at the end. Random or descending `_id`s would
make bulk insert, currently the project's best result, much slower. Do not
land this on the array without an explicit, documented "append-ordered
`_id`s only" caveat.

**Watch.** A real `_id_` index may start appearing in `listIndexes` and
writing an `index_create` record to the log. `e2e3.js` asserts on index
listings, so check it before assuming the change is invisible. (It landed
with neither: the index stays out of the secondary list, so listing, drop and
the log are unchanged. Verified with `e2e3.js` unchanged.)

---

## 3. Block-framed compressed log (done)

Implemented in `src/storage.zig`:

- a 16-byte file header (magic, version, codec, block target), followed by
  blocks with 16-byte headers;
- each block holds the existing record framing unchanged
  (`Engine.apply_record` untouched);
- the integrity hash covers the stored payload bytes, so the decompressor
  only sees input already verified;
- ~256 KiB target per block. Records never straddle blocks: appends
  accumulate in memory, and the block is sealed when the next record would
  exceed the target;
- a short read, an impossible length, or a hash mismatch in the final block
  truncates cleanly; a mismatch elsewhere is `error.InvalidLog`;
- a hand-written LZ4 block codec (~1.7 GB/s measured), with a per-block
  codec byte that falls back to raw when compression does not help;
- `Engine.compact` uses the same `Log` API (deferred sync, one commit), so
  compacted logs are compressed too.

Recorded deltas vs `tests/e2e/results/phase3.txt`: `db on disk` 1025 →
97 MB (now smaller than MongoDB's 104 MB); bulk insert 816 → 722 MB/s
(the compression cost, accepted per the codec note below); reopen 0.8 s
unchanged. Verified with `zig build test` in all three modes (new LZ4
round-trip, corrupt-block and torn-tail tests), the crash pair, e2e6
(kill -9 mid-write), and two full benchmark runs.

**Why.** This was the largest remaining gap: 1.0 GB on disk against
MongoDB's 93 MB, because payloads were stored raw. Breaking the format was
acceptable.

**What.** A file header plus a sequence of blocks. Each block holds the
existing record framing, so `Engine.apply_record` does not change. Target
~256 KiB per block. Records never straddle blocks.

**The hash covers the compressed bytes as stored on disk.** If it covered
the uncompressed bytes, the decompressor would have to run over possibly
corrupt input before validation, and durability would depend on the
decompressor's error handling. Hashing the stored bytes means the
decompressor only sees input already verified.

**Torn tail and interior corruption must stay distinguishable**, as before.
A short read, an impossible length, or a hash mismatch *in the final block*
means a crash mid-append: truncate and return cleanly. A hash mismatch
anywhere else is `error.InvalidLog`.

**Codec: write an LZ4 block compressor** (~200 lines). Zig 0.16 ships zstd
*decompression only*, so zstd would need vendoring. `std.compress.flate` has
a compressor, but deflate level 1 is slower than the current insert rate, so
it would slow writes to shrink the disk. Keep a codec byte in the header so
raw stays valid (needed anyway when compression does not help) and zstd can
be added later.

**Watch.** `Engine.compact` uses the same `Log` API and so gets compression
automatically. It must still defer syncing and commit once.

---

## 4. Stop giving every document its own arena (done)

Implemented: documents are stored as canonical BSON bytes in a segmented
per-collection slab. Fixed segments keep spare capacity under one segment;
the docs map holds flat offsets that stay stable as the slab grows.

- The matcher walks the bytes directly and skips by length any field the
  filter does not name. It is differential-tested against the tree matcher
  on a corpus.
- `$match` in aggregate and the scan path never materialize stored
  documents.
- Sort, projection, updates, findAndModify and index entry generation use a
  borrowed spine (or the byte collector) into the slab.
- `bson.Document` keeps its arena-backed tree form for transient docs;
  stored docs are represented by their bytes.

Recorded deltas vs `tests/e2e/results/phase4.txt`: `server RSS` 1979 →
539 MB (2.4x smaller than MongoDB); `range-scan` 22.5 → ~12 ms (parity;
best run 11.2 vs 14.0); `proj` 4.1 → 3.4 ms. Verified with `zig build
test` in all three modes (zero leaks; the byte matcher differential), the
crash pair, e2e6, and the stress/spill programs.

**Why.** This fixed two gaps. RSS was 2.0 GB against 1.4 GB for a 1.0 GB
dataset, because each document had an `ArenaAllocator` and a second full
copy of its data as a `Pair` tree. The range-scan gap was not caused by the
matcher. It came from walking 65,536 documents that each lived in a separate
allocation, one pointer chase per document.

**What.** Store canonical BSON bytes in a per-collection slab; the docs map
holds a reference into it. Match against those bytes directly: walk the
element stream and skip by length any field the filter does not name. For
the benchmark document that touches ~40 bytes instead of 16 KB. Add a
borrowed parse (spine only, pointing into the stored bytes) for sort,
projection and update. `emit_docs` with no projection becomes a memcpy.

**Depends on item 1** indirectly. Index entry keys no longer alias document
arenas (fixed when entries moved to encoded bytes), but `Entry.id` still
aliases the docs map key. That aliasing must be understood before documents
start moving between slabs.

**Watch.** This is the deepest of the five changes and touches every test.
Land the byte matcher behind a flag and differential-test it against the
existing matcher on a corpus before switching over. Also replace the
fabricated `bson.Document{ .arena = undefined, ... }` values in `query.zig`
and `commands.zig` with an explicit view type. They work only because
nothing calls `deinit` on them, and they break as soon as `Document` changes
meaning.

---

## 5. Decompose the global lock (done)

Implemented:

- Collections are heap-allocated, so their pointers are stable; the map only
  holds them.
- A catalog rwlock guards the database/collection maps (shared for commands,
  exclusive for create/drop).
- One rwlock per collection guards its docs/slab/indexes.
- Lock order is catalog → collection → log lock. A thread never holds two
  collection locks at once; TTL sweep and compaction take collections one at
  a time.
- Appends never fsync. Each write command's epilogue commits once (seal +
  fsync) under a leader/follower group commit. The leader waits for writers
  that are mid-append (a pending counter) so its seal covers them. Followers
  whose records the seal covered skip their own fsync.
- `Engine.dup_index` moved per-collection.
- Compaction snapshots the collections without the log lock and retries if a
  writer appended during the snapshot (detected via the record seq). It then
  swaps under the log lock, so it cannot deadlock against a writer holding a
  collection lock.

The durability guarantee weakened from "the log always describes >= memory"
to ordinary `w:1, j:true`. An acknowledged write is fsynced before its reply
(the crash pair verifies it). An unacknowledged write may be lost. A reader
can see a write before its fsync completes.

Measured: no regression on the single-connection benchmark (phase6).
Concurrent durable-insert throughput scales ~5.1k → 12.5k docs/s from 1 →
8 clients and ~14.8k at 32. The fsync per commit still dominates
sequential-per-client workloads. Group commit coalesces when appends from
different collections overlap.

**Why.** One reader/writer lock covered the entire engine and was held
across fsync, compaction and reply construction, so writes could not use more
than one core.

**What.** A catalog lock over the database and collection maps, plus a lock
per collection. Order is catalog then collection, never the reverse, and
never two collection locks at once. The only cross-collection operations are
the TTL sweep and compaction, and both must take collections one at a time.
Then cross-connection group commit: a writer that finds no commit in
progress becomes the leader. It seals the buffer, compresses, writes and
syncs once for everyone waiting.

**Before changing anything, list what the current code relies on.**
`Entry.id` aliases the docs map key. `Engine.dup_index` is engine-global
state written by one call and read by the next. `Log.scratch` is a single
shared buffer, which is safe only because appends are single-writer.
Collections are stored *by value* in a hash map, so any insert can move them.
That one must be fixed first in any case.

**A durability guarantee changes here; make it an explicit decision.**
Currently the log always describes at least as much as memory, which is
stronger than MongoDB. Under leader/follower commit a reader can see a write
before its fsync completes, which is ordinary `w:1, j:true` semantics. Check
what `e2e2.js crash-b` asserts before changing it.
