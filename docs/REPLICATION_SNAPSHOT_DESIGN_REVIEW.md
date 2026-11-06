# Replication snapshots and journal prefix retirement

Status: implementation in progress, updated 2026-10-31. This extends the completed P4.
The user requested implementation of the snapshot-based journal. Existing P4
recovery and majority guarantees remain the constraints, not optional tradeoffs.
Member recovery, live test-triggered compaction and authenticated snapshot-plus-tail
transfer and automatic retention/configuration are implemented in the worktree.
Small policy mutation/regression gates pass; whole-member space, scale and
performance gates remain open. Implementation sections
below supersede the initial requirements where they report completed work.

## Authority and coordinates

A snapshot represents one exact committed journal anchor B = (index, term,
checksum), on the cluster's committed branch. Entries after B keep their original
indices and checksums. Snapshot publication must not reinterpret a locally
durable but uncommitted working checkpoint as committed state.

The durable state store continues to own term, vote and nominated commit C.
The journal header records its base B. A published snapshot must cover B before
a journal omitting entries through B can become active. Opening checks B <= C
and exact anchor identity at the boundary, before repairing a torn suffix.
The snapshot carries the replica set config previously held only at index 1.

## Storage protocol

The first primitive is a version-two journal header carrying B. Version-one
genesis journals remain readable and unchanged. A new tail is written to a
separate file; retained entries are copied without renumbering or reencoding.
Their hash chain therefore still proves the same history, starting at B's
checksum. The base supplies an anchor, not a fabricated entry or outcome.

This primitive alone never retires the active journal. Publication belongs to a
snapshot generation protocol: write and fsync snapshot contents and manifest,
validate the committed base, write and fsync the matching tail, then atomically
publish the active generation and fsync its directory. A failure of publication
durability fences the owner. The old generation is retired only after publication
is durable and readers have released it. Orphaned temporary files never authorize
a base, reset a vote or replace an acknowledged history.

The representation review must compare a pinned committed COW image with a
separate immutable snapshot generation. Persistent page pinning is new pager
work; a copied snapshot must account for copy cost, temporary space and memory
at tens-of-GB scale. The journal primitive supports either representation.
No representation is selected merely because it passes a small fixture.

## Engine and peer integration requirements

Snapshot recovery restores documents, collection UUIDs, index definitions and
sticky state, credentials/grants, clock, retry results and committed transaction
replies before replaying the tail. Recovery must validate cluster/member and
generation identity without adopting another member's mutable files in place.
Rebuild and rollback start from the committed base. A branch below B cannot
replace committed history.

A lagging or wiped member receives a bounded-memory, authenticated snapshot
transfer, validates the snapshot, installs it durably before serving, and catches
up with tail entries while writes continue. Transfer restart and leader changes
must not install a stale generation. Snapshot retention and transfer references
need explicit limits and cleanup ordering.

Preserve exact retry replies when retained. Where snapshot migration cannot
restore a reply, preserve incomplete history and answer 217 rather than execute
the write again. Stream history unavailable after retention or restart answers
286; a durable stream window remains a separate feature. An open transaction's
MVCC snapshot is not implicitly made durable or transferred to another member.

## Verification owed before completion

- Journal anchors, chain checksums, protected truncation and torn-tail handling
  across nonzero bases, with version-one compatibility and malformed-header cases.
- Crash and I/O-error injection at snapshot, tail, publication and retirement
  boundaries. Mutations must prove the ordering and protection checks have teeth.
- Restart, losing-branch rollback, wiped/lagging-member resync, concurrent writes,
  retry/transaction results and authorization after multiple compaction cycles.
- Sustained churn and tens-of-GB measurement: storage follows live data plus
  retained tail and bounded temporary generations, rather than lifetime history.
  Same-harness snapshot cost, recovery time, write throughput and latency.
- Fast/Safe units, rebuilt server, write/log/index/cursor/disk-full/cluster gates,
  upstream replica-set retryable-writes and transactions, scorecard and benchmark
  evidence required by PLAN and AGENTS.md.

Implementation progress and remaining work must be recorded as such. A new
journal format with unit tests alone does not complete this objective.

## Load liveness: known-leader contact — 2026-10-31

The reduced load investigation records follower journal syncs of 989/1,000 ms
against a 500-ms append RPC deadline and a 1,000-ms election timeout. The leader
closes both sockets before replies arrive and steps down. The timer also waits
for durable commit nomination through the journal lock. These are measured
couplings; increasing the election timeout alone does not remove them.

An independent authenticated `mfReplHeartbeat` connection per configured peer
carries only cluster identity, term and leader slot. A follower accepts contact
only for its already-known leader in its already-persisted current term. A new,
foreign, stale or different leader cannot establish authority through this path;
the existing durable append/vote/snapshot protocols must do that first. An
uninitialized, fenced, stopping or non-follower member refuses contact. No index,
commit point, applied time, vote or durable state is changed by a heartbeat.
The leader counts an accepted response only while still leader in the exact
request term. Heartbeat replies never update `match`, `next`, applied state or
the commit point. Linearizable reads retain their committed-noop proof.

Heartbeat workers and the timer are independent of the append/transfer workers.
The first comparison keeps append RPC deadlines unchanged, isolating contact
from the disk path without lengthening election or network failure detection.
A durable append whose reply times out is retried through the existing matching
and fsync rules; no heartbeat substitutes for that reply. The extra I/O and
connection cost of such retries must be measured before acceptance. Commit
nomination moves to its own worker with the same
captured-anchor validation and cancellation protection. The timer continues
expiring both clients and checking quorum. Term changes still require durable
storage and may wait during elections; stable-term contact performs no file I/O.

Verification must hold real journal locks across multiple election intervals,
check that writes remain unacknowledged until durable replication is released,
then verify exact contents and ordinary partition/failover behavior. Mutations
must reject heartbeat-to-commit promotion, wrong authority, and dependence on
the blocked journal/timer path. Compare the same bulk-load workload with the
unchanged election/heartbeat settings before retrying the scale lifecycle.

The candidate implements this path without changing any RPC deadline. Its clean
1 GiB run passes 7/7 with one election and no rollback, compared with the
baseline's repeated elections and rollback on the same workload. Append RPC
timeouts still occur, so their I/O/connection cost remains an acceptance item.
`tests/e2e/cluster-heartbeat.js` passes 14/14 on Fast and Safe, including real
journal/nomination pauses, a partition and the absence of premature majority
acknowledgement. Six focused authority/safety mutations and two live worker/timer
mutations fail at runtime and are restored. Detailed evidence and remaining
scale scope: `tests/e2e/results/snapshot-heartbeat-20261031.txt`.

### Native materialization packing observed during the clean pilot

The completed load in the still-running 2 GiB pilot has 32,744 documents and
2,147,547,984 BSON bytes. Settled native data files occupy 2,295,300,096 apparent
bytes on the primary and 4,653,084,672 on each follower. The followers report
about 2 GiB of free-ready/reclaimed storage and slab bytes near live bytes;
there is no open-snapshot reclamation hold. Counting reclaimed bytes alone
therefore does not prove the member's file footprint is bounded acceptably.

Prepared application reserves the sum of a collection's changed post-images as
one contiguous append region (`Plan.collect/reserve` and
`Engine.reserve_resolved_slab`). Each measured document is 65,586 bytes; a batch
of 64 is 4,197,504 bytes, slightly more than half of the usual 8 MiB extent.
Requiring the next whole batch to fit can abandon nearly half an extent, while
the primary's per-document reservation can fill it more densely. This is a
source-backed hypothesis for the difference, not yet a causal A/B result.

A candidate should size large prepared-batch extents to the required append
bytes with system-page alignment/headroom, while preserving the ordinary
per-document growth policy. It must reserve every page, window-map allocation,
index effect and publication resource before redo; publication must remain
infallible. Checkpoint interleavings, free-list reuse, failed preparation,
reopen and crash gates must still hold. Mutation-check the measured packing
bound by restoring the old extent choice, then compare on the same workload.
Do not merely reduce the batch size or discard the unused reservation guarantee.

The candidate and four focused tests now pass Fast/Safe (5/5 including the
root registration), with three distinct runtime mutations RED and a restored
Safe control. Whole-batch preparation chooses the required byte span plus a
system page of headroom for large requests, keeping ordinary growth lazy and
unchanged for small/document requests. Real durable follower application of
512 documents uses 33.8 MB alloc tail / 41.9 MB file length, versus 63.1 / 75.5 MB
with the old extent choice; checkpoint and two native reopens preserve every
document, secondary index and exact retry outcome. The other cases guard
publication resources, growth/cancellation failure and old-tail accounting on
allocation failure/retry. The change is adopted into the uncommitted worktree;
broad combined gates and the large workload comparison remain pending. See
`tests/e2e/results/snapshot-prepared-packing-progress-20261031.txt` for the fixture
correction, mutation scope, source manifest and logs.

Initial-load packing is only one part of the space requirement. Alternating
replacement churn can leave holes smaller than an individual document; native
defragmentation, lifetime bounds and the representation comparison remain owed.
The private builder's journal-copy bytes stay zero and its WAL is the 80-byte
marker in the pilot. Those savings do not close the live native-file bound.
Intermediate evidence: `tests/e2e/results/snapshot-materialization-observation-20261031.txt`.

### Disposable page reuse

The same pilot's post-churn builder data reaches 4,653,084,672 apparent bytes
while the builder WAL remains 80 bytes. Private reconstruction keeps watermark
and pager generation zero and never checkpoints. Retired pages consequently
stay in the ordinary pager's pending queue, whose promotion normally happens
only at checkpoint publication. The normal two-generation delay must remain:
current and predecessor durable roots may still reference those pages.

The private reuse API reclaims dead slab windows and promotes retired pages only when the Engine is
a disposable, restoring builder, its native committed sequence is zero, and
its marker remains header-only. It refuses calls while an outcome is being
applied, and the pager refuses any published/loaded root, stable prefix or held
generation. Reconstruction calls it between complete
resolved entries, after every operation and history effect has finished; no
borrowed document/index pointers may cross that boundary. No checkpoint,
watermark advancement, native redo, source-journal mutation or live Engine
publication is authorized by this API. A failure discards the scratch job.

Promotion reserves free-list capacity before changing queues and retains
coalescing/reuse rules. Collection and promotion are triggered at 32 MiB, with
a forced final pass. The ordinary slab collector conservatively keeps garbage
on its own allocation failure; ready-list reservation failure propagates without
changing queues. CPU cost and fragmented-churn behavior remain measurement items.
Ordinary Engines and published pagers are explicitly refused. A fixed 96 MiB
replacement history uses 41,463,808 alloc-tail bytes / 50,331,648 file bytes,
versus 116,961,280 / 120,913,920 without reuse, while preserving portable checksum
15391595044133047651 and Engine sequence 102. It checks the final document,
secondary index, other collection and retained retry image. The marker remains
80 bytes, native committed sequence and watermark stay zero. Eighteen focused
Safe checks and ten runtime mutations pass/restored; full Fast/Safe each pass
613 tests / 1 skip, with current live/crash/upstream gates refreshed. Current
large/default-job bounds are not yet established. This
does not replace the live native packing/defragmentation or persistent-COW
representation work. Evidence: `tests/e2e/results/snapshot-private-reuse-20261031.txt`.

## Implementation progress — 2026-10-29

The base-aware journal primitive is implemented in `src/repl_journal.zig`:

- `create_after` creates an exclusive, separate file with a checksummed 96-byte
  version-two header naming B; legacy genesis journals retain their 64-byte
  version-one header. `open_protected` validates B against the saved commit and
  term before repairing any torn tail. Generic genesis open does not silently
  adopt a based journal without a protected anchor.
- `anchor(B)` returns the snapshot boundary; `read(B)` and reads below B fail
  because the snapshot is not an invented journal entry. Append, replay, sparse
  lookup and protected suffix truncation continue from B.
- `copy_tail` requires B to be locally protected, validates its exact identity,
  checks capacity before copying, and preserves the original tail bytes and
  anchors. Failure affects only the unpublished target; source history remains.

Seven new unit tests exercise the primitive. The committed-base guard and the
checksum link to B were each removed temporarily; both focused gates went red
and both mutations were restored. Existing cluster behavior still uses genesis
journals. Snapshot contents, publication/retirement, recovery and peer installation
are the next implementation work; none is claimed by this primitive's tests.

On 2026-10-30 `src/repl_snapshot.zig` adds the immutable archive container. Its
128-byte checksummed header binds cluster and snapshot UUIDs, B, Engine sequence,
cluster time, byte/frame counts and a whole-body checksum. Frames are bounded by
the journal payload limit and individually checksummed. A config frame comes
first; outcome, session and database frames carry the future portable logical
image. Their semantic export/import validation is not implemented by this codec.

The writer exclusively creates a staging file with an invalid pending header.
Only `finish` writes the complete header and fsyncs; uncertain I/O poisons the
writer. The reader checks exact file length, identities, frame boundaries and
the entire body before exposing a borrowed frame. It does not publish a base or
decide commitment. Five tests cover round trips, all byte cuts and single-byte
corruptions, staging/finalization, bounds, identity and final-fsync failure.
Removing body validation makes the corruption test fail; the mutation is restored.

Verification for both foundations is recorded in
`tests/e2e/results/snapshot-foundation-20261030.txt`: Fast/Safe, focused format
tests, mutation checks, existing cluster 81/81, lifecycle 72/72 and the crash pair.
Those server gates exercise genesis journals; they are regression evidence, not
snapshot integration passes. The next section records the Engine implementation;
generation publication and automatic prefix retirement are still not enabled.

## Portable Engine image and private recovery — 2026-10-30

`src/repl_snapshot_engine.zig` now exports an exact committed image under the
cluster gate and exclusive catalog barrier. The owner supplies the certified
commit anchor; export refuses any speculative suffix, mismatched Engine sequence
or clock. This is a prototype barrier for measuring the immutable-image option;
its full-scan write pause is not yet accepted as the production scheduling policy.
The production source must be a private materialization of the durable prefix,
not merely a live Engine whose document applied anchor equals C: client session
checkout/abort/reaping may change memory-only intent without advancing that
anchor. Copying those rows into a published snapshot would make them durable.

A candidate background builder can capture an owned journal file handle, its
base and exact committed end offset under the ledger lock, then copy only that
immutable protected prefix into a private ledger while foreground writes append.
Retiring the active pathname must not close the captured handle or its base
archive until the builder releases them. Restore the prior base plus this bounded
tail into a private Engine, export the new image at C, and publish it against the
then-current durable tail. Measure this immutable-image candidate against pinned
COW roots before accepting its CPU, disk and foreground-latency cost.

The image carries database/collection identities, live documents, index specs and
sticky multikey state, credentials and normalized grants, exact retry results,
committed transaction replies and incomplete-history markers. It uses outcome
frames for resolved collection/document/user state, separate index metadata frames
for definitions and sticky flags, and bounded per-row/per-statement session frames.
The implicit `_id_` index is validated against the target's built-in index rather
than recreated as a secondary. No superseded document bytes or B+tree offsets are
transferred to another member.

`src/repl_snapshot_history.zig` reserves each target row's total statement and
reply capacity before streaming it, avoiding quadratic reallocation. Whole-row
counts are limited by the session memory budget, not one command's 100,000-item
batch limit. Testing a 100,001-statement row exposed the same incorrect limit in
the existing native checkpoint reader; that reader now uses the budget too.

`repl_recovery.Options.snapshot_reader` supplies a validated archive when a fresh
private Engine has no state below the journal base. Recovery checks the exact base
and cluster, imports the image before replaying the tail, then restores the local
sequence/clock and feed horizon. Existing checkpointed images can reopen without
reimporting the archive. Checkpoint-covered redo below the retired prefix is
validated for generation, sequence coverage and term; the boundary anchor and
every retained anchor are still checked exactly. This handles a crash after a
checkpoint is durable but before its covered WAL bytes are truncated.

Eight focused tests cover another member/generation, retained-tail replay,
checkpoint reopen without old journal entries, credentials/grants and partial
indexes, sticky multikey after the last array document is removed, refusal of a
speculative image or wrong base, 100,001 exact/incomplete statement replies,
retry after a late private-import I/O error, and covered old redo after retirement.
Mutation checks removed commitment validation, sticky state, incomplete markers,
the corrected checkpoint count bound and retired-prefix redo handling; all went
red and all mutations were restored. This is library-level image recovery, not a
live member installing or compacting snapshots.

Evidence: `tests/e2e/results/snapshot-engine-20261030.txt`. Fast/Safe and C API
gates pass; rebuilt-server regressions are cluster 81/81, lifecycle 72/72 and
the crash pair. Upstream three-member retryable writes and transactions retain
the recorded 109/1/32 and 132/15/111 totals. No new reference, benchmark or live
snapshot-compaction result is claimed by these regression runs.

## Durable local publication — implemented in the worktree, 2026-10-30

The active-generation marker is the active journal pathname itself.
Name the immutable archive by its exact base anchor, so a checksummed journal
header identifies the matching image without a separately mutable pointer:

1. Validate and fsync the image, install its immutable name, and fsync the directory.
2. Create and fsync a separate journal tail after B, preserving every durable
   retained entry and the nominated commit C's exact protection.
3. Rename that tail over the active journal and fsync its directory. Only then
   replace the live journal handle. Uncertain rename/directory durability fences
   the owner until reopen.
4. Retire old archives only after durable publication and release of any transfer
   references. Reserved orphan staging files never authorize a base.

Local compaction must preserve the durable term, vote and commit store unchanged.
Reopening must validate the image for the journal's base before any torn-tail
repair. New/lagging-member snapshot installation needs its own ordering for
identity, existing commit/vote protection, transfer restart and private Engine
installation; it cannot be implemented by resetting a voter file.
`repl_snapshot_store.zig` implements the local protocol and pre-repair validation,
with two prepared-image pins, canonical archive pruning and owned reader handles
that survive unlink. The dedicated Store and process-crash gates are recorded in
`tests/e2e/results/snapshot-publication-progress-20261030.txt`. The member does
not invoke the Store yet. Transfer policy and representation/scale measurements
remain required before the full objective is complete.

Archive v2 preserves the base's last applied operation time separately from a
clock advanced by client gossip. A retired prefix can no longer
be reread to recover that time; reporting a gossiped clock as an applied write
would make afterClusterTime wait for a write that never existed. The archive's
clock field restores the Engine clock; the member metadata/protocol must use the
separate applied time too. Local publication refuses legacy images with unknown
applied time. Recovery consumes and clears its borrowed reader
during opening, so a long-lived Context does not retain a stack-owned reader.

## Protected-prefix builder — implemented in the worktree, 2026-10-30

`repl_snapshot_builder.Source.capture` runs under the ledger lock, serialized
with Store publication/pruning. It captures the exact nominated committed anchor
C and its ending byte offset, the base B, the saved voter state and independent
read-only handles for the active journal and its base archive. Capturing does
not validate or copy the whole image. The captured prefix is immutable: later
branch repair cannot truncate below C, appends change only bytes above C, and
replacing a pathname leaves the owned handles usable. An owner must bound
outstanding captures; automatic scheduling is still member integration work.

`Source.build` runs outside live locks. It exclusively creates a scratch
directory, creates a private state store with the captured authority, validates
any pinned base image and opens a fresh private recovery Engine. Since 2026-10-31
the journal input is a read-only view of Source's owned inode, bounded at captured
C; the earlier builder copied that prefix into scratch. The live Engine is never
its input. The image therefore
cannot acquire memory-only session checkout/abort intent or a live client's
gossiped clock. Config comes from entry 1 or the prior image; applied time comes
from the prior image's applied time and retained outcomes, independently of its
possibly higher clock. Export verifies the private Engine applied exactly C.

`Journal.open_prefix` verifies framing, checksums, contiguous positions, term
ceiling and the exact final commit anchor, without repairing a torn suffix,
syncing the source or reading past the captured byte boundary. A partial frame
is an error even if the original inode contains more bytes beyond that boundary.
Append, preview, protection changes, truncation and sync refuse on a view; its
close frees buffers but leaves the borrowed file owned by Source. The ledger
also refuses voter-state changes before installing them. The sparse index is
sized from captured prefix bytes. Later appends and suffix repair above C may
continue on the live handle; a pathname switch cannot redirect the builder.

This removes the redundant scratch journal. The disposable reconstruction below
also removes native redo from the builder; scratch data and portable output
remain. It does not supply a persistent committed-COW
root or close whole-member scale bounds. Source handles still pin old inodes,
which the measurement harness must include until the source closes.

The output is exclusively created and remains unpublished. The builder removes
only its newly created scratch directory after closing all private files. If
cleanup fails, the reserved directory remains and a subsequent build refuses to
reuse it; it does not accumulate scratch generations. A failed output needs the
owner's staging cleanup. Each Source allows one build attempt and owns its source
handles until closed, including when active names have been replaced or pruned.

The focused gate covers capture followed by foreground append/commit/term changes,
memory-only live session changes, suffix replacement, another publisher switching
the active journal, a base archive pruned before building, exclusive scratch/output
ownership, no-advance/fenced capture, separate gossiped/applied times and corrupt
pinned images. These deterministic interleavings exercise the builder primitive;
they are not a running-member concurrent-compaction or scale measurement.

### Disposable builder reconstruction — 2026-10-31

The builder's scratch Engine is discarded after export or any failure. Its
authoritative inputs are the independently held image at B and protected journal
prefix through C; a crash never resumes its scratch files. Writing and syncing
a second native redo copy per input entry supplies no publication guarantee here.
The member's own recovery, running applier and received-generation validation
retain the durable redo protocol. Only `Source.build` selects disposable mode.

The mode requires a read-only journal view whose tail, protection and captured
voter's committed anchor agree. Private replay advances the same logical sequence
and applies the same validated outcomes, including session metadata, but leaves
`committed_seq` at zero. It does not append native redo, sync native frames or
publish a pager watermark. Export accepts this explicit private mode only while
restoring, with a zero native watermark and header-only scratch log, and still
requires applied == captured committed C and the exact descriptor sequence/time.
It does not relabel the scratch state as a durable native checkpoint.

The scratch log uses an exclusively created **file-header version 4** marker;
ordinary/explicit-native/recovery opens refuse it. This is separate from native
catalog version 4; normal member WAL remains file version 3. The marker is
fsynced and its parent directory synced before any scratch data creation. Scratch
reopen also refuses an existing file. Thus a leftover private data file cannot
be accepted as a completed ordinary materialization. Normal command dispatch,
catalog entry, mutation, commit, native redo and checkpoint entry points refuse
the mode. A distinct export-only catalog entry remains available to the builder.

The final archive still follows Writer.finish and Store's existing file/directory
durability and publication order. Failure leaves the live authority unchanged;
the owner removes staging and scratch under the existing reserved-name protocol.
The private data file still occupies disk and is not a persistent COW pin. This
change removes redundant redo IO; whole-member bounds and tens-of-GB foreground,
rollback and resync costs remain acceptance work.

The member integration below now replaces direct Ledger opening with pre-repair
archive validation and uses the image for config and startup/rebuild. Existing
voter history remains authoritative on every interrupted or failed snapshot install.

## Member startup, local compaction and crash recovery — 2026-10-30

`repl_member_storage.zig` opens the ledger with full base validation before torn
tail repair. Store.open_with_archive retains the validated reader for config and
Engine import, instead of scanning the whole image three times. Config bytes
are copied out of the image, the reader is rewound for recovery, and the reader
is released on both successful and failed opening. A long-lived recovery Context
keeps no borrowed reader. Rebuild and losing-branch repair use the same base.

Missing files no longer enter a destructive FileNotFound fallback. Both ledger
components must exist, or both must be absent in an identity-only directory with
no Engine files or other artifacts. A partial ledger, missing image, orphaned
history evidence or surviving Engine forbids creation. No existing journal or
voter is deleted to repair such a failure. This deliberately fails closed when
authority is missing rather than guessing that a partial ledger was never used.
Startup failure also closes the loaded Engine, reader, ledger, config and peers.

Applied time and committed time are reconstructed from the base applied time
and retained outcome times, including when a native checkpoint bypasses redo.
The Engine clock remains independent: gossip 1000 does not certify a write at
1000. A compacted peer advertises its exact base on append refusal; the leader
may raise its retry floor only after checking that exact anchor locally. Outbound
batches begin at or above the local base. This keeps healthy based members talking
through restart and failover without reading a retired entry.

One snapshot job is serialized by an outer job mutex, acquired without live
Engine locks. Capture takes Engine shared ownership, snapshot_lock and ledger_lock
briefly. The private build holds none of them. Archive preparation holds only
snapshot_lock. Publication takes Engine shared ownership, the cluster gate,
snapshot_lock and ledger_lock, then verifies that the live applied position covers
the candidate base. A lagging applier must catch up before any entries it still
needs can be retired. Uncertain publication fences/exits the member. A matching
Prepared handle permits pruning without rescanning the image under the write gate.

The lock order extends P4's: Engine lock -> cluster gate -> catalog/collections
-> snapshot_lock -> ledger_lock -> volatile mutex. The job mutex is outermost
and no ordinary command/rebuild acquires it. Store buffers and reader lifetime
are serialized by snapshot_lock. A group-concurrent worker bounds jobs to one;
cancellation closes source handles and prepared pins before member teardown.
Only the serialized job removes its reserved unpublished staging names and
scratch directory, after validating that a committed source exists.

**Triggering remains test-gated.** mfSnapshotNow runs the real member path behind
--enable-test-commands. Automatic thresholds and public configuration are still
owed, after bounded authenticated snapshot transfer works for members behind B.
It would be wrong to enable automatic retirement while a wiped member can only
request journal entry 1. The old journal-cap write refusal remains the safety bound.

The first live gate exposed that durable nomination ran only after applier work:
a writable primary could commit client writes while its applier slept and never
advance the durable C. Nomination now runs on the timer, at its existing one-second
cadence, and rechecks the captured commit index after acquiring the ledger lock.
This makes an idle primary and the end of a write burst eligible for snapshotting.

Nine focused member cases cover startup, config, exact times, checkpoint reopen,
missing materialization and losing suffix rebuilds, missing image/component
preservation, live publication excluding ephemeral intent, peer checksums and
refusal to retire ahead of the applier. Six runtime mutations went red and were
restored. tests/e2e/cluster-snapshot.js passes 60 checks: three compaction cycles
on every member with concurrent writes, retained catalog/index/history, full
restart, failover, live rollback above B, auth-required grant retention, and real
member SIGKILL after archive durability, active rename and directory durability.
The SIGKILL cases verify process recovery, not power loss.

Evidence: `tests/e2e/results/snapshot-member-20261030.txt`, including restored-source
Fast/Safe 511 pass / 1 skip, existing cluster 81/81, lifecycle/crash gates and
unchanged upstream three-member regression totals. No new reference or scale
measurement is claimed.

Still required: authenticated bounded image transfer and interrupted installation,
wiped/lagging-member catch-up under concurrent writes and leadership changes,
automatic thresholds/backpressure and configuration, retention/transfer limits,
representation A/B, tens-of-GB and foreground latency/throughput measurements.
The retained tail is still copied under the publication lock; its measured pause
may require preparing a protected tail prefix outside that lock. Durable stream
history remains separate; unavailable tokens still owe 286.

Received-image installation is not local compaction with its guards removed.
The remote B can exceed the receiver's saved C or its journal tail; an existing
voter must retain its term/vote and never regress/replace committed history.
Independently changing State and the active journal creates a crash interval in
which one rejects the other. The transfer slice therefore needs a durable install
intent and recovery reconciliation (or an equivalently atomic protocol), with
the private validated image/tail present first. Ordinary local Store.publish
deliberately refuses such an advance. Transfer staging names must be distinct
from the serialized local builder's cleanup names, and outgoing readers must
own bounded-lived file references across local retirement and leader changes.

## Received-image atomicity decision — generation directory

Use the equivalent atomic protocol rather than an install intent spanning two
mutable files. A received image, an empty tail based at B, and a copy of the
receiver's voter state live in a new, exclusively created `g-<uuid>` directory.
After validation and file/directory fsync, a version-two member.meta selects that
directory. The pointer replacement is the installation commit point. A crash
selects the complete old pair or the complete new pair, never a mixed journal
and voter. The generation directory's entry in the root must be fsynced before
the metadata pointer can be attempted, not merely by the pointer's final fsync.

Version-one metadata continues selecting the legacy root directory. The Engine
generation and storage generation are separate UUIDs: rebuilding disposable
Engine files must preserve the selected storage directory. The member's own
cluster/member identity remains unchanged when it already exists. A new receiver
uses its own member UUID, not the sender's identity.

At installation, under exclusive member/ledger ownership, compare the root
pointer and existing ledger, reject stale leader terms or an image below the
receiver's protected commit, and preserve its exact term and vote. Equal commit
indices require the exact old anchor. A higher B advances only the copied
commit, with the voter snapshot generation remaining monotonic. Do not mutate
the old pair. Any uncertain pointer installation fences the caller until reopen;
it must not delete the possibly selected directory. No reader is served until
the Engine has been rebuilt from the selected image and tail.

Chunks are bounded, sequential and retryable by exact byte comparison; no chunk
may modify a generation after validation. Validate the whole archive and restore
it into a private Engine before making it eligible for publication. Candidate
directories and incoming filenames are distinct from local-compaction staging.
Orphan cleanup, bounded leases and authenticated RPC integration remain part of
the transfer work, not properties inferred from this local storage protocol.

## Live receiver adoption

Private image validation holds the outer snapshot-job mutex and no foreground
Engine locks. The owner may keep accepting ordinary appends and votes during
that work. Adoption revalidates the set/config, receiver identity, leader and
term after taking the job mutex and exclusive Engine ownership. Static membership
must match byte for byte; existing peer clients/config allocations are retained.
A new member checks its configured host and refuses existing standalone files.
For its first config, bind the already initialized empty outbound clients once;
do not overwrite Client structs or their atomics while the timer expires calls.

Under snapshot_lock and ledger_lock, reject B below the current volatile commit,
not just the older nominated disk commit. Nominate that known committed point
before publishing so equal-index branch conflicts are also protected. Observe a
newer leader term through the normal durable term/vote protocol; never reset a
same-term vote. Once pointer publication succeeds, close the old Engine, ledger
and Store, adopt the selected handles and reset the volatile apply/majority-read
points. Rebuild the disposable Engine before releasing exclusive ownership or
acknowledging success. A post-publication rebuild error or uncertain pointer I/O
exits the member for startup recovery; it must not resume the old Engine.

Engine opening takes snapshot_lock and ledger_lock itself, so release those
inner locks after the handle switch while retaining exclusive Engine ownership.
The member remains in recovery during rebuilding. Peer appends/votes then use the
new ledger and normal term checks; elections remain suppressed until recovery
finishes. A timer nomination captured before the switch must recheck the current
nominated index under ledger ownership and skip an already-covered point, rather
than looking up a retired entry in the new journal.

At this owner-API slice, peer authentication, bounded sessions/leases, asynchronous
validation/status polling and cleanup remained required. The implementation below
now connects them; automatic retirement still requires production policy and gates.

### Transfer coordinator — implemented in the worktree, 2026-10-30

Code review confirms these requirements are connected through
`repl_snapshot_transfer.zig`, `repl_snapshot_sender.zig`, `repl_snapshot_cleanup.zig`,
`Node` and authenticated peer dispatch. The paragraphs below describe the implemented
protocol; final completion still requires the mutation, retention and scale gates
listed afterward.

Use one bounded incoming session per member, with a receiver-generated token and
cluster/leader/term/base/image/length binding. Repeated begin/chunk calls must be
idempotent; covered chunks are compared exactly. Reject gaps, oversized chunks,
foreign tokens and mutations after validation. Keep chunk I/O separate from the
Store buffers. A shared-key peer connection authorizes internal commands; ordinary
client authentication never authorizes these commands. New receivers choose their
own member UUID. Existing receivers preserve their established cluster/member.

Finish requests schedule private validation, rather than blocking the RPC while
an image is restored. Status polling reports phase/offset/current term and keeps
authenticated leader contact fresh. The worker exclusively owns a validating
Generation; timeout, cancellation or supersession cannot free it underneath that
worker. Recheck leader/term/config/commit after validation using the member API
above. Acknowledging chunks or validation is not acknowledging a matching journal
prefix: only completed durable adoption may advance the sender's match to B.
After adoption, ordinary AppendEntries starts at B+1 and drives catch-up.

An outgoing transfer owns its immutable image file handle across pathname
retirement, with bounded idle and absolute lifetimes. The source must also retain
the journal tail needed above that image until installation/catch-up is accepted,
or expire the lease and restart from a newer base. Pinning only the image while
retiring its required tail would strand the receiver. Bound concurrent leases by
the fixed membership and keep the hard journal-cap write refusal as backpressure;
do not let a disconnected member pin unbounded history. Leadership loss revokes
outgoing work, and receiver sessions cannot adopt on stale leader authority.

Cleanup runs only with exclusive ownership and a durably validated active
selection. It preserves the selected generation and any currently owned incoming
session or outgoing reader. Reserved unpublished candidates may be reclaimed;
component/image corruption never authorizes replacing or resetting voter state.
New-member crashes before selection must be restartable without mistaking an
orphan candidate for active authority.

One incoming session and at most one outgoing transfer per configured peer bound
concurrency. Chunks are at most 256 KiB. Idle leases default to 30 seconds and
absolute lifetimes to one hour; the policy below now exposes them in CLI/config. Higher-term
contact revokes the incoming publication permit, checked again after voter staging
and immediately before pointer rename. Busy worker state survives revocation until
completion. Only an installed reply advances match to B; normal append applies the
tail. Source retirement checks protect the required tail before building and at
publication; leadership loss or expiry releases that protection. A source whose
lease was removed cannot recreate it from a late response.

Startup validates the selected ledger/image before reclaiming unreachable owned
generation directories. Runtime cleanup follows completed adoption under job and
storage ownership. It preserves active/incoming UUIDs and unknown names; missing
metadata plus surviving voter/Engine files never authorizes deletion. Unreachable
garbage cleanup can defer after valid startup instead of preventing the DB opening.
Unused prepared archives are released without deleting active or other pinned bases.

The network gate is `tests/e2e/cluster-snapshot-transfer.js`: concurrent majority
writes, behind-window/wiped receivers, interrupted chunks, SIGKILL after selection,
leader supersession, retry/transaction history, forwarding by a received member,
and auth-required grant restoration. Paused-rebuild checks also cover an important
liveness edge: engine-free peer/hello replies borrow the clock nonblockingly, so
status polling does not wait for exclusive Engine rebuilding.

Transfer verification, including 15 focused and three live mutations, is recorded
in `tests/e2e/results/snapshot-transfer-20261030.txt`. The policy below adds
automatic thresholds/backpressure and public retention/transfer configuration.
Still required: whole-member native WAL/materialization accounting, sustained
large-scale bounded-space evidence, representation
A/B, tens-of-GB creation/recovery/resync measurements and foreground latency/throughput
and compatibility/benchmark gates. Tail copying still holds the publication lock;
measure its pause and prepare a protected prefix off-lock if needed. A durable
change-stream window remains separate. Fresh documentation-review verification is
in `tests/e2e/results/snapshot-transfer-review-20261030.txt`.

## Automatic retention policy — implemented in the worktree, 2026-10-30

Automatic compaction must use the same committed-prefix builder and publication
path as the test trigger. One worker checks eligibility once per second, and one
job mutex continues excluding local builds from receiver validation/adoption.
The operator's minimum byte threshold defaults to 256 MiB; zero disables automatic
jobs. Scale the normal trigger with the current immutable image size to amortize
rewriting live data. Clamp it to journal headroom so a small configured journal
does not wait for an unreachable threshold. Pressure near the hard write-reservation
bound may trigger earlier, but only when committed bytes can actually be retired.
No new commit means no rebuild, even if the uncommitted tail fills the journal.

Before scheduling, require a serving member, a nominated committed point beyond
B, and an applier covering that point. Count reclaimable committed bytes through
that exact anchor, excluding headers and speculative suffixes. Preserve source
image-plus-tail leases at both capture and publication. A stalled transfer or
lagging applier defers compaction; it never permits discarding required history.
The existing journal-cap write refusal remains the last backpressure boundary.

Failed/deferred jobs retry with bounded backoff rather than repeatedly rebuilding
an image under disk exhaustion or a transfer lease. Normal eligibility checks do
not scan archive bodies or borrow the live Engine for private reconstruction.
Once automatic retirement is due, defer new outgoing image leases until that job
has published (or failed for another reason); continue serving existing leases.
Otherwise an unreachable peer can repeatedly replace an expired lease before the
worker runs and starve retirement forever. Ordinary bounded append/refusal contact
must continue while a new image lease is deferred, so the source remains in touch
with its peers during a long private build. A transfer-pin deferral retains this
retirement priority; a real job failure releases it for retries/initial sync.
Expose the threshold, maximum image bytes and transfer idle/absolute limits in
CLI/config, validate their ranges before opening storage, and report effective
values through getCmdLineOpts. A tighter startup image limit refuses an existing
larger image; it never resets the member. A sender/receiver applies its own limits.

`repl_snapshot_policy.zig` and Node's worker implement these rules; no test Registry
is needed. The CLI exposes --repl-snapshot-threshold (default 256m, zero disables),
--repl-snapshot-max (default 128g), --repl-snapshot-idle-ms (default 30000) and
--repl-snapshot-lifetime-ms (default 3600000, bounded by seven days). Sender and
receiver use the configured limits. getCmdLineOpts reports effective values under
replication.multifora. Invalid policies are refused before opening storage.

The first `cluster-snapshot-retention.js` gate passed 51 checks: sustained writes
through repeated automatic cycles, offline/behind-window catch-up, lease expiry
and retirement priority, restart/election, CLI/config overrides, disabling jobs
and a tighter image limit preserving authority. Four focused policy cases and
one source-priority case pass. The final gate now passes 54 checks, including
bounded image/generation names and absence of repeated unsupported maintenance
attempts. Seven focused and two live policy/maintenance mutations went red, then
restored-source Fast/Safe each passed 555 tests / 1 skip plus the cluster, snapshot,
crash, lifecycle, limits and upstream regression gates. Startup also reclaims
durably named unpublished archive candidates after selected-state recovery, with
exact journal/voter preservation. That reap currently revalidates the active
archive; include its extra pass in large startup timings.

Evidence and sampled footprints are in
`tests/e2e/results/snapshot-retention-20261030.txt`. A bounded replication journal
does not prove bounded native follower WAL or materialization/MVCC space: audit
the checkpoint drain on secondaries and measure each file class before closing
whole-member bounds. Tens-of-GB and same-harness representation/foreground-cost,
scorecard and benchmark requirements remain open.

## Native materialization WAL maintenance — implementation, 2026-10-30

Retiring the replication journal does not truncate the separate native Engine
WAL. `Node.start` now launches an independent checkpoint worker on every member,
including secondaries and members with TTL disabled. It checks actual sealed WAL
bytes under the log lock, claims the pending flag, and uses the existing Engine
checkpoint protocol under the cluster gate. Failed I/O rearms the flag and uses
bounded retry delays. Engine borrowing excludes replacement during maintenance;
stopping and rollback defer it. This changes no voter, journal or snapshot authority.
Eligibility uses the retained sealed end offset minus the file header, including
WAL bytes replayed on open; the since-open byte counter starts at zero and could
otherwise leave an already oversized WAL untouched after restart. The I/O-failure
unit explicitly clears that counter and still requires a checkpoint attempt.

The live gate exposed two issues which small image/recovery fixtures missed:

- The leader journaled a transaction's canonical commit reply but marked its local
  session committed without retaining those bytes. Native checkpoint serialization
  refused that inconsistent row with `InvalidCommitReply`; followers restored a
  complete row from the journal. The leader now reserves reply space before
  applying transaction writes and publishes an owned reply/committed state under
  the session mutex while still holding the cluster gate. Publication cannot
  allocate. A denied reservation happens before writes, with gate cleanup armed.
- Local prefix retirement could advance B beyond the last native checkpoint while
  the remaining native WAL was below its size threshold. Restart then correctly
  rejected importing a snapshot into that nonempty old root (`SnapshotTargetNotEmpty`)
  and rebuilt the Engine, at avoidable recovery cost. Successful local retirement
  now requests native checkpoint maintenance even below that threshold. This is
  asynchronous: a crash before maintenance may still rebuild from the committed
  image plus tail. The live native checkpoint is never promoted to committed B.

The first corrected live run passes 32 checks: every native WAL settles to its
80-byte header after 160 MiB of incompressible update payload, while all members
retain their Engine generation across restart, exact retry/transaction results,
indexes and credentials. The focused unit guards failed-I/O rearming and
authority/UUID preservation; publication guards the maintenance request, and the
session unit checks denied reservation, ownership and budget accounting. Final
restored-source verification passes 557 tests / 1 skip in each of Fast/Safe; the
32-check live gate also passes on a separate Safe server. Six deliberate
mutations went red, and the recovered-WAL counter regression was demonstrated
before its fix. Cluster/snapshot/crash/lifecycle/limits and the upstream regression
totals remain at their recorded baselines. Exact results and sampled file classes
are in `tests/e2e/results/snapshot-checkpoint-20261030.txt`; no large-scale cost or
whole-member space bound follows from these small gates.

## Session history recovery — investigation, 2026-10-31

Private recovery previously read a session row without its leaf mutex and checked
the transaction floor before `Table.entry` could apply that ID's recorded idle
expiry. A valid expired-ID reuse with a lower transaction number therefore failed
`StaleReplicationHistory`. `Table.restore_replicated` now validates and restores
one complete journal history under the mutex, using the existing per-ID expiry
rule and recorded timestamp. It shares statement/commit restoration with native
replay. An unexpired lower floor or conflicting exact statement remains refused.

Prepared live apply now constructs a fresh row when the recorded epoch expired,
while retaining the old row until durable publication. Discarding preparation
leaves the old reply readable. Focused tests cover the idle boundary, backwards
time, busy ownership, exact reply conflicts, prepared discard/publication and
checkpoint/reopen. No current-wall global sweep or format change is introduced.

A separate failure remains: private reconstruction restores all historic IDs but
has no production monitor reaping them. A workload whose live session table stays
within capacity can therefore fail reconstruction with `TooManySessions` once
enough different identities have accumulated. The diagnostic module
`src/repl_snapshot_history_probe.zig` is intentionally outside `lib.zig`; its RED
is an open requirement, not a passing invariant or an accepted limit.

The repair needs a durable history-retirement rule. A leader's explicit retirement
decision, ordered before ID reuse, is a candidate; inferring global retirement
from unrelated outcomes' timestamps is insufficient. A cached retry refreshes a
live session even when no new history entry is captured. Any retirement design
must account for such refreshes, bounded pending decisions, follower application,
leadership changes and source capture at committed C. A native checkpoint must
not erase a pending retirement that the journal has not yet recorded. Restart,
rollback and image-plus-tail restore must agree on the retired epoch and retain
exact replies or explicit incomplete-history refusals where required. Merely
raising the table limit moves this failure and does not bound lifetime history.

Evidence: `tests/e2e/results/snapshot-history-progress-20261031.txt`.

### Durable retirement protocol — 2026-10-31

The chosen direction keeps a member's canonical IDs until an explicit retirement reaches
both the retained journal and its native redo. That avoids a pending-reap queue
whose removal could leak into a native checkpoint before the decision is durable.
A leader decides expiry under the session mutex and cluster gate; admission
must retire eligible rows before reusing an ID or granting its capacity to another
ID. Followers and private reconstruction consume the decision in journal order.
The production reaper/admission wiring is connected. A retry/transaction checkout
first makes room through retirement, waits for any prior owner without holding
the cluster gate, then emits a durable lease. Cached operations and repeated
commit/abort/read transaction paths therefore renew history without promoting a
memory-only floor. Native framing buffers are reserved under the log lock before
the journal append; cancellation is deferred from that durable boundary through
native fsync/publication, then restored. Canonical metadata uses preceding applied
operation time, not the possibly gossiped Engine clock. The first integration
emits a lease on every claimed command; its additional write cost still needs
measurement. Standalone behavior retains its prior local-expiry policy.

The live integration also needs per-ID provenance. A former primary can hold
local-only intents that never entered canonical journal history. Requiring the
new primary to retire those unknown IDs leaves a full follower permanently
deferred at `TooManySessions`; a focused runtime case reproduces this after a
real `step_down` call. Only these never-journaled IDs may retain local expiry.
A sticky `canonical_id` bit must survive a memory-only higher transaction number:
empty statement buffers alone cannot distinguish an unknown ID from one whose
earlier canonical reply was forgotten by such an intent. Journal restoration,
prepared history, portable image history and a leader's durable capture set it.

Native member catalog version four records that provenance byte per row, with
strict boolean validation. The reader retains version-three support and treats
its rows conservatively as canonical; it cannot infer missing provenance safely.
Standalone catalog versions one/two and the portable image layout stay unchanged.
This does not solve already over-capacity legacy journal reconstruction. It is
an experimental native catalog extension, not a rolling downgrade promise.

`repl_sessions.zig` supplies bounded touch/retire metadata in a version-two outcome
envelope, retaining the ordinary journal kind and framing. The 64-byte envelope
contains mode, preceding applied operation time, wall time and count, followed by
at most 4,096 sorted unique 16-byte internal IDs. Reserved fields and exact lengths
are validated. Legacy outcome readers reject version two while such entries are
retained; they do not silently interpret a new journal kind as an inert no-op.
This is an experimental worktree format, not a rolling-downgrade guarantee.

Version-two data outcomes use the same ordinary body with a zero metadata tag.
Their retained session epochs do not expire merely because two recorded writes
are far apart: a successful cached retry, failed command or read intent may have
kept the live session active between them. Only an explicit retirement resets a
retained epoch; a higher transaction number still supersedes the previous one.
Version-one data retains its earlier per-ID recorded-expiry behavior for legacy
recovery, independently of a live member's local-reaping policy. Production
member Capture now emits version two and retains that policy across flush/reset.
Retirement batches respect the retained file's payload bound (a 64 KiB journal
fits 4,092 IDs, while the normal bound fits 4,096).

A touch renews an existing canonical row without changing its transaction floor,
statements or commit reply. Unknown IDs stay absent, so journaling a lease cannot
promote a memory-only transaction intent into committed snapshot history. Live
cached retries and transaction commands reach this path before their state
judgments; repeated commits also wait for the lease's named write concern.

Recovery validates every retirement owner before writing native redo, retains the
leaf mutex through fsync and then publishes infallibly. An uncertain native sync
fences the Engine without removing rows. Reopen resolves from the authoritative
journal/redo. Prepared document publication preserves retained epochs across idle
intervals. Portable image state frames refuse these metadata commands; images
contain the resulting session rows instead. Builder tests distinguish retirement
before/after captured C and carry leases through a portable base plus tail while
keeping gossiped clock time separate from applied operation time.

The new producer's real-default-capacity gate accepts 4,097 lifetime identities,
reaches the unchanged 4,096 bound and recovers the final exact reply through its
explicit retirements. This positive gate does not turn the old no-retirement
legacy diagnostic green: recovery/migration of that prefix remains open. The remaining
history audit also needs a wire gate for the promised snapshot migration code 217:
the current per-statement `incomplete` boolean routes to the legacy native-torn-
history Location5637601 response. Exact-cache and boolean-round-trip checks alone
do not prove that distinct migration boundary.

## Scale measurement harness — 2026-10-31

Private recovery now traverses an unapplied journal suffix sequentially. It
validates the starting `(index, term, checksum)` once, preserves every frame's
header/payload/footer checks and requires the final scan to equal the known tail.
Each callback completes the existing native redo/fsync/application before the
next read overwrites the borrowed payload. The previous two indexed lookups per
entry repeatedly scanned the same 64 KiB buckets. A same-file 2,048-entry probe
measures 1,872,864 positional reads versus 6,144, with the same ordered digest.
This removes measured traversal work; it does not demonstrate end-to-end snapshot
latency, remove redo durability or substitute for the representation comparison.
Focused and mutation evidence is in
`tests/e2e/results/snapshot-sequential-recovery-20261031.txt`.

`tests/e2e/cluster-snapshot-scale.js` measures live BSON plus an index, two 50%
churn rounds, repeated snapshots, restart, losing-branch rollback and wiped-member
resync, with majority counter writes during the background operations. Exact
retry/transaction replies and authenticated restart remain part of the run. Its
default is 20 GiB and three members, with scratch on the project disk and an
immediate free-space reserve guard. Runs record their binary hash, parameters,
per-phase timings, write latencies/errors, state checks and sampled footprints
in a JSON artifact outside the disposable fixture.

The accounting helper separates native WAL/data, active image/journal, builder
WAL/data/journal, staged and validation files, metadata, deleted open inodes and
other temporary storage. It uses allocated blocks separately from apparent bytes
and deduplicates hardlinks. Process RSS and file/anonymous residency are recorded;
unreadable process metrics are not silently reported as zero. Three accounting
mutations make the fixture test fail, then restored code passes.

The first 128 MiB pilot passes 80 checks. This proves the harness runs, not the
tens-of-GB completion requirement. Native data includes MVCC bytes; separate
per-version accounting remains unmeasured. Jobs in this harness are forced
serially with automatic scheduling disabled, and one-second peaks are sampled.
Automatic/concurrent-job peak space, controlled performance parity and the
committed-COW pinning comparison remain explicit separate measurements.
The current harness also pairs a ten-second foreground baseline with each
snapshot round, captures Engine slab/free-list counters and synchronous observer
cost, and writes reports asynchronously. These additions follow the first pilots;
their earlier timings are not silently relabelled as controlled comparisons.


### Retry-command payload reservation

Retry admission now reserves the command's fresh-history list before execution,
so `Retry.record` cannot silently lose a statement on a later allocation failure.
Two focused cases pass Fast/Safe and both fail against the pre-fix implementation;
the restored Safe control passes. This is adopted into the worktree alongside
batch packing, with broader combined gates pending. It does not yet solve capture
allocation failure or a flushed partial outcome without statement provenance;
legacy migration and the distinct 217 response remain required. See
`tests/e2e/results/snapshot-retry-capture-reserve-20261031.txt`.


### Current packing/reservation verification checkpoint

The combined worktree passes full Fast/Safe 619 tests / 1 skip, current
live/crash/storage gates and unchanged upstream per-file scores. Its extended
Safe 128 MiB lifecycle passes 89/89, including history on the promoted resync
receiver. The clean Fast 2 GiB comparison is running under original controller
49210; no completed result is claimed. See
`tests/e2e/results/snapshot-packing-capture-gates-20261031.txt`.

The preceding private-reuse-only 2 GiB run is terminal 89/89, reducing post-churn
scratch-file maximum to 2.30 GB and fixture allocation peak to 28.71 GB. Its
foreground maximum remains 21.27 seconds. Source review identifies native
checkpoint serialization as a possible contributor: `Engine.checkpoint` keeps
`cluster_gate` through data publication/fsync and WAL retirement, and snapshot
retirement requests such a checkpoint. Correlate phase/lock/I/O timings before
attributing the measured pauses or changing that ordering. Simply dropping the
gate would allow partial capture/apply into a checkpoint; a concurrent design
needs an explicit COW freeze and retirement-generation protocol. Neither that
protocol nor persistent committed-root pins is implemented by batch packing.


## History safety closed — 2026-11-05

Three paths could leave a successful retryable write without its statements in
canonical history. Two of them ran in production code; the third only on
pre-release journals.

**A command flushed in several entries.** `Capture.add` journals an outcome before
it outgrows half a frame, but the command's statements were recorded only at its
end. A leader lost between two entries left a successor holding the first entries'
documents and no statements, so the driver's automatic retry ran them again:
`tests/e2e/cluster-retry-flush.js` reproduced it as E11000 on the first document
of an ordered `insertMany`, which then stopped the batch (9 of 33 documents).
`Capture.pending` now carries the command's completed statements into every
flush. A retryable statement is one document write (`multi` and `limit: 0` are
refused under a `txnNumber`), so a flush always falls between statements, and the
successor answers the journaled ones exactly and runs the rest. The test-only
`mfReplPauseFlush` holds the command after an entry is durable and replicated.

**A capture that cannot record the statements.** `log_fresh_session` used to warn
and journal the operations without their statements. In cluster mode the write is
now journaled not at all: the capture is reset, the member rolls back to its
journal and the client receives retryable 11602. `mfRetryCaptureFail` injects the
failure; a successor then answers the retried write from history instead of E11000.
Standalone behaviour is unchanged (its session record follows the writes in the
same fsync, `storage.Log.append_session`).

**Version-one history at capacity.** v1 outcomes carry no durable retirement, and
the v1 member reaped idle rows by their recorded use, live and on its own restart.
Reconstruction now does the same, and only when it must: a v1 history needing a
new row at capacity takes the oldest row idle as of that entry's recorded time
(`Table.legacy_victim`), at publication for the prepared path so a discarded
preparation changes nothing. With no idle row it still refuses, which a valid v1
history cannot reach: its member admitted the new ID only after reaping a row
that was idle by a later use than the one recorded. Retained (v2) epochs are never
reaped this way. The residual is v1's own: a session refreshed only by unjournaled
cached retries can be reaped, exactly as a v1 member's restart did. No released
build wrote v1 outcomes (v0.1.0-beta.1 predates P4), so this is a pre-release
migration path, not a compatibility promise. The former RED probe is in the unit
suite.

**The 217 boundary, settled.** After these three, no migration path discards a
statement it could have kept: images carry rows whole, flushes carry their
statements, and a capture failure journals nothing. The one incomplete history
left is the legacy torn-commit statement, which keeps 5637601 through image
export/import (`repl_snapshot_engine_test.zig`). A distinct 217 would need a path
that loses history, and none remains.

## Foreground pauses, automatic jobs and representation — 2026-11-06

**Where the pauses come from.** Gate-hold and journal-fsync timing lines (≥500 ms,
`db.log_gate_hold`, `log_slow_sync`) attribute the multi-second write pauses of the
2 GiB lifecycle. The checkpoint is not the cause: its longest gate hold was 1.4 s
while writes stalled 18-24 s. Journal fsyncs were: up to 15.1 s on the leader,
coinciding with another member streaming its image unsynced at ~100 MB/s to the
same file system. Two changes were measured A/B on one harness
(`tests/e2e/results/snapshot-pauses-ab-20261106.txt`) and both are adopted:

- image writers (`repl_snapshot.Writer.append`, `append_chunk`) fsync every
  `sync_pace_bytes` (32 MiB), so dirty image data never piles up behind a journal
  fsync: first-round write maximum 22.9 -> 3.3 s, worst leader fsync 15.1 -> 2.7 s;
- `Engine.checkpoint` writes the dirty mapping back (`Pager.write_back`, msync
  without the fsync) before it takes `cluster_gate`, so the gate covers only the
  residue: gate holds ≥500 ms 156 -> 22, maximum 888 ms.

What remains: ~1 s follower fsyncs during builds, and 11-12 s post-churn/resync
maxima that coincide with the builder's scratch Engine, whose mmap write-back is
unpaced. That is the next lever; this is single-disk evidence (three members share
one btrfs-on-LUKS NVMe), not an acceptable-cost claim.

**Default automatic jobs.** With the default retention policy, every member
schedules its own jobs concurrently (`--automatic`,
`tests/e2e/results/snapshot-automatic-2g-20261106.txt`): 89/89, 19 installs, but
peak allocated space +35% (24.04 -> 32.36 GB) and RSS 5.81 -> 9.76 GB, because
concurrent jobs hold their scratch Engines and images together. One leader checkpoint held the gate 24 s, all of it a
data-file fsync waiting on other members' builds. A forced build queued behind an
automatic one took 383 s. Bounding concurrent builder I/O (paced scratch
write-back, a rate limit, or staggering jobs across members) is open.

**Representation.** A pinned committed COW root was compared with the immutable
image on the same run, the pin's cost derived from the Engine's reuse counters
(`tests/e2e/results/snapshot-representation-20261106.txt`): a pin would withhold
the ~2.03 GB the pager reused during churn, about the image's 2.15 GB. Steady
space is one copy of the live data either way. The pin would remove build time and
image/scratch I/O. But a leader cannot take one, because its memory holds captured
writes that are not yet committed. A wiped member still needs an exporter. And it
is new pager machinery under ground rule 6. **The immutable image stays.** Revisit
the pin if scratch reconstruction becomes the dominant operating cost.

**At 20 GiB the lifecycle completes** (`tests/e2e/results/snapshot-scale-20g-20261106.txt`):
89/89 in 7.3 h, peak 238.6 GB across three members with 133.5 GB free over the
reserve (the 2026-10-31 run breached it at 355.7 GB), write maxima 5.7-8.7 s
during builds, every one a journal fsync on the shared disk. The costs above stay
open as operating-cost work; none is a correctness gap.
