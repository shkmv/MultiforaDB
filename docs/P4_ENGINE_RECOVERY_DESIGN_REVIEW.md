# P4 Engine recovery and rollback: approved direction

Current status: journal-bound recovery and prepared member document application
are implemented. P4 closed on 2026-10-25; prepared member application was
integrated on 2026-10-26. [The cluster review](P4_CLUSTER_DESIGN_REVIEW.md)
records consensus, peers and remaining apply-path limitations.
[Snapshot compaction](REPLICATION_SNAPSHOT_DESIGN_REVIEW.md) is the active follow-up;
[PLAN §3](../PLAN.md#3-milestones-and-gates) owns acceptance.

The direction below was approved by the human on 2026-10-14 ("yes, go ahead").
It refines §4–5 of [the initial P4 review](P4_REPLICATION_DESIGN_REVIEW.md)
for MultiforaDB members. Early source observations and references to unfinished
integration describe that date; later implementation sections record what landed.

## 1. Evidence that constrains the design

Current source, not an assumption about its architecture:

- `db.Engine.upsert` reserves one document's indexes/slab, appends its WAL record,
  then publishes its document/index entries. The command later calls `Engine.commit`.
  `committed_seq` is local WAL fsync coverage, not a replicated commit index.
- `commands.apply_transaction` loops through buffered writes under a lock set.
  It does not emit one durable transaction outcome or restore a durable committed
  reply. This is a source-level integration gap; no new crash bug is claimed here.
- `Engine.open` restores the checkpoint and replays ordinary records. Some replay
  failures warn and continue, notably retry-session restoration. A replicated
  apply marker cannot claim success when any required state was skipped.
- `Engine.checkpoint` publishes the durable local sequence and then truncates WAL.
  `pager.publish` retires older catalog/free-list streams. Its two watermark slots
  protect a local checkpoint transition, not an arbitrarily old committed branch.
  Collection UUIDs and a replication applied anchor are absent from the catalog.
- `versions.zig` protects a bounded transaction snapshot horizon. It is not a
  durable undo log for documents, indexes, namespaces, users and retry outcomes.

The extended three-mongod 8.3.9 reference now records twenty observation groups.
Five new groups in `tests/spec/replication/recovery-reference-20261014.json` show:

1. After failover, a majority retry returns its old post-image `1` and counts,
   while the current document remains `100`. Reexecuting it is a wrong answer.
2. A repeated majority transaction commit succeeds without overwriting a later
   update to `100`. An open, uncommitted transaction cannot commit on the new leader:
   code 251 with `TransientTransactionError`, and its document is absent.
3. With replication producers paused, a journaled `w: 1` retry sees `1` locally,
   but a majority read still sees the earlier `0`. A two-collection `w: 1`
   transaction is locally visible in both collections.
4. After failover, both losing transaction documents are absent; retrying its
   commit returns 251. The lost retry identity executes on the new branch: after
   setting its counter to `10`, it returns `11`, then repeats `11` without another
   increment. Keeping its old retry image `1` would be incorrect.
5. The old primary rejoins with the majority data and new branch, without the
   losing transaction or pending document.

These are measured reference observations, not MultiforaDB replication passes.
The separate receive-versus-apply pause experiment remains inconclusive. MongoDB
8.3 documents durable oplog receipt and later asynchronous application for ordinary
majority writes; this design therefore keeps receipt/application independent.
[MongoDB write concern](https://www.mongodb.com/docs/v8.3/reference/write-concern/)
and [transaction durability](https://github.com/mongodb/mongo/blob/master/src/mongo/db/repl/README.md).

The snapshot/stream expansion is recorded in
`tests/spec/replication/snapshot-stream-reference-20261014.json`. Existing-member
failover preserves a majority change-stream token and returns the same new event
through the live cursor and explicit `resumeAfter`; a losing `w: 1` event is absent.
An empty member is paused after confirmed cloning, receives concurrent data,
index and grant changes, catches up, and is promoted. It preserves collection UUID,
indexes, credentials, new roles and committed transaction state. However, the old
retry identity returns `IncompleteTransactionHistory` (217), leaving current value
100 unchanged, and the old stream token returns `ChangeStreamHistoryLost` (286).

Consequences for the proposal: snapshot migration must distinguish a completed
statement whose response is no longer reconstructable from a statement that never
ran. Preserve that incomplete marker; refuse a retry rather than execute it again.
Retained full outcomes still supply exact replies. A snapshot cannot manufacture
old journal/change events from current documents. Advertise/validate the retained
history boundary and explicitly refuse an unavailable token. The current live
codec's refusal of incomplete outcomes does not solve snapshot migration.

The tail index uses explicit `commitQuorum: "majority"`: default `votingMembers`
waits for every data-bearing voter, including the paused initial-sync member.
Index build commit quorum and write concern are distinct. Clustered DDL needs a
separate judged quorum, not an ignored option or an always-default reply.
[MongoDB createIndexes](https://www.mongodb.com/docs/manual/reference/method/db.collection.createindexes/).

## 2. Coordinates and authority

Use exact `(index, term, checksum)` anchors, with cluster and Engine-generation
identities. An index alone cannot distinguish two branches at the same position.

| Coordinate | Meaning | Durable authority |
|---|---|---|
| D | Complete locally fsynced journal prefix | Validated journal frames |
| C | Nominated, protected majority-commit prefix | State snapshot, bound to journal; consensus still owes proof |
| A | Complete locally applied prefix | Atomic Engine redo outcome and checkpoint catalog |
| B | Retained rollback base, on the committed branch | Pinned checkpoint root and its exact anchor |

Require `B <= C <= D` and `B <= A <= D`. A secondary can have `C > A`; speculative
application can have `A > C`. Neither relationship changes the meaning of local
WAL sequence numbers. Read concern must judge applied data and committed history,
not just compare a client timestamp with the local cluster clock.

Recommendation: the retained logical journal is authoritative for clustered
history; the local WAL/checkpoint is a recoverable materialization. Standalone
files and the C API keep their current mode. Clustered format activation and
generation identity are explicit; no old beta file is silently reinterpreted.

## 3. Atomic Engine redo outcome

Add a clustered-only redo record containing the **entire validated outcome**, its
exact journal anchor and Engine-generation identity. Store the applied anchor in
the checkpoint catalog in the same snapshot as documents, indexes, UUID catalog,
users/grants, clock and retry/transaction replies. Do not put A in an independently
saved metadata file: that creates another two-file publication window.

One journal outcome is one atomic redo unit, including a read-only transaction's
completion and a retry that changes no documents. The existing per-document WAL
records/session trailers cannot substitute for it. The record must have an explicit
version/type and strict replay path; do not pass opaque payload through ordinary
document replay and infer success from a partially restored session.

Initial capture/application protocol:

1. Serialize clustered mutations through one bounded application gate. Resolve
   leader decisions under the required catalog/collection locks; prepare every
   document, index reservation, catalog/security change and history result before
   persistence. Retain the prepared outcome until publication completes. This gate
   initially trades concurrency for a verifiable total order; measure before
   exposing it as a deployment default.
2. Encode and validate the full resolved outcome; append and fsync J. An append
   without successful fsync cannot authorize local acknowledgment.
3. Append the single atomic Engine redo record and fsync local WAL. Its checksum/
   complete framing covers mutations and replies together. Large outcomes must
   never split into independently applicable records.
4. Publish the prepared write set and history atomically to readers, then advance
   in-memory A. Publication after durable redo must be infallible: all allocation,
   uniqueness and capacity checks precede it. An unexpected failure fences serving;
   recovery completes the outcome, rather than acknowledging partial application.
5. Reply to a local `w: 1` write after this node has published its durable outcome.
   Majority acknowledgment additionally waits for the coordinator's durable
   quorum proof. `wtimeout` leaves the accepted local outcome, not an undo.

Receipt on a secondary only validates, appends and fsyncs J before its durable
receipt acknowledgment. Slow Engine application runs separately, so its locks
cannot stall journal receipt, heartbeats or voting. Reader visibility of a
multi-namespace transaction needs its own publication/lock proof; the current
lock set alone does not establish durable all-or-nothing application.

At first, refuse an outcome beyond the documented complete-frame capacity before
any mutation. Before clustered deployment, support all already accepted command
sizes through reviewed bounded chunk/commit framing, or obtain approval for a
documented compatibility restriction. Do not silently limit accepted transactions
to the current experimental codec's 16 MiB frame or 100,000-operation bounds.

## 4. Startup and failure boundaries

Open state/journal first with the existing exact-anchor protection. Open clustered
Engine storage without publishing a serving handle. Validate identity, B, checkpoint
A, and every redo anchor against retained journal history. Replay only complete
outcomes strictly; restore every effect and reply or fence cluster eligibility.
Then redo the journal suffix after A in order, advancing A only at outcome boundaries.
No follower re-runs an update expression, generates an ID, recomputes TTL or decides
which rename target should be replaced.

| Failure point | Required recovery result |
|---|---|
| Before a complete J frame | No outcome; current torn-tail rules apply above C |
| Complete J but no successful fsync | No acknowledgment was authorized; a valid surviving entry may be adopted and synced |
| J durable, Engine redo absent/torn | Replay the whole J outcome before serving |
| Engine redo durable, memory unpublished | Restore the whole outcome and its reply |
| Memory published, checkpoint absent | Strict redo/journal recovery restores the same A |
| Checkpoint durable, WAL not truncated | Checkpoint A skips duplicate effects by exact anchor |
| WAL truncated after checkpoint | Catalog A and complete state remain the materialization; J retention is independent |
| Engine anchor absent/mismatched in J | Never serve the losing image; enter branch repair from B |
| Required session/catalog/index apply failed | Do not advance A or silently join; repair from retained base or resync |

Duplicate application of the same exact anchor is a no-op after validating the
stored identity; the same index with a different term/hash is branch repair, not
a no-op. Gaps and an Engine anchor ahead of D are explicit errors. Recoverable
standalone open behavior remains intact; a locally inspectable database is not
automatically eligible to serve as a synchronized cluster member.

## 5. Rollback base and branch repair

Recommend a **pinned committed COW checkpoint root** B, with all reachable pages,
catalog/security/history streams and its own allocation/free-list protection.
Reclamation, compaction and watermark-slot rotation must honor that pin across
restart. Pinning only a catalog pointer is insufficient: pages reachable from
it must never be reused. This is new pager work, not an existing capability.

Do not promote a working checkpoint with `A > C` to the rollback base. Advance B
only to a snapshot on the committed prefix. When the working Engine contains a
speculative suffix, either materialize that committed snapshot from the prior B
plus journal, or wait at a bounded write barrier for commit coverage. Never label
the speculative current image committed merely because its local WAL is fsynced.

A simpler alternative is a separate immutable full snapshot generation. It has
clear recovery boundaries but copying tens of GB on every base advance may fail
the product's performance goal. A second always-running committed Engine doubles
application/index work and is not chosen without measurement either. The pinned
root recommendation must pass reclamation/churn and large-database gates before
being accepted; no performance estimate substitutes for those measurements.

On a losing branch, fence reads/writes and terminate old cursors/transactions.
Select a common prefix K with `C <= K`; never remove any protected commit. Persist
a repair intent naming K, B and the old/new Engine generation before discarding
history. Build a staged Engine generation from B plus the retained journal through
K, including UUIDs, indexes, users/grants, clock and complete retry/commit replies.
Checkpoint/fsync and validate that generation, truncate the losing J suffix with
the protected API, then atomically install/fsync its active-generation manifest.
Remove the intent only after the installed generation and journal agree.

After a crash, an intent or an active image whose anchor no longer matches J
forces repair completion before serving. A candidate generation is never trusted
just because a pathname exists. If the pinned base/tail is insufficient, restart
initial sync; never merge namespaces from an old checkpoint into a new branch.
Old generation retirement happens after durable installation and reader release.

Retention must preserve every entry from B+1 needed for repair/snapshot catch-up.
Enforce bounded journal, pinned-page and speculative-lag budgets. At a limit,
apply backpressure or refuse new writes with measured errors; never drop required
history to make a write succeed. Snapshot install/retention exhaustion require
their own crash protocol before enabling peer transfer.

## 6. Gates and review decisions

Implementation gates: every row of the failure table with real I/O fault injection;
duplicate replay; same-index foreign branch; strict restored session/catalog/index
failure; whole two-collection transaction and exact retry image after restart;
rollback of data plus history; pin survival through checkpoint rotation, reclaim
and compaction; crash at each repair-manifest boundary; no serving a stale generation.
Mutation-check each publication, protection and restoration invariant.

Performance gates: same-harness A/B for standalone and clustered paths; fsync/group
commit behavior, multi-client throughput, 20–30 GB working set/reopen, churn and
pinned-page growth during commit lag. Keep the existing phase8 baseline. Neither
passing small tests nor a fixed-primary experiment establishes beta replication.

Recovery direction approved for Engine implementation:

- Journal authority, one complete Engine redo unit and an applied anchor embedded
  in the checkpoint; explicit opt-in clustered storage version.
- Pinned committed root as the rollback base, with staged-generation repair and
  bounded retention/backpressure; accept only after pager/performance measurements.
- Preserve local `w: 1` visibility/possible rollback and majority survival, including
  retry and transaction history. Do not strengthen all writes to majority.
- Initial serialized apply gate, with receipt/voting isolated; concurrency may
  expand only after equivalent ordering/publication gates are measured.

Consensus, peer credentials/encryption, transaction chunking and cluster-stable
change-stream retention remain separate review items. Approval of this recovery
direction alone does not approve a particular Raft implementation or a public
multi-node release.

## 7. First Engine integration: persistent identity

`Engine.open_materialized` is an explicit experimental library entry point. No CLI
flag or C API path enables it. It integrates identity into the existing
Engine write/replay/checkpoint paths. Journal recovery uses the separate v3 entry
point in §8.

- WAL v2 has an 80-byte header: the original 16-byte prefix (version byte 2),
  cluster/member/generation UUIDs at 16/32/48, eight reserved zero bytes at 64,
  and XxHash3 of bytes 0..72 at 72. Record/block framing remains the existing codec.
- Pager header UUID is the supplied Engine-generation UUID. Opening an existing
  materialization requires an existing nonempty `.data`; a fresh WAL refuses an
  existing `.data`. A half-created pair needs explicit recovery/initialization,
  rather than being adopted as an empty synchronized member.
- Collection identity is a typed WAL record (10), with exactly
  `{uuid: Binary(subtype 4, 16 bytes)}`. It precedes collection publication/data;
  name/map/index allocations precede its append. Replaying data/index records
  requires a previously restored identity; replay never generates one.
- Checkpoint catalog v2 prefixes the existing fields with the complete 48-byte
  materialization identity and stores 16 UUID bytes after each collection name.
  Rename preserves UUID; drop/recreate changes it; slab rebuild preserves it.
  Foreign/corrupt catalogs are refused rather than replaced with empty state.
- Default standalone WAL/catalog v1 bytes remain unchanged. Both open paths
  refuse the other mode; legacy files are never upgraded implicitly.

This is the identity prerequisite, not the complete strict recovery protocol.
Atomic redo/applied anchors, strict restoration of every session/index effect,
damaged-watermark eligibility, pinned rollback roots, generation installation and
directory durability still owe the gates above before any replicated serving mode.

## 8. Journal-bound startup recovery

`Engine.open_recovery` is an explicit, single-owner library prototype. Its ledger
must already be opened and remain unchanged during construction. A ledger with
an undurable tail is refused. This entry point creates/opens WAL/catalog v3 and
refuses v1/v2 rather than migrating them. The server and C API keep v1.

WAL v3 keeps the identity-bound 80-byte header from v2, with version byte 3.
Record type 11 is raw binary, never BSON. One record contains one complete resolved
outcome, including all transaction operations and saved replies. The existing
block checksum, compression, length bounds and fsync cover the entire record.
Oversized outcomes stay one record rather than splitting into document records.

The 64-byte redo envelope is little-endian:

| Bytes | Meaning |
|---|---|
| 0..8 | `MFREDO01` |
| 8..10 | Envelope version 1, u16 |
| 10 | Journal kind: outcome 1 or transaction 2 |
| 11..16 | Reserved zero bytes |
| 16..32 | Engine generation UUID |
| 32..56 | Applied index, term and journal checksum, three u64s |
| 56..60 | Complete payload length, u32 |
| 60..64 | Reserved zero bytes |
| 64..end | Resolved-outcome payload |

Catalog v3 prefixes the existing catalog with its version, the 48-byte identity
and 24-byte applied anchor. Collections retain their UUIDs. Each session row adds
a length-prefixed exact committed reply; each recorded statement adds an incomplete
flag. These fields share the existing catalog checksum, root publication and data
fsync with documents, indexes, users and the cluster clock. The applied anchor is
not persisted in a second state file.

Opening validates the checkpoint anchor against an actual journal entry, then
validates every complete redo against its generation and the journal's exact kind
and payload bytes. Checkpoint-covered redo is still validated. Exact repeated
applied anchors are no-ops; new application must be the next contiguous index.
Gaps, a checkpoint ahead of the journal, a different branch at the same index,
different payload bytes and conflicting saved statement results are errors.

The torn WAL suffix is truncated and surviving complete records are fsynced before
adoption, so a shorter replacement cannot leave old bytes behind it. For each durable journal
entry still missing from the Engine, validate the entire codec and supported options,
append one redo record, fsync, apply privately and advance the in-memory anchor.
All twelve action kinds restore resolved effects. Indexes and UUIDs are checked
strictly; user restoration uses stored SCRAM credentials. Session capacity/budget
errors propagate. The original filters, updates, randomness and TTL decisions are
not reexecuted. Startup does not manufacture change-stream events or resume tokens.
The constructor verifies that the journal/state generation stayed unchanged and
returns only when applied index equals the captured locally durable prefix.

The atomic boundary here is visibility of the returned Engine. Private application
can allocate and fail; failure destroys the handle, and reopening reconstructs the
whole durable outcome. Ordinary mutation methods remain refused in v3; §9 adds a
separate prepared document API. Startup recovery alone does not provide acknowledgments,
rollback to a pinned base, staged generation installation, initial sync or consensus.
Branch mismatches are refused; automatic repair remains to be implemented.

The crash gate kills the real recovery Engine halfway through the transaction's
WAL block, after its fsync before application, and after checkpoint/truncation.
Two independent reopens assert both collections, a newer current document alongside
its earlier retry reply, exact commit reply and applied anchor. Large repeated BSON
also exposed an existing LZ4 match counter narrowing to u16; it is now usize and
decompression is bounded before allocating an expanded match. Standalone replay is
covered by the same regression test. Evidence and limitations:
`tests/e2e/results/p4-engine-redo-20261014.txt`.

## 9. Prepared live document application (2026-10-15)

This implements the document/history subset of §3 through explicit library
`repl_apply.Gate`; it is not a serving topology. The caller supplies an already
resolved, complete outcome. Insert, update, replace and delete are supported across
multiple existing collections, as are exact retry results, committed transaction
replies and zero-change completions. DDL/security operations are refused before any
journal append. Open/busy sessions are refused: integration with active transaction
snapshots, MVCC and change streams is still future work.

The Gate borrows stable Engine/Ledger addresses with one serialized journal owner.
It requires a healthy journal-bound v3 Engine with A equal to the actual durable
journal anchor. Lock order is Engine exclusive RW lock, checkpoint mutex, exclusive
catalog lock, then session mutex. Payload bytes are copied into Gate-owned bounded
storage so I/O suspension cannot change the outcome being prepared.

Preparation performs all BSON parsing, collection UUID checks and sequential unique
decisions in an overlay. Repeated effects on a document collapse to its final image;
intermediate violations still fail, and transient array keys retain sticky multikey
metadata. It builds exact old/new index entries, reserves new nodes and overflow
metadata, slab space, old-node COW pages and retirement-list capacity. Each index
owns its page/retirement promises. The COW bound includes split-child parent links,
not just the search path, and is capped by the old tree's node count. All per-batch
reservations are released on success or failure.

History is staged privately with strict capacity/budget checks. Existing Session
addresses and persistent buffers are retained; growth is reserved before journal
persistence. Its logical contents stay unchanged until publication. The whole redo
record's framing/compression buffers are reserved too. Preparation can grow unused
Engine capacity, but cannot expose changed documents, statement results or A.

The durable/visible sequence is:

1. Validate the complete supported outcome and prepare every resource above.
2. Append/fsync one journal outcome at the current persisted term.
3. Append/fsync its whole Engine redo record, checking the exact predicted anchor.
4. Publish prepared index removals, final documents/index entries and complete
   history through `void` methods; restore clock/sequence and advance A.
5. Release the locks and return the local durable/published anchor.

Publication does no parsing, allocation, uniqueness decisions or fallible I/O.
`Gate.read_lock` holds the Engine shared RW lock, shared catalog lock and session
mutex across a multi-namespace/history read. The concurrent gate pauses a writer
after WAL fsync and proves a reader cannot observe the intermediate state. Raw
unlocked low-level getters still require caller synchronization. Since
2026-10-25 a replica set member applies entries of document actions through
`Gate.apply_durable`, a variant for an entry already in the member's journal that
also publishes change events and prior versions; `P4_CLUSTER_DESIGN_REVIEW.md` §8
describes it.

An append/sync error fences the Engine before releasing the barrier. Normal lock
entry points and checkpoint reject a fenced handle. Its old in-memory A/data remain
unchanged; closing and `open_recovery` reconstructs any complete durable outcome.
An exact repeated applied anchor validates kind/payload and returns without another
append. A different branch at the same index fences the Engine. Before changing a
journal branch, the owner must call `Gate.fence`, which drains compliant readers,
writers and checkpoints. This is refusal, not automatic rollback. v3 compaction is
also refused pending a reviewed replicated rewrite protocol.

Eleven tests cover all four document actions, intermediate unique conflicts,
multi-collection publication, repeated effects, history reuse, checkpoint-frozen
COW, index splits, preparation OOM, zero-change units and persistence failures.
The no-allocation test reopens a checkpointed Engine with empty WAL buffers, then
arms a failing allocator at journal fsync. A test-only logical mapping clamp leaves
exactly the promised pages accessible to allocation, so normal growth slack cannot
hide a missing COW reservation. Fourteen isolated runtime mutations go red. Five
additional owned-child SIGKILL cases cover partial journal/footer, journal fsync,
partial redo, redo fsync and published state, with two reopens each.

No disk format changes are introduced beyond §8. Ordinary server/C API v1 and
identity-only v2 remain isolated. This slice does not implement command resolution,
general catalog/security publication, MVCC/feed publication, network receipt,
pinned rollback bases, staged generations, directory installation, initial sync,
peer authentication, elections or majority acknowledgment. Existing durable C is
not advanced by local apply. Measurements and their limits are recorded in
`tests/e2e/results/p4-engine-live-20261015.txt`.
