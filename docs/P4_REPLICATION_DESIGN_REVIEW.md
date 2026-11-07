# P4 replication: design review

Current status: **P4 is complete for MultiforaDB members** (2026-10-25), with
prepared member application integrated on 2026-10-26. See
[the cluster review](P4_CLUSTER_DESIGN_REVIEW.md),
[the recovery review](P4_ENGINE_RECOVERY_DESIGN_REVIEW.md) and
[PLAN §3](../PLAN.md#3-milestones-and-gates) for implementation and acceptance.

This review preserves the initial scope and primitive-layer design as of
2026-10-14. Its references to proposed consensus or unavailable replicated
serving describe that stage, not the current server. Snapshot-based journal
compaction is a separate [ongoing follow-up](REPLICATION_SNAPSHOT_DESIGN_REVIEW.md).
The published beta predates P4.

## 1. Scope decision: MultiforaDB members only

The human requested P4 after publishing beta and answered on 2026-10-13:
**only MultiforaDB nodes**. MongoDB compatibility applies to clients, not to
mixing real `mongod` members into the set.

Recommended initial scope: three static, data-bearing MultiforaDB members,
MongoDB-driver discovery/read preferences/retries, one writable primary,
automatic election, majority durability and safe recovery. No arbiters, sharding,
dynamic membership, mixed mongod membership or multi-primary operation initially.
Unsupported configuration/commands must be refused. A three-member deployment
must not be advertised as working before its election and recovery gates pass.

Mixed membership requires MongoDB's internal replication protocol, not just its
client wire protocol. A private peer protocol would not satisfy that choice.
The homogeneous scope is approved. The consensus and rollback implementation
still needs the failure-protocol review described below.

## 2. What exists and what cannot be reused unchanged

- `storage.zig` stores local redo records, sequenced without a leadership term.
  Upserts contain resulting documents; they cannot recover insert/update/replace
  intent or update descriptions. Checkpoint truncates this WAL.
- `Engine.committed_seq` is local fsync coverage in `Engine.commit`, not quorum
  commitment. Renaming it to a replicated commit position would be incorrect.
- `feed.zig` is a bounded in-memory event ring. Its process generation rejects
  restart tokens. It cannot supply initial sync, retained history or peer repair.
- `hello` and the replSet commands describe one member. Read concern shortcuts
  currently rely on that one-node topology; multi-node reads need new judgment.
- Retry identities, users, grants and DDL already have durable local records.
  All must participate in replication, together with document mutations.
- Pager COW/stable-mark rules remain binding. A cluster commit mark is a new
  coordinate and cannot replace the existing local checkpoint watermark.

## 3. First measurements

`tests/spec/replication/reference.js` drives three disposable mongod 8.3.9 nodes
and records replies/observations, not MultiforaDB passes. It exercises driver
discovery, data/index replication, secondary write refusal, acknowledgment errors,
primary kill, driver reselection, rollback and old-primary rejoin.

Observed: `w: 4` on three nodes returns writeConcernError 100 while applying the
write locally. With both replication producers stopped, a journaled `w: 1`
returns success; majority times out with code 64 and leaves its write local.
After killing that primary, the majority seed survives, both isolated local
branches are absent, and restarting the old primary reconciles them away.

The apply-pause experiment is deliberately inconclusive about acknowledgment
before application: confirmed `rsSyncApplyStop` also prevented the tested entry
from appearing in the followers' oplogs. It returned code 64. Do not interpret
that as proof that majority must wait for application. MongoDB 8.0 documentation
describes durable oplog acknowledgment followed by asynchronous application;
this needs an isolated receive-versus-apply measurement before implementation.

The official driver throws write concern errors even for a reply with `ok: 1`;
the recorder preserves `error.result` so the applied count is not lost.

The expanded reference adds stream resumption and a freshly emptied member's
initial sync, paused after data cloning while the source changes data, an index
and user grants. After catch-up and promotion, UUIDs, both indexes, the tail
document and updated roles/credentials survive. Committed transactions still
recognize repeated commits. Older retry history answers 217 without reexecuting;
an older stream token answers 286 (`ChangeStreamHistoryLost`). An existing member
after failover does preserve that retry image and stream token. These are separate
recovery cases: snapshot migration needs explicit incomplete-history markers and
bounded resumability rather than an unconditional historical-reply promise.
Evidence: `tests/spec/replication/snapshot-stream-reference-20261014.json`.

## 4. Durable logical history proposal

Keep the local WAL for local crash recovery. Add a versioned, retained logical
journal containing ordered `(term, position)` entries. Do not duplicate raw WAL
bytes into a second file and call that an oplog.

Each entry must describe resolved state transitions: stable collection identity,
namespace/catalog changes, leader-generated IDs/times, resulting document bytes,
event intent, index options, users/grants and retry response identity. Followers
must not re-run a filter, update expression or TTL decision against a different
snapshot. Slab offsets remain local to each engine.

Persist membership identity, current term and vote before replying to election
requests. Distinguish the received durable prefix, applied prefix and majority
commit prefix. Heartbeats, journal receipt and slow application must not share a
lock that turns an apply stall into an election or transport stall.

A transaction is one atomic replicated outcome. Large transactions need bounded
chunks with an explicit complete/commit marker; a torn sequence of chunks must
not become a partial transaction. Retry history must be inseparable from its
mutation outcome. The write/WAL/journal failure protocol needs fault injection,
including allocation, fsync and cancellation failures before publication.

Format versioning, upgrade/downgrade behavior, retention limits and snapshot
installation are part of this design, not incidental serialization choices.
Existing beta files must remain openable; enabling a new clustered format must
be explicit. A checkpoint cannot discard history still required for replication.

### 4.1 First implementation: isolated journal framing

`src/repl_journal.zig` is an independent primitive, not connected to Engine or
the server. It does not change beta files, hello, write concern or change streams.
Its version-one format is experimental until the resolved-outcome codec and
integration protocol land. All integers are little-endian; checksums are XxHash3
with seed zero (integrity checks, not peer authentication).

- A 64-byte file header binds a nonzero 16-byte cluster identity and 16-byte local
  member identity, version, payload bound, reserved fields and checksum.
- Each entry has a checksummed 64-byte header: magic, payload size, outcome kind,
  index, term, previous-entry checksum, payload checksum and reserved fields.
  A 16-byte completion footer repeats the header digest and completion magic.
  Indexes start at one and are contiguous; positive terms never decrease.
- One opaque outcome or transaction occupies one complete frame. Replay supplies
  the complete payload only after header, chain, payload and footer validation.
  This guarantees framing atomicity, not engine-level transaction application.
  Payloads above the configured bound are refused; chunked transactions are not
  implemented. The later codec must include mutations and retry results together.
- One bounded buffer is allocated before opening/creating the file. Appending and
  scanning allocate nothing. A configured file-size limit refuses growth rather
  than discarding history. There is no retention API; protected suffix removal is
  provided by the coupling layer in §4.4.
- Appending writes header, payload and footer before advancing the in-memory tail.
  Only successful fsync advances the local durable position. Any write/sync failure
  poisons the handle; close does not flush, and retry requires reopen/revalidation.
- Recovery validates the whole retained prefix before returning a usable handle.
  A physically short last header/body/footer is truncated at the entry boundary.
  A fully present invalid frame (checksum, order, chain) is an error at or before
  the committed anchor, and the torn end after it: the frame and everything after
  it are truncated. Amended 2026-11-07 after cluster VOPR seed
  14043005112188110002: a crash can leave a full-length frame torn inside, and
  fsync covers a prefix with nothing acknowledged before it, so past the anchor
  that frame was never durable. Media corruption there now costs a member entries
  it may have acknowledged; it fetches them again from the leader. Identity and
  version errors in the file header stay errors. A short file header is an error,
  not a fresh database. Recovery fsyncs
  the validated prefix before reporting local durability. The existing parent
  directory is synced too; its ancestor directories must already be durable.
- No local durability coordinate is a quorum commit mark. Persistent state and
  committed-prefix protection are provided by §4.3–4.4; authenticated transport,
  snapshots and speculative Engine rollback remain separate work.

Before engine integration, define recovery for every point between journal
append/fsync, local WAL append/fsync, pager publication and driver acknowledgment.
The primitive alone is insufficient to make those two files one atomic protocol.

### 4.2 Resolved-outcome codec (2026-10-14)

The next isolated layer, `src/repl_outcome.zig`, gives the opaque journal payload
a versioned schema. It remains experimental and does not apply anything to Engine.

- A 64-byte little-endian envelope binds format version, total byte length,
  journal kind, operation/statement counts, leader cluster time and wall time.
  Reserved bytes and unknown action/history/version values are refused. The outer
  journal supplies checksums; the inner codec supplies structural/semantic checks.
- Operations carry stable collection UUIDs and namespaces, resolved document keys
  and post-images. Their 80-byte header preserves per-operation cluster/wall time
  separately from the envelope, so batching cannot erase individual write stamps.
  Each positive operation time must be at or below the envelope's cluster time.
  Insert, update, replacement and deletion are separate actions.
  Update descriptions are preserved; followers never rerun a query or update.
  These are framing and essential-field checks, not approval of new command/index
  semantics: the leader's existing command validation is still required.
  Collection/index creation and deletion, database deletion, rename and user/grant
  replacement/deletion have distinct actions too. A rename carries the UUID of a
  target it replaces, or zero; that decision must not be made again on a follower.
- A history context binds the **already scoped internal session ID**, txnNumber,
  and leader-generated last-use time. Do not scope that ID a second time on a peer.
  Retryable statements preserve counts and optional BSON reply images; sorted,
  unique statement IDs permit bounded linear validation. Incomplete legacy retry
  outcomes are refused by this live-outcome codec, never invented as zero counts.
  Snapshot migration of incomplete history is separate work.
- A transaction must carry its committed reply and context in the same payload,
  including a read-only transaction with zero operations. A retry that changed
  nothing may likewise carry a complete statement outcome without a mutation.
  Plain empty outcomes are refused; consensus barriers need an explicit design.
- Encoding preflights every operation/history record and required buffer size
  before changing output or appending bytes. Decoding validates the entire packet
  before invoking one outcome callback, including its last operation and trailing
  bytes. This is parsing atomicity; Engine must still make application atomic.
- Buffers belong to the caller. BSON validation reuses the existing parser with a
  FixedBufferAllocator over caller-supplied scratch, reset per operation/statement.
  Insufficient validation scratch is an explicit error, not a heap fallback.
  This does not add recursion or increase the existing BSON depth limit. Validated
  views borrow immutable payload bytes and expire when the journal buffer is reused.
  Scratch, output and input must not overlap.
- Counts are capped at 100,000, the current advertised write-batch bound; the
  journal payload byte limit normally binds first. Names use the existing cursor
  limits (database 64 bytes, collection 192; users 128). These internal bounds must
  be addressed before enabling replication for any already accepted larger input.

Stable UUID persistence, selecting/capturing outcomes on the write path, retry
commit restoration, dual-file crash ordering and all-or-nothing engine replay are
still integration work. The codec must not be treated as an implemented follower.

### 4.3 Persistent election/commit state (isolated storage implementation)

`src/repl_state.zig` stores current term, vote and a nominated committed-prefix
anchor independently of the data journal. It does not run elections or infer
quorum from local fsync. The coupling layer in §4.4 checks the exact locally
durable entry; the consensus caller still owes proof that it was committed by the set.

Use a constant 128-byte checksummed snapshot, bound to cluster/member identities,
with version, generation, term, voted-for UUID (zero means no vote), committed
index/term/checksum, and reserved zero bytes. All integers are little-endian.
An append-only metadata log would grow with every commit-position update; it is
not needed when a complete replacement is this small.

The installation protocol is: write the reserved temporary sibling, fsync it,
atomically rename it over the authoritative file, fsync the parent directory,
then publish the new in-memory state and return success. Creation uses a
non-replacing atomic install, so it cannot reset an existing voter. Opening is
separate from creation: a missing file is never silently recreated. Ancestor
directories must already be durable, and ownership remains single-process.
The temporary sibling is never authoritative on recovery, even if complete.

Transitions must reject decreasing terms, changing or clearing an existing vote
in the same term, decreasing commit indexes or changing the term/checksum of an
already recorded commit index. A higher term may clear or select a new vote.
Commit terms are positive for nonzero indexes, nondecreasing across advancing
indexes, and no greater than current term. A zero commit index has zero term/hash.
The persisted generation increases only on a changed state; exact repetition
does not rewrite the file. Generation exhaustion is an explicit refusal.

Any installation I/O error poisons the handle. Do not acknowledge a vote/commit
or continue voting after a failed sync/rename; reopen first. A failure after
rename has an uncertain result: reopen may see old or new state, both complete.
Validate and sync the authoritative file and directory before using it. Invalid
complete snapshots fail closed; never fall back to a temporary file or an older
snapshot and thereby forget a possibly acknowledged vote. This failure blocks
cluster eligibility; it does not change the existing standalone database format.

Gates: immutable output on invalid transitions, one vote per term after reopen,
protected commit anchors, exact identities/format, bounded file size over repeated
updates, every installation failure boundary, and SIGKILL before/after rename.
Mutation-check vote replacement and publication before directory fsync. These are
storage gates, not election/majority passes or proof of power-loss recovery.
Eleven unit tests, three added SIGKILL cases and two invariant mutations now
exercise these boundaries. The file remains 128 bytes over 100 saved changes;
allocation failure is armed after initialization to guard hot-path allocation.
Each changed snapshot uses file and directory fsync. Coalescing and its latency
must be measured before putting this primitive on the replication commit path.

### 4.4 Journal binding and protected suffix removal

`src/repl_ledger.zig` couples the existing journal and state store, retaining
their formats and keeping them independent of Engine/consensus. It owns three
fixed names within a single-owner directory: `replication.journal`,
`replication.state` and the state store's reserved temporary sibling. Initialization
is explicit and refuses existing files; opening never creates a missing component.

On open, read the state first and supply its committed index/term/checksum to
journal recovery. Recovery must find that exact complete entry **before** any
torn-tail repair. A missing/mismatched committed anchor fails without shortening
the file. A journal term ahead of the persisted current term also fences the pair.
This checks local history, not a quorum decision.

To nominate a commit, locate the actual retained entry and verify local fsync
coverage. Persist its exact index/term/checksum in the state snapshot; then advance
the journal's in-memory protected boundary. A failure fences the pair until reopen.
The future consensus layer still supplies the majority proof: local persistence
does not authorize a majority acknowledgment by itself.

Suffix removal may retain only an existing index at or above the protected
boundary (zero is the empty prefix). Validate the retained boundary before
ftruncate, then fsync the shortened journal, then publish its new tail/durable
position and trim its derived lookup index. An I/O failure poisons the journal;
reopen validates the same saved commit anchor and accepts only a complete prefix.
This removes log bytes only, not speculative Engine changes. No public write/read
behavior is connected until the rollback/application design is implemented.

Lookups must not rescan the entire retained log on every commit. Preallocate a
derived sparse index at open: a validated scan boundary at intervals of at least
64 KiB. Binary-search by index, then scan only that interval (plus a possible
single large frame). It is reconstructed on open, updated without allocation on
append/truncate, bounded by the configured file-size limit, and not authoritative
on disk. Measure indexed and linear lookup on the same journal fixture.

Required gates: wrong/missing/nondurable anchors; protection after restart;
forbidden removal at every committed boundary; legal suffix replacement and
chained append/reopen; failed ftruncate/fsync; committed damage checked before
repair; bounded lookup/index memory; initialization collisions; and process kill
before/after suffix fsync. Mutation-check anchor matching and the removal floor.

Implemented gates: seventeen journal tests (five added), eight coupling tests,
ten combined SIGKILL cases and three new invariant mutations. The 10,000-entry
same-file A/B reads 62,560 bytes/2,208 reads with sparse boundaries and
850,000 bytes/30,000 reads without them, with the same anchor. This is read volume,
not a throughput estimate. Evidence: `tests/e2e/results/p4-ledger-20261014.txt`.

## 5. Elections and rollback: do not choose by convenience

Raft is a candidate for a homogeneous set, not an approved answer. Its durable
term/vote/log-prefix model is useful, but a conventional committed-only state
machine does not automatically implement MongoDB's locally visible `w: 1` writes.
Choosing it still owes a speculative apply/rollback design or an explicit,
human-approved compatibility restriction. Do not silently strengthen every
write to majority and call it the same acknowledgment behavior.

Recommended semantics to preserve: `w: 1` may acknowledge locally and later roll
back; majority-acknowledged entries cannot roll back; loss of voting majority
prevents a new leader and fences the old leader. `wtimeout` is not an undo.
Default write concern and support for non-voting members remain measured choices.

Rollback must restore data, indexes, catalog, credentials, grants and retry
history to one common committed prefix. The current bounded MVCC window is not
an arbitrary rollback store. Reusing a local checkpoint that contains a losing
branch would need reconstruction or a separately retained committed snapshot.

Initial sync should start with a consistent logical snapshot plus retained tail,
including indexes and security/retry metadata. Ordinary live file copying is not
a snapshot. Installation must be atomic, recoverable after interruption and
restart when the retained tail no longer covers the snapshot boundary.

## 6. Public behavior and peer security

MongoDB drivers need real member discovery, primary/secondary state, term/election
changes, stepdown and correct retry labels. Secondary writes must be refused.
Majority/causal/linearizable reads must be judged against replication state,
not `clock.read()` or local fsync. Existing C API/standalone behavior stays a
separate mode; a host cannot accidentally become a networked cluster.

Publish change events from committed logical history, with cluster-stable resume
identities and retained history across restart/failover. Primary-only TTL
decisions must enter that history, rather than each member expiring independently.
Transient cursors/transactions may end at failover with measured errors; durable
retry history must survive it without executing a completed write again.

Peer identity/authentication must be distinct from application roles. A client,
even one that can administer users, must not gain an unauthenticated log-apply
endpoint. Cluster transport needs a reviewed credential and encryption model;
the release-signing hardware key is not a peer credential. Every buffer, inflight
entry, lag window, connection and waiting acknowledgment needs a bound.

## 7. Proposed order within P4

1. Scope is agreed: MultiforaDB nodes only. Finish acknowledgment/rollback and
   integration failure-protocol review. Expand the reference to transactions, retries,
   change streams, majority reads, partitions and initial sync.
2. Journal framing, resolved-outcome codec, state storage, exact local commit binding
   and protected branch truncation are implemented in isolation. Define the engine
   recovery protocol next;
   connect deterministic engine replay only after its two-file protocol is reviewed.
3. Add authenticated peer transfer and snapshot/tail catch-up in an explicitly
   experimental fixed-primary mode. This is not automatic failover or complete P4.
4. Add the chosen consensus/election and branch-repair protocol, persistent
   votes/terms, quorum acknowledgment and leader fencing; validate partitions.
5. Connect driver topology, concerns, retries, streams and primary-only maintenance.
   Re-run the upstream topology/failpoint gates and the full existing regressions.

Required invariants: one leader per term; no rollback of committed entries;
no acknowledgment before the requested durable coverage; no partial transaction;
idempotent reapplication; snapshot+tail at one boundary; no write by a fenced
leader; recovery after every persisted-prefix boundary. Each gets a mutation or
fault injection that demonstrates its gate actually fails.

## Sources

- Repository: PLAN D8/§6, `storage.zig`, `Engine.commit`, `feed.zig`, current
  concern handlers and the M4.5/M5 design reviews.
- [MongoDB 8.0 write concern](https://www.mongodb.com/docs/v8.0/reference/write-concern/)
  and the freshly recorded three-node observations.
- [MongoDB initial sync](https://www.mongodb.com/docs/manual/core/replica-set-sync/).
- [Raft authors' extended paper](https://raft.github.io/raft.pdf), a candidate
  safety model; it is not evidence of an implemented MultiforaDB protocol.
