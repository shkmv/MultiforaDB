# P4 replication: the gates and the mongod reference

P4 is implemented for **MultiforaDB members only** (decided 2026-10-13). mongod
is the behavioral reference, not a supported peer. The design is in
`docs/P4_REPLICATION_DESIGN_REVIEW.md`, `docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md`
and, for consensus, transfer, rollback and the driver surface,
`docs/P4_CLUSTER_DESIGN_REVIEW.md`.

## The replica set gate

```sh
node tests/e2e/cluster.js                                   # MultiforaDB members
node tests/spec/run.js --topology replicaset --no-csot \
  --suite-dir tests/spec/specifications/source/retryable-writes/tests/unified
node tests/spec/run.js --topology replicaset \
  --suite-dir tests/spec/specifications/source/transactions/tests/unified
```

`--topology replicaset` starts three members with `--enable-test-commands`
and runs the upstream suite through a replica-set URL. `--url` with the same
flag runs it against any other set. The mongod 8.0.4 side of the comparison in
the cluster review §7 was measured that way. The lists of failing cases are
identical on both. `--no-csot` is for the retryable-writes suite, whose cases
count retries that a CSOT budget would extend.

The original P4 gate resynced a wiped member from the whole retained journal
and preserved exact retry and transaction replies. The active snapshot
follow-up adds snapshot-plus-tail resync and prefix retirement. History
guarantees must also be checked on that path. See
[the snapshot design](../../../docs/REPLICATION_SNAPSHOT_DESIGN_REVIEW.md) and
[PLAN §3](../../../PLAN.md#3-milestones-and-gates) for remaining acceptance.

## Snapshot follow-up gates

```sh
zig build                         # rebuild the server first
node tests/e2e/cluster-snapshot.js
node tests/e2e/cluster-snapshot-transfer.js
node tests/e2e/cluster-snapshot-retention.js
node tests/e2e/cluster-checkpoint.js
```

Each command above starts and stops its own members. Run them one at a time,
together with the existing cluster gate. The
[combined 2026-10-31 report](../../e2e/results/snapshot-packing-capture-gates-20261031.txt)
records local publication, transfer, retention and native-checkpoint results.
Passing those fixtures does not close the tens-of-GB, space or performance gates.
[The e2e guide](../../e2e/README.md) describes the wider test matrix.

## Historical primitive and reference measurements

The sections below retain the incremental P4 measurements from 2026-10-13
through 2026-10-15. Test totals and statements about unfinished peers,
consensus, retention or live integration describe those checkpoints. Current
P4 status is above and in [the cluster review](../../../docs/P4_CLUSTER_DESIGN_REVIEW.md).

## Journal foundation gate

The independent journal framing is exercised by twelve unit tests through
`mise exec -- zig build test` in fast and safe modes. They include every byte cut
across two frames, flipped bytes in complete frames, chain/order/identity checks,
allocation/write/fsync failures and cancellation after a real partial write.
Two isolated mutations (payload validation removed; durability published before
fsync) each make the corresponding invariant test fail.

The next layer, `src/repl_outcome.zig`, has thirteen codec tests: an independently
specified binary fixture, all twelve mutation kinds, separate operation clocks,
catalog/security metadata, exact retry images/counts, empty transaction completion,
complete validation before callbacks, malformed/unknown fields, preflight output
atomicity, buffer aliasing and bounded scratch reuse. New invariant mutations
remove final-statement validation or transaction-history enforcement, and both
gates must fail. This is an internal format gate, not MongoDB command parity.

```sh
mise exec -- zig build repl-journal-probe repl-recovery-probe repl-apply-probe
node tests/spec/replication/journal-crash.js
```

The test-only fixture is not part of the ordinary install/release build. The
harness uses a unique temporary directory, no sockets and no Docker. It kills
only its own child, either after a durable complete transaction or before its
completion footer, and then verifies repeated reopen. Two more cases encode a
resolved replacement and its exact retry result in one frame, and verify that
both survive or both disappear. All cases run in CI. This tests local framing
and process-crash recovery. It does not simulate power loss or prove engine
atomicity, elections, quorum, rollback or peer replication. Evidence is in
`tests/e2e/results/p4-journal-20261013.txt` and
`tests/e2e/results/p4-codec-20261014.txt`. The journal payload is still
generic, and the optional codec interprets it. Startup Engine application is
described below. No retention API exists.

## Persistent state storage gate

`src/repl_state.zig` has eleven unit tests for term/vote durability, monotone commit
anchors, immutable repeated state, identity/version/integrity checks, explicit
non-replacing initialization, bounded 128-byte storage, generation exhaustion and
installation failures. It installs a new snapshot via file fsync, atomic rename
and directory fsync. An error poisons the handle, so it cannot report success.
The temporary sibling is never a recovery fallback.

The state layer added three cases to the four journal/codec cases: state SIGKILL
before rename, after rename and after full durability.
Repeated reopen also attempts a second vote in the same term and checks that it
is refused. Two mutations disable that refusal or publish before directory
fsync, and both make the test fail.
Evidence: `tests/e2e/results/p4-state-20261014.txt`.

The store alone persists a **nominated** commit anchor. Local journal binding is
provided by the coupling layer below. Quorum acknowledgment and candidate
eligibility belong to the future consensus layer.

## Journal/state coupling gate

`src/repl_ledger.zig` owns fixed journal/state names in a single-owner directory.
Explicit initialization refuses existing components and the reserved temporary name;
open never creates a missing journal or voter. It verifies the saved commit's exact
index, term and checksum before repairing a short journal tail, and refuses a journal
term ahead of stored current term. Commit nomination uses a real, locally fsynced
entry. Errors that leave storage uncertain fence the pair until reopen.

Only a suffix above the saved commit may be removed. Truncation validates the retained
boundary, shortens the file, fsyncs it, then publishes the new tail. Five added journal
tests and eight ledger tests guard these rules. The derived sparse index is rebuilt
on open and updated without allocations on append/truncate. On the same 10,000-entry
fixture, indexed lookup reads 62,560 bytes in 2,208 reads; disabling only its boundaries
reads 850,000 bytes in 30,000 reads and finds the same anchor. This measures read
volume, not throughput or latency.

The combined crash harness now runs **ten cases**. Three suffix cases kill before
ftruncate, after ftruncate before fsync, and after full fsync, then reopen twice and
verify the exact committed entry and truncation refusal. These remain process-crash
tests, not power-loss simulation. Anchor matching, the truncation floor and the
durability prerequisite are mutation-checked in isolated copies.
Evidence: `tests/e2e/results/p4-ledger-20261014.txt`.

Local durability does not prove majority commitment. No consensus protocol, live
outcome capture/application, speculative Engine rollback or peer transport is enabled.

## Engine identity foundation

The approved recovery direction is in `docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md`.
`Engine.open_materialized` explicitly opts into WAL/catalog v2 with persistent
cluster/member/generation and collection UUIDs. The default server/C API remain
on standalone v1. Eight unit tests cover format isolation, every identity field,
WAL-only rename/recreate, checkpoint/compaction, missing namespace identity,
duplicate UUIDs, foreign catalog generation and a missing/foreign data file.

The same crash harness above now has **thirteen cases**: the three added cases
kill the real Engine after WAL fsync, after checkpoint durability before WAL
truncation, and after checkpoint/truncation. Each compares its pre-crash UUID
against two independent reopens and checks the renamed namespace/document.
These prove the identity slice only. Full atomic outcomes/applied anchors and
strict replicated recovery remain open. The new format is not a deployment mode.
Evidence: `tests/e2e/results/p4-engine-identity-20261014.txt`, with five Engine
mutations and the same corrected standalone benchmark on both versions.

## Whole-outcome startup recovery

`Engine.open_recovery` explicitly opts into journal-bound WAL/catalog v3. It restores
all twelve resolved action kinds, exact retry results, committed transaction replies
and an applied anchor in the same checkpoint catalog. It returns only after the
complete locally durable journal prefix is applied. This is a private startup
path that can fail. Ordinary live mutations are refused. No serving mode enables it.

The combined crash harness now has **sixteen cases**. The three recovery cases
kill a partial transaction redo block, its completed WAL fsync before application,
and a completed checkpoint/truncation. Each reopens twice and verifies both
collections, current value 100, earlier retry image 8, exact committed reply and
applied index 4. These are process-crash observations, not simulated power loss.
Unit tests also cover branch/payload/generation mismatches, history capacity and
conflicts, complete no-change outcomes, unsupported late options and one oversized
redo record containing a 300 KB post-image plus its equally large reply. The LZ4
regression test additionally exercises the ordinary standalone WAL.

That startup slice left live preparation/publication, pinned rollback roots,
generation installation, peer transfer and consensus open. Evidence and same-harness
A/B: `tests/e2e/results/p4-engine-redo-20261014.txt`. No MongoDB compatibility score
is added by these internal tests.

## Prepared live document application

`repl_apply.Gate` is an explicit experimental v3 library API. It prepares all four
document actions plus exact retry/transaction history before journal fsync, then
fsyncs one whole redo record and publishes without allocation behind a reader
barrier. It supports multiple collections and zero-change completions. Unsupported
catalog/security actions, active sessions and capacity failures are refused before
journaling. Uncertain I/O or an applied-anchor/branch mismatch fences the Engine.
Reopen recovers the complete durable prefix. Replicated compaction is refused.

Eleven tests cover ordered unique constraints, repeated effects and sticky multikey,
large index splits, owned reservation cleanup, stable Session row/buffer reuse,
history completeness, no allocation after journal fsync, persistence failures and
concurrent reader visibility. Fast/Safe each pass 445 tests with one skip. Fourteen
isolated runtime mutations fail. The combined crash harness is now **21/21**:
five live boundaries kill a partial journal footer, completed journal fsync,
partial redo, completed redo fsync and fully published state. Two reopens check
the complete two-collection transaction, exact history and applied anchor.

The test-only apply probe also accepts `bench DIRECTORY CHECKPOINT_EACH`: 1,000
resolved two-document transactions with two fsyncs per outcome, optionally including
checkpoints every 100 outcomes. This is a small initial live-path baseline, not a
tens-of-GB test or a comparison against an older live implementation. Results,
standalone A/B and limitations: `tests/e2e/results/p4-engine-live-20261015.txt`.
The protocol is recovery review §9. General catalog/security publication, command
capture, MVCC/feed integration, rollback, peers and consensus remain open. No wire
compatibility score or multi-node pass is added.

## MongoDB behavioral reference

The recorder now includes five recovery/history groups (thirteen combined): exact
majority retry images and commit idempotence after failover, uncommitted-transaction
refusal, majority reads excluding a local `w: 1` branch, whole transaction rollback,
retry-history replacement on the new branch and old-primary rejoin. Its raw OP_MSG
helper preserves session/transaction identities that the driver would overwrite.
The result is `recovery-reference-20261014.json`; the Engine protocol it constrains
is proposed in `../../../docs/P4_ENGINE_RECOVERY_DESIGN_REVIEW.md`.

Six fixture-only fault modes must exit nonzero, then clean up their own cluster:

```sh
node tests/spec/replication/reference.js --inject-retry-reexecution
node tests/spec/replication/reference.js --inject-partial-transaction
node tests/spec/replication/reference.js --inject-stale-rollback-history
node tests/spec/replication/reference.js --inject-resume-replay
node tests/spec/replication/reference.js --inject-initialsync-index-loss
node tests/spec/replication/reference.js --inject-initialsync-reexecution
```

They deliberately lose the majority retry identity, delete half a majority
transaction, or seed stale losing-branch retry history before repeating it. The
normal run must still pass. These checks validate the recorder's assertions;
they do not test any MultiforaDB follower implementation.

```sh
P4_REPORT=/tmp/p4-reference.json node tests/spec/replication/reference.js
```

Requires Docker and the existing official driver in `tests/e2e/node_modules`.
The default image is `mongo:8.3.9` (already measured for P2); set `P4_MONGO_IMAGE`
to select another reference. `P4_PORT_BASE` defaults to 27310 and uses three
adjacent loopback ports. Three uniquely named containers each cap memory at
768 MiB and CPU at one core. Their named data volumes and containers are removed
on normal completion and on failure. SIGINT/SIGTERM interrupt the bounded loops.
If the harness itself is killed with SIGKILL, cleanup cannot run. In that case
remove only resources with its printed/recorded invocation prefix, never other
databases.

Test commands and unauthenticated loopback listeners are fixture-only settings.
The recorder controls failpoints and kills only its own reference primary.
Generated JSON is recorded from real replies and never hand-edited. Twenty groups
now cover those original eight groups, five recovery/history groups, three stream
groups and four initial-sync groups. `snapshot-stream-reference-20261014.json`
records the complete run. The fixture empties only its own former primary's volume,
confirms `initialSyncHangAfterDataCloning`, then writes a document, creates a sparse
index and updates a grant on the source. Index build commit quorum is explicitly
majority, so it can complete while that third member is paused. The synced member
reaches SECONDARY before being stepped up and checked.

UUID/indexes/data/grants and working SCRAM credentials survive snapshot plus tail.
The fixture runs without authorization enforcement; credential success/failure
and stored grants are checked, not role enforcement on the newly synced node.
Committed transaction repeats succeed. An old retry returns 217 without changing
the live value. An old token on the freshly synced member returns 286. This differs
from existing-member failover, where both live cursor and saved token resume with
the same event, no duplicate seed and no losing-branch event. The new fault modes
deliberately replay the seed, remove the unique index or reexecute the old retry.
They verify the recorder; they are not MultiforaDB replication passes.

The apply-pause group does **not** prove durable-before-applied semantics:
`rsSyncApplyStop` also prevented oplog receipt in this experiment. The group is
kept as an observed limitation of the fixture, not a compatibility result.
Expected write concern exceptions preserve the driver's `error.result`, because
`ok: 1` and an applied write can coexist with a write concern error.

The original MultiforaDB counterpart was `tests/e2e/cluster.js`: authenticated
peers, primary partition, rollback, resync and checkpointed restart. The snapshot
follow-up gates above now add interrupted transfer and retention pressure.
Large-scale acceptance remains open in PLAN §3.
