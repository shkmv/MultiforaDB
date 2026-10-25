# P4 cluster: consensus, transfer, rollback and the driver surface

Status: decided and implemented on 2026-10-25 under the human's instruction
"делай весь P4" (do the whole of P4); §7 records what was built and measured. This document records the choices the two
earlier reviews left open -- consensus, peer credentials, rollback base, initial
sync, outcome capture -- so they can be reviewed after the fact rather than
silently taken. It refines `P4_REPLICATION_DESIGN_REVIEW.md` §5-§7 and
`P4_ENGINE_RECOVERY_DESIGN_REVIEW.md` §3-§5; where it deviates from either, it
says so and why. Scope is unchanged: MultiforaDB members only.

## 1. Decisions

| Question | Decision | Why |
|---|---|---|
| Consensus | Raft: persistent term/vote (`repl_state`), log matching by exact `(index, term, checksum)` anchors, commit = an entry of the current term durably received by a majority | MongoDB's own pv1 is Raft-derived; the journal already chains checksums, so log matching is stronger than index+term |
| `w: 1` | The leader applies its own outcome before quorum and acknowledges after local journal+WAL fsync; it may later be rolled back | Preserves MongoDB acknowledgment semantics (review §5); never silently strengthened to majority |
| Followers | Receive -> validate -> journal append+fsync -> acknowledge receipt. A separate applier applies only *committed* entries | Receipt never waits on application (review §3); a follower's Engine never holds an uncommitted branch except after a restart |
| Rollback base B | **The empty Engine at genesis.** The journal is retained from index 1, so a losing branch is repaired by truncating the journal suffix and rebuilding the Engine materialization from the journal | Clear recovery boundaries with no new pager pin protocol. Cost is O(retained history); the pinned-COW base remains the measured optimization, see §6 |
| Initial sync | Raft catch-up from index 1. A new member receives the whole retained journal and builds its Engine from it | Same code path as ordinary replication; the snapshot+tail form is §6 work, bound to journal compaction |
| Retention | The whole journal is retained, bounded by `--repl-journal-max` (default 64 GiB). At the bound writes are refused, never history dropped | Review §5: never drop required history to make a write succeed |
| Peer credential | A shared key file (`--key-file`). Peers authenticate each connection with an HMAC-SHA-256 challenge/response in both directions; internal commands refuse any connection that has not | Mirrors mongod's keyFile; a client -- even a user administrator -- never reaches the apply endpoint. Not encryption: the P1 gateway/private-network model applies to peer traffic too |
| Membership | Static: `replSetInitiate` fixes the member list in the config entry at journal index 1. `replSetReconfig` is refused | Review §1's initial scope; dynamic membership needs joint consensus |
| Outcome capture | In cluster mode the Engine records resolved operations instead of WAL records while a write command runs. At the end of the command the outcome is encoded, appended and fsynced to the journal, then one redo record is appended and fsynced to the WAL | One capture point (`Engine.log_append`) that every write path already goes through; see §3 |
| Ordering | One cluster write gate serializes mutating commands, as review §3.1 proposed | A verifiable total order first; concurrency only after equivalent ordering gates |

## 2. Modes and files

Cluster mode is selected by `--repl-set NAME --key-file PATH`. Without a key file
the existing single-node advertisement (WAL/catalog v1) is unchanged, including
the default `--repl-set multifora`.

`--db PATH` in cluster mode names the Engine materialization (WAL v3 at `PATH`,
data at `PATH.data`) and the replication directory `PATH.repl/`, which holds
`replication.journal`, `replication.state` and `member.meta`. `member.meta` is a
checksummed 80-byte record of the cluster, member and Engine-generation UUIDs,
installed by temporary file, fsync, rename and directory fsync.

A member with no `member.meta` is **uninitialized**: it answers the handshake,
`replSetInitiate`, `replSetGetStatus` (94, NotYetInitialized) and the peer
commands, and refuses everything else with mongod's codes. It becomes initialized
either by running `replSetInitiate` or by accepting an authenticated append from
a leader whose config names it.

## 3. The leader's write path

1. Dispatch takes the cluster write gate for every mutating command before any
   catalog or collection lock (gate -> catalog -> collection). A command that is
   not `.write` but mutates -- `commitTransaction`, an aggregate's `$out`/`$merge`
   epilogue -- takes it at the point it mutates, holding no other lock.
2. While the gate is held the Engine's capture is armed. `log_append` with capture
   armed records a resolved operation (stable collection UUID, `_id` key, post-image,
   update description, index spec, credential bytes) and ticks the clock; it writes
   no WAL record. A write path reached without an armed capture is refused
   (`UngatedClusterWrite`) rather than written unjournaled.
3. At the end of the command (after the retry session record, which becomes the
   outcome's history), the outcome is encoded, appended to the journal and fsynced,
   then a single redo record carrying the same bytes and anchor is appended to the
   WAL and fsynced. A command whose resolved operations would exceed one journal
   frame is flushed in several outcomes at statement boundaries; a transaction is
   always one outcome and is refused before application when it cannot fit.
4. The command's memory effects were published as the standalone engine always
   publishes them -- before durability, under the collection lock. A failure to
   journal what was published fences the process: it exits, and recovery
   reconstructs exactly the journaled prefix. **This deviates from recovery review
   §3 step 4** (publish after durable redo). The acknowledgment rule it protects is
   kept: no client is told `ok` before journal and WAL are both durable.
5. The gate is released; then the command waits, holding nothing, for its write
   concern: `w: 1` returns, `w: "majority"`/`w: N` waits for the commit index or the
   match count to cover the outcome's index, up to `wtimeout`.

## 4. Replication protocol

Internal commands on the client port, admin database, authenticated as a peer:

- `mfPeerAuth` -- two-step HMAC challenge/response; both sides prove the key.
- `mfReplVote {setName, term, candidate, lastIndex, lastTerm, lastChecksum}` --
  Raft RequestVote. The vote is persisted before the reply.
- `mfReplAppend {setName, term, leader, prev: {index, term, checksum}, entries,
  commit, config?}` -- Raft AppendEntries. Entries carry index, term, kind,
  checksum and payload; a follower verifies the checksum it computes on append.
  An empty append is the heartbeat.
- `mfReplStepUp` -- the leader's hand-off on `replSetStepDown`.

The leader starts each term by appending a `noop` entry (journal kind 3) and
does not report itself writable until that entry is committed and every earlier
entry is applied, which is Raft's current-term commit rule and MongoDB's
"drain mode". The config is journal kind 4 at index 1.

A follower that receives entries conflicting with its suffix truncates the
suffix through the protected ledger API. If the truncated suffix had been applied
to its Engine, the member enters ROLLBACK: it fences reads and writes, closes the
Engine, discards the materialization, installs a new Engine generation and
rebuilds it from the retained journal, then resumes as a secondary.

A leader that has not heard from a majority within the election timeout steps
down, so a partitioned leader stops accepting writes (it cannot commit them
anyway). A member that has not heard from a leader within a randomized election
timeout campaigns.

## 5. The driver-facing surface

`hello` reports `hosts`, `setName`, `setVersion`, `primary`, `me`, `secondary`,
`isWritablePrimary`, `electionId` (pv1 shape, term in the low bytes) and `lastWrite`.
Writes on a non-primary are NotWritablePrimary (10107); reads without a
non-primary read preference are NotPrimaryNoSecondaryOk (13435). In-flight
operations at a stepdown are interrupted with InterruptedDueToReplStateChange
(11602). Both carry `RetryableWriteError` where a retryable write was involved.

Read concern is judged against replication state: `majority` reads the snapshot
at the commit point (via the MVCC version index), `linearizable` confirms
leadership with a committed no-op, and `afterClusterTime` waits for the applied
clock on any member.

Change-stream events are published by both the leader's writes and a follower's
application. A member's feed positions events by the journal -- `(index << 20) |
ordinal`, the entry that carries the event and its place in it -- which names the
same event on every member, and shows only entries that are committed and applied
here. So a stream never shows a write a rollback could take back, and a token
taken on the old primary resumes on the new one at the next event. The window is
each member's in-memory ring, so a token older than it answers 286.

`createIndexes` judges its own `commitQuorum` (`"votingMembers"`, the default,
`"majority"` or a count): the build is one journaled outcome, and the command
answers once that many members hold it -- mongod's behaviour from a client's side,
without its two-phase build. A count above the set is refused before building
(100); a wait cut short by `maxTimeMS` answers 50 and the index stays, where
mongod would abort the build.

`operationTime` on a member is the cluster time of the last outcome it applied,
not its clock: a client gossips the clock forward, and a secondary asked to read
after a gossiped time that no write carries would wait for nothing. A secondary
waits for `afterClusterTime` against that applied time.

A `majority` read on a leader holding applied but uncommitted outcomes is served
as of the commit point: each applied entry records the Engine write sequence it
ended at, `find` reads that snapshot through the MVCC version index, and the
Engine keeps version history from that sequence (`Engine.majority_floor`) so a
checkpoint's trim cannot take it. Commands without a snapshot path (`count`,
`aggregate`, `distinct`) wait instead until the commit point reaches what is
applied, bounded by `maxTimeMS`.

## 6. What stays open after this document, deliberately

- Journal compaction with a snapshot base, which also makes initial sync snapshot+tail
  and bounds rollback cost; the pinned-COW base of recovery review §5 is its candidate.
- Dynamic reconfiguration, arbiters, hidden/delayed members, priorities beyond 0/1.
- Peer transport encryption (P1's gateway model covers it).
- A durable change-stream window: the ring is in memory, so tokens do not survive
  the restart of every member, though the retained journal holds what one needs.
- Concurrent leader writes beyond the single gate.

## 7. What was built, and how it is measured

Modules: `repl_node.zig` (Raft, applier, elections, rollback), `repl_capture.zig`
(the leader's outcome), `repl_peer.zig` (the peer client: bounded connect,
watchdog timeouts, key proof), `repl_meta.zig` (member identity, key file, HMAC),
`repl_commands.zig` (the replica-set and internal commands, `hello` fields),
`failpoint.zig` (`configureFailPoint` behind `--enable-test-commands`). The
existing layers -- journal, outcome codec, state store, ledger, redo envelope and
journal-bound recovery -- are used as they were reviewed, with two additions: the
journal kinds `noop` and `config`, and `Context.redo_entry`/`record_applied`, the
per-entry halves of startup recovery that a running member reuses.

**Gates.**

- `tests/e2e/cluster.js`: 75 checks over fourteen sections, each on its own set --
  an uninitialized member, replication and topology, write concern and majority
  reads under lag, index builds and their commit quorum, failover with retryable
  writes, a primary that loses its majority, transactions across failover,
  rollback of a losing branch, restart with resync and step down, TTL and change
  streams, change streams across a failover, `--auth` across members, checkpoints
  with large outcomes and a large transaction, and a standalone database never
  adopted.
- The upstream suites on a three-member set (`node tests/spec/run.js --topology
  replicaset`), measured side by side with a three-member **mongod 8.0.4** set
  under the same runner and driver, with identical failing-case lists:

  | suite | MultiforaDB | mongod 8.0.4 |
  |---|---|---|
  | retryable-writes (`--no-csot`) | 109 pass / 1 fail / 32 skip | 110 / 1 / 31 |
  | transactions | 132 / 15 / 111 | 132 / 15 / 111 |
  | change-streams | 23 / 21 / 45 | 46 / 20 / 23 |

  The retryable difference is one case gated on a server ≥ 6.0 (this server
  reports 4.4.0); the change-stream differences are cases gated on newer server
  versions. Every remaining failure fails identically on mongod: they are the
  driver's own command shapes under CSOT (`wtimeout`, `writeConcern` on
  commit/abort), `getMore` events consumed by the runner's stream
  establishment, and one bulk-write `insertedIds` report.
- The whole e2e matrix (`e2e.js`, `e2e2.js` concurrent and the crash pair,
  `e2e3.js`, `e2e4.js`, the raw retryable harness) passes against a one-member
  set in cluster mode as it does against the standalone engine.
- Mutation checks: each of these invariants was broken in isolation and the
  section guarding it went red -- majority reads served from the commit point,
  a truncated applied suffix forcing a rollback, followers restoring retry
  history, a write journaled before it is acknowledged, commit needing a
  majority, a primary without a majority stepping down, and a change stream
  showing only committed entries.
- Write cost, same machine: sequential single-document inserts at about 13,000/s
  standalone, 3,300/s on a one-member set and 780/s (w: 1) / 550/s (majority) on
  three members sharing one disk; sixteen clients do not raise it under the one
  gate. `tests/e2e/results/p4-cluster-20261025.txt` has the run.

**Deviations recorded here rather than hidden.**

- The leader publishes a write's memory effects before journaling it (§3.4),
  exactly as the standalone engine always has; acknowledgment still waits for
  journal and WAL. A journal failure after publication exits the process.
- Rollback rebuilds the Engine from the whole retained journal (§1). Its cost is
  proportional to history, not to the losing suffix.
- The journal is retained whole; there is no snapshot compaction yet, so initial
  sync replays every entry from index 1 and `--repl-journal-max` bounds the set.
- The `onPrimaryTransactionalWrite` fail point fires per executed write command,
  not per statement inside one; the upstream suites pass with it.
- `w: 2` is satisfiable on a three-member set, so the `tests/spec/concerns`
  corpus -- recorded on a one-node set -- answers seven of its cases differently
  there, as mongod would.
