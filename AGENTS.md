# AGENTS.md: operating guide for AI agents working in this repo

Read this first. It gives any session, with no earlier context, what it needs
to work here safely and to check its own work.

## What this is

MultiforaDB is a MongoDB-compatible document database server in Zig 0.17. It
speaks the MongoDB wire protocol (OP_MSG, maxWireVersion 9), so real drivers
(`mongosh`, Node, PyMongo) connect over TCP, standalone or as a Raft replica
set. Data lives in an mmap'd, copy-on-write data file behind a write-ahead log
of LZ4 blocks, with B+tree indexes (TTL, unique, sparse, compound, partial,
hashed), MVCC transactions and change streams. The same engine is also a C
library (`include/multiforadb.h`).

**Forward plan**: the project's direction is a full-featured, tens-of-GB,
maximally MongoDB-compatible database. It is decided and written down in
**[PLAN.md](PLAN.md)**. Read PLAN.md before starting any work. Its decision
record (D1-D9) and ground rules are binding.

**Milestone status** (PLAN §3 is the authority; this is a summary for a new
session):

| | |
|---|---|
| M0 mmap + WAL foundation | done |
| M1 cursors + wire polish | done: `src/cursor.zig`, `tests/e2e/e2e7.js` |
| M2 / M2.5 the aggregate surface and engine | done: `tests/spec/aggregate/` |
| M3 update operators + index types | done, including the leftovers §6 recorded |
| M4 the standalone server | done: `tests/spec/concerns/` 57/57. Four cases, `readConcern: "snapshot"`, were red on purpose until M4.5's MVCC row landed |
| M4.5 replica-set advertisement + transactions | done: retryable writes, the cluster clock, the advertisement, transactions and MVCC. MVCC is optimistic: writes are buffered until commit, the snapshot is taken when the transaction opens, a write-write conflict is reported at the write, and the read set is validated at commit. Upstream gate **71 pass / 2 fail**, the same score and the same two failures as mongod 8.3.7 on the same suite, measured side by side. PLAN §6 records what remains: read-write conflicts are checked at commit, which is stricter than mongod, on purpose. The designs are `docs/M4_LOCK_MODEL_DESIGN_REVIEW.md` and `docs/M4_5_MVCC_DESIGN_REVIEW.md` |
| M5 change streams | done: `src/feed.zig`, `docs/M5_CHANGE_STREAMS_DESIGN_REVIEW.md`; the upstream suite at 22 pass / 0 fail. The last two passed once `renameCollection` landed |
| M6 admin/ops commands | done: `tests/spec/admin/`, `tests/e2e/mongosh-smoke.js` |
| M7 auth | done: `src/scram.zig`, `src/auth.zig`, `tests/e2e/auth.js` 23/23. M7 added authentication; P2 now enforces five built-in roles |
| M8 collation | done: refused in the dispatch, at top level and per statement. `{locale: "simple"}` is accepted because it is the byte comparison the server already does. Every other locale and every other field is refused. Before M8, collation was accepted and silently ignored |
| M9 compression | done: `src/wire.zig` OP_COMPRESSED + zlib, negotiated in `hello`, applied in `src/server.zig`, so no command handler deals with it. snappy/zstd refused |
| **Phase two (P0-P4)** | P0, P2 and P4 are done, P3 is mostly done, native P1 is deferred. **P4 closed 2026-10-25**: `--repl-set NAME --key-file FILE` runs a full member: Raft over the retained journal, authenticated peers, rollback by rebuild, resync, majority write concern and reads, change streams on every member, and the driver topology. `docs/P4_CLUSTER_DESIGN_REVIEW.md` has the decisions, measurements and deviations. `tests/e2e/cluster.js` is its gate. The upstream retryable-writes/transactions suites on three members match a three-member mongod 8.0.4 case for case. P0 asked whether to keep the replica-set advertisement. It stays. PLAN amendment A9 records why and what that decision required. The question assumed something false: a single-node set cannot fail over in mongod either. P3 (`$expr` and the aggregation tail) is done for `$expr` and for the operators: **117 of mongod's 154 expression operators and 26 of its 39 stages**, up from 19 and 19. Each family is measured against mongod 8.3.7 and recorded in `tests/spec/aggregate/` (1084 cases). `$graphLookup` runs at the top level of a pipeline and is refused inside `$facet` and `$unionWith`. P3 still lacks `$setWindowFields`, `$documents`, `$densify`/`$fill`, `$geoNear` and the five Atlas/sharding stages that mean nothing on a single node. P1 TLS is deferred, and a deployment model is documented instead: a TLS-terminating gateway in front, the server on loopback or a private network, and a startup warning on a network bind. PLAN §3's "The TLS decision" records why, including two claims the original P1 row got wrong. P2 authorization is closed: 522 role cases, 21 standalone and 31 replica-set security observations (27 matches/4 stricter outcomes), and 10 persistence checks. P4 targets only MultiforaDB nodes. Its storage layers (journal framing, outcome codec, state storage, ledger, Engine identity and journal-bound recovery) predate the cluster and are used as reviewed. PLAN §3 has the rows and §6 lists what closing P4 left open. The serialized live-apply API (`src/repl_prepare.zig`, `src/repl_apply.zig`, 2026-10-15) landed in parallel. Since 2026-10-25 a member applies document-action entries through it (`Gate.apply_durable`, design review §8). Catalog/security entries, startup recovery and the leader's own writes keep their own paths (PLAN §6) |
| **v0.1.0, the release bar** | **In progress.** The version means "can be deployed", as recorded in PLAN §3. Landed so far: `LICENSE`/`CHANGELOG.md`/`SECURITY.md`; the peer address; `--bootstrap-user` in place of mongod's localhost exception (a gateway on the same host makes every client loopback): a standalone server creates that user at startup, and a replica set member accepts it as a root login until the set has users; `--max-connections` and a live connection gauge; `--handshake-timeout-ms`; abandoned-transaction abort and idle-session reap; `maxTimeMS`; `currentOp`/`killOp`; structured logging (`--log-level`, `--log-file`); an accurate `getCmdLineOpts`; a measured backup procedure and an on-disk format statement; service units and a Dockerfile in `deploy/`; CI in `.github/workflows/`; release signing, with `release.sh` refusing to publish unsigned; clean shutdown on SIGTERM/SIGINT with a bounded drain and a final checkpoint; and `--config`. The limits gate is `tests/e2e/limits.js` (65 checks). Docker is tested on Linux x86_64 (25 checks). The systemd unit passes syntax/dependency verification with a staged executable, but its installed lifecycle is not verified. CI runs on GitHub Actions. On the earlier self-hosted runner the first run failed downloading Zig, so the download retries and is cached. Users now survive checkpoint/compaction (auth gate 29/29). P2 authorization is implemented and measured. The repository is public on GitHub (github.com/shkmv/MultiforaDB), v0.1.0-beta.1 was published on the earlier private forge with a hardware SSH signature. No release has been published on GitHub yet. `install.sh` reads the public key from the environment on purpose, so the key never comes from the host that serves the tarballs |
| C API (the last row) | done: `src/capi.zig`, `include/multiforadb.h`, reviewed first in `docs/C_API_DESIGN_REVIEW.md`. Ten functions: a BSON command document in, a BSON reply document out, a single-threaded handle, a borrowed reply, and the two sweeps handed to the host. There is no cursor type: a cursor is a `getMore` |

A construct this server does not implement is **refused**. It is never
answered with an empty result (amendment A6). This is why several corpora
exist. PLAN §6 lists what is refused and why.

## Read first, in order

1. **PLAN.md**: the plan. Decisions, milestones M0-M9 and the C API, phase
   two (P0-P4), gates, work breakdown, deferred designs. Every new session
   starts here.
2. **README.md**: current state, features, benchmark table, known gaps,
   notes on working with large collections.
3. **ROADMAP.md**: design write-ups of the completed performance work
   (B+tree, ordered `_id` index, compressed log, byte storage, decomposed
   locks). Contains the project's ground rules and verification recipes.

## Toolchain

- **Zig 0.17.0**, pinned in `mise.toml`. Run `mise install`, and use
  `mise exec -- zig ...` if mise's shell activation is not enabled. Do not
  assume a newer Zig is compatible.
- **Node + the official `mongodb` driver** (in `tests/e2e/node_modules`)
  for e2e. Run `npm install` in `tests/e2e` if node_modules is missing.

## Build / test / run

```sh
zig build                          # builds zig-out/bin/multiforadb (ReleaseFast by default)
zig build test                     # unit tests + the C API gate, ReleaseFast
zig build test -Doptimize=safe          # the same with safety checks on
zig-out/bin/multiforadb --port 27017 --db data.log

zig build fmt                      # format src/, tools/ and build.zig in place
zig build capi                     # libmultiforadb.a + include/multiforadb.h
zig build capi-smoke               # the C lifecycle gate (in `test` too)
zig build capi-diff                # the C library's replies vs a real TCP server's
node tests/wasm/smoke.js           # the wasm module under Node's WASI (after zig build sim)

zig-out/bin/multiforadb --version  # "multiforadb 0.0.1", one line, opens nothing

zig build vopr                     # the deterministic simulator, one random seed (tests/sim)
zig build vopr -- --seed N --verbose   # reproduce a failing seed exactly
zig build sim && node tests/sim/cfo.js --smoke   # the simulator's CI gate (fixed seeds)
zig build vopr-cluster -- --seed N --verbose      # the replica-set simulator, native
zig-out/bin/vopr-cluster --seed N --viz run.html  # the same run, as a page to watch
node tests/sim/cfo.js --cluster --smoke          # its CI gate (after zig build sim)
```

**The simulator** (`tests/sim/README.md`) is a TigerBeetle-style VOPR. It
runs the engine as the wasm module on a simulated clock and a simulated disk.
It crashes the engine mid-I/O, losing or tearing unsynced writes, and checks
every reply and every recovery against a model. A failing seed reproduces
exactly. `tests/sim/cfo.js` runs random seeds continuously (nightly in
`.github/workflows/vopr.yml`). Like `zig build test`,
**`node tests/sim/vopr.js` does not rebuild the module**: run `zig build sim`
after changing `src/`.

**The cluster simulator** (`src/vopr_cluster.zig`, same README) runs real
members (`repl_node.Node` + `server.Server.serve`) on `src/sim_io.zig`, a
deterministic `std.Io`. It provides seeded scheduling of every fiber on one
thread, virtual time, a simulated network (`sim_net.zig`) and a simulated
disk (`sim_disk.zig`). Engine code sees it only through
`@import("root").multifora_simulated_io` (`repl_peer.zig`, `server.zig`) and
the pager's backing override. With `--verbose`, a failing run prints where
every task blocked as raw addresses. Do not symbolize in-process: it loads
gigabytes of debug info.

## Shipping (install.sh, tools/release.sh)

```sh
tools/release.sh 0.1.0 --dry-run   # cross-compile the 4 shipped targets, hash them
tools/release.sh 0.1.0             # the same, then tag, create the GitHub release, upload
sh install.sh --help               # the installer's options
```

The repository is public on **GitHub** at `github.com/shkmv/MultiforaDB`.
Raw files are at `raw.githubusercontent.com/shkmv/MultiforaDB/{branch}/{path}`,
the API at `api.github.com/repos/shkmv/MultiforaDB/...`, and release assets at
`github.com/shkmv/MultiforaDB/releases/download/v{version}/{asset}`.

Publishing goes through **`gh`**, which holds its own credential
(`gh auth login` once, or `GH_TOKEN` on a CI runner), so no token reaches the
script or shell history. The script pushes the tag itself instead of leaving
it to GitHub, so the tag points at the commit that was gated, not at whatever
`main` holds. `gh release create --verify-tag` then attaches to it.

**The version lives in three places**: `src/commands.zig`'s
`multifora_version` (wire-facing, what `buildInfo` reports),
`build.zig.zon`'s `.version`, and the git tag. Nothing keeps them in sync,
so `tools/release.sh` refuses to build unless all three agree. Bump all three
in one commit.

Shipped targets are `x86_64-linux-musl`, `aarch64-linux-musl`, `aarch64-macos`
and `x86_64-macos`. **Windows is absent because it does not compile.**
`src/pager.zig:90` selects `.mmap` for every non-wasm target, and those arms
call `std.posix.mmap`/`munmap`/`msync`. The `.buffer` backing is not a
substitute: it holds the whole database in one heap allocation, and the same
file calls it "not a deployment". Deferred in PLAN §6.

The output format of `--version` is a contract. `install.sh` reads field 2 of
it to decide whether an upgrade is needed and to check that a downloaded
asset matches its own name. Do not prepend anything to that line.

Design write-up: `docs/DISTRIBUTION_DESIGN_REVIEW.md`.

**`--repl-set` defaults to `multifora`, not to empty.** A harness that
compares this server's replies with another process's must pass
`--repl-set ""` to both sides. Otherwise every reply differs by the 125 bytes
of `$clusterTime` and `operationTime`. Two harnesses have hit this already.

**`--repl-set ""` also changes behaviour, not only `hello`.** Since PLAN
amendment A9, a server with no set advertised refuses the set-only commands
the way a standalone mongod does: a `txnNumber` gets error 20,
`$changeStream` gets 40573, `afterClusterTime` gets 20, and
`replSetGetStatus` gets 76. A harness that passes `--repl-set ""` to compare
bytes therefore also loses transactions, retryable writes and change streams.
This is intended, but it can break a suite that used to get them either way.
`test_ctx` defaults to the advertised set for the same reason.

**Critical traps:**

- **`zig build test` does NOT refresh the server binary.** After any change
  under `src/`, rebuild with `zig build` before restarting the server.
  Otherwise e2e runs against stale code and reports failures that the source
  does not explain. This is a common mistake; it is documented in
  `tests/e2e/README.md`.
- **Debug builds are 10-200x slower** than ReleaseFast on every path. Never
  benchmark a Debug server, or time out waiting for one. `zig build`
  defaults to ReleaseFast for this reason.

## E2E discipline (any change to src/)

```sh
zig build            # rebuild the server first!
zig build test       # ReleaseFast
zig build test -Doptimize=safe
```

Then, against a server on port 27020 (TTL suites need `--ttl-sweep-secs 1`):

```sh
node tests/e2e/e2e.js          # CRUD + operators + aggregate + errors
node tests/e2e/e2e2.js concurrent
node tests/e2e/e2e2.js crash-a # write 50 docs, kill -9 the server
node tests/e2e/e2e2.js crash-b # restart, verify all 50 survived
node tests/e2e/e2e3.js         # secondary indexes
node tests/e2e/e2e4.js         # TTL indexes (server must run --ttl-sweep-secs 1)
node tests/e2e/e2e6.js         # self-contained full lifecycle (spawns its own server, incl. kill -9)
node tests/e2e/e2e7.js         # self-contained cursors (spawns its own servers; needs no server running)
node tests/e2e/diskfull.js     # self-contained full-disk gate (own size-limited tmpfs via unshare; Linux)
node tests/e2e/cluster.js      # P4: self-contained three-member replica sets (needs no server running)
node tests/e2e/bulkcrash.js    # self-contained: two-phase bulk inserts and drop reclaim under kill -9
```

Which suites to run for a given change:

- write path or log format → the crash pair (e2e2 crash-a/b), e2e6 and
  bulkcrash.js (also against a ReleaseSafe build:
  `MFDB_BIN=... node tests/e2e/bulkcrash.js`)
- indexes → e2e3.js and e2e4.js
- cursors, batching or the reply size → e2e7.js
- the pager's growth or what a write reserves → diskfull.js
- replication, the write path in cluster mode, sessions or the feed →
  cluster.js, and the two upstream suites with `--topology replicaset`
- the log, the pager, checkpoint, compaction, recovery or the CRUD write
  path → `zig build sim && node tests/sim/cfo.js --minutes 10`
- replication, elections, the peer client or the server's accept loop →
  `zig build sim && node tests/sim/cfo.js --cluster --minutes 10`
- everything → all of the above

`tests/e2e/README.md` has the full matrix, ports, and harness docs
(`big.js` for multi-GB loads, `compare-run.sh`/`bench-run.sh` for the
benchmark gate).

## Spec tests (the compatibility gate, PLAN D2)

```sh
bash tests/spec/fetch.sh                    # pinned mongodb/specifications suites
node tests/spec/run.js --scorecard          # run + re-record tests/spec/scorecard.txt
node tests/spec/run.js --file find.json --verbose
```

`tests/spec/scorecard.txt` is committed and re-recorded every milestone (PLAN
D9), so progress can be checked across sessions. It is a measuring tool:
`run.js` exits 0 as long as it ran, and nothing unimplemented is ever counted
as a pass. `tests/spec/README.md` has the scope, the pins, and what is not yet
asserted.

**The pinned suite is not the whole gate; it is now the smaller part.** It is
upstream's crud+aggregate corpus, and it does not cover most of the bugs this
server has had. Seven local corpora sit beside it. Their inputs are written
here and every expectation is recorded from a real mongod:

```sh
node tests/spec/run.js --suite-dir tests/spec/aggregate    # the expression evaluator and stages
node tests/spec/run.js --suite-dir tests/spec/positional   # $ / $[] / $[<id>] and arrayFilters
node tests/spec/run.js --suite-dir tests/spec/operators    # update operators, filters, paths, batches
node tests/spec/run.js --suite-dir tests/spec/indexes      # partial, hashed, directions, sorted reads
node tests/spec/run.js --suite-dir tests/spec/concerns     # read/write concern judgement
node tests/spec/run.js --suite-dir tests/spec/admin        # dbStats, collStats, $collStats, listDatabases
```

M5's gate is upstream's. Run it against a real mongod first: if the runner
fails against the reference, its results mean nothing.

```sh
node tests/spec/run.js --suite-dir tests/spec/specifications/source/change-streams/tests/unified
#   23 pass / 21 fail since the fail-point cases run (P4); every failure fails the
#   same way on mongod 8.0.4 (runner/driver artifacts). Before P4: 22 / 0 here,
#   47 / 0 against mongod, where the difference is
#   cases gated above the 4.4.0 this server reports
```

`tests/spec/admin/` is the only corpus that **masks values**. Its commands
report storage, and how many bytes a collection occupies depends on the
engine, not on behaviour. Its README says exactly what is masked and what is
asserted exactly. Its single red is deliberate.

M6's other gate runs in the **shell**, not the driver, because
`db.c.stats()` is an aggregation in mongosh 2.x and a driver-level suite
cannot see that:

```sh
mongosh --port 27020 --quiet --file tests/e2e/mongosh-smoke.js   # 28/28, and 28/28 against mongod
node tests/e2e/auth.js          # M7's gate: spawns its own --auth server, 23/23
node tests/e2e/soak-horizon.js  # what a long-open transaction costs in file growth
```

`tests/spec/retryable/` has its own harness, and **`--suite-dir` reports 0/0
for it**. The official driver owns `lsid` and `txnNumber` and will not replay
a retry on request, so this corpus drives raw wire instead:

```sh
node tests/spec/retryable/run.js      # 22 cases
node tests/spec/retryable/crash.js    # the session table across a kill -9
```

P4's gate is upstream's on a real topology. The runner starts three members,
and the failing cases match a three-member mongod 8.0.4 under the same
runner:

```sh
node tests/spec/run.js --topology replicaset --no-csot \
  --suite-dir tests/spec/specifications/source/retryable-writes/tests/unified   # 109 / 1
node tests/spec/run.js --topology replicaset \
  --suite-dir tests/spec/specifications/source/transactions/tests/unified       # 132 / 15
```

`tests/spec/concerns/` is **57/57**. It was 53/57, red on purpose, for two
milestones. The four were `readConcern: snapshot`, and MVCC fixed them. Its
README says which of its answers are refusals, not gaps. Read it before
treating a red there as a regression.

The transaction gate is upstream's and is **132 pass / 15 fail**, on a single
node and on three members. Every failure fails identically against mongod
8.0.4 (the driver's commit/abort command shapes under CSOT). It read 70 / 3
until P4: the fail-point cases were skipped then, and the runner now runs them
(`--enable-test-commands` on the server it spawns):

```sh
node tests/spec/run.js --suite-dir tests/spec/specifications/source/transactions/tests/unified
```

Each directory's README says what it measures and what its recording
settled. `record.js` in each regenerates the expectations against a mongod
you point it at. Never hand-edit the generated `*.json`.

## Ground rules (binding; from ROADMAP.md and PLAN.md)

1. **Measure A/B on one harness. Do not trust the model.** Several
   predictions made during earlier work were wrong in both directions.
   The cheap A/B: flip one line, rebuild, run, flip it back.
2. **Mutation-check any test guarding an invariant.** Break the thing the
   test should catch and confirm it goes red before trusting it.
3. **The index invariant is absolute** (`src/index.zig` header): an index
   only *generates candidates*; the full filter is re-applied afterwards.
   Over-approximating is slow. Under-approximating is a wrong answer.
4. **The database must always open.** Replay never refuses to start over
   recoverable damage (e.g., a unique index finding duplicates in existing
   data logs a warning and continues).
5. **The checkpoint never describes a state ahead of the durable log
   tail** (M0 invariant): advancing the watermark is the last step of the
   checkpoint protocol, after the data-file fsync.
6. **No page below the stable mark is ever written to** (M0, PLAN
   Amendment A1). Crash safety depends on this rule. A mutation that would
   dirty a page belonging to the last durable checkpoint first copies it to
   a fresh page. A copy-on-write page accessor enforces this structurally.
   In ReleaseSafe/test builds the stable prefix is also `mprotect`-ed
   read-only, so a missed COW segfaults in the suite instead of silently
   corrupting a database.
7. **A checkpoint never renumbers slab offsets** (M0, Amendment A3). Index
   leaves hold physical document offsets. Only a full rebuild may move
   documents, and it rebuilds every index in the same pass.
8. **Write-then-extend discipline for mmap**: ftruncate before touching
   new pages; never fault past the end of the mapped file (SIGBUS).
9. **`Engine.seq` is restored on open** as `max(watermark.seq, max replayed
   record.seq)`, and a log rewrite never emits a record whose seq is ≤ the
   watermark. This was the open bug M0 fixed: `seq` used to restart at 0 on
   every open. That is harmless without a watermark and silent data loss
   with one. It is now seeded from the watermark and advanced by
   `apply_record`. The note above the replay test in `db.zig` says what a
   test can and cannot observe of it.

For readers of older revisions: rule 6 used to read "index entries own their
key bytes". That was a misdiagnosis: `store_record` already copies keys. See
PLAN Amendment A3 for the real problem.

## Code style

Binding reference: **`docs/TIGER_STYLE.md`** (TigerBeetle's TigerStyle,
adopted verbatim). Read it before writing code. Its mechanical rules are
enforced: `zig fmt` clean, 4-space indent, hard 100-column line limit, no
`if` without braces unless it fits on one line, snake_case for functions/
variables/files, units last in names (`latency_ms_max`), and always-on
assertions (the repo's `assert.zig`, see below).

`zig build test` checks `zig fmt` cleanliness: it depends on a
`zig fmt --check` over `src/`, `tools/` and `build.zig`. `zig build fmt`
fixes it. This used to be unchecked, and `src/commands.zig` had drifted so
far that any diff touching it brought ~170 lines of unrelated changes.

Project-specific rules and deliberate deviations from TigerStyle:

- Zig 0.17 idioms: `std.Io` threaded through everything, unmanaged
  containers, arena-threaded allocators where the code already uses them.
- House style: user-declared functions use `snake_case`; follow existing
  `src/`. Keep `src/lib.zig` as the library root and keep the server
  (`src/server.zig`) a thin front-end. The C API seam (PLAN D1) depends on
  that.
- Public code invariants are asserted with the repo's own `assert.zig`
  (always active, including ReleaseFast), not `std.debug.assert`, so they
  stay in optimized builds.
- **Deviation (allocation):** TigerStyle's "statically allocated at
  startup, no allocation after init" is not yet this repo's architecture;
  the engine is arena-threaded. Do not add new *long-lived* dynamic
  allocations on hot paths. Arenas scoped to a request are fine. Static
  allocation is a deferred design item (PLAN).
- **Deviation (recursion):** TigerStyle bans recursion. `bson.zig`'s
  document parser is still recursive (nested docs/arrays). Keep new code
  iterative, and do not increase recursion depth without a design note.
  Bounding parser depth is tracked work.
- **Functions stay under 70 lines** (TigerStyle hard limit). **31
  pre-existing functions exceed it**, counted by a brace sweep on 2026-08-14.
  The largest are `commands.cmd_aggregate` at ~536 lines,
  `commands.dispatch` at ~307, `commands.update_refusal` at ~277,
  `commands.cmd_update` at ~271 and `db.apply_record` at ~202. New code must
  not add to the count. Splitting the existing ones is a refactor with
  regression risk across the dispatch and the replay path and no change in
  behaviour, so it is deliberately unscheduled. Keep the count accurate
  until then; this line used to say "a handful".

## Source map

```
src/bson.zig     BSON parse/serialize, ObjectId, canonical comparison/key encoding
src/wire.zig     OP_MSG/OP_QUERY framing, OP_COMPRESSED + zlib, message + reply builders
src/commands.zig command dispatch (hello, CRUD, aggregate, admin, indexes)
src/server.zig   TCP accept loop, per-connection handlers, compression, TTL sweep monitor
src/db.zig       engine: db → collection → _id → document maps, slab storage
src/pager.zig    mmap'd data file: pages, extents, copy-on-write, checkpoint (.buffer for wasm)
src/repl_journal.zig retained journal framing (isolated P4 primitive)
src/repl_outcome.zig resolved mutation and retry/transaction result format
src/repl_state.zig durable term/vote and nominated commit-anchor storage
src/repl_ledger.zig exact local journal/commit binding and protected suffix removal
src/materialization.zig explicit experimental Engine cluster/member/generation identity
src/repl_redo.zig one whole-outcome Engine redo envelope, exact anchor and generation
src/repl_recovery.zig journal-bound recovery and the per-entry redo a running member reuses
src/repl_prepare.zig prepared document/index/history effects and owned reservations
src/repl_apply.zig serialized document publication and fencing; a member's applier for document entries
src/repl_node.zig    the replica set member: Raft, applier, elections, rollback, write concern
src/repl_capture.zig the leader's resolved outcome for one write command
src/repl_peer.zig    the outbound peer client: bounded connect, watchdog timeouts, key proof
src/repl_meta.zig    member identity on disk, the key file, the HMAC proof
src/repl_commands.zig replSet* commands, the peers' internal commands, cluster hello
src/failpoint.zig    configureFailPoint behind --enable-test-commands
src/storage.zig  append-only log: blocks, LZ4, XxHash3, replay, compaction
src/query.zig    filter matcher, regex engine, sort, projection
src/index.zig    B+tree indexes: entries, search, query planner, scan resume
src/cursor.zig   server-side cursor state: registry, batch policy, expiry
src/update.zig   update operators with dot-path navigation
src/session.zig  sessions, retryable writes, transaction state and write buffers
src/versions.zig the version index behind a transaction's snapshot (MVCC)
src/clock.zig    the cluster clock: $clusterTime, operationTime, drift bound
src/feed.zig     the change-stream ring, published by the write path
src/auth.zig     the user table, durable through its own log record
src/scram.zig    SCRAM-SHA-256 credentials and the exchange
src/wasm.zig     the wasm32 export surface (amendment A8), where the C API was previewed
src/capi.zig     the C library: handle, BSON document in, BSON document out
src/main.zig     CLI: --port, --bind, --db, --auth, --repl-set, --key-file, --repl-host,
                 --repl-journal-max, --enable-test-commands, --ttl-sweep-secs,
                 --cursor-timeout-ms, --cursor-sweep-secs, --max-open-cursors,
                 --compact-threshold
src/lib.zig      the library root (the server and the C API are front-ends over it)
src/assert.zig   assertions that survive the default ReleaseFast build
src/atomic.zig   std.atomic.Value, or a plain cell where atomics cannot exist (wasm)
src/log.zig      server logging: levels, timestamps, --log-file
src/op.zig       in-flight operations for currentOp/killOp
src/authz.zig    P2's bounded built-in roles and grants
src/authz_command.zig command privileges, independent of the dispatch's lock classes
src/prealloc.zig disk blocks claimed ahead of a write (fallocate; skipped on CoW file systems)
src/xxh3.zig     XxHash3-64, matching std.hash.XxHash3
src/repl_sessions.zig       durable session lease/retirement metadata
src/repl_peer_codec.zig     anchor fields shared by authenticated peer commands
src/repl_member_storage.zig snapshot-aware member startup
src/repl_snapshot*.zig      replication snapshots: archive, builder, engine image, generation,
                            history, policy, store, sender/transfer, cleanup
                            (docs/REPLICATION_SNAPSHOT_DESIGN_REVIEW.md)
src/sim_io.zig, sim_disk.zig, sim_net.zig  the deterministic simulated Io, disk and network
src/vopr_cluster.zig        the cluster VOPR: whole replica sets in one process (tests/sim/)
src/fuzz_split.zig          randomised differential over Index (zig build fuzz)
src/stress.zig, spill.zig, spill2.zig  B+tree stress runs, `zig run -O ReleaseFast src/<file>`
```

## Working on a milestone

1. Re-read PLAN.md (and this file). **Current work** is the stable v0.1.0
   track and the production-readiness queue in PLAN §3
   ([Current work queue](PLAN.md#current-work-queue-production-readiness)):
   take a row by its ID, respect its Needs column and close it by its
   acceptance column. The queue is not a milestone and does not change the
   v0.1.0 bar. History, kept for context: as of 2026-08-15 every M-row in
   PLAN §3 was closed, the C API included; phase two (P0..P4) then closed P0,
   P2 and P4, deferred native P1 to the TLS gateway model and left P3's tail
   (queue row P3-TAIL). Work outside the queue is either a divergence
   recorded in §6 or something the human brings. Do not invent a milestone.
2. Per-milestone gates are in the gate column of PLAN.md §3. They override
   any number quoted in prose here or in §6.
3. Commit scorecard and benchmark results with each milestone (PLAN D9), so
   progress can be checked across sessions.
4. Deferred designs are reviewed with the human before they are implemented
   (PLAN §6). Aggregation, cursors, transactions,
   change streams and the C API each went through that review and are
   documented where they landed: `src/cursor.zig`'s module comment and the
   reviews under `docs/`. §6 now records what those reviews settled and the
   divergences they left. The §3 queue orders the work taken from there.
