# End-to-end tests with the official MongoDB Node.js driver

These exercise MultiforaDB from a real driver over TCP: full CRUD, query
operators, aggregation, error codes, concurrent clients, crash recovery, and
the whole lifecycle including server restarts.

## Setup

```sh
cd tests/e2e
npm init -y >/dev/null
npm install mongodb
```

## Run

Most suites expect a server running on port 27020:

```sh
zig build
zig-out/bin/multiforadb --port 27020 --db /tmp/mfdb-e2e.log --ttl-sweep-secs 1 &

node tests/e2e/e2e.js          # CRUD + operators + aggregate + errors (29 checks)
node tests/e2e/e2e2.js concurrent   # 8 clients: 4 writers + 4 readers (2 checks)
node tests/e2e/e2e2.js crash-a      # write 50 docs, then kill -9 the server
node tests/e2e/e2e2.js crash-b      # restart and verify all 50 survived
node tests/e2e/e2e3.js         # secondary indexes: unique/sparse/compound (16 checks)
node tests/e2e/e2e4.js         # TTL indexes: expiry + rejected specs (15 checks)
```

`e2e4.js` needs the server started with `--ttl-sweep-secs 1` (the default is
60 seconds); the other suites do not care about the flag.

`e2e6.js` is the full-lifecycle suite and is self-contained: it spawns its
own server on port 27220 with a fresh log, runs the whole feature surface,
restarts the server twice (graceful SIGTERM, then kill -9 mid-write) and
verifies everything survived:

```sh
node tests/e2e/e2e6.js              # 73 checks, ~15 s, needs no running server
E2E6_PORT=27300 node tests/e2e/e2e6.js   # different port if 27220 is taken
```

`e2e7.js` is the cursor suite, self-contained for a different reason: cursor
behaviour is only observable with non-default flags. It spawns three servers in
turn -- default flags for batching/streaming/aggregate, then
`--cursor-timeout-ms 800 --cursor-sweep-secs 1 --max-open-cursors 4` for idle
expiry and registry capacity, then a restart on the same database to confirm a
cursor does not survive one. Most of it uses raw `runCommand`, because the
driver hides `cursor.id` and that is the thing under test:

```sh
node tests/e2e/e2e7.js              # 86 checks, needs no running server
E2E7_PORT=27310 node tests/e2e/e2e7.js   # different port if 27230 is taken
```

`diskfull.js` is the full-disk gate. It fills a size-limited tmpfs until the volume
refuses a write, and asserts what a database owes there: an `OutOfDiskSpace` (14031)
reply rather than a dead process, reads that keep working, a reopen on the volume
that is still full, no acknowledged document lost across `kill -9`, and writes that
succeed once space is freed -- and, with 16 writers on a log that sits on a volume of its
own, that a refused insert is not applied and the log is not left unusable. The volume comes from `unshare -Urm`, so it needs no
root; where unprivileged user namespaces are off it prints `DISKFULL_SKIP` and exits
0. Linux only, because the fix (`fallocate` in `Pager.back_with_blocks`) is.

```sh
node tests/e2e/diskfull.js          # 26 checks, ~20 s, needs no running server
DISKFULL_PORT=27260 node tests/e2e/diskfull.js   # if 27250 is taken
DISKFULL_VERBOSE=1 node tests/e2e/diskfull.js    # 80 lines of each server log on failure
```

Run it after any change to the pager's growth or to what a write reserves.
On a copy-on-write file system (btrfs, bcachefs, ZFS) the data file is not
preallocated at all (`pager.copy_on_write_fs` says why), so the guarantee this
gate checks holds on the tmpfs it builds, ext4 and xfs, and not there.

`bulkcrash.js` guards the two-phase insert (`db.Engine.InsertBatch`) and the
reclaim of a dropped collection's pages (`Pager.punch_free`): four writers load
megabyte batches into indexed collections while checkpoints publish between a
batch's phases, the server is killed every cycle, and every acknowledged
document must come back intact and indexed; then a 300 MB drop must shrink the
files at once and its neighbour survive two more crashes. Point it at a
ReleaseSafe build as well, where the published image is hardware read-only.

```sh
node tests/e2e/bulkcrash.js                                    # ~2 min, needs no running server
MFDB_BIN=$PWD/safe/bin/multiforadb node tests/e2e/bulkcrash.js # after zig build -Doptimize=safe -p safe
```

`cluster.js` is P4's gate: a three-member MultiforaDB replica set (with
`cluster-lib.js` starting, killing, pausing and initiating members on loopback),
driven through the driver and through raw OP_MSG where the driver would rewrite
a session's `lsid` or `txnNumber`. Each section stands up its own set with
`--enable-test-commands`, so `stopReplProducer` can hold a secondary's journal
still -- a stopped process still buffers TCP, so SIGSTOP alone does not lose a
write the way a partition does -- and `mfPreparedApplyNoSpace` can make a member's
apply meet a full disk, which it must outlast without rebuilding:

```sh
node tests/e2e/cluster.js            # every section, needs no running server
node tests/e2e/cluster.js rollback   # sections whose name contains "rollback"
KEEP_CLUSTER=1 node tests/e2e/cluster.js   # keep the members' directories
```

The ordinary suites run against a one-member set as well: start a server with
`--repl-set NAME --key-file FILE`, send `replSetInitiate: 1`, and run them as
against a standalone.

`cluster-snapshot.js` exercises snapshot-based journals on real members. It runs
three compaction cycles on every member while writes continue, then checks full
restart, failover, losing-branch rollback, indexes, retry/transaction replies and
authorization. It also kills an owned member at three publication boundaries.
The real serialized snapshot worker is requested with `mfSnapshotNow` behind
`--enable-test-commands`; automatic retention has its own gate below.
Lagging-member image transfer has its own gate below. Neither gate simulates power loss.

```sh
zig build
node tests/e2e/cluster-snapshot.js   # self-contained; default ports 29300..29302 and 29320
```

`SNAPSHOT_PORT` selects another starting port, and `KEEP_CLUSTER=1` retains the
owned fixture directories. Run this gate with cluster.js for snapshot/member
changes; the focused member cases are also included in `zig build test`.

`generation-crash.js` gates received-image installation at seven crash boundaries for
both new and existing receivers, through the storage API and live-member adoption.
It checks partial input, image/directory durability, the pointer switch and a
successful control, then reopens each owned member twice. Data, collection UUIDs,
retry/transaction replies and the receiver's voter remain coherent; unselected
directories are never adopted. It is a native process-recovery gate, not network
initial sync or simulated power loss. Focused unit tests additionally inject
fsync failures and check the reader barrier and subsequent background application.

```sh
zig build repl-generation-probe
node tests/e2e/generation-crash.js   # 32 cases; no listening server required
```

`KEEP_GENERATION_CRASH=1` retains its owned directories under `.zig-cache/tmp`.
The storage/member crash gate is complemented by the network gate below.

`cluster-snapshot-transfer.js` exercises authenticated snapshot-plus-tail initial
sync on three live members. It checks wiped and behind-window receivers while
majority writes continue, interrupted chunks, SIGKILL after durable selection,
restart, leader changes before adoption, bounded source-tail pinning, responsive
control polling during Engine rebuild, retry/transaction replies, indexes and
auth-required grant restoration. Ordinary clients and SCRAM root cannot invoke
the internal image RPCs. A received/elected member can serve another image.

```sh
zig build
node tests/e2e/cluster-snapshot-transfer.js   # default ports 29600..29602
```

`TRANSFER_PORT` selects another starting port; `KEEP_CLUSTER=1` retains fixtures.
The fixture uses a 128 MiB journal cap. These are small process/network recovery
checks, not tens-of-GB or power-loss measurements.

`cluster-snapshot-retention.js` drives automatic compaction without test commands
while a member is offline, with acknowledged update payload exceeding twice a
128 MiB journal cap. It then exercises source lease expiry/retirement priority,
lagging catch-up, restart/election, data/index retention, CLI/config precedence,
zero-threshold disable and a tighter image limit preserving existing authority.
The artificial sender pause is enabled only for the transfer-expiry phase; no
phase invokes `mfSnapshotNow`. It reports sampled journal/apparent/allocated byte
peaks, including materialization and temporary files, separately from live payload.

```sh
zig build
node tests/e2e/cluster-snapshot-retention.js   # default ports 29700..29702
```

`RETENTION_PORT` selects another starting port; `KEEP_CLUSTER=1` retains fixtures.
The policy/priority unit gates are included in `zig build test`. This is a small
correctness/space gate; tens-of-GB and foreground performance measurements remain owed.

`cluster-checkpoint.js` checks native WAL maintenance separately from journal
retirement. With TTL disabled, three members receive 160 MiB of incompressible
resolved updates; all native WALs must settle below 40 MiB, and every journal must
retire a prefix. SIGKILL/restart preserves each Engine generation, data, indexes,
retry and committed-transaction replies; another restart enables authentication
and checks the retained user/grant. Failures include maintenance log context.

```sh
zig build
node tests/e2e/cluster-checkpoint.js   # default ports 29800..29802
```

`CHECKPOINT_PORT` selects another starting port; `--binary PATH` selects an exact
server for the same workload. `CHECKPOINT_ROUNDS` defaults to 80; lowering it below
the required 160 MiB intentionally fails the workload-size assertion. Measurements
separate native WAL/data, replication journal/images, temporary files and allocated
space. Their sampled peaks and small-fixture timings do not replace the large
space/performance gate. The commit-reply budget, failed-I/O rearming and
post-retirement checkpoint-request tests are also included in `zig build test`.

Rebuild with `zig build` after any change under `src/` before restarting the
server: `zig build test` compiles the test binary only and leaves
`zig-out/bin/multiforadb` stale, so the suites keep running against the old
rules and report failures that the source no longer explains.

`e2e2.js concurrent` is safe to repeat against a running server (it drops its
collection first); `crash-a`/`crash-b` are two halves of one scenario.

## Multi-GB collections: `big.js`

### Snapshot replication scale and storage accounting (Linux)

`cluster-snapshot-scale.js` is an opt-in measurement harness for the snapshot
follow-up. Its default is **20 GiB of live BSON on three members**, an index,
two 50% delete/reinsert churn rounds, repeated snapshot publication, SIGKILL
restart, losing-branch rollback, wiped-member resync and authenticated restart.
It checks all-member counts, ID bounds/sums, revision/bucket sums, sampled payloads,
indexes, exact retry/transaction replies and retained credentials/grants. Majority
counter writes run during snapshot creation, rollback and resync; reports include
their completion/error counts and successful-command latency samples.
Ten-second counter-write baselines precede each snapshot round. Reports include
process identity, harness/binary hashes, per-phase Engine slab/free-list counters
and the maximum synchronous observer time; report file writes are asynchronous.

```sh
zig build
node tests/e2e/snapshot-metrics-test.js
node tests/e2e/snapshot-scale-test.js
node tests/e2e/cluster-snapshot-scale.js --size 20g --journal 48g \
  --report .zig-cache/snapshot-scale/20g.json
```

The fixture lives on the project disk under `.zig-cache/snapshot-scale`, rather
than the often-small `/tmp` tmpfs. The free-space guard defaults to 24 GiB and
stops this harness's children immediately if crossed. `--keep` retains owned
fixtures; otherwise they are removed on exit. Reports survive fixture cleanup.
`--help` lists batch/document sizes, members, port, timeouts, reserve, report and
binary options. A one-member run explicitly omits rollback/resync and cannot
close those multi-member gates. Default ports are 29900..29902.
`--automatic` keeps the default retention policy on, so automatic jobs run on
every member concurrently with each other and with the forced rounds (the
default/concurrent peak measurement). Member logs are copied beside the report
(`<report>.logs/`) on success as well as failure: their `held the write gate`
and `journal fsync took` lines attribute foreground pauses
(`results/snapshot-pauses-ab-20261106.txt`).

Inspect an existing job without starting another one:

```sh
python3 tools/snapshot-scale-status.py .zig-cache/snapshot-scale/20g.json
```

The read-only inspector verifies the harness PID/start time and member parent
identities in the native PID namespace. `--full-phase` prints the full current
phase entry; `--threads` adds a bounded inventory of owned thread wait channels.
A running report or observation timeout is not a completed gate or
evidence that the process died. Preserve the original job and its binary while
it may restart members. Concurrent compilers/other workloads must be disclosed
when interpreting foreground and snapshot timings.

Long-lived version-one session history is part of the normal unit suite
(`src/repl_snapshot_history_probe.zig`, imported by `lib.zig`): 4,097 identities
over simulated idle intervals recover at capacity 4,096. It was a RED diagnostic
until 2026-11-05; v1 history now reaps its oldest recorded-idle row at capacity,
as the v1 member's own sweep and restart did. Long runs must also account for the
advertised idle timeout when judging fixed retry/transaction seed expectations.

`cluster-retry-flush.js` is the gate for a retryable command journaled in several
entries: the leader is killed between two of them (`mfReplPauseFlush`) and the
driver's retry on the successor must answer the journaled statements rather than
run them again. Before 2026-11-05 it answered E11000 and stopped the batch.

The new durable-epoch producer has a separate positive lifetime gate:

```sh
zig test src/repl_session_lifetime_probe.zig -O ReleaseSafe --test-filter 'session lifetime:'
```

It uses production admission/capture with 4,097 identities and virtual idle
intervals at the unchanged 4,096 capacity, then checks private journal recovery
and checkpoint reopening. It deliberately reaches the capacity before calling
the periodic reaper. Leadership is forced locally; this is not a quorum test.
It is now included in the snapshot CI step. Passing it does not repair legacy
journals that never recorded retirement, or close the 217 migration boundary.

Native catalog compatibility can also be measured with an explicitly retained
v3-producing server and the new v4 server:

```sh
node tests/e2e/session-catalog-upgrade.js --old-bin /path/to/v3 --new-bin /path/to/v4
```

The gate checks the actual checkpoint versions, exact retry/index/auth state,
and unchanged Engine identity; journal reconstruction cannot masquerade as a
compatible native open. `--break-checkpoint` is its owned-fixture negative control.

`snapshot-metrics.js` samples native WAL/data, active journal/image, builder
journal/WAL/data, validation, staged images, metadata and other temporary files.
It separates apparent bytes from allocated blocks, deduplicates hardlinks and
adds deleted inodes still held open through `/proc/<pid>/fd`. Permission failures
are errors, not zero measurements; disappearing files/processes during owned
transitions are expected. RSS/anonymous/file residency come from `/proc`.
The accounting unit is mutation-checked for deleted inodes, hardlinks and sparse
allocation. Named bytes plus unlinked bytes include native materialization and
MVCC storage; this is not a separate per-version byte measurement.
`snapshot-scale-test.js mutations` also mutation-checks the reserve guard,
whole-dataset revision verifier and requested live-data floor on small fixtures.
Its reserve fault occurs after children start and checks that they are reaped;
its state fault leaves old revisions after churn and requires snapshot/restart
verification to reject them. Timeouts and compile/spawn failures do not count.

`snapshot-scale-test.js abort` checks reserve cancellation on three real members,
including a foreground socket reply that is deliberately withheld. The harness
cancels driver operations and sleeps, reaps only its children, saves complete
member logs with byte counts and SHA-256 beside the report (`.json.logs/`), then
removes its fixture unless `--keep` is set. Failed driver disposal is bounded and
recorded before exit. SIGTERM/SIGINT use the same abort path. The injected state
verifier uses one member because its assertion concerns dataset revision sums;
the full scale harness still defaults to three. The abort gate is included in CI.

The harness currently forces **serial** snapshot jobs with automatic scheduling
disabled so each creation duration can be attributed. Sampling runs once per
second, so peaks are observed samples, not absolute upper bounds. These runs do
not prove automatic/concurrent-job production peaks or select a pinned-COW versus
portable-image representation. Small pilots do not close the tens-of-GB gate;
PLAN §3 and the snapshot design review retain the full completion requirements.

`cluster-heartbeat.js` holds the real follower and primary journal locks across
multiple election intervals. It checks independent peer contact, waits for
durable replication before majority acknowledgement, and pauses durable commit
nomination while a real partition must still cause stepdown. The internal
heartbeat command requires the cluster key. It uses its own three members and
`--enable-test-commands` for the pauses, and is included in CI.

`cluster-load-liveness.js` reduces the scale run's load-induced elections to
three members, a bucket index and ~4 MiB majority-write batches on the project
filesystem. Snapshots and TTL are disabled; election/heartbeat settings stay at
the shared harness's 1,000/200 ms. It saves batch timings, `/proc` wait samples,
binary/harness hashes and complete member logs beside `LIVENESS_REPORT`, then
cleans up its own members. This is an investigation harness, with no invariant
mutation proof or CI registration claimed. The original 1 GiB attempt reproduces
elections/rollback before snapshots; the independent-contact candidate passes
the same workload (see PLAN §3).

```sh
LIVENESS_MIB=1024 LIVENESS_REPORT="$PWD/.zig-cache/snapshot-scale/load-1g.json" \
  node tests/e2e/cluster-load-liveness.js
```

`big.js` is a load harness, not a pass/fail suite: it spawns a server, bulk
loads up to ~5 GB, and reports insert throughput, the compaction behavior,
server RSS, per-operation latencies, reopen (replay) time, and kill -9
durability.

```sh
node tests/e2e/big.js --quick                      # 268 MB smoke run
node tests/e2e/big.js --size 5g --doc-size 128k --oid --batch 200 \
                       --compact-threshold 2g      # ~5 GB, 40k docs
```

Options: `--size`/`--doc-size`/`--batch` (k/m/g suffixes), `--oid`
(ObjectId `_id`s — see below), `--index <field>` (secondary index before
loading), `--compact-threshold <bytes>` (passed to the server),
`--port`, `--keep` (keep the db file).

Measured behavior (all documented in the top-level README):

- **Build in ReleaseFast** — `zig build` defaults to it; a Debug server is
  10-200x slower on every path.
- **Insert throughput collapses under the default 16 MiB compaction
  threshold**: every ~16 MB of writes rewrites the whole log with one fsync
  per record (O(n²) total). With `--compact-threshold 2g` the rate stays
  flat (hundreds of MB/s at 128 KB docs in ReleaseFast). Raise the
  threshold for bulk loads.
- **`findOne({_id})` is O(1) only for ObjectId `_id`s.** Integer `_id`s are
  serialization-ambiguous (int32/int64/double compare equal but hash
  differently), so the docs-map fast path is skipped and every lookup is a
  full scan. Use the driver's default ObjectId ids on big collections.
- **The engine holds everything in RAM**: ~1-1.2x the data size at 128 KB
  docs (more at 16 KB docs, where per-document arena overhead dominates).
  A 5 GB collection needs roughly 6-7 GB of RAM.
- Reopen of a 5 GB log replays in ~10 s (ReleaseFast); every committed
  write survives kill -9.

## Comparing against real MongoDB: `compare.js` + `compare-run.sh`

```sh
bash tests/e2e/compare-run.sh [size] [doc-size]   # e.g. 1g 16k
```

Starts mongod (`brew install mongodb-community`, or any `mongod` on `PATH`) on :27018 and MultiforaDB
on :27019, runs the same driver workload against each (durable writes:
MultiforaDB fsyncs per command, mongod runs with `j: true`), measures kill -9
reopen for both, and prints a side-by-side table. `compare.js` alone runs
one side (see its `--help`-style header comment).
Scratch data goes to `${TMPDIR:-/tmp}`; where `/tmp` is tmpfs (most Linux
desktops) `fsync` and `j: true` cost nothing, so set `TMPDIR` to a real disk.

### Iteration-to-iteration comparison: `bench-run.sh` + `concurrent.js`

```sh
bash tests/e2e/bench-run.sh [size] [doc-size] ["clients..."]   # e.g. 1g 16k "1 4 8 16 32"
```

Runs the main suite (`compare-run.sh`) plus a concurrent durable-write
comparison (`concurrent.js`, N clients each doing sequential `insertOne`
with `{w:1, j:true}` — the group-commit path under real contention), then
writes a machine-readable, versioned report to
`tests/e2e/results/bench-<timestamp>.txt` and prints a diff of the
MultiforaDB numbers against the previous run (`results/bench-latest.txt`).
The report has `[main]` / `[concurrency]` / `[meta]` sections with
`name<TAB>value` rows; `bench-run.sh 1g 16k` reproduces the phase8 gate
(see `results/phase8.txt`).
