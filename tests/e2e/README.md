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
succeed once space is freed. The volume comes from `unshare -Urm`, so it needs no
root; where unprivileged user namespaces are off it prints `DISKFULL_SKIP` and exits
0. Linux only, because the fix (`fallocate` in `Pager.back_with_blocks`) is.

```sh
node tests/e2e/diskfull.js          # 16 checks, ~6 s, needs no running server
DISKFULL_PORT=27260 node tests/e2e/diskfull.js   # if 27250 is taken
DISKFULL_VERBOSE=1 node tests/e2e/diskfull.js    # 80 lines of each server log on failure
```

Run it after any change to the pager's growth or to what a write reserves.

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

Rebuild with `zig build` after any change under `src/` before restarting the
server: `zig build test` compiles the test binary only and leaves
`zig-out/bin/multiforadb` stale, so the suites keep running against the old
rules and report failures that the source no longer explains.

`e2e2.js concurrent` is safe to repeat against a running server (it drops its
collection first); `crash-a`/`crash-b` are two halves of one scenario.

## Multi-GB collections: `big.js`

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

Starts mongod (`brew install mongodb-community`) on :27018 and MultiforaDB
on :27019, runs the same driver workload against each (durable writes:
MultiforaDB fsyncs per command, mongod runs with `j: true`), measures kill -9
reopen for both, and prints a side-by-side table. `compare.js` alone runs
one side (see its `--help`-style header comment).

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
