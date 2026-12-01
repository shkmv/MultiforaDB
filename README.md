# MultiforaDB

[![CI](https://github.com/shkmv/MultiforaDB/actions/workflows/ci.yml/badge.svg)](https://github.com/shkmv/MultiforaDB/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A MongoDB-compatible document database server written in Zig 0.17. It speaks
the MongoDB wire protocol, so real clients — `mongosh`, the Node.js driver,
PyMongo — connect over TCP and just work, and it runs as a standalone server or
as a replica set: Raft elections, majority writes, multi-document transactions
and change streams. The same engine also links into a process as a C library.

The server and the library are two thin front-ends
over one dispatcher, and a gate compares their replies byte for byte, so an
embedded answer is the answer a driver would have got.

Documentation: [design reviews and testing index](docs/README.md),
[compatibility test guide](tests/spec/README.md), [e2e guide](tests/e2e/README.md).

## Forward plan

The direction — a full-fledged, tens-of-GB, maximally MongoDB-compatible
database, which began as an embedded MVP — its decision record, milestones
and gates live in [PLAN.md](PLAN.md).

**Every milestone has landed**, M0 through M9 and the C API row after them, and
phase two has begun: **P0 is answered** — the replica-set advertisement stands,
and what it implies for a set of one is now delivered rather than qualified (PLAN
amendment A9) — and **P3, the aggregation tail, is most of the way**: 117 of
mongod's 154 expression operators and 24 of its 39 stages, up from 19 and 19.
**P1 (TLS) is deferred with its deployment model documented instead** — see
"How to deploy it" below — P2 (authorization) is implemented and measured,
and **P4 (replication) is done for MultiforaDB members**: `--key-file` makes a
server a real replica set member — Raft elections over a retained journal,
authenticated peers, rollback, resync, majority write concern and reads, and the
driver-facing topology — measured against a three-member mongod on the upstream
retryable-writes and transactions suites with identical failing cases (see
"Replica sets" below). The milestones
themselves: the
mmap + WAL foundation (gate results in
[`tests/e2e/results/m0-gates.txt`](tests/e2e/results/m0-gates.txt)), server-side
cursors, the aggregation surface and engine, the update operators and index
types, an honest standalone that judges read and write concerns instead of
accepting and ignoring them, the replica-set advertisement with retryable writes,
the cluster clock and multi-document transactions over MVCC, change streams,
the admin commands, SCRAM authentication, collation refused rather than
discarded, OP_COMPRESSED with zlib, and the engine as a C library.

What a transaction here costs a client is under "Not (yet) implemented" below,
because one that differs from MongoDB's is worth a paragraph rather than a
checkmark. PLAN §6 is the standing list of every divergence that is left, and
which of them are decisions rather than gaps.

**Stable v0.1.0 remains in progress.** v0.1.0-beta.1 was published on the
project's earlier private forge; no release has been published on GitHub yet. Connection and handshake
limits, query deadlines, clean shutdown, logging, configuration and measured
backup procedures are implemented. Authorization enforces five built-in roles
with database-scoped grants. Transport encryption is provided by a gateway
in the supported deployment model. PLAN §3 records the remaining release gates;
until they close, use the default loopback bind on a machine you trust.
`SECURITY.md` has the current limits in one place.

The compatibility work is measured rather than asserted. Beside the pinned
`mongodb/specifications` corpus there are locally authored corpora, with
expectations recorded from real mongod instances. Most use 8.3.7; authorization
uses 8.3.9. [The compatibility test guide](tests/spec/README.md) maps each corpus
to its runner, reference topology and recorded results.

## How to deploy it

**There is no TLS in this server, so the supported deployment puts a
TLS-terminating gateway in front of it and keeps this process on loopback or a
private network.** That is the same shape TigerBeetle documents, for the same
reason: the database is a trusted component and the edge is somebody else's job.

```
client --TLS--> nginx / haproxy / stunnel --plain--> multiforadb (127.0.0.1)
```

The default bind is `127.0.0.1`, and a non-loopback bind prints a warning saying
what crosses in clear. Said precisely, because the imprecise version gets the
risk wrong in both directions: SCRAM authentication does **not** send the
password — it sends a nonce-bound proof, so an eavesdropper gets an offline
dictionary attack rather than a credential. What does cross in clear is every
document, every query, and the `pwd` field of `createUser`.

Two things to know before binding to a network address:

- **Name the first user at startup.** With `--auth` and no users yet, start
  with `--bootstrap-user NAME` and the password in
  `MULTIFORADB_BOOTSTRAP_PASSWORD` (never on the command line): the server
  creates that user, root on `admin`, before it listens. Without it the server
  *refuses to start*. There is no unauthenticated `createUser` on a standalone
  server — mongod's localhost exception reads the peer address, and behind a
  gateway on the same host every client is loopback.
- **A replica set bootstraps the same way.** Start its members with `--auth`
  and `--bootstrap-user NAME` (same password variable). A member cannot create
  the user at startup — it has no data before `replSetInitiate`, and users are
  replicated writes — so that credential *logs in* as root on `admin` for as long
  as the set has no users: connect with it, run `replSetInitiate`, create the
  first real user (it must hold `root`), and the bootstrap login stops working.
  There is no unauthenticated `replSetInitiate` either.
- **Use `directConnection=true` through a gateway to this single node.** Its
  discovery reply names the backend listener. A gateway with another hostname
  or port does not rewrite that BSON; direct connection keeps the driver on the
  TLS endpoint. This was exercised with HAProxy, explicit certificate trust,
  SCRAM and CRUD, including rejection without certificate trust.

Resource limits worth setting for a real deployment: `--max-connections`
(default 1024, one thread each), `--handshake-timeout-ms` (default 30000, closes
peers that connect and say nothing), and `--max-open-cursors`. Clients should
send `maxTimeMS`; it is honoured, and `currentOp`/`killOp` are there for what
gets past it.

`SECURITY.md` has the full list of what is and is not covered.

## How to back it up

**There is no `backup` command yet, and copying the files of a running server
is not a backup.** Two procedures work today.

**With the server stopped**, copy both files together:

```sh
cp mydb.log mydb.log.data /backups/
```

Both, always: the `.data` file is the checkpoint and the `.log` is the
write-ahead log in front of it, and either one alone is not a database.
Verified end to end — 30,000 documents and their indexes restored by copying the
pair to a new directory and pointing `--db` at it.

For a real member (`--key-file`), stop the process and also copy the entire
`mydb.log.repl` directory with that pair. It holds voter authority, retained
history and snapshot generations; the Engine files alone are not a member backup.
Keep a restored member's identity and configured address together. Use initial
sync to populate another member.

**With the server running**, use `mongodump`, which goes over the wire and sees
a consistent answer per collection:

```sh
mongodump --uri "mongodb://127.0.0.1:27017" --out /backups/today
```

### Why a file copy of a *running* server is not a backup

Because it appears to work, which is the whole problem. A checkpoint may land
between the moment the log is copied and the moment the data file is, and the
result is a data file describing a state the log copy does not cover.

Measured, not asserted. A server under continuous insert, its log copied and
then its data file copied six seconds later:

```
docs = 279694 | max _id = 377999 | holes = 98306
```

That database **opened without an error** and answered queries. It was missing
98,306 documents from the middle of its id range. A backup that restores
cleanly and is silently incomplete is worse than one that fails loudly, so:
stop the server, or use `mongodump`.

## On-disk format compatibility

**No compatibility is promised across versions before 1.0, and there is no
in-place upgrade.** The data file carries a format version and the check is
strict equality: a file written by a different version is refused, with the
same error a damaged file gets — the startup message distinguishes them and
names the remedy, which is to go back to the older binary and `mongodump`.

The current format is **2**: since it, every document carries a checksum
(SECURITY.md). A 0.1.0-beta.1 data file is format 1 and is refused.

Two more properties worth knowing before moving files between machines:

- **The data file is little-endian only** and holds raw host memory for B+tree
  pages, by design (on-disk format == in-memory format, no serialization on
  page-in). It is not portable across architectures of different endianness.
- **The log is portable** — it is framed field by field. So a `mongodump` is
  the portable artifact, and the file pair is not.

## Running it as a service

`deploy/` has a systemd unit, a launchd plist and a Dockerfile. The service units
bind `127.0.0.1`. The container listens on its container network; publish its
port on the host's loopback interface as shown below.

```sh
sudo cp deploy/multiforadb.service /etc/systemd/system/   # Linux
sudo cp deploy/io.github.shkmv.multiforadb.plist /Library/LaunchDaemons/   # macOS
docker build -f deploy/Dockerfile -t multiforadb .
docker run --rm -p 127.0.0.1:27017:27017 -v multifora-data:/data multiforadb
```

Settings can go in a config file instead of the unit's `ExecStart`:

```sh
multiforadb --config /etc/multiforadb.conf
```

The file holds the same flags, one per line, `#` starts a comment, and anything
on the command line overrides it. It is parsed by the argument parser rather
than a second one, so there is no separate spelling for an option to drift from.

`systemctl stop` is a clean stop: the server catches SIGTERM and SIGINT, waits
up to `--drain-ms` (default 10s) for open connections, checkpoints, and exits.
The checkpoint is the point — without it, every restart replays the log from
wherever the write path last happened to checkpoint. Keep the supervisor's stop
timeout comfortably above `--drain-ms`, or it will `SIGKILL` the process
mid-drain and neither the drain nor the checkpoint happens.

The Docker image has been built and exercised on Linux x86_64: 25 checks cover
a fresh named volume, its non-root writer, SIGTERM drain, SIGKILL recovery, data
and unique-index and SCRAM credential retention. Run that gate after building the image:
`DOCKER_IMAGE=multiforadb node tests/e2e/docker.js`.
Host bind mounts must be writable by UID/GID `65534:65534`; a fresh named volume
inherits that ownership from the image. The systemd unit has passed
`systemd-analyze verify` with a staged executable; its installed service lifecycle
remains unverified. The launchd plist passes `plutil -lint`.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/shkmv/MultiforaDB/main/install.sh | sh
```

**No binary release is on GitHub yet**, so for now the installer can only build
from source: add `| sh -s -- --build-from-source`, or follow "Build from a
checkout" below. Once a release exists, the line above installs one binary,
verified against the release's `SHA256SUMS`, into
`~/.multiforadb/bin`. Nothing needs `sudo`, nothing is written outside that
prefix, and re-running the same line is how you upgrade.

Built for **linux-x86_64**, **linux-aarch64** (static, musl — no glibc
dependency), **macos-arm64** and **macos-x86_64**.

**Windows has no build**, and the reason is not packaging: the storage layer
memory-maps its data file (`src/pager.zig` selects the `.mmap` backing for every
non-wasm target, calling `std.posix.mmap`/`munmap`/`msync`), so it does not
compile for Windows at all. The one alternative backing keeps the whole database
in a single heap allocation and is documented in that file as "not a deployment"
with no durability guarantee, so shipping it would advertise a database capped by
RAM that survives nothing. Use WSL2; a Win32 `MapViewOfFile` backing is deferred
work in PLAN §6.

A piped script receives no arguments, so options go after `sh -s --`:

```sh
curl -fsSL .../install.sh | sh -s -- --version 0.1.0   # pin a version
curl -fsSL .../install.sh | sh -s -- --no-modify-path  # leave shell rc alone
curl -fsSL .../install.sh | sh -s -- --build-from-source

sh install.sh --list        # installed versions, and which is active
sh install.sh --rollback    # back to the version this one replaced
sh install.sh --uninstall
```

Versions are kept side by side under `~/.multiforadb/versions/`, and the active
one is a symlink swapped by `rename(2)`, so an upgrade is atomic and
`--rollback` is a link move rather than a re-download.

Without a release to download — or with `--build-from-source` — the installer
fetches a pinned **Zig 0.17.0** (checksum-verified against
`ziglang.org/download/index.json`), fetches the source archive, and builds
`fast`. It pins the toolchain rather than trusting a system `zig`; the checkout
uses the same version through `mise.toml`.
When building an older tag, the installer uses that archive's declared Zig
version and optimization spelling instead.

`install.sh` verifies a download against `SHA256SUMS` published with the
release. That detects corruption and a truncated transfer; it is **not** a
signature, because the checksums are served by the same host as the tarballs.
Release manifests can be signed with SSH, minisign or GPG. Configure an
independently obtained public key to require signature verification; see
[SECURITY.md](SECURITY.md). For SSH, set `MULTIFORADB_SSH_PUBKEY` to one OpenSSH
public-key file. A configured SSH key never falls back to checksums alone.

## Build from a checkout

For contributors, and the path the rest of this README assumes:

```sh
mise install             # install the pinned Zig 0.17.0
mise exec -- zig version # check the selected toolchain
zig build                # build the server
zig build test           # run the unit test suite
zig build test -Doptimize=safe # run again with runtime safety checks

zig-out/bin/multiforadb --port 27017 --db data.log --compact-threshold 256m

# in another terminal:
mongosh --port 27017
> db.users.insertOne({name: "alice", age: 30})
> db.users.find({age: {$gt: 25}}).toArray()
> db.users.updateOne({name: "alice"}, {$set: {vip: true}})
> db.users.deleteOne({name: "bob"})
> db.sessions.createIndex({expireAt: 1}, {expireAfterSeconds: 3600})
```

The `zig` commands assume mise is activated in your shell. Otherwise prefix
them with `mise exec --`. Zig 0.17 spells the optimization modes `fast`,
`safe`, `small`, and `debug`; this project's default is `fast`.

### Embedded, without a socket

The same engine is a C library. No server, no port, no driver: a handle, a BSON
command document in, a BSON reply document out — the same documents a driver
would have put on the wire, answered by the same dispatcher.

```sh
zig build capi     # zig-out/lib/libmultiforadb.a + zig-out/include/multiforadb.h
```

```c
#include <multiforadb.h>

int32_t h = mfdb_open("data.log", NULL);
int64_t n = mfdb_command(h, doc, doc_len);   /* {insert: "users", ...} */
if (n < 0) fprintf(stderr, "%s\n", mfdb_error());
const uint8_t *reply = mfdb_reply(h);        /* borrowed until the next call */
mfdb_close(h);
```

Three things the header states and are worth knowing before the first call: a
handle is single-threaded (concurrency means more handles, not more threads on
one), a MongoDB error comes back as an ordinary reply with `ok: 0` rather than
through `mfdb_error`, and **TTL expiry and idle-cursor reaping are the host's to
drive** — the server runs them on timers of its own, a library has none, so
`mfdb_sweep_ttl` and `mfdb_sweep_cursors` are calls rather than threads started
behind your back.

## Features

- **Wire protocol**: OP_MSG (2013) plus legacy OP_QUERY/OP_REPLY (2004/2001)
  for the driver handshake, and OP_COMPRESSED (2012) with zlib, negotiated in
  `hello` and unwrapped before the dispatch sees a message; hello/isMaster with `maxWireVersion: 9`, so
  modern drivers (Node, Python, mongosh) connect without workarounds.
- **Embedding**: a C library (`zig build capi`) with ten functions — open a
  handle, send a BSON command document, read a BSON reply document, close.
  No cursor type and no typed CRUD: a cursor is a `getMore`, exactly as it is
  over the wire, so there is one command surface rather than two that drift.
  A handle is single-threaded, the reply is borrowed until the next call on
  it, and the TTL and idle-cursor sweeps the server runs on its own timers
  become calls the host makes — a library does not start threads behind your
  back. `tests/capi/diff.c` sends 24 commands through the library and through
  a real server over TCP and compares the reply bytes.
- **BSON**: full parse/serialize round-trip for all common types
  (including binary, regex, timestamps, ObjectId), canonical MongoDB
  comparison order for sorting and range queries.
- **CRUD**: `insert`, `find` (filter, sort, skip/limit, projection),
  `update` (multi/upsert), `delete`, `findAndModify`, `count`,
  `aggregate` (below), plus `create`/`drop`/`listCollections`/
  `listDatabases`/`dropDatabase`.
- **Aggregation**: **24 of mongod's 39 stages** and **117 of its 154 expression
  operators**, every family measured against a real mongod 8.3.7 rather than
  written from documentation — `tests/spec/aggregate/` holds 840 recorded cases,
  a third of them refusals.

  Stages: `$match`, `$sort`, `$skip`, `$limit`, `$project`, `$addFields`/`$set`,
  `$unset`, `$replaceRoot`/`$replaceWith`, `$unwind`, `$group`, `$count`,
  `$lookup` (equality form), `$facet`, `$out`, `$merge`, `$collStats`,
  `$changeStream`, `$sortByCount`, `$bucket`, `$bucketAuto`, `$sample`,
  `$unionWith`. `$sortByCount` and `$bucket` are *desugared* into the `$group`
  and `$sort` they are, which is what mongod does — its own `$bucket` refusal
  names `$switch`.

  Accumulators: `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`,
  `$addToSet`, `$count`.

  Expression operators: the comparison and logical families, `$cond`, `$ifNull`,
  `$switch`, `$literal`; **strings** (`$toUpper`, `$concat`, `$substrCP`,
  `$split`, `$trim`, `$replaceAll`, `$indexOfBytes`, …); **arrays** (`$size`,
  `$slice`, `$in`, `$arrayElemAt`, the five `$set*`, and `$filter`/`$map`/
  `$reduce`, which bind `$$this` and `$$value`); **arithmetic and trigonometry**
  (`$abs`, `$round`, `$pow`, `$log`, the fifteen trigonometric functions, …);
  **type conversion** (`$type`, `$convert` and the eight `$to*` shorthands); and
  **dates** (the thirteen extractors, `$dateToString`, `$dateFromString`,
  `$dateToParts`, `$dateFromParts`, `$dateAdd`, `$dateSubtract`, `$dateDiff`,
  `$dateTrunc`).
- **Admin/ops**: `dbStats`, `collStats` and the `$collStats` aggregation
  stage — which is what `db.c.stats()` sends in `mongosh` 2.x, so the shell's
  stats calls work rather than the command alone; `listDatabases` with
  `nameOnly`, `filter` and `authorizedDatabases` honoured; `serverStatus`,
  `hostInfo`, `buildInfo`, `ping`. The sizes are the engine's own — live
  document bytes, slab taken and not given back, and a page count per index —
  and `tests/spec/admin/README.md` says which of them can be compared with
  mongod's and which cannot.
- **Change streams**: `collection.watch()`, `db.watch()` and `client.watch()`,
  with `insert`/`update`/`replace`/`delete`/`drop`/`invalidate` events,
  `updateDescription` on an update, `resumeAfter`/`startAfter`, and a
  `$match`/`$project` after `$changeStream` that filters and shapes events. The
  feed is **in memory and bounded**, so a resume token older than the window --
  or from before a restart -- answers `ChangeStreamHistoryLost` (286), which is
  mongod's own answer for a token outside its oplog. `fullDocument:
  "updateLookup"` works and answers what mongod answers: the document as it is
  *now*, not as it was at the event -- which is what that option promises, and
  the exact version at a change is what 6.0's pre- and post-images are for.
- **Query operators**: `$eq` `$ne` `$gt` `$gte` `$lt` `$lte` `$in` `$nin`
  `$exists` `$regex` (hand-rolled engine: anchors, `.`, `* + ?`, character
  classes, groups, alternation, `i`/`s` options) `$not` `$and` `$or` `$nor`
  `$size` `$all` `$elemMatch`, with dot paths and array multikey semantics.
- **Secondary indexes**: `createIndex`/`listIndexes`/`dropIndex` via the
  three driver commands, single-field and compound, with `unique`,
  `sparse` and `expireAfterSeconds` (TTL) options, persisted in the log
  and rebuilt on open (compaction re-emits them). A background sweeper
  expires TTL-indexed documents through the ordinary logged write path.
  The query planner turns equality / `$in` / range
  predicates into index lookups across `find`, `count`, `update`,
  `delete`, `findAndModify`, and a leading `$match` in `aggregate`; every
  candidate is re-checked against the full filter, so an index that
  over-approximates is merely slow, never wrong.
- **Update operators**: `$set` `$unset` `$inc` `$push` (`$each`) `$pull`
  `$rename`, with dot-path creation (including array indices).
- **Storage**: append-only record log, LZ4-compressed in 256 KiB blocks
  (XxHash3-checked, `fsync` per write, torn-tail tolerant: a crash
  mid-append truncates cleanly, interior corruption is rejected) with
  in-memory indexes rebuilt on open and automatic compaction (rewrite +
  atomic rename when the log grows past `--compact-threshold`, default
  16 MB). Killed mid-write (`kill -9`), the database recovers all
  committed writes; the log and compaction both work with relative or
  absolute `--db` paths. Records up to the announced 16 MB
  `maxBsonObjectSize` replay correctly.
- **Concurrency**: a writer-preferring read/write lock splits command
  execution — reads (`find`, `count`, `aggregate`, `list*`) run concurrently
  across connections, writes (CRUD, DDL) are exclusive and totally ordered,
  and handshake/no-op commands run lock-free. The log append + `fsync` still
  happen under the write lock, so the crash guarantees are unchanged. Fine
  for light workloads.

## Layout

Three front-ends over one dispatcher, which is the shape the whole project is
built around: `commands.execute` has always been bytes in, bytes out, and none
of the three knows what the others are.

```
src/
  bson.zig     BSON parse/serialize, ObjectId, canonical comparison order
  wire.zig     OP_MSG/OP_QUERY/OP_COMPRESSED framing, message + reply builders
  commands.zig command dispatch (hello, CRUD, aggregate, admin, indexes)
  query.zig    filter matcher, regex engine, sort, projection
  update.zig   update operators with dot-path navigation
  index.zig    B+tree indexes: entries, search, query planner, scan resume
  cursor.zig   server-side cursor state: registry, batch policy, expiry
  db.zig       the engine: db → collection → _id → document, slab storage
  pager.zig    the mmap'd data file: pages, extents, copy-on-write, checkpoint
  storage.zig  append-only log as the WAL: blocks, LZ4, replay, compaction
  session.zig  sessions, retryable writes, transaction state and write buffers
  versions.zig the version index behind a transaction's snapshot
  clock.zig    the cluster clock: $clusterTime, operationTime
  feed.zig     the change-stream ring, published by the write path
  auth.zig     the user table; scram.zig  SCRAM-SHA-256

  server.zig   front-end 1: TCP accept loop, per-connection handlers, the monitors
  wasm.zig     front-end 2: the wasm32 exports the single-node simulator drives
  capi.zig     front-end 3: the C library -- handle, BSON in, BSON out
  main.zig     CLI: --port, --bind, --db, --auth, --repl-set, --ttl-sweep-secs,
               --cursor-timeout-ms, --max-open-cursors, --compact-threshold
```

## Indexes

`collection.createIndex({field: 1})` works against every driver; the index
is persisted in the log, survives restarts and compaction, and is used by
the query planner to narrow scans.

- **Key patterns**: single-field and compound (up to 32 fields), each key
  `1` or `-1`. Descending order is metadata (entries are always stored
  value-ascending); the default index name is MongoDB's `a_1_b_-1`.
  `createIndex({_id: 1})` is an idempotent no-op — the docs map is the
  `_id_` index — and `dropIndex("_id_")` errors.
- **Options**: `unique` (a conflicting write fails with E11000 naming the
  index; per-document entries are deduped first, so `{a: [1,1]}` is legal)
  and `sparse` (documents missing an indexed field are skipped).
- **TTL**: `createIndex({expireAt: 1}, {expireAfterSeconds: 60})` deletes a
  document once its indexed date is that many seconds old. A background
  sweeper runs every `--ttl-sweep-secs` seconds (default 60, `0` disables
  it) and deletes through the ordinary write path, so each expiry is logged
  and fsynced and holds across a restart. As in MongoDB the option is
  single-field only (a compound key is `CannotCreateIndex`, code 67),
  `expireAfterSeconds` must be a whole number in `[0, 2147483647]` (`0`
  means "expire at the stored instant"), a non-date value at the path never
  expires, an array of dates expires on its earliest member, and expiry is
  coarse: a document stays visible until the next sweep. Re-creating an
  index with a different expiry is `IndexOptionsConflict` (85) and an
  expiry on `{_id: 1}` is `InvalidIndexSpecificationOption` (197), both as
  MongoDB has them.
- **Multikey**: an array at an indexed path is indexed as a whole *and*
  element-wise, mirroring the query matcher exactly, so both
  `{tags: "a"}` and `{tags: ["a","b"]}` hit the index. A compound index
  over two array paths rejects the document with MongoDB's "cannot index
  parallel arrays".
- **Planner**: picks the index covering the longest leading run of
  equality/`$in` predicates (cartesian product capped at 100 lookups),
  optionally with a range on the next key. Ranges with both bounds fall
  back to a scan on multikey indexes (a doc with `{a: [1,2]}` can satisfy
  `{a: {$gt: 5, $lt: 25}}` across two entries), and sparse indexes are
  never used for `null`-valued predicates. The `_id_` fast path resolves
  `{_id: ...}` through the docs map unless the value's compare class is
  serialization-ambiguous (int32 1, int64 1, double 1.0 compare equal but
  hash differently — those fall back to a scan, as do string/symbol/code).

v1 limits: no hashed/text/geo/partial indexes, and entry *insert* is O(n)
(a sorted array memmoves the tail) — fine for a light database, with a
B-tree as the follow-up. Removal is no longer a scan: entry generation is
a pure function of the document, so the entries to drop are regenerated
and found by binary search. A TTL sweep
walks every entry of every TTL index and holds the write lock for the
whole pass, so the interval is the tuning knob: expiry is never more
precise than `--ttl-sweep-secs`, and a very large TTL index wants a
longer one.

## Cursors

`find`, `aggregate`, `listCollections` and `listIndexes` return real cursor
ids, and `getMore`/`killCursors` work. Batching follows MongoDB: a first
batch of 101 documents unless `batchSize` says otherwise, a `getMore` with
no `batchSize` bounded only by the 16 MiB batch cap, `batchSize: 0` as an
empty batch with a live cursor, and `limit` honoured across batches. Every
default here was measured against a real `mongod` rather than assumed.

A cursor holds no lock between requests, so what it remembers has to survive
arbitrary concurrent writes. Three shapes, picked by the query:

| query | what the cursor keeps |
| --- | --- |
| a whole-index walk (`find({})`, or a sort an index provides) | the last key and offset it yielded — O(key), whatever the collection size |
| a narrowed index plan | the matching offsets, 8 bytes each |
| a sort no index provides, or aggregate/listing output | a snapshot of the remaining documents |

The first is what lets a cursor walk a collection larger than memory. It
also survives a compaction, because a repack changes no key; the offsets
form cannot, and says so with `QueryPlanKilled` rather than returning
documents from the wrong place.

Cursors are not pinned to the connection that created them, so a `getMore`
may arrive on any connection — which is what the driver specification
allows. They are reclaimed when exhausted, when killed, or after
`--cursor-timeout-ms` idle (default 600000, MongoDB's own
`cursorTimeoutMillis`); `--max-open-cursors` bounds the registry and evicts
the least recently used cursor at capacity, whose client then sees the same
`CursorNotFound` an idle timeout gives.

## Replica sets

Start every member with the same set name and key file, then initiate the set
once from any of them:

```sh
openssl rand -base64 48 > key && chmod 600 key        # 6-1024 base64 characters
multiforadb --port 27017 --db m0/data.log --repl-set rs0 --key-file key &
multiforadb --port 27018 --db m1/data.log --repl-set rs0 --key-file key &
multiforadb --port 27019 --db m2/data.log --repl-set rs0 --key-file key &
mongosh --port 27017 --eval 'rs.initiate({_id: "rs0", members: [
  {_id: 0, host: "127.0.0.1:27017"}, {_id: 1, host: "127.0.0.1:27018"},
  {_id: 2, host: "127.0.0.1:27019"}]})'
```

Clients connect with `?replicaSet=rs0` as to any replica set. What a member does:

- **Elections** are Raft over the retained journal: a member that hears no leader
  within `settings.electionTimeoutMillis` (default 10 s) asks for a dry-run vote,
  then a real one; a leader that cannot reach a majority steps down;
  `replSetStepDown` hands over to a caught-up member and `replSetFreeze` holds a
  member back. A one-member set elects itself at once.
- **Writes** go to the primary (others answer NotWritablePrimary, 10107) and are
  acknowledged after the primary's journal and WAL are both fsynced; `w: N`,
  `w: "majority"` and `wtimeout` wait for the set and answer the writeConcernErrors
  mongod does (64, 100). Retryable writes and transactions keep their results
  across a failover: a retry on the new primary answers the original reply.
- **Reads** on a secondary need a non-primary read preference (13435 otherwise);
  `majority` reads the commit point, `linearizable` confirms the primary,
  `afterClusterTime` waits on a secondary until it has applied that far, and a
  change stream on any member shows committed events and resumes across a failover.
- **Rollback**: a member whose applied writes lose to the new primary's branch
  rebuilds its data from the journal (state ROLLBACK, 9, meanwhile). A member
  whose data directory is gone resyncs from the primary on restart.
- **Peers** prove the key file to each other (HMAC challenge in both directions)
  before any internal command; traffic is in clear, so keep members on a private
  network as for clients (see "How to deploy it").

What it does not do, each refused rather than ignored: `replSetReconfig`
(membership is fixed at initiation), arbiters, hidden or delayed members, more
than 7 members, and converting an existing standalone database (a member starts
from an empty `--db`; `mongodump`/`mongorestore` moves data in).
`--repl-journal-max` bounds the retained journal (default 64 GiB); writes are
refused near the bound while required history is protected.

**Snapshot retention is implemented in the current worktree; its scale and final
performance gates are still in progress.** Members automatically replace committed
journal prefixes with immutable images and retain the following tail. A wiped or
behind-window member installs an authenticated image, then catches up through
normal replication. Collection identities, indexes, users/grants and retained
retry/transaction replies survive. Stale stream tokens still answer 286; this does
not add a durable stream window.

With `--key-file`, the retention settings are:

| Option | Default | Meaning |
|---|---|---|
| `--repl-snapshot-threshold` | `256m` | Minimum committed-byte trigger, scaled with image size within journal headroom; `0` disables automatic jobs |
| `--repl-snapshot-max` | `128g` | Maximum local/received image bytes; at least `1m` |
| `--repl-snapshot-idle-ms` | `30000` | Idle transfer lease; `1000` to `3600000` ms |
| `--repl-snapshot-lifetime-ms` | `3600000` | Absolute lease, at least the idle limit and at most seven days |

The config file accepts the same flags. `getCmdLineOpts` reports their effective
values under `replication.multifora`. Deferred jobs back off up to one minute;
active transfers retain their required image and tail until catch-up or expiry.
New transfer leases defer when automatic retirement is due, while peer contact
continues. A tighter image limit refuses an existing larger image on startup and
preserves its voter/history.

Every member also runs native Engine WAL checkpoints independently of TTL and
leadership. Retiring a journal prefix requests a native checkpoint even below
its byte threshold, so a healthy settled member can reopen its existing Engine
generation. A crash before that maintenance may still rebuild from image plus
tail. The native checkpoint is disposable and never certifies committed history.
The small live gate passes 32 checks on Fast and Safe servers; whole-member space
and large-scale recovery/cost measurements remain open (PLAN §3).

Design and measurements: `docs/P4_CLUSTER_DESIGN_REVIEW.md`,
`docs/REPLICATION_SNAPSHOT_DESIGN_REVIEW.md` and PLAN §3.

## Not (yet) implemented

**The rule for everything below: a construct this server does not implement is
refused, never answered with an empty result.** A missing feature that returns
"no documents match" is indistinguishable from a query that legitimately
matched nothing, and that is the one class of wrong answer a client cannot
detect. Several of these refusals exist because the silent version was found
and removed.

- **A replica set of one, and what that does and does not mean** (without
  `--key-file`; with it, see "Replica sets" above). This server
  calls itself a replica set by default (`--repl-set`, default `multifora`), and
  that is not a pretence: a single-node set is a supported MongoDB deployment,
  it is how mongod itself is run to get transactions and change streams on one
  machine, and it **cannot fail over there either**. So the advertisement buys
  what it says it buys — sessions with transaction numbers, retryable writes,
  transactions, change streams, causal consistency — and all five are
  implemented and measured against mongod 8.3.7.

  What it does *not* buy is anything that needs a second node or an oplog, and
  each of those is a refusal rather than an empty answer:

  | | |
  |---|---|
  | `w: 2` | refused, 100 — which is what mongod answers on the same one-node set |
  | `local.oplog.rs` | **refused**, not read as empty: an empty oplog and no oplog are different answers to every question worth asking of one. This engine keeps a write-ahead log, which is not an oplog |
  | a change stream resumed across a restart | refused: the feed is in memory |
  | `replSetStepDown` and the reconfiguration surface | absent |

  `replSetGetStatus` and `replSetGetConfig` *are* implemented, because a set of
  one can answer them truthfully — one member, primary, state 1 — and they leave
  out every field that would need an oplog rather than reporting a zero a
  monitoring tool would read as "no replication lag".

  Starting with `--repl-set ""` turns the claim off, and turns off what rides on
  it: a transaction number is then refused with 20, `$changeStream` with 40573
  and `afterClusterTime` with 20, exactly as a standalone mongod refuses them.

- **Three bounds a client can meet, all of them refusals rather than
  approximations.** A document may nest **178 levels**, which is mongod's own
  boundary measured rather than its documented one — 8.3.7 accepts 178 and
  refuses 179, where the documentation says 100 — so the two servers accept and
  refuse exactly the same documents; one update may name **512 distinct
  paths**, because the check that stops an update writing the same path twice is
  quadratic and a bound is what keeps it on the stack; and a change stream's
  history is **1024 events or 4 MiB**, whichever runs out first
  (`--change-stream-events`, `--change-stream-bytes`). Past the first two the
  command is an error; past the third a resume token is
  `ChangeStreamHistoryLost` (286), which is mongod's own answer for a token
  outside its oplog window.
- **A retryable write whose reply was lost to a torn commit answers
  `IncompleteTransactionHistory` (89) on retry** rather than running a second
  time. Each write record carries the statement that produced it, so a crash
  that takes the record describing what a statement *answered* still leaves the
  fact that it *ran* -- and a retry is told the history is incomplete instead of
  duplicating a write nobody was told about, or inventing a count nobody
  measured.
- **Authentication and authorization.** `--auth` requires SCRAM-SHA-256 and
  enforces `read`, `readWrite`, `dbAdmin`, `userAdmin` on a database, plus `root`
  on `admin`. Empty grants have no data or administrative privileges. Unsupported
  built-ins/custom roles are refused. `createUser`, `updateUser`, `dropUser` and
  database-scoped `usersInfo: 1` manage durable users and normalized grants.
  `userAdmin` can grant roles on its database; on `admin` this includes `root`.
  Cursors and retry/transaction sessions belong to the authenticated principal,
  so a user's pooled sockets work and other users cannot adopt its state.
  Grants are rechecked per command and at transaction commit. A revoked pending
  commit is refused with 13, deliberately stricter than the measured mongod
  behavior. See [the authorization gate](tests/spec/authorization/README.md).
  New/changed passwords require nonempty printable ASCII until Unicode SASLprep
  is implemented; other strings are refused before a credential is stored.
- **Transactions are optimistic, and snapshot-isolated within a window.** They
  are real — writes are invisible until `commitTransaction` and gone on
  `abortTransaction`, they land together across collections, and a transaction
  reads its own unapplied writes. What differs from MongoDB:
  - **reads are repeatable, within a window.** A transaction takes a snapshot
    when it opens and reads as of it, so a commit by someone else is invisible
    to it. `readConcern: "snapshot"` is accepted for the same reason. The window
    is bounded and lives in memory, so a snapshot whose history has been
    forgotten answers `SnapshotTooOld` (239) rather than the present -- and a
    snapshot at a client-chosen `atClusterTime` is still refused.
  - **a write-write conflict is answered at the write**, as mongod answers it:
    a second transaction writing a document the first has not committed gets
    WriteConflict with a `TransientTransactionError` label, and its next command
    says the transaction is over. A *read*-write conflict is still judged at the
    commit and is stricter than MongoDB's — a transaction that merely read a
    document someone else changed is refused where mongod commits. Safe for the
    same reason: the label is what makes a driver retry the whole transaction
    rather than hand the error to the application.
  - **an error inside a transaction ends it**, as mongod does: the next command
    answers NoSuchTransaction with a transient label. A duplicate `_id` is
    reported on the statement that caused it.
  - `count` inside a transaction is refused, as mongod refuses it;
    `atClusterTime` is refused, since this server cannot reconstruct an
    arbitrary past instant.
- Collation beyond the `simple` locale. `{locale: "simple"}` is accepted --
  it is the byte comparison every read here already uses -- and every other
  locale is **refused**, as is any other collation field (`strength`,
  `caseLevel`, ...) even alongside `simple`. This is checked wherever a
  collation is carried, including per statement in `update`, `delete` and
  `createIndexes`. It used to be accepted and ignored, which gave a client
  asking for case-insensitive matching a case-sensitive answer and no sign
  that anything had been dropped.
- snappy and zstd compression. OP_COMPRESSED itself is implemented with zlib,
  negotiated in the handshake; a client offering only snappy or zstd is told
  `compression: []` and talks in plain OP_MSG.
- Tailable/awaitData cursors, which need capped collections; a tailable
  `find` is rejected, exactly as MongoDB rejects one on a non-capped
  collection
- `collMod`, so an index's `expireAfterSeconds` cannot be changed in
  place — drop the index and re-create it with the new expiry
- **The fifteen aggregation stages not in the list above**: `$graphLookup`,
  `$setWindowFields`, `$redact`, `$documents`, `$densify`, `$fill`, `$geoNear`,
  `$indexStats`, `$listSessions`, `$listLocalSessions`, and the five Atlas or
  sharding names a single node has no meaning for (`$search`, `$vectorSearch`,
  `$listSearchIndexes`, `$queryStats`, `$shardedDataDistribution`). Each is
  refused by name, 40324
- **Four `$convert` targets**: `decimal`, `array`, `object` and `binData`. A
  decimal is stored and compared here but never decoded, and the other three
  would need a JSON reader nothing else wants; all four are refused rather than
  approximated, and a `$convert` carrying `onError` still works over them
- **Named time zones.** `$hour` and friends take a fixed offset (`+02:00`,
  `+0200`, `+02`) or `UTC`; `America/New_York` needs the IANA database this
  server does not ship and is **refused rather than read as UTC**, which would
  be hours wrong with nothing to show it. `$bucketAuto`'s `granularity` is
  refused for the same reason: it would change the answer
- Query operators `$where`, `$text`, `$jsonSchema`, the `$bits*` family and the
  geo family — all refused with a sentence saying so. `$type`, `$mod` and
  `$expr` used to be on this list and are implemented; `$expr` shares the
  aggregation evaluator, so every operator above is available inside a filter
- `$mod` does not see `decimal128` values — the format is stored and compared
  but never decoded

## Working with large collections

Documents, B+tree pages and overflow records live in an mmap'd data file
(`<db>.data`), with the append-only log as the write-ahead log in front of it.
Every write command is logged with `fsync` before it is acknowledged (one sync
per command via group commit — a 500-doc `insertMany` syncs once, not 500
times); a periodic checkpoint publishes the data file and truncates the log.
So resident memory is the working set rather than the size of the database, and
an open does not replay everything ever written. Measured by the
`tests/e2e/big.js` harness on a 12-core/32 GB Mac:

| 21.5 GB collection (1.3M × 16 KiB) | |
|---|---|
| data file | 21.75 GB (+1.3% over the documents) |
| log after the load | 2.5 MB — checkpoints reclaim it |
| `kill -9` then reopen | 0.5 s (also 0.5 s at 4 GB) |
| resident after reopen | 237 MB — 1.1% of the data |
| documents after restart | all 1,310,720, last one byte-intact |
| acked writes surviving `kill -9` | 200/200 |

Notes on the cost side, from the same run:

- **A bulk load still touches everything it writes.** Peak resident during the
  20 GB load was 18.5 GB: writing 21 GB of pages dirties 21 GB of pages, and
  the kernel keeps them until it wants the memory back. The mmap win is in
  reopen and steady-state reads, not in bulk ingest.
- **Bulk insert costs about a quarter of its old throughput** (732 → 555 MB/s
  at 1 GB), because document bytes now reach the disk uncompressed in the data
  file on top of the compressed log. This was the anticipated trade for the
  rows above; see `m0-gates.txt` for the untried mitigations.
- **A cold full scan reads the whole collection from disk** — ~55 s for 21 GB,
  about 390 MB/s. Index the fields you filter on; `countDocuments({})` with no
  filter is a full scan by definition.
- **Churn is bounded but not tight.** Under sustained rewriting the data file
  settles at 1.65× (delete-heavy) to 2.47× (update-heavy) the live data and
  stays there. Reclamation is by whole-collection rebuild, which needs a second
  copy of the live data before it can free the first; a doc-level free list is
  the M1 fix.

- **Build in ReleaseFast** — `zig build` defaults to it. A Debug server is
  10-200x slower on every path (the matcher alone was 70 µs/doc in Debug
  vs 0.4 µs in ReleaseFast), which dwarfed every other difference in the
  MongoDB comparison below.
- **Compaction no longer needs tuning for bulk loads.** It triggers on the
  share of the log that is garbage rather than on bytes appended, so a pure
  insert workload — which has no garbage — is never rewritten, and a
  rewrite-heavy one is reclaimed once about a fifth of the log is dead,
  keeping the file near 1.25x the live data. `--compact-threshold` is now
  only a floor below which small logs are left alone. (It used to fire
  every 16 MB regardless, rewriting the whole log each time: quadratic
  total traffic, and the reason bulk loads needed a raised threshold.)
- **`findOne({_id})` is an index descent for every `_id` type.** It used to
  be O(1) for ObjectIds and a *full scan* for integer, int64 and double ids,
  which compare equal but hashed differently. The hash map is gone: `_id_` is
  an ordered B+tree over the canonical key encoding, so all of those are one
  descent. Measured on the 21.5 GB collection with integer ids:
  `findOne({_id})` 2 ms, against 55 s for a scan of the same collection.
  One consequence to know about: because the encoding is canonical, `1`
  (int32), `1` (int64) and `1.0` (double) are now the *same* `_id` — which
  matches MongoDB, and which a database written by an older build will warn
  loudly about on first open if it holds two such documents.
- **Secondary-index entry insert is O(n)** (sorted array — see v1 limits
  above), so inserting into a collection that already has an index is
  quadratic. Building an index over existing data is not: entries are
  appended unsorted and ordered once. Still cheapest to create indexes
  after the load.

## Performance vs MongoDB

`tests/e2e/compare-run.sh` runs the same driver workload (1 GB, 65,536 ×
16 KB docs, every write durable — MultiforaDB fsyncs per command, mongod
runs with `j: true`) against each server and prints a side-by-side table.
With the ReleaseFast default build (MongoDB 8.3.7 on the same Mac):

| benchmark | MultiforaDB | mongodb | winner |
|---|---|---|---|
| insertOne (sequential) ×200 | 0.23 ms | 5.6 ms | **MultiforaDB ×24** |
| bulk insert (insertMany) | 502 MB/s | 647 MB/s | mongodb ×1.3 |
| createIndex({k: 1}) | 27.3 ms | 84.1 ms | **MultiforaDB ×3** |
| countDocuments({}) | 2.8 ms | 13.3 ms | **MultiforaDB ×4.8** |
| findOne({_id}) | 0.43 ms | 0.70 ms | **MultiforaDB ×1.6** |
| findOne indexed | 0.26 ms | 0.92 ms | **MultiforaDB ×3.5** |
| range-scan count | 11.3 ms | 14.0 ms | MultiforaDB ×1.2 |
| sort + limit(20) on `_id` | 2.1 ms | 2.3 ms | parity |
| projection + limit(1000) | 3.4 ms | 4.5 ms | MultiforaDB ×1.3 |
| aggregate $group | 11.6 ms | 15.8 ms | MultiforaDB ×1.4 |
| updateOne({_id}) ×50 | 0.21 ms | 0.20 ms | too noisy to call |
| updateMany (65 docs) | 3.1 ms | 6.1 ms | **MultiforaDB ×2** |
| deleteOne + insert | 0.62 ms | 4.8 ms | **MultiforaDB ×7.7** |
| concurrent durable writes, 32 clients | 27,021/s | 3,005/s | **MultiforaDB ×9** |
| server RSS after the load | 1.07 GB | 1.50 GB | MultiforaDB |
| kill -9 → reopen | 0.3 s | 1.3 s | **MultiforaDB ×4** |
| db on disk | 811 MB | 107 MB | **mongodb ×7.6** |

Recorded at `8108cf4` on 2026-08-19; every run is kept under
`tests/e2e/results/` and `bench-run.sh` prints the delta against the previous
one. **Nothing regressed against the previous recorded run (2026-08-13).**
`createIndex`, `countDocuments`, `updateOne` and `projection + limit(1000)`
came back with identical numbers, and the concurrency sweep moved by at most
3%. Three rows did move — `findOne({_id})` −48%, `bulk insert` +10%,
`aggregate $group` +16% — but each has a run-to-run spread at least as wide as
its own move, so none of them is a result yet; the `findOne({_id})` gain in
particular sits inside a row that varied by ±29% within this run and ±48% in
the last one.

`updateOne({_id})` is the row to distrust. Its three runs disagreed by 89%, so
the 0.21 / 0.20 ms pairing above cannot establish who wins it either way. Older
revisions of this table called it a mongod win on a margin this thin, and
attributed the loss to the per-write cost of the cluster-clock tick, the
retryable-write session table and read/write-concern judgement. That per-write
cost is real and measured elsewhere, but this row's spread never supported using
it as the evidence.

Each cell is the median of three runs of the same suite, for both servers,
and `bench-run.sh` prints each row's spread across those runs beside it. That
is not fussiness: two consecutive runs of the *same* binary moved the sub-10 ms
rows by 27–51% on this machine, so a single run's ratios say more about the
minute they were taken in than about either database. Treat differences under
about 1.5× as noise — those are the rows left unbolded above, with their ratio
shown so you can see how thin the lean is.

Two rows in that table changed direction with the mmap foundation and are
worth being explicit about.

**`db on disk`** was 97 MB against mongod's 91 MB when the log was the only
copy of the data and LZ4 compressed it. The data file does not compress
documents: 65,536 × 16 KiB documents now occupy 914 MB of allocated blocks
(`du`; `ls` shows 1.09 GB, the difference being the sparse tail the file is
grown into) against mongod's compressed 85 MB. Per-page or per-extent
compression is the fix, and it is not in M0. If you are comparing against a
report from before this was written, note that the row used to measure the log
file alone — which said 20 MB for a 1 GB collection, because the documents had
moved to `<db>.data`. Fixed in `compare-run.sh`.

**`server RSS`** is measured right after writing the whole dataset, so it
reflects a bulk load having dirtied every page it wrote, not steady state. The
number that speaks to the architecture is resident memory *after a reopen*:
237 MB for a 21.5 GB collection (see the section above). Before M0 the same
measurement was 523 MB for a 512 MB collection, because recovering each
document's `_id` read every document at open.

The range scan runs at parity because matching happens against the stored BSON
bytes directly, skipping fields by length, with no per-document arena and no
second Pair-tree copy. The log is still LZ4-compressed in 256 KiB blocks; since
it is now truncated at every checkpoint, its size no longer tracks the
database's.

Reproduce the whole thing — main suite, concurrency sweep and the meta rows —
with `bash tests/e2e/bench-run.sh 1g 16k "1 4 8 16 32"`, which writes a
timestamped report to `tests/e2e/results/` and diffs it against the last one.
The pre-tree baseline is in `tests/e2e/results/phase1.txt`; the runs with the
B+tree, ordered `_id` index, compressed log and byte storage (roadmap items
1–4) in `phase2.txt` through `phase5.txt`; the all-in-RAM engine this table's
predecessor measured in `phase8.txt`; and the mmap foundation's own gate
results, including what each of those rows cost or gained, in
`m0-gates.txt`.

### What is left (highest impact first)

Each is written up with its design decisions, ordering constraints and
traps in [ROADMAP.md](ROADMAP.md).

The remaining structure is the single-file log (appends and the commit
serialize on one log lock, though appends no longer hold the collection
locks), and the acknowledged-write fsync, which dominates sequential
per-client workloads. All five roadmap items are landed.

Done so far, with the measurement that drove each:

- **Record integrity hash CRC32 → XxHash3.** `std.hash.Crc32` is
  table-driven and byte-at-a-time: 408 MB/s against XxHash3's 31 GB/s, or
  38 µs versus 0.5 µs on a 16 KB document — about two thirds of the entire
  bulk-insert cost. Insert 260 → 700 MB/s.
- **Compaction triggers on garbage, not on bytes written**, and syncs once
  per rewrite instead of once per document. Bulk load at the default
  threshold 41.6 → 703 MB/s.
- **Index builds append then sort once** instead of inserting into a sorted
  array. `createIndex` over 65,536 documents 649 → 44 ms.
- **Index entries hold encoded byte keys**, so comparing them is a memcmp
  rather than a walk over values in unrelated arenas.
- **A B+tree over the encoded keys** (roadmap item 1): fixed 4 KiB slotted
  pages in a flat u32-addressed node array, an overflow slab for long
  records, no rebalancing on delete, and bulk bottom-up packing. Entry
  insertion and removal are a descent plus a leaf-local edit instead of a
  tail memmove, so writes into an already-built index stopped being
  quadratic. `updateMany` 17.3 → 1.6 ms (2.8x slower than MongoDB → 4x
  faster); `createIndex` 62 → 51 ms.
- **An ordered `_id` index** (roadmap item 2): every collection carries an
  implicit `_id_` index (kept out of the secondary list, so the listing,
  drop and log-format surfaces are unchanged; rebuilt after replay like
  the secondaries). Its encoded keys are canonical, so the old
  serialization-guarded docs-map fast path is gone and integer/string
  `_id` point lookups, `$in` and ranges hit the tree instead of a full
  scan. `sort({_id: ...})` is now an index-ordered scan with an early stop:
  `sort+limit(20)` 6.2 → 2.4 ms (parity with MongoDB).
- **A block-framed, LZ4-compressed log** (roadmap item 3): a file header
  plus ~256 KiB blocks, each holding the existing record framing with the
  integrity hash covering the stored bytes (so the decompressor only ever
  sees input already proven intact). Records never straddle blocks; a
  short read, impossible length or hash mismatch in the final block is a
  torn tail (truncate cleanly), anywhere else is corruption. The hand-rolled
  LZ4 codec runs at ~1.7 GB/s and falls back to raw per block when
  compression does not help. `db on disk` 1025 → 97 MB — now smaller than
  MongoDB's own compressed files.
- **Byte storage without per-document arenas** (roadmap item 4): documents
  live as canonical BSON bytes in a segmented per-collection slab; the
  docs map holds flat offsets (stable across segment growth, ≤ one segment
  of slack). The matcher walks the bytes directly, skipping by length any
  field the filter does not name (differential-tested against the tree
  matcher on a corpus), and the scan/aggregate paths never materialize
  stored documents; sort, projection, updates and index entry generation
  use a borrowed spine into the slab. `server RSS` 1979 → 539 MB (2.4x
  smaller than MongoDB); `range-scan` 22.5 → ~12 ms (parity, best run
  faster); `proj` 4.1 → 3.4 ms.
- **Decomposed locks** (roadmap item 5): collections are heap-allocated;
  a catalog rwlock guards the maps and each collection has its own rwlock
  (catalog → collection → log ordering, one collection at a time for the
  TTL sweep and compaction). Appends never fsync; a write command's
  epilogue commits once with a leader/follower group commit, and
  compaction snapshots collections without the log lock, retrying if a
  writer appended mid-snapshot. Acknowledged writes are fsynced before
  their reply; an unacknowledged write may vanish (ordinary `w:1, j:true`,
  no longer "the log describes ≥ memory"). Concurrent durable-insert
  throughput scales ~5.1k → 12.5k docs/s from 1 → 8 clients, ~14.8k at 32.
- **Entry removal is a binary search**, not a scan of the whole index.
  `updateMany` 15.4 → 5.5 ms.
- **Top-k sort selection** and an allocation-free decorate pass, plus
  **index-supplied ordering** when an index already holds candidates in the
  requested order. `sort+limit(20)` 40 → 4.3 ms, or 1.0 ms on an indexed
  field.
- **`limit` reaches the scan**, which used to materialize the whole
  collection before slicing, and `countDocuments` is answered by counting
  rather than by materializing and discarding every match.
- **Matching collects candidates on the stack**, resolves operators to an
  enum once per filter field rather than by string per document, and reuses
  one reply arena per connection.

Several real bugs surfaced while benchmarking:

- `plan_id` returned a pointer to a stack temporary (`&.{e}`) that dangled
  after the frame returned — Debug tolerated it, ReleaseFast read garbage,
  silently breaking every `findOne({_id: <ObjectId>})`. It now heap-copies
  the lookup value and frees it.
- Multi-doc writes fsynced once per document; they now group-commit (one
  fsync per command, same crash guarantees — verified by the kill -9
  crash suites).
- Compaction fsynced once per live document, because the log it wrote into
  never had deferred syncing enabled — 65,536 fsyncs to rewrite a 1 GB
  collection.
- `remove` never checked the compaction threshold, so a delete-heavy
  workload grew the log without bound.


## Code style

The project follows TigerBeetle's TigerStyle — see
[`docs/TIGER_STYLE.md`](docs/TIGER_STYLE.md) (binding reference) and the
"Code style" section of `AGENTS.md` for the project-specific rules and
deliberate deviations. Highlights: `zig fmt` clean, 100-column hard limit,
4-space indent, snake_case, functions under 70 lines, always-on
assertions via `src/assert.zig`.

## Contributing

Issues and pull requests are welcome. Before sending a change under `src/`,
run `zig build test` and `zig build test -Doptimize=safe`, and the e2e suites
that cover what you touched ("E2E discipline" in [`AGENTS.md`](AGENTS.md) says
which). [PLAN.md](PLAN.md) is the project's direction and decision record;
a change that departs from it is worth an issue first.

Report a vulnerability privately, not in an issue: see [SECURITY.md](SECURITY.md).

## License

MIT — see [LICENSE](LICENSE). `docs/TIGER_STYLE.md` is TigerBeetle's (Apache-2.0
/ MIT), and `tests/wasm/bson.mjs` carries its own license beside it.
