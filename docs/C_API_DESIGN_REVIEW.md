# C API design review: the last row in PLAN §3

Every other row is closed. PLAN D1 has kept a seam open for this row from the
start: "in-process server now, architected as a library + C API later". D8 says
a deferred design is written down and reviewed before anything relies on it.
This is that write-up. Like the seven reviews before it, it was written before
any code.

Much of this row already exists. `src/wasm.zig` exposes the same surface, and
amendment A8 called it a *preview* of the C API row at the end of §3, shaped
so that row can reuse it: a handle, bytes in, bytes out.

---

## 1. The two decisions taken before this was written

**The surface takes a BSON command document, not a wire frame.** `wasm.zig`
takes a whole OP_MSG frame because its host is JavaScript, which already built
frames for the byte-for-byte diff against TCP. A C caller has no such reason.
Requiring it to build a 21-byte header to send `{ping: 1}` would be a worse API
than the wire protocol it hides. So:

```c
int64_t n = mfdb_command(h, doc, doc_len);   /* doc is BSON, reply is BSON */
```

**A handle is single-threaded and the caller serialises.** There is one
`std.Io` and no fibers. Calls on a handle are not reentrant. The reply is
borrowed until the next call on that handle. A host that wants concurrency opens
more handles or puts its own mutex in front of one. The exact contract is
stronger than "do not call concurrently": the caller must establish
*happens-before* between two calls on one handle. Any mutex or thread join does
this. The reason is that `std.Io.Threaded.global_single_threaded` "does not
support concurrency or cancelation" (Threaded.zig:1703), so its primitives are
not fences.

The rest of this review follows from those two choices. Most of it is forced,
not chosen.

## 2. The facts in the source that decide the rest

**The seam exists and it is two functions.** `server.zig`'s `handle_connection`
calls `commands.execute(&ctx, &msg, &reply)` and `wire.finish(...)`, and so does
`wasm.zig`. Nothing under `execute` knows what a socket is. A third front-end is
`Context` plus those two calls. A8 already showed this by diffing 24 commands
byte-for-byte against a live TCP server (`tests/wasm/wire-diff.js`).

**A `Message` needs no frame.** `wire.Message` is a struct with `arena`,
`request_id`, `flags`, `op_code`, `body` and `seqs` (wire.zig:144).
`Message.parse` fills it from bytes. Given a BSON document, the C layer can build
one directly: `op_code = op_code_msg`, `flags = 0`, `seqs = &.{}`, `body` = the
parsed document. The bare-document surface costs one parse and no synthesised
header, and it does not touch `parse_msg`'s section loop.

**The reply adds a third rendering path, and the gate must cover it.**
`wire.finish` produces a *framed* reply. This API returns a bare body document,
which is `bson.write_doc(reply.pairs.items, ...)`: the same pairs `Reply.build`
frames, rendered one step earlier. A8's comment says a second front-end must
never introduce this kind of divergence, and reading the code cannot rule it
out. The gate in §5 is therefore a body-for-body diff against a real TCP reply,
not a smoke test that the call returns `ok: 1`.

**Kind-1 sequence sections become unreachable, at no cost.** A driver may move
`documents`/`updates`/`deletes` out of the body into a kind-1 section. This is an
optimisation, and every command can be written with them inline. The caller
loses the 48 MiB message budget for one insert batch. An inlined `documents`
array lives inside one BSON document. BSON's own limit is `maxInt(i32)`, and
mongod's 16 MiB `maxBsonObjectSize` is the number a client should rely on. A
host batching 20 MiB of documents through one call must split it.

**`moreToCome` becomes unreachable, which is correct here.** The flag exists
because an unread reply desynchronises a *socket* (§3's third harness bug).
There is no socket, so an unacknowledged write is acknowledged, and `{w: 0}`
behaves as `{w: 1}`. The concern is judged either way, because since M4
`writeConcern` is validated, not ignored.

**The monitors belong to `server.zig`. This is the one real gap.** `ttl_sweep`
and the cursor sweep are fibers spawned into the connection group
(server.zig:70, :76), not engine state. With `global_single_threaded` there are
no fibers. A C API that ignores this ships a database where **TTL indexes never
expire and idle cursors are never reclaimed**. Both are M1 and M3 features. The
fix is to hand them to the host:

```c
int32_t mfdb_sweep_ttl(int32_t h);       /* documents expired, or -1 */
int32_t mfdb_sweep_cursors(int32_t h);
```

This is also easier for a host application. A library that spawns threads
without its host knowing is one the host has to work around.

**Neither takes a `now_ms`. The first draft of this review had both taking
one.** A host-supplied clock is easier to test, but it is the one thing on this
surface that could make a front-end delete documents the server would have
kept. The engine's `ttl_sweep(now_ms)` keeps its parameter because the unit
tests need it. The front-end reads the same clock the monitor reads.

**`wasm.zig` had the same gap and it is closed** (`mfdb_sweep_ttl`,
`mfdb_sweep_cursors`, and the host calling them once per snippet in
`web/src/worker.js`, since removed with the tutorial). The shape above is
therefore already running, and this row only adds a header for it. `tests/wasm/smoke.js` now creates a TTL index, checks
that the document survives, sweeps, and checks that it is gone. Mutation check:
returning `0` without sweeping makes exactly those two lines fail.

**The reply buffer's lifetime is `Reply.reset`, not the next `mfdb_command`.**
`reset` resets the arena with `retain_capacity` and drops the pairs buffer
(wire.zig:437). "Valid until the next call on this handle" is therefore exact,
and `wasm.zig` already documents the same contract for `reply_bytes`. Stating it
in the header is not enough; see the gate.

**A native path may be relative.** `mfdb_open`'s WASI rule (absolute paths only,
because WASI has preopened descriptors and no cwd) does not apply here.
`storage.Log.open_mode` and `Pager.open` both resolve a relative path against
the working directory on a native target. The C API accepts both, and the
refusal in `wasm.zig` is not copied.

## 3. The surface

```c
/* Lifecycle. A handle is an int32; negative is failure. */
int32_t     mfdb_open(const char *path, const char *repl_set);
void        mfdb_close(int32_t h);          /* flush, unmap, release */

/* One command. Returns the reply length in bytes, or -1. */
int64_t     mfdb_command(int32_t h, const uint8_t *doc, size_t len);
const uint8_t *mfdb_reply(int32_t h);       /* borrowed until the next call */

/* Out of band, because the useful thing is a name and not an errno. */
const char *mfdb_error(void);

/* What the server's fibers do and a library's host must. */
int32_t     mfdb_sweep_ttl(int32_t h);
int32_t     mfdb_sweep_cursors(int32_t h);
int32_t     mfdb_checkpoint(int32_t h);

/* The server's --max-open-cursors and --cursor-timeout-ms, which a host application
   has no command line to pass. Added while answering the options-struct
   question below; legal only before the first cursor is opened. */
int32_t     mfdb_configure_cursors(int32_t h, uint32_t capacity, int64_t idle_timeout_ms);

/* Build metadata, so a host can refuse a library it was not compiled against. */
const char *mfdb_version(void);
```

Ten functions. Cursors are *not* included. §6's C API line lists "open/close,
command exec, cursor iteration, error reporting"; this review overrules the
cursor part. A cursor here is a `getMore` command. A typed iterator beside
`mfdb_command` would be a second command layer to keep in sync with the first,
which D1's seam exists to avoid.

Error reporting is split in two, by design:

- A *MongoDB* error is `ok: 0` with a code inside the reply document, as over
  the wire.
- `mfdb_error` reports only failures that have no reply: a bad handle, a
  malformed document, an engine that could not open.

## 4. Refused, not half-implemented

- **`mfdb_kill`.** `wasm.zig` has it so a browser lesson can simulate a crash.
  In a C library, abandoning the engine without `deinit` is a leak no host application
  wants, and `_exit(2)` produces the same event.
- **A typed cursor, a typed CRUD layer, and a BSON builder.** A host can do all
  three better than this library can guess, and each would be a second surface
  that drifts from `dispatch`.
- **Anything that exposes engine internals.** `mfdb_stats` in `wasm.zig`
  reports `slab_stats` because a tutorial teaches the storage layer.
  `serverStatus`, `dbStats` and `collStats` are commands, and a C host reaches
  them through `mfdb_command` like every other client.
- **A thread-safe handle.** Mentioned in §1 and declined for one reason: making
  it safe means the reply can no longer be borrowed. Every call then becomes an
  allocation the caller must free. That is a different API, not the same one
  with a mutex.

## 5. The gate

§3's row says `C smoke tests`. A smoke test does not cover the one real risk in
this row: a body rendered one step earlier than `wire.finish` renders it. The
gate is two things:

1. **`tests/capi/diff.c`**, the C equivalent of `tests/wasm/wire-diff.js`. It
   sends the same command documents through `mfdb_command` and to
   `zig-out/bin/multiforadb` over a socket, and compares the reply **body**
   byte-for-byte. It masks `cursor.id` and asserts that it differs. The command
   list is A8's 24 plus the rows this API adds: an insert with an inlined
   `documents` array, a `find`/`getMore` pair, a `w: 0` write, and an error
   reply.
2. **`tests/capi/smoke.c`**, for lifecycle and the contracts a diff cannot see:
   - a handle survives close/reopen with its documents;
   - `mfdb_reply` is invalidated by the next call (checked by keeping a copy);
   - a TTL index expires only after `mfdb_sweep_ttl`;
   - `mfdb_error` names the failure for a bad handle and a truncated document.

   `tests/wasm/smoke.js`'s TTL block is the model to port. Until the options
   question below is settled, the cursor half can only assert that a live cursor
   is *not* reaped, because reaching the reaping path needs an idle timeout the
   host can shorten.

`build.zig` compiles both against the installed header and `zig build test`
runs them, following the pattern of the wasm step: a module of its own, so the C
root cannot reach `server.zig`, and a step that depends on the library artifact,
so a stale library cannot be tested.

Mutation checks, per ground rule 2: remove the `Reply.reset` between commands
and the diff must fail on the second command. Drop `mfdb_sweep_ttl`'s call into
the engine and the smoke test's TTL case must fail, instead of passing on a sweep
that happened for another reason.

## 6. What this review does not settle: answered on the way through

*Written before the code, as D8 requires. The answers below were found while
building it. They are appended instead of folded in, so the four open questions
still read as questions.*

- **Linkage and distribution.** Static, shared, or both, and whether the header
  is generated or hand-written. Hand-written is the recommendation: there are
  ten functions, and a generated header would be the only generated file in the
  repository. This is a maintenance judgement, not a measurement.
- **Whether `mfdb_open` gets an options struct.** `--ttl-sweep-secs` and the
  cursor bounds are `main.zig`'s CLI today and the engine's defaults otherwise.
  A host that wants `--max-open-cursors` has no way to set it. An options struct
  is an ABI commitment, so it should be decided once.
- **What `mfdb_version` reports**: the repository version, the wire version, or
  the reported MongoDB version (4.4.0). A host refusing an incompatible library
  needs the first. A host deciding which commands to send needs the third.
- **Whether the reported version should stay 4.4.0 here.** Over TCP it makes
  drivers skip features this server lacks. A C library caller has no driver doing that
  for it.

### The answers

- **Linkage:** static, header hand-written. The library is linked into
  its host, not shipped beside it, and the recommendation above held.
  `zig build capi` produces `zig-out/lib/libmultiforadb.a` and installs
  `include/multiforadb.h`. `zig build` is unchanged and still produces only the
  server.
- **The options struct: no.** This question was answered with neither of the
  options offered. `mfdb_configure_cursors(h, capacity, idle_timeout_ms)` is
  narrower. It covers the pair a host needs, commits to no struct layout in the
  ABI, and a second call can be added later without breaking it. It also helps
  the gate: with the timeout set to one millisecond, `tests/capi/smoke.c`
  reaches the reaping half of `mfdb_sweep_cursors`, which no other harness in
  this repository does.

  It refuses with `CursorsOpen` instead of calling `reconfigure_cursors` while a
  cursor is live. **Mutation-checked, and this is the strongest check here**:
  without the guard the gate does not fail, it *crashes*. The engine's always-on
  assert aborts the host process. A library must not abort its host over an
  argument, and a host application cannot catch an assert.
- **`mfdb_version` reports the library's version.** A host refusing a library it
  was not built against needs that. A host deciding which commands to send asks
  `buildInfo`, like every other client. One string for both would lead a host to
  compare the wrong one.
- **4.4.0 stays.** It makes a driver skip features this engine lacks. The three
  front-ends must agree about what the engine is. A host application that wants to
  reason about it has `buildInfo`. Changing it is a decision about the engine,
  not about this row.

### Problems found on the gate's first run

**The server defaults to `--repl-set multifora`.** `tests/capi/diff.c` started
it with no flag, so every reply carried `$clusterTime` and `operationTime`, and
all 24 comparisons differed by exactly 125 bytes. Both sides now run standalone.
This does not weaken the test: `add_cluster_time` returns early when there is no
set name, so no reply contains anything volatile, and the comparison is on raw
bytes with no mask. `tests/wasm/wire-diff.js` passes `--repl-set ""` for the same
reason and its comment says so.

Result: 24 commands, every reply body byte-identical, one `cursor.id` masked and
asserted to differ. Mutation check: render the body from `pairs[1..]` and all 24
fail.
