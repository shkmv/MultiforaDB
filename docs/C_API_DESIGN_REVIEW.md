# C API design review — the last row in PLAN §3

Every other row is closed. This is the row PLAN D1 has been holding a seam open
for since the beginning: "in-process server now, architected as a library + C
API later". D8 says a deferred design is written down and grilled before it is
relied on, and this is that write-up — before any code, as the seven reviews
before it were.

Its first job is to say what is already true, because more of this row is built
than the row's one-line scope suggests: `src/wasm.zig` is the same surface
reached early, and amendment A8 called it "a *preview* of the C API row at the
end of §3, deliberately shaped so that row can reuse it — a handle, bytes in,
bytes out."

---

## 1. The two decisions taken before this was written

**The surface takes a BSON command document, not a wire frame.** `wasm.zig`
takes a whole OP_MSG frame because its host is JavaScript, which was already
building frames for the byte-for-byte diff against TCP. A C caller has no such
reason, and making one hand-roll a 21-byte header to say `{ping: 1}` is a worse
API than the wire protocol it hides. So:

```c
int64_t n = mfdb_command(h, doc, doc_len);   /* doc is BSON, reply is BSON */
```

**A handle is single-threaded and the caller serialises.** One `std.Io`, no
fibers, calls on a handle are not reentrant, and the reply is borrowed until the
next call on that handle. A host that wants concurrency opens more handles or
puts its own mutex in front of one. The precise contract, which is stronger than
"do not call concurrently": the caller must establish *happens-before* between
two calls on one handle — any mutex or thread join does — because
`std.Io.Threaded.global_single_threaded` "does not support concurrency or
cancelation" (Threaded.zig:1703) and its primitives are therefore not fences.

The rest of this review is what those two choices force, and it is mostly forced
rather than chosen.

## 2. The facts in the source that decide the rest

**The seam is real and it is two functions.** `commands.execute(&ctx, &msg,
&reply)` and `wire.finish(...)` are what `server.zig`'s `handle_connection`
calls, and what `wasm.zig` calls. Nothing under `execute` knows what a socket
is. A third front-end is `Context` + those two calls, and A8 already proved that
by diffing 24 commands byte-for-byte against a live TCP server
(`tests/wasm/wire-diff.js`).

**A `Message` needs no frame.** `wire.Message` is a struct — `arena`,
`request_id`, `flags`, `op_code`, `body`, `seqs` (wire.zig:144) — and
`Message.parse` exists to *fill* it from bytes. Given a BSON document the C
layer can build one directly: `op_code = op_code_msg`, `flags = 0`, `seqs =
&.{}`, `body` = the parsed document. So the bare-document surface costs one
parse and no synthesised header, and it does not go near `parse_msg`'s section
loop.

**The reply is where a third rendering path would appear, and the gate has to
answer for it.** `wire.finish` produces a *framed* reply; this API owes a bare
body document, which is `bson.write_doc(reply.pairs.items, ...)` — the same
pairs `Reply.build` frames, rendered one step earlier. That is a divergence
risk of exactly the kind A8's comment says a second front-end must never
introduce, and it is not answerable by reading the code. §6's gate below is
therefore a body-for-body diff against a real TCP reply, not a smoke test that
the call returns `ok: 1`.

**Kind-1 sequence sections become unreachable, and it costs nothing.** A driver
may move `documents`/`updates`/`deletes` out of the body into a kind-1 section;
it is an optimisation, and every command is expressible with them inline. What
the caller loses is the 48 MiB message budget for one insert batch: an inlined
`documents` array lives inside one BSON document and BSON's own limit is
`maxInt(i32)`, with mongod's 16 MiB `maxBsonObjectSize` the number a client
should believe. Named rather than discovered: a host batching 20 MiB of
documents through one call must split it.

**`moreToCome` becomes unreachable, and that is right here.** The flag exists
because a reply nobody reads desynchronises a *socket* (§3's third harness bug).
There is no socket, so an unacknowledged write can simply be acknowledged, and
`{w: 0}` behaves as `{w: 1}` — the concern is judged either way, since M4 made
`writeConcern` a verdict rather than a decoration.

**The monitors belong to `server.zig`, and this is the one real gap.** `ttl_sweep`
and the cursor sweep are fibers spawned into the connection group
(server.zig:70, :76), not engine state. With `global_single_threaded` there are
no fibers, so a C API that says nothing about it silently ships a database where
**TTL indexes never expire and idle cursors are never reclaimed**. Two of those
are M1 and M3 features. The honest answer is to hand them to the host:

```c
int32_t mfdb_sweep_ttl(int32_t h);       /* documents expired, or -1 */
int32_t mfdb_sweep_cursors(int32_t h);
```

which is also the more embeddable shape — a library that spawns threads behind
its host's back is a library an embedder has to fight.

**Neither takes a `now_ms`, and the first draft of this review had both taking
one.** A host-supplied clock is the more testable shape and it is the one thing
on this surface that could make a front-end delete documents the server would
have kept. The engine's `ttl_sweep(now_ms)` keeps its parameter — the unit tests
need it — and the front-end reads the same clock line the monitor reads.

**`wasm.zig` had the identical gap and it is closed** (`mfdb_sweep_ttl`,
`mfdb_sweep_cursors`, and the host driving them once per snippet in
`web/src/worker.js`, since removed with the tutorial), so the shape above is not a proposal any more: it is the
one already running, and this row's job is to put a header on it. The gap was
worth the finding — `tests/wasm/smoke.js` now creates a TTL index, watches the
document survive, sweeps, and watches it go, and mutation-checking it (return
`0` without sweeping) reds exactly those two lines.

**The reply buffer's lifetime is `Reply.reset`, not the next `mfdb_command`.**
`reset` resets the arena `retain_capacity` and drops the pairs buffer
(wire.zig:437), so "valid until the next call on this handle" is exact, and it is
the contract `wasm.zig` already documents for `reply_bytes`. Stating it in the
header is not enough on its own — see the gate.

**A native path may be relative.** `mfdb_open`'s WASI rule (absolute only,
because WASI has preopened descriptors and no cwd) does not apply here:
`storage.Log.open_mode` and `Pager.open` both resolve a relative path against
the working directory on a native target. So the C API accepts both and the
refusal `wasm.zig` carries is not copied.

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

/* The server's --max-open-cursors and --cursor-timeout-ms, which an embedder
   has no command line to pass. Added while answering the options-struct
   question below; legal only before the first cursor is opened. */
int32_t     mfdb_configure_cursors(int32_t h, uint32_t capacity, int64_t idle_timeout_ms);

/* Build metadata, so a host can refuse a library it was not compiled against. */
const char *mfdb_version(void);
```

Ten functions. Cursors are *not* in it, and §6's C API line — "open/close,
command exec, cursor iteration, error reporting" — is overruled on that one
word: a cursor here is a `getMore` command, and a typed iterator beside
`mfdb_command` would be a second command layer to keep in step with the first,
which is the thing D1's seam exists to avoid. Error reporting splits in two and
that split is the design: a *MongoDB* error is `ok: 0` with a code inside the
reply document, exactly as it is over the wire, and `mfdb_error` reports only the
failures that have no reply — a bad handle, a malformed document, an engine that
could not open.

## 4. Refused rather than half-implemented

- **`mfdb_kill`** — `wasm.zig` has it so a browser lesson can perform a crash.
  In a C library, abandoning the engine without `deinit` is a leak an embedder
  cannot want, and `_exit(2)` is the honest way to produce the same event.
- **A typed cursor, a typed CRUD layer, and a BSON builder.** Three things a
  host can do better than this library can guess, and each is a second surface
  that would drift from `dispatch`.
- **Anything that hands out engine internals.** `mfdb_stats` in `wasm.zig`
  reports `slab_stats` because a tutorial teaches the storage layer;
  `serverStatus`, `dbStats` and `collStats` are commands, and a C host reaches
  them through `mfdb_command` like every other client.
- **A thread-safe handle.** Named in §1 and declined for one reason worth
  keeping: making it safe means the reply can no longer be borrowed, which turns
  every call into an allocation the caller must free, and that is a different API
  rather than the same one with a mutex.

## 5. The gate

`C smoke tests` is what §3's row says, and a smoke test is not enough for the
one risk this row actually carries — a body rendered one step earlier than
`wire.finish` renders it. So the gate is two things:

1. **`tests/capi/diff.c`** — the shape of `tests/wasm/wire-diff.js`, in C: send
   the same command documents through `mfdb_command` and to
   `zig-out/bin/multiforadb` over a socket, and compare the reply **body**
   byte-for-byte, masking `cursor.id` while asserting it differs. The command
   list is A8's 24 plus the rows this API adds: an insert with an inlined
   `documents` array, a `find`/`getMore` pair, a `w: 0` write, and an error
   reply.
2. **`tests/capi/smoke.c`** — lifecycle and the contracts a diff cannot see: a
   handle survives close/reopen with its documents, `mfdb_reply` is invalidated
   by the next call (checked by keeping a copy), a TTL index expires only after
   `mfdb_sweep_ttl`, and `mfdb_error` names the failure for a bad handle and a
   truncated document. `tests/wasm/smoke.js`'s TTL block is the shape to port;
   the cursor half of it can only assert that a live cursor is *not* reaped
   until the options question below is settled, since reaching the reaping path
   needs an idle timeout the host can shorten.

Both compiled by `build.zig` against the installed header and run by
`zig build test`, on the pattern the wasm step already establishes: a module of
its own so the C root cannot reach `server.zig`, and a step that depends on the
library artifact so a stale one is unrepresentable.

Mutation checks, per ground rule 2: remove the `Reply.reset` between commands
and the diff must go red on the second command; drop `mfdb_sweep_ttl`'s call
into the engine and the smoke test's TTL case must fail rather than pass on a
sweep that happened for another reason.

## 6. What this review does not settle — answered on the way through

*Written before the code, as D8 requires; this section is what building it
settled, appended rather than folded in, so the four open questions still read
as open questions and the answers as answers.*

- **Linkage and distribution.** Static, shared, or both, and whether the header
  is generated or hand-written. Hand-written is the recommendation — ten
  functions, and a generated header would be the only generated file in the
  repository — but it is a maintenance claim rather than a measurement.
- **Whether `mfdb_open` grows an options struct.** `--ttl-sweep-secs` and the
  cursor bounds are `main.zig`'s CLI today and the engine's defaults otherwise;
  a host that wants `--max-open-cursors` has no way to say so. An options struct
  is an ABI commitment, which is exactly the kind of thing to decide once.
- **What `mfdb_version` reports** — the repository version, the wire version, or
  the reported MongoDB version (4.4.0). A host refusing an incompatible library
  needs the first; a host deciding which commands to send needs the third.
- **Whether the reported version should stay 4.4.0 here.** Over TCP it is what
  makes drivers skip features this server lacks. An embedder has no driver doing
  that reasoning for it.

### The answers

- **Linkage:** static, header hand-written. An embedded database is linked into
  its host rather than shipped beside it, and the recommendation above held.
  `zig build capi` produces `zig-out/lib/libmultiforadb.a` and installs
  `include/multiforadb.h`; `zig build` is unchanged and still produces only the
  server.
- **The options struct: no**, and this is the one answered differently from
  either option offered. `mfdb_configure_cursors(h, capacity, idle_timeout_ms)`
  is the narrower shape — it covers the pair a host actually needs, commits to no
  struct layout in the ABI, and can be joined by a second call later without
  breaking the first. It also earns its place in the gate: with the timeout set
  to a millisecond, `tests/capi/smoke.c` reaches the reaping half of
  `mfdb_sweep_cursors`, which no other harness in this repository can.

  It refuses with `CursorsOpen` rather than calling `reconfigure_cursors` with a
  cursor live. **Mutation-checked, and it is the sharpest check here**: remove
  the guard and the gate does not fail, it *dies* — the engine's always-on assert
  aborts the host process. A library that aborts its host over an argument is not
  an acceptable answer, and an assert is exactly what an embedder cannot catch.
- **`mfdb_version` reports the library's version.** A host refusing a library it
  was not built against needs that one; a host deciding which commands to send
  asks `buildInfo`, like every other client. Answering both with one string is
  how a host ends up comparing the wrong one.
- **4.4.0 stays.** It is what makes a driver skip features this engine lacks, the
  three front-ends must not disagree about what the engine is, and an embedder
  that wants to reason about it has `buildInfo`. Changing it is a decision about
  the engine and not about this row.

### And what the gate cost on its first run

**The server defaults to `--repl-set multifora`.** `tests/capi/diff.c` spawned it
with no flag, so every reply carried `$clusterTime` and `operationTime`, and all
24 comparisons came out exactly 125 bytes apart. Both sides run standalone now —
which is not a way of making the test easier: `add_cluster_time` returns early
with no set name, so there is then nothing volatile in a reply at all and the
comparison is against the bytes rather than against a mask. `tests/wasm/wire-diff.js`
passes `--repl-set ""` for the same reason and its comment says so; reading it
first would have saved a run.

24 commands, every reply body byte-identical, one `cursor.id` masked and asserted
to differ. Mutation-checked: render the body from `pairs[1..]` and all 24 red.
