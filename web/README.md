# The browser playground

MultiforaDB compiled to `wasm32-wasi` and driven from a tab: a tutorial where every
lesson runs the real engine, and every lesson asks you to write something.

It exists because the engine's most interesting properties are the least visible
ones. Reading that recovery is *image + replay(seq > watermark)* is not the same as
killing a database mid-write and watching twenty acknowledged documents come back.
That lesson needs no server, and it is the one a hosted playground cannot offer.

```
zig build tutorial                    # builds the module, serves it, opens a browser
zig build tutorial -- --port 9000     # when 8000 is taken
```

That is the whole thing. The step depends on `zig build wasm`, so the module is
never stale, and it serves through `tools/serve.zig` — Zig, not `python3 -m
http.server`, so it needs nothing that building the database did not already need.

A server is required at all because the tutorial cannot be opened over `file://`:
ES modules and `WebAssembly.compileStreaming` both need real HTTP responses, and the
module needs `Content-Type: application/wasm` specifically. Serve it as
`application/octet-stream` and the page fails inside a worker with nothing on screen
to explain why, which is why that content type has a test.

To build the module without serving anything:

```
zig build wasm                        # -> web/public/multiforadb.wasm
```

## What is actually running

`commands.dispatch` has always been bytes in, bytes out — it takes a parsed
`wire.Message`, fills a `wire.Reply`, and knows nothing about sockets. `src/server.zig`
is only the part that reads those bytes off TCP, and PLAN D1 has insisted since the
beginning that it stay a thin front-end so a C API could be added beside it.
`src/wasm.zig` is that second front-end, reached early.

So the playground is not a model of the database. It is the database, with the socket
taken off, and the gate below is what holds that claim to account.

```
browser tab                                  the engine
┌──────────────┐   postMessage  ┌───────────────────────────────────┐
│ ui.js        │ ─────────────► │ worker.js                         │
│  lessons     │                │   the learner's snippet runs here │
│  wire pane   │ ◄───────────── │   shell.js  → wire.js → engine.js │
└──────────────┘   output       │   wasi.js   ← fs-memory.js        │
                                └───────────────────────────────────┘
                                             multiforadb.wasm
```

The tutorial advertises a replica set (`--repl-set`'s own default, `multifora`) and
that is not cosmetic. Under PLAN amendment A9 a node advertising no set refuses the
set-only surface: `txnNumber` is 20, `$changeStream` is 40573. Opening with `""` cost
the playground transactions, retryable writes and change streams — three shipped
milestones the old curriculum described as missing because it could not reach them.

The learner's code runs **in the worker**, next to the engine, not on the main
thread. Putting only the engine in the worker would make every call cross a
`postMessage` boundary and turn `db.users.insertOne(doc)` into
`await db.users.insertOne(doc)`, spreading `await` through every example for reasons
that have nothing to do with MongoDB.

## Files

| | |
|---|---|
| `src/wasi.js` | A WASI preview1 shim. Exactly the 27 imports the module asks for, taken from `WebAssembly.Module.imports()` rather than guessed. Eight are stubs the engine never calls; each records itself so the claim stays checkable. |
| `src/fs-memory.js` | The volatile backend, in a `Uint8Array`. States the contract both backends implement. |
| `src/fs-opfs.js` | The durable backend, over OPFS sync access handles. What makes a reload survivable. |
| `src/engine.js` | The `mfdb_*` surface with the byte marshalling folded away. |
| `src/worker.js` | Owns the engine and runs snippets. |
| `src/wire.js` | OP_MSG framing and hexdump. |
| `src/shell.js` | A mongosh-shaped façade. Thin on purpose: `db.users.insertOne(doc)` is `{insert: "users", documents: [doc]}` and nothing else. Also `shell.session()` — an `lsid`, a transaction number, and the rules about which statement carries which — and `collection.watch()`. |
| `src/sandbox.js` | What a snippet can see, and how it is compiled. Shared by the worker and the curriculum gate, so the gate grades the sandbox that ships. |
| `src/ui.js`, `src/app.css` | The page. |
| `lessons/index.js` | The curriculum, as data. |
| `vendor/bson.mjs` | The official `bson` package, 7.3.1 — the same codec the pinned `mongodb@7.5.0` driver in `tests/e2e/` uses. The gates import it from here rather than from `tests/e2e/node_modules`, so they run without an `npm install`. |
| `tools/` | The gates below. |
| `../tools/serve.zig` | The static server behind `zig build tutorial`. Its `resolve` and content-type tests run in `zig build test`. |

## Gates

Run from the repository root, with `zig build && zig build wasm` first.

```
node web/tools/smoke.js       # the module, under Node's own WASI
node web/tools/shim-test.js   # the module, under the shim that actually ships
node web/tools/wire-diff.js   # the reply bytes, against a real TCP server
node web/tools/lessons-test.js         # every lesson, start to finish
node web/tools/lessons-test.js crash   # one lesson, by id
```

**`lessons-test.js` is the one that keeps the tutorial honest.** For each lesson it
runs the starter, runs the solution, and asserts four things: the starter does not
error, the solution does not error, the check passes the solution, and — the one that
matters most — the check *rejects* the starter. A check already satisfied by the code
the reader was handed makes the task decoration.

It found seven real problems on its first run, including a lesson whose premise was
wrong: `batchSize` on `find` bounds the first batch only, so draining nine documents
"in pages of two" took two round trips rather than five, and the lesson claimed
otherwise. It also caught a lesson asserting that `resumeAfter` replays through
`getMore`; the replay arrives in the reply that *opens* the stream.

The tutorial that shipped before this gate told readers that transactions, change
streams, authentication and collation were unimplemented. All four had shipped.

**`wire-diff.js` is the one that matters.** It sends the same 24 command documents to
the wasm engine and to `zig-out/bin/multiforadb` over a socket, and compares the
reply **frames** — header, flag word, section kind, and BSON down to field order.
Comparing decoded fields would prove nothing; two implementations can agree on
`{ok: 1}` and disagree about everything else.

Both sides run as standalones (`--repl-set ""`), and not to make the test easier:
`add_cluster_time` returns early when `repl_set == null`, so a standalone reply
carries no timestamp and there is nothing volatile left to mask.

One field is masked, and it is the one that must **not** match. `cursor.Store.init`
mixes a random nonce into every cursor id so a stale `getMore` cannot address a
recycled slot and read another client's cursor; two processes agreeing on a live
cursor id would mean that nonce was not random. So the harness masks it *and*
asserts the two ids differed, which is why the mask cannot hide a broken nonce.

`smoke.js` exists alongside `shim-test.js` on purpose: it runs the module against a
WASI implementation nobody here wrote, so a failure that appears only under
`src/wasi.js` is known to be the shim's fault rather than the engine's. That
argument is about the WASI layer, so that is the only layer it replaces — both go
through the same `Engine` in `src/engine.js`, which takes the WASI implementation
as an option.

## Progress, and the reload

Progress lives in `localStorage`, and that is a correctness requirement rather than a
convenience: the crash lesson tells the reader to reload the page, and a tutorial that
forgets where you were when you follow its own instruction is worse than one with no
progress at all. Each lesson is one of three states — not passed, passed with the
solution revealed, passed unaided — and the bar counts only the last. Revealing a
solution does not become a pass by running it afterwards, because it was not one.

A lesson is also addressable: `#crash` opens that lesson, so a link into the tutorial
lands where it says it does.

## One thing the shim owed

A change stream's `getMore` with nothing new to report is the only place the engine
waits, and waiting is `poll_oneoff` — which `src/wasi.js` stubbed. The cost was a
hundred `unsupported` warnings per idle poll and a busy-spin against an errno, and
`shim-test.js` missed it because it never polled an idle stream: its claim that no
unsupported import is ever called was true only of the paths it walked.

`poll_oneoff` now answers the clock subscription as already elapsed, which is the
honest answer in a tab — a single-threaded page cannot produce an event while the
module holds the thread, so there is nothing to wait *for*, and sleeping would freeze
the page and still find nothing. `shim-test.js` walks that path now, and the
assertion was mutation-checked: restore the stub and it fails.

## Persistence

The database lives in the Origin Private File System and survives closing the tab.
Write documents, reload the page, and they are still there — recovered by the engine
the same way it recovers from a crash, since a reload *is* the colder case: the
worker is destroyed, the module is recompiled, and the engine opens from scratch
over the two files that survived.

Two backends implement one contract:

```
static async open(paths)                 acquire; the only async step
has is_dir mkdir create remove size      synchronous, callable mid-wasm-call
truncate read write flush list
wipe close                               lifecycle
```

The synchronous half is forced: `wasi.js` answers `fd_pread` while the wasm module
is mid-call, and there is nowhere to await. `FileSystemSyncAccessHandle` provides
exactly that — but every step that *obtains* one is async, which is why acquisition
is a separate phase and not a comment. `open()` takes every path the engine will
name and holds a handle for each before the module is instantiated. That is
affordable because the engine names exactly two files and never renames, never lists
a directory, and only deletes in tests.

A file created during acquisition starts empty, and empty is what the engine already
reads as "not there yet" — `storage.Log.open_mode` writes a fresh header when its
first read returns zero bytes, and `Pager.open` says outright that a zero-length file
is as good as absent. So pre-creating both files needs no bookkeeping to pretend they
are missing.

**It degrades rather than failing.** OPFS needs a worker (it has one) and a secure
context, which `localhost` satisfies; and a sync access handle is exclusive, so a
second tab cannot have one. When acquisition fails the tutorial falls back to the
in-memory backend, the indicator in the masthead turns amber and reads *in memory*,
and its tooltip says why. Measured, not assumed: a second tab reports
`NoModificationAllowedError` and keeps working without persistence.

**The browser target is still a demonstration surface, not a deployment.** OPFS makes
a reload survivable; it is not a durability guarantee, and PLAN amendment A8 should be
read before anyone treats it as one.

## The one thing the engine needed

The port added a second backing to `src/pager.zig` (`mmap` | `buffer`) and changed
almost nothing else. One real bug surfaced, and only under the new backing: under
`mmap`, a store into a `MAP_SHARED` page is visible to anything that later reads the
file without any `msync`, so the data file's header was legible from the moment it
was written. Under `buffer` an unflushed page has been nowhere but the heap, and a
database created and then killed before its first checkpoint came back as
`error.InvalidDataFile` — which ground rule 4 says must never happen.

`write_header` now flushes. The guard is in `shim-test.js`, not in `pager.zig`: the
test there is vacuous on a native target by its own admission, because under `mmap`
it cannot fail.
