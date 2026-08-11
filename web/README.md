# The browser playground

MultiforaDB compiled to `wasm32-wasi` and driven from a tab: a tutorial where every
lesson runs the real engine.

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

The learner's code runs **in the worker**, next to the engine, not on the main
thread. Putting only the engine in the worker would make every call cross a
`postMessage` boundary and turn `db.users.insertOne(doc)` into
`await db.users.insertOne(doc)`, spreading `await` through every example for reasons
that have nothing to do with MongoDB.

## Files

| | |
|---|---|
| `src/wasi.js` | A WASI preview1 shim. Exactly the 27 imports the module asks for, taken from `WebAssembly.Module.imports()` rather than guessed. Eight are stubs the engine never calls; each records itself so the claim stays checkable. |
| `src/fs-memory.js` | The file system, in a `Uint8Array`. Synchronous because a WASI import must answer while the module is mid-call. |
| `src/engine.js` | The `mfdb_*` surface with the byte marshalling folded away. |
| `src/worker.js` | Owns the engine and runs snippets. |
| `src/wire.js` | OP_MSG framing and hexdump. |
| `src/shell.js` | A mongosh-shaped façade. Thin on purpose: `db.users.insertOne(doc)` is `{insert: "users", documents: [doc]}` and nothing else. |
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
```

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

## Persistence

The file system currently lives in memory, so a reload starts from an empty
database. Phase 2 swaps `fs-memory.js` for an OPFS backend behind the same
interface — no Zig changes — which is what will make the recovery lesson survive a
reload rather than only a crash. The worker and the synchronous interface are
already shaped for it: OPFS sync access handles are worker-only.

**The browser target is a demonstration surface, not a deployment.** Nothing about
it is a durability guarantee. See PLAN amendment A8.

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
