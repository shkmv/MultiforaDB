//! The WebAssembly export surface: the engine with the socket taken off.
//!
//! `commands.dispatch` has always been bytes in, bytes out -- it takes a parsed
//! `wire.Message` and fills a `wire.Reply`, and nothing in it knows what a
//! socket is. `src/server.zig` is the part that reads those bytes off TCP, and
//! PLAN D1 has insisted since the beginning that it stay a thin front-end so a C
//! API could be added beside it. This file is that second front-end, reached
//! early: it hands the same bytes to the same dispatcher from a browser tab.
//!
//! Deliberately not re-exported from `lib.zig`. It is a build *root*, not a
//! module, and it must not reach `server.zig`: `std.Io.Threaded` compiles
//! networking out entirely on WASI (`have_networking = ... and native_os !=
//! .wasi`), so a root that pulls the server in does not build for this target at
//! all. Keeping the two roots separate is what makes that a structural fact
//! rather than something to remember.
//!
//! The command path does not re-implement `handle_connection`: it calls the same
//! `commands.execute` and `wire.finish` that `server.zig` calls, because a divergence
//! would mean the module answers differently from the server, and that is the
//! one thing a second front-end must never introduce. It was not hypothetical --
//! while this was two copies of the same thirty statements, they had already
//! drifted on the internal-error text and on `Context.me`.
//!
//! What is left here is what genuinely differs: no socket, no connection to name
//! in a log line, a borrowed-reply contract instead of a write, and `last_error`
//! instead of `std.debug.print`. The gate on the rest is a byte-for-byte
//! comparison against a real TCP reply (`tests/wasm/wire-diff.js`), not this
//! comment.
//!
//! **And one thing that differs by omission, which is the harder kind.** Two of
//! the server's behaviours are not the engine's at all: `ttl_monitor` and
//! `cursor_monitor` are fibers `server.zig` spawns into the connection group,
//! and nothing under `dispatch` ever calls either sweep. A second front-end that
//! forwards commands and stops there therefore ships a database where **TTL
//! indexes never expire** and idle cursors are never reclaimed -- with `ok: 1`
//! on the `createIndexes` that asked for the expiry, which is the class of wrong
//! answer amendment A6 exists about. It is a missing caller rather than a
//! missing feature, and `mfdb_sweep_ttl`/`mfdb_sweep_cursors` below are that
//! caller. This file shipped without them and did not say so; the C API review
//! found it by reading `server.zig` rather than by anything going red.

const std = @import("std");
const builtin = @import("builtin");

const assert = @import("assert.zig").assert;
const bson = @import("bson.zig");
const commands = @import("commands.zig");
const db = @import("db.zig");
const wire = @import("wire.zig");

comptime {
    // This root exists for one target family. Building it for anything else
    // silently produces a second, untested copy of the command path.
    assert(builtin.cpu.arch.isWasm());
}

/// `WasmAllocator` is a brk-style bump-and-free allocator over the wasm heap and
/// is only defined for single-threaded builds, which this target is. The engine
/// allocates per request (arenas) and per collection, so a general-purpose
/// allocator is the requirement, not a convenience.
const gpa = std.heap.wasm_allocator;

/// One `std.Io` for the whole module. The engine threads `io` through every
/// layer for file access, timestamps and randomness; on this target there are no
/// threads to schedule, so the single-threaded instance supplies those three and
/// makes every concurrency primitive a no-op.
///
/// The engine's own waits are unreachable rather than deadlocking here: the only
/// `Condition.wait` on the write path is `while (self.committing)` in
/// `Engine.commit`, and with one caller there is never another commit in flight
/// to wait for.
fn engine_io() std.Io {
    return std.Io.Threaded.global_single_threaded.io();
}

/// A host opens one database per module instance -- the simulator re-instantiates
/// the whole module to reopen after a crash, rather than opening a second handle.
/// Four is slack for a caller that does not, and keeps the export surface
/// handle-shaped for the C API it previews.
const max_instances = 4;

/// What `hello` reports as `hosts`, `me` and `primary` when a replica set name is
/// configured.
///
/// There is no real address: nothing can connect to a database living inside a
/// tab. The server derives its own from the address it bound, and this is the
/// value `Context.me` already defaulted to -- named here so the two front-ends
/// differ visibly rather than silently.
const advertised = "127.0.0.1:27017";

/// Everything `server.zig` keeps per connection, minus the connection.
const Instance = struct {
    engine: *db.Engine,
    oid_gen: bson.ObjectIdGen,
    server_start: std.Io.Timestamp,
    /// Owned. Empty means standalone, exactly as `--repl-set ""` does.
    repl_set: []u8,
    /// Wraps like the server's, so a lesson that shows raw frames shows the
    /// same `responseTo` bookkeeping a driver would see.
    reply_request_id: u32,
    /// Reused across commands, like the server's per-connection reply.
    reply: wire.Reply,
    out: std.ArrayListUnmanaged(u8),
};

var instances: [max_instances]?*Instance = @splat(null);

/// The bytes of the most recent reply, borrowed from the instance that produced
/// it. Valid until the next call on that handle -- the same contract a caller of
/// the eventual C API will have, so it is worth establishing now.
///
/// Named for the bytes rather than the reply because `Instance.reply` is the
/// `wire.Reply` these were serialized from, and the two are a step apart.
var reply_bytes: []const u8 = &.{};

/// The name of the error the most recent call failed with.
///
/// Returned out of band rather than as an errno: the useful thing to show a
/// learner is `error.DatabaseTooLarge` or `error.InvalidLog`, and mapping those
/// onto small integers throws away the only part worth reading.
var last_error: []const u8 = "";

/// The reactor entry point, and empty on purpose.
///
/// A WASI host will not service a single import until it has been told the
/// instance is live -- Node answers `wasi.start() has not been called` and a
/// browser shim has the same problem -- and the symbol it looks for under the
/// reactor exec model is this one. `wasm-ld` also refuses to link without it.
///
/// Nothing here needs initializing. Zig's own `start.zig` exports `_initialize`
/// only when the root declares `main` (start.zig:58) and all its version does is
/// call it, so defining it here gives up nothing: this root has no `main`, no
/// global constructors, and no preopen table to discover -- `std.Io.Dir.cwd()` on
/// WASI is the fixed handle 3, whatever the host mounted first.
export fn _initialize() void {}

// ---------------------------------------------------------------------------
// Memory, for the host to marshal through
// ---------------------------------------------------------------------------

export fn mfdb_alloc(len: usize) ?[*]u8 {
    const buf = gpa.alloc(u8, len) catch return null;
    return buf.ptr;
}

export fn mfdb_free(ptr: [*]u8, len: usize) void {
    gpa.free(ptr[0..len]);
}

export fn mfdb_reply_ptr() [*]const u8 {
    return reply_bytes.ptr;
}

export fn mfdb_reply_len() usize {
    return reply_bytes.len;
}

export fn mfdb_error_ptr() [*]const u8 {
    return last_error.ptr;
}

export fn mfdb_error_len() usize {
    return last_error.len;
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

/// Open a database and return its handle, or -1.
///
/// `path` must be absolute. Both `storage.Log.open_mode` and `Pager.open`
/// resolve a relative path against the working directory, and WASI has no
/// working directory to resolve against -- it has preopened descriptors. Passing
/// `/db/multiforadb.log` takes the leading-slash short-circuit in both and never
/// reaches `std.process.currentPathAlloc`.
export fn mfdb_open(
    path_ptr: [*]const u8,
    path_len: usize,
    repl_ptr: [*]const u8,
    repl_len: usize,
) i32 {
    last_error = "";
    const slot = free_slot() orelse {
        last_error = "TooManyInstances";
        return -1;
    };
    const path = path_ptr[0..path_len];
    if (path.len == 0 or path[0] != '/') {
        last_error = "PathNotAbsolute";
        return -1;
    }
    open_instance(slot, path, repl_ptr[0..repl_len]) catch |err| {
        last_error = @errorName(err);
        return -1;
    };
    return @intCast(slot);
}

fn open_instance(slot: usize, path: []const u8, repl_set: []const u8) !void {
    const inst = try gpa.create(Instance);
    errdefer gpa.destroy(inst);

    const engine_box = try gpa.create(db.Engine);
    errdefer gpa.destroy(engine_box);
    engine_box.* = try db.Engine.open(gpa, engine_io(), path);
    errdefer engine_box.deinit();

    const repl_owned = try gpa.dupe(u8, repl_set);
    errdefer gpa.free(repl_owned);

    inst.* = .{
        .engine = engine_box,
        .oid_gen = bson.ObjectIdGen.init(engine_io()),
        .server_start = std.Io.Timestamp.now(engine_io(), .real),
        .repl_set = repl_owned,
        .reply_request_id = 1,
        .reply = wire.Reply.init(gpa),
        .out = .empty,
    };
    instances[slot] = inst;
}

/// Close cleanly: the engine's `deinit` runs, so the log is flushed and closed
/// and the pager unmaps.
export fn mfdb_close(handle: i32) void {
    const inst = lookup(handle) orelse return;
    inst.engine.deinit();
    gpa.destroy(inst.engine);
    release(handle, inst);
}

/// Abandon the instance without closing anything: no `deinit`, no flush, no
/// unmap. The in-process equivalent of `kill -9`.
///
/// This exists so the recovery lesson is something a learner performs rather
/// than something they read about. It leaks the engine on purpose -- the point
/// is that nothing on the way out gets a chance to make anything durable, so
/// reopening the same files has to reconstruct the database from the checkpoint
/// plus `replay(seq > watermark)` or not at all.
export fn mfdb_kill(handle: i32) void {
    const inst = lookup(handle) orelse return;
    release(handle, inst);
}

fn free_slot() ?usize {
    for (instances, 0..) |inst, i| {
        if (inst == null) return i;
    }
    return null;
}

fn lookup(handle: i32) ?*Instance {
    if (handle < 0 or handle >= max_instances) return null;
    return instances[@intCast(handle)];
}

/// Drop the slot and everything the instance owns *except* the engine, which the
/// two callers treat differently: `mfdb_close` deinits it first, `mfdb_kill`
/// deliberately does not.
fn release(handle: i32, inst: *Instance) void {
    assert(handle >= 0 and handle < max_instances);
    inst.reply.deinit();
    inst.out.deinit(gpa);
    gpa.free(inst.repl_set);
    gpa.destroy(inst);
    instances[@intCast(handle)] = null;
    reply_bytes = &.{};
}

// ---------------------------------------------------------------------------
// The command path
// ---------------------------------------------------------------------------

/// Run one wire message and return its reply length, or -1.
///
/// Zero is a success, not an empty failure: a request with `moreToCome` set is
/// fire-and-forget and the server suppresses its reply, so the command ran and
/// there is nothing to read. The host must distinguish 0 from -1 for
/// unacknowledged writes to behave as they do over TCP.
export fn mfdb_dispatch(handle: i32, req_ptr: [*]const u8, req_len: usize) i32 {
    const inst = enter(handle) orelse return -1;
    return produce(run_command(inst, req_ptr[0..req_len]));
}

/// Begin a call: clear what the last one left behind and resolve the handle.
///
/// Every export starts this way, and the three that did it inline had three copies
/// of the same error protocol to keep in step.
fn enter(handle: i32) ?*Instance {
    last_error = "";
    reply_bytes = &.{};
    const inst = lookup(handle) orelse {
        last_error = "BadHandle";
        return null;
    };
    return inst;
}

/// Publish bytes for the host to read, or record why there are none. The length
/// doubles as the status: negative is failure, and zero is a real answer.
fn produce(result: anyerror![]const u8) i32 {
    const bytes = result catch |err| {
        last_error = @errorName(err);
        return -1;
    };
    reply_bytes = bytes;
    return @intCast(bytes.len);
}

fn run_command(inst: *Instance, request: []const u8) ![]const u8 {
    var ctx = commands.Context{
        .gpa = gpa,
        .io = engine_io(),
        .oid_gen = &inst.oid_gen,
        .connection_id = 1,
        .client_desc = "127.0.0.1:0",
        .engine = inst.engine,
        .server_start = inst.server_start,
        .repl_set = if (inst.repl_set.len > 0) inst.repl_set else null,
        .me = advertised,
    };

    var msg = try wire.Message.parse(gpa, request);
    defer msg.deinit();

    // Reused across commands rather than built per call, like the server's
    // per-connection reply: `reset` keeps the arena's pages instead of handing
    // them back and asking for fresh ones on every command.
    inst.reply.reset();

    // The envelope, shared with src/server.zig so the two front-ends cannot answer
    // the same command differently. The error is discarded rather than logged:
    // there is no connection to name, and the caller already gets it through
    // `last_error` if the reply could not be built at all.
    _ = commands.execute(&ctx, &msg, &inst.reply);

    if (!try wire.finish(gpa, &msg, &inst.reply, inst.reply_request_id, &inst.out)) {
        // `moreToCome`: the command ran and there is deliberately no reply.
        return &.{};
    }
    inst.reply_request_id +%= 1;
    return inst.out.items;
}

// ---------------------------------------------------------------------------
// The monitors, which the host drives here
// ---------------------------------------------------------------------------

/// Expire documents under TTL indexes and then do what `ttl_monitor` does after
/// its own sweep. Returns how many documents were removed, or -1.
///
/// Why this is an export at all is in the module comment: there are no fibers
/// under `global_single_threaded`, so the sweep has no caller unless the host is
/// one. *When* to call it is the host's policy and deliberately not this file's
/// -- `tests/sim/vopr.js` sweeps as one of its operations, which is the
/// server's timer at a coarser granularity.
///
/// The clock is read here rather than taken as an argument. A host-supplied
/// `now_ms` is the more testable shape and it is the one thing that could make
/// this front-end delete documents the server would have kept, which is the
/// divergence the whole file exists to avoid.
export fn mfdb_sweep_ttl(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(engine_io(), .real).toMilliseconds();
    const deleted = inst.engine.ttl_sweep(now_ms) catch |err| {
        last_error = @errorName(err);
        return -1;
    };
    maintain(inst);
    // A count, not a status. Saturating is what a 32-bit return can honestly do
    // with a number it cannot represent; the alternative is a `@intCast` that
    // panics in a safe build on a database nobody has built yet.
    return @intCast(@min(deleted, std.math.maxInt(i32)));
}

/// Reap cursors nobody has touched for the store's idle timeout. Returns how
/// many were reclaimed, or -1.
///
/// Zero is an answer and not a failure, exactly as it is for `mfdb_dispatch`'s
/// empty reply: an engine with no idle cursors swept correctly.
export fn mfdb_sweep_cursors(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(engine_io(), .real).toMilliseconds();
    const reaped = inst.engine.cursors.sweep(engine_io(), now_ms);
    return @intCast(@min(reaped, std.math.maxInt(i32)));
}

/// What `ttl_monitor` does after its sweep, for the reason `ttl_sweep`'s own
/// comment gives: a TTL-only workload never reaches the threshold checks in
/// `upsert`, so without this the log grows without bound and nothing reclaims
/// the slab the expired documents left behind. `ttl_sweep` arms both flags when
/// it deleted anything; this is what takes them.
///
/// A failure is recorded and not returned. The sweep already happened and its
/// deletes are already durable -- `remove` logs and syncs before it evicts -- so
/// answering -1 would report the wrong event. **A non-negative return with a
/// non-empty `mfdb_error` means exactly this: the sweep worked, the maintenance
/// behind it did not.** The checkpoint is re-armed as the monitor re-arms it,
/// and a failed compaction is left for the next caller to note, also as the
/// monitor leaves it: mirroring is the rule here, not improving.
fn maintain(inst: *Instance) void {
    if (inst.engine.take_checkpoint()) {
        inst.engine.checkpoint() catch |err| {
            last_error = @errorName(err);
            inst.engine.checkpoint_pending.store(true, .release);
        };
    }
    if (inst.engine.take_compact()) {
        inst.engine.compact() catch |err| {
            last_error = @errorName(err);
        };
    }
}

// ---------------------------------------------------------------------------
// The storage-internals surface
// ---------------------------------------------------------------------------

/// Force a checkpoint. Normally the engine decides when to publish one from its
/// compaction threshold; a lesson needs to ask for one at a chosen moment and
/// then look at what changed.
export fn mfdb_checkpoint(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    inst.engine.checkpoint() catch |err| {
        last_error = @errorName(err);
        return -1;
    };
    return 0;
}

/// The engine's own accounting, as a BSON document in the reply buffer.
///
/// Reported rather than computed by the host: `slab_stats` walks every
/// collection under the catalog lock, and a figure the host derived from file
/// sizes instead would drift from what the engine believes the moment
/// compaction moved anything.
export fn mfdb_stats(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    return produce(build_stats(inst));
}

fn build_stats(inst: *Instance) ![]const u8 {
    const s = inst.engine.slab_stats();
    const pairs = [_]bson.Pair{
        .{ .key = "seq", .value = .{ .int64 = @intCast(inst.engine.seq) } },
        .{ .key = "liveBytes", .value = .{ .int64 = @intCast(s.live_bytes) } },
        .{ .key = "deadBytes", .value = .{ .int64 = @intCast(s.dead_bytes) } },
        .{ .key = "slabBytes", .value = .{ .int64 = @intCast(s.slab_bytes) } },
        .{ .key = "reclaimedBytes", .value = .{ .int64 = @intCast(s.reclaimed_bytes) } },
        .{ .key = "freeReadyBytes", .value = .{ .int64 = @intCast(s.free_ready_bytes) } },
        .{ .key = "allocTailBytes", .value = .{ .int64 = @intCast(s.alloc_tail_bytes) } },
        .{ .key = "compactions", .value = .{ .int64 = @intCast(s.compactions) } },
    };
    inst.out.clearRetainingCapacity();
    try bson.write_doc(&pairs, gpa, &inst.out);
    return inst.out.items;
}
