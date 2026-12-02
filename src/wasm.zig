//! The WebAssembly export surface: the engine without a socket.
//!
//! `commands.dispatch` takes a parsed `wire.Message` and fills a `wire.Reply`;
//! nothing in it knows about sockets. `src/server.zig` reads those bytes from
//! TCP, and PLAN D1 requires it to stay a thin front-end so a C API can sit
//! beside it. This file is a second front-end: it hands the same bytes to the
//! same dispatcher from a browser tab.
//!
//! Not re-exported from `lib.zig`. It is a build root, not a module, and it must
//! not import `server.zig`: `std.Io.Threaded` compiles networking out on WASI
//! (`have_networking = ... and native_os != .wasi`), so a root that pulls in the
//! server does not build for this target. Separate roots enforce that.
//!
//! The command path does not re-implement `handle_connection`. It calls the same
//! `commands.execute` and `wire.finish` as `server.zig`, so the module cannot
//! answer differently from the server. When this was two copies of the same
//! thirty statements, they had already drifted on the internal-error text and on
//! `Context.me`.
//!
//! What differs here: no socket, no connection to name in a log line, a
//! borrowed-reply contract instead of a write, and `last_error` instead of
//! `std.debug.print`. The byte-for-byte comparison against a real TCP reply
//! (`tests/wasm/wire-diff.js`) checks the rest.
//!
//! The server also runs two sweeps that are not part of the engine:
//! `ttl_monitor` and `cursor_monitor` are fibers `server.zig` spawns into the
//! connection group, and nothing under `dispatch` calls either. A front-end that
//! only forwards commands therefore never expires TTL indexes and never reclaims
//! idle cursors, while `createIndexes` with an expiry answers `ok: 1`. That is
//! the kind of wrong answer amendment A6 forbids. `mfdb_sweep_ttl` and
//! `mfdb_sweep_cursors` below give the host those calls. This file first shipped
//! without them; the C API review found the gap by reading `server.zig`.

const std = @import("std");
const builtin = @import("builtin");

const assert = @import("assert.zig").assert;
const bson = @import("bson.zig");
const commands = @import("commands.zig");
const db = @import("db.zig");
const wire = @import("wire.zig");

comptime {
    // This root is for wasm only. Built for another target it would be a second,
    // untested copy of the command path.
    assert(builtin.cpu.arch.isWasm());
}

/// `WasmAllocator` is a brk-style bump-and-free allocator over the wasm heap and
/// is only defined for single-threaded builds, which this target is. The engine
/// allocates per request (arenas) and per collection, so it needs a
/// general-purpose allocator.
const gpa = std.heap.wasm_allocator;

/// One `std.Io` for the whole module. The engine threads `io` through every
/// layer for file access, timestamps and randomness; on this target there are no
/// threads to schedule, so the single-threaded instance supplies those three and
/// makes every concurrency primitive a no-op.
///
/// The engine's own waits are unreachable here, so they cannot deadlock: the
/// only `Condition.wait` on the write path is `while (self.committing)` in
/// `Engine.commit`, and with one caller no other commit is ever in flight.
fn engine_io() std.Io {
    return std.Io.Threaded.global_single_threaded.io();
}

/// A host opens one database per module instance. The simulator re-instantiates
/// the whole module to reopen after a crash instead of opening a second handle.
/// Four leaves room for a caller that does open more, and keeps the export
/// surface handle-based like the C API.
const max_instances = 4;

/// What `hello` reports as `hosts`, `me` and `primary` when a replica set name is
/// configured.
///
/// There is no real address: nothing can connect to a database inside a tab.
/// The server derives its own from the address it bound. This is the default of
/// `Context.me`, named here so the difference between the front-ends is visible.
const advertised = "127.0.0.1:27017";

/// Everything `server.zig` keeps per connection, minus the connection.
const Instance = struct {
    engine: *db.Engine,
    oid_gen: bson.ObjectIdGen,
    server_start: std.Io.Timestamp,
    /// Owned. Empty means standalone, exactly as `--repl-set ""` does.
    repl_set: []u8,
    /// Wraps like the server's, so raw frames carry the same `responseTo`
    /// values a driver sees.
    reply_request_id: u32,
    /// Reused across commands, like the server's per-connection reply.
    reply: wire.Reply,
    out: std.ArrayListUnmanaged(u8),
};

var instances: [max_instances]?*Instance = @splat(null);

/// The bytes of the most recent reply, borrowed from the instance that produced
/// it. Valid until the next call on that handle, the same contract as the C API.
///
/// Named for the bytes because `Instance.reply` is the `wire.Reply` these were
/// serialized from.
var reply_bytes: []const u8 = &.{};

/// The name of the error the most recent call failed with.
///
/// Returned out of band instead of as an errno: the error name
/// (`error.DatabaseTooLarge`, `error.InvalidLog`) is the useful part, and a
/// small integer would lose it.
var last_error: []const u8 = "";

/// The reactor entry point. Empty on purpose.
///
/// A WASI host services no import until it is told the instance is live (Node
/// answers `wasi.start() has not been called`, and browser shims behave the
/// same). Under the reactor exec model it looks for this symbol. `wasm-ld` also
/// refuses to link without it.
///
/// Nothing needs initializing. Zig's `start.zig` exports `_initialize` only when
/// the root declares `main` (start.zig:58), and its version only calls `main`.
/// This root has no `main`, no global constructors and no preopen table to
/// discover: `std.Io.Dir.cwd()` on WASI is the fixed handle 3, whatever the host
/// mounted first.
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
/// working directory, only preopened descriptors. Passing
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
/// This lets a host exercise crash recovery. It leaks the engine on purpose:
/// nothing on the way out makes anything durable, so reopening the same files
/// must rebuild the database from the checkpoint plus `replay(seq > watermark)`.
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
/// does not.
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
/// Every export starts this way, so the error protocol lives in one place.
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

    // Reused across commands, like the server's per-connection reply: `reset`
    // keeps the arena's pages instead of freeing and reallocating them.
    inst.reply.reset();

    // The envelope, shared with src/server.zig so both front-ends answer a
    // command the same way. The error is not logged: there is no connection to
    // name, and the caller gets it through `last_error` if no reply was built.
    _ = commands.execute(&ctx, &msg, &inst.reply);

    if (!try wire.finish(gpa, &msg, &inst.reply, inst.reply_request_id, &inst.out)) {
        // `moreToCome`: the command ran and has no reply.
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
/// See the module comment for why this is an export: there are no fibers under
/// `global_single_threaded`, so only the host can call the sweep. When to call
/// it is the host's policy. `tests/sim/vopr.js` sweeps as one of its operations,
/// which is the server's timer at a coarser granularity.
///
/// The clock is read here, not taken as an argument. A host-supplied `now_ms`
/// would be easier to test, but it could make this front-end delete documents
/// the server would have kept.
export fn mfdb_sweep_ttl(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(engine_io(), .real).toMilliseconds();
    const deleted = inst.engine.ttl_sweep(now_ms) catch |err| {
        last_error = @errorName(err);
        return -1;
    };
    maintain(inst);
    // A count, not a status. Saturate a value too large for 32 bits; an
    // `@intCast` would panic in a safe build.
    return @intCast(@min(deleted, std.math.maxInt(i32)));
}

/// Reap cursors nobody has touched for the store's idle timeout. Returns how
/// many were reclaimed, or -1.
///
/// Zero is a success, as for `mfdb_dispatch`'s empty reply: there were no idle
/// cursors.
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
/// A failure is recorded, not returned. The sweep already ran and its deletes are
/// durable (`remove` logs and syncs before it evicts), so -1 would report the
/// wrong event. A non-negative return with a non-empty `mfdb_error` means the
/// sweep worked and the maintenance after it failed. As in the monitor, the
/// checkpoint is re-armed and a failed compaction is left for the next caller.
/// This mirrors the monitor exactly.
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
/// compaction threshold; this lets a host take one at a chosen moment and
/// inspect the result.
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
/// Reported by the engine, not computed by the host: `slab_stats` walks every
/// collection under the catalog lock. A figure derived from file sizes would
/// drift from the engine's as soon as compaction moved anything.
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
