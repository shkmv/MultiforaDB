//! The C export surface: the engine as an in-process library, on the seam
//! PLAN D1 keeps open.
//!
//! This is the third front-end and the last row in PLAN §3. `src/server.zig`
//! reads bytes from TCP, `src/wasm.zig` from a browser tab, and this file from
//! a caller in the same process. All three call `commands.execute`, so a
//! C caller gets the same answer as a driver. `wasm.zig` was once two copies of
//! the same thirty statements, and they had drifted apart.
//!
//! The design is `docs/C_API_DESIGN_REVIEW.md`. Two of its decisions shape this
//! file:
//!
//! A command is a BSON document, not a wire frame. `wasm.zig` takes a whole
//! OP_MSG frame because its host already built frames for the byte-for-byte
//! diff against TCP. A C caller should not have to build a 21-byte header to
//! send `{ping: 1}`. `mfdb_command` takes the document and builds `wire.Message`
//! directly. `Message` is a struct, so this costs one parse and no synthesized
//! header.
//!
//! A handle is single-threaded and the caller serialises calls. Each handle
//! owns a single-threaded `std.Io`. Calls on one handle are not reentrant, and the reply
//! is borrowed until the next call on that handle. The caller must also provide
//! happens-before between two calls, because the single-threaded I/O implementation
//! "does not support concurrency or cancelation" and its primitives are not
//! fences. Any mutex or thread join the caller already has is enough.
//!
//! The difference from the other two front-ends: the reply is rendered one step
//! before `wire.finish`. `finish` frames the reply; this writes the same
//! `reply.pairs` as a bare document. A second renderer can drift, so
//! `tests/capi/diff.c` compares this reply body byte for byte against a real
//! TCP server's.
//!
//! Not re-exported from `lib.zig`: it is a build root, like `wasm.zig`, so the
//! exports are not linked into the server binary.

const std = @import("std");

const assert = @import("assert.zig").assert;
const bson = @import("bson.zig");
const commands = @import("commands.zig");
const cursor = @import("cursor.zig");
const db = @import("db.zig");
const wire = @import("wire.zig");

/// The host's allocator, through libc. A private arena would be a second heap
/// the host cannot see, account for or replace. The engine allocates per
/// request and per collection, so it needs a general-purpose allocator.
const gpa = std.heap.c_allocator;

/// How many databases one process may hold open at once.
///
/// A fixed table, not a growable one: the handle is an `int32` the C caller
/// keeps, and an out-of-range handle is checked against the slots. More than
/// sixteen databases in one process is a use case to discuss before supporting.
const max_instances = 16;

/// What `hello` reports as `hosts`, `me` and `primary` under `--repl-set`.
///
/// There is no address to derive: the server takes its own from the bound
/// socket, and there is no socket here. `wasm.zig` advertises the same value
/// and names it the same way, so the difference from the server is visible.
const advertised = "127.0.0.1:27017";

/// Everything `server.zig` keeps per connection, minus the connection.
const Instance = struct {
    threaded: std.Io.Threaded,
    engine: *db.Engine,
    db_lock: @import("storage.zig").DatabaseLock,
    oid_gen: bson.ObjectIdGen,
    server_start: std.Io.Timestamp,
    /// Owned. Empty means standalone, exactly as `--repl-set ""` does.
    repl_set: []u8,
    /// Wraps like the server's. Nothing over this API reads `responseTo`, but
    /// `tests/capi/diff.c` compares this counter between the two front-ends, so
    /// it advances on the same rule.
    reply_request_id: u32,
    reply: wire.Reply,
    out: std.ArrayListUnmanaged(u8),
    /// The bytes of this handle's most recent reply, borrowed by the caller
    /// until its next call. Per instance, unlike `wasm.zig`: a C host may hold
    /// several handles, and a call on one must not invalidate another's reply.
    reply_bytes: []const u8,
};

const Slot = std.atomic.Value(?*Instance);
var instances: [max_instances]Slot = @splat(Slot.init(null));
var opening: Instance = undefined; // Address-only marker while a slot is reserved.

/// The most recent failure, NUL-terminated for C.
///
/// A fixed buffer instead of a pointer into `@errorName`'s table, so the
/// pointer stays readable regardless of how the compiler lays out error names.
/// Truncation is silent and bounded; no engine error name is this long.
threadlocal var error_buf: [128]u8 = @splat(0);

fn set_error(name: []const u8) void {
    const n = @min(name.len, error_buf.len - 1);
    @memcpy(error_buf[0..n], name[0..n]);
    error_buf[n] = 0;
}

fn clear_error() void {
    error_buf[0] = 0;
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

/// Open a database and return its handle, or -1.
///
/// `path` names the log; the data file is `<path>.data` beside it. Relative is
/// allowed and resolved against the working directory, as `storage.Log.open_mode`
/// and `Pager.open` do on a native target. The absolute-only rule in `wasm.zig`
/// comes from WASI (no cwd, only preopened descriptors), not from the engine.
///
/// `repl_set` may be null or empty for a standalone. A name makes `hello`
/// advertise a set, which enables retryable writes and transactions in a
/// driver and adds `$clusterTime` to every reply.
export fn mfdb_open(path: [*:0]const u8, repl_set: ?[*:0]const u8) i32 {
    clear_error();
    const slot = reserve_slot() orelse {
        set_error("TooManyInstances");
        return -1;
    };
    const repl: []const u8 = if (repl_set) |r| std.mem.span(r) else "";
    open_instance(slot, std.mem.span(path), repl) catch |err| {
        instances[slot].store(null, .release);
        set_error(@errorName(err));
        return -1;
    };
    return @intCast(slot);
}

fn open_instance(slot: usize, path: []const u8, repl_set: []const u8) !void {
    const inst = try gpa.create(Instance);
    errdefer gpa.destroy(inst);
    inst.threaded = .init_single_threaded;
    errdefer inst.threaded.deinit();
    const io = inst.threaded.io();
    const db_lock = try @import("storage.zig").lock_database(io, path, true);
    errdefer db_lock.close(io);

    const engine_box = try gpa.create(db.Engine);
    errdefer gpa.destroy(engine_box);
    engine_box.* = try db.Engine.open(gpa, io, path);
    errdefer engine_box.deinit();

    const repl_owned = try gpa.dupe(u8, repl_set);
    errdefer gpa.free(repl_owned);

    inst.engine = engine_box;
    inst.db_lock = db_lock;
    inst.oid_gen = bson.ObjectIdGen.init(io);
    inst.server_start = std.Io.Timestamp.now(io, .real);
    inst.repl_set = repl_owned;
    inst.reply_request_id = 1;
    inst.reply = wire.Reply.init(gpa);
    inst.out = .empty;
    inst.reply_bytes = &.{};
    instances[slot].store(inst, .release);
}

/// Close cleanly: the engine's `deinit` runs, so the log is flushed and closed
/// and the pager unmaps. The handle is invalid afterwards and its slot is
/// reusable; a reply borrowed from it is not readable afterwards either.
export fn mfdb_close(handle: i32) void {
    const inst = lookup(handle) orelse return;
    inst.engine.deinit();
    inst.db_lock.close(inst.threaded.io());
    inst.threaded.deinit();
    gpa.destroy(inst.engine);
    inst.reply.deinit();
    inst.out.deinit(gpa);
    gpa.free(inst.repl_set);
    gpa.destroy(inst);
    instances[@intCast(handle)].store(null, .release);
}

fn reserve_slot() ?usize {
    for (&instances, 0..) |*slot, i| {
        if (slot.cmpxchgStrong(null, &opening, .acq_rel, .monotonic) == null) return i;
    }
    return null;
}

fn lookup(handle: i32) ?*Instance {
    if (handle < 0 or handle >= max_instances) return null;
    const inst = instances[@intCast(handle)].load(.acquire);
    return if (inst == &opening) null else inst;
}

/// Begin a call: clear what the last one left behind and resolve the handle.
fn enter(handle: i32) ?*Instance {
    clear_error();
    const inst = lookup(handle) orelse {
        set_error("BadHandle");
        return null;
    };
    inst.reply_bytes = &.{};
    return inst;
}

// ---------------------------------------------------------------------------
// The command path
// ---------------------------------------------------------------------------

/// Run one command and return its reply length in bytes, or -1.
///
/// `doc` is a BSON document: the command, its arguments, and `$db`. The reply is
/// read with `mfdb_reply` and is a BSON document too, also when the command
/// failed: a MongoDB failure is `ok: 0` with a code inside that document, not
/// an error of this API. `mfdb_error` reports only failures with no reply: a
/// bad handle, a document that will not parse, an engine that could not answer.
///
/// Zero is not returned. Over the wire only `moreToCome` suppresses a reply,
/// and it is a frame flag this API does not accept, so an unacknowledged write
/// is acknowledged here. The flag exists so no unread reply is left in a
/// socket, and there is no socket here.
export fn mfdb_command(handle: i32, doc: [*]const u8, len: usize) i64 {
    const inst = enter(handle) orelse return -1;
    const bytes = run_command(inst, doc[0..len]) catch |err| {
        set_error(@errorName(err));
        return -1;
    };
    inst.reply_bytes = bytes;
    return @intCast(bytes.len);
}

/// The bytes of this handle's most recent reply. Borrowed: valid until the next
/// call on this handle, and never freed by the caller.
export fn mfdb_reply(handle: i32) ?[*]const u8 {
    const inst = lookup(handle) orelse return null;
    if (inst.reply_bytes.len == 0) return null;
    return inst.reply_bytes.ptr;
}

/// The name of the most recent failure, or an empty string. NUL-terminated, and
/// valid until the next call on this thread.
export fn mfdb_error() [*:0]const u8 {
    return @ptrCast(&error_buf);
}

fn run_command(inst: *Instance, request: []const u8) ![]const u8 {
    var ctx = commands.Context{
        .gpa = gpa,
        .io = inst.engine.io,
        .oid_gen = &inst.oid_gen,
        .connection_id = 1,
        .client_desc = "in-process",
        .engine = inst.engine,
        .server_start = inst.server_start,
        .repl_set = if (inst.repl_set.len > 0) inst.repl_set else null,
        .me = advertised,
    };

    // A `Message` without a frame. Everything `parse_msg` would fill in is
    // either fixed here (`op_code`, no flags, no kind-1 sections) or is the
    // document itself, so there is no header to synthesize and parse again.
    //
    // The arena is the message's own, as `parse` leaves it: `Message.deinit`
    // frees the body document and then the arena. If either is shaped
    // differently, this leaks one command's memory per call.
    var msg: wire.Message = .{
        .arena = std.heap.ArenaAllocator.init(gpa),
        .request_id = inst.reply_request_id,
        .flags = 0,
        .op_code = wire.op_code_msg,
        .body = try bson.Document.parse(gpa, request),
        .seqs = &.{},
    };
    defer msg.deinit();

    inst.reply.reset();

    // The envelope shared with the other two front-ends. Its error is
    // discarded, as in `wasm.zig`: there is no connection to name, and a reply
    // that could not be built is reported through `mfdb_error`.
    _ = commands.execute(&ctx, &msg, &inst.reply);

    // One step short of `wire.finish`: the same pairs, written as a document
    // instead of framed. `tests/capi/diff.c` checks the two renderings match.
    inst.out.clearRetainingCapacity();
    try bson.write_doc(inst.reply.pairs.items, gpa, &inst.out);
    inst.reply_request_id +%= 1;
    return inst.out.items;
}

// ---------------------------------------------------------------------------
// What the server's fibers do, and a C library's host must
// ---------------------------------------------------------------------------

/// Expire documents under TTL indexes, then do what `ttl_monitor` does after its
/// own sweep. Returns how many documents were removed, or -1.
///
/// The server's two monitors are fibers, not engine state: `ttl_monitor` and
/// `cursor_monitor` are spawned into the connection group (server.zig:70, :76),
/// and nothing under `dispatch` calls either sweep. Without this call, a
/// `createIndexes` with `expireAfterSeconds` answers `ok: 1` and nothing ever
/// expires. The host drives the sweep so the library does not start its own
/// thread.
///
/// The clock is read here, not taken as an argument. A caller-supplied `now_ms`
/// is easier to test, but it could make a host delete documents a server
/// would have kept.
export fn mfdb_sweep_ttl(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(inst.engine.io, .real).toMilliseconds();
    const deleted = inst.engine.ttl_sweep(now_ms) catch |err| {
        set_error(@errorName(err));
        return -1;
    };
    maintain(inst);
    return @intCast(@min(deleted, std.math.maxInt(i32)));
}

/// Reap cursors nobody has touched for the registry's idle timeout. Returns how
/// many were reclaimed, or -1. Zero is a valid result: no cursor was idle.
export fn mfdb_sweep_cursors(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(inst.engine.io, .real).toMilliseconds();
    const reaped = inst.engine.cursors.sweep(inst.engine.io, now_ms);
    return @intCast(@min(reaped, std.math.maxInt(i32)));
}

/// Abort transactions left open past the lifetime limit and reap idle sessions.
/// Returns how many transactions were aborted, or -1. Zero is a valid result.
///
/// If the host never calls this, the file grows. An open transaction pins a
/// slab snapshot, and reclamation cannot free anything a version it might read
/// lives in. A client that opens a transaction and goes away costs disk until
/// something ends it. The server does that on a timer fiber; this handle has no
/// fibers, so the host drives it, like `mfdb_sweep_ttl` and
/// `mfdb_sweep_cursors`. Once a minute is enough: the limit is sixty seconds.
export fn mfdb_sweep_sessions(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(inst.engine.io, .real).toMilliseconds();
    const aborted = inst.engine.sessions.abort_expired_transactions(inst.engine.io, now_ms);
    _ = inst.engine.sessions.sweep(inst.engine.io, now_ms);
    return @intCast(@min(aborted, std.math.maxInt(i32)));
}

/// Publish a checkpoint now. Returns 0, or -1.
///
/// The engine arms its own checkpoint from the log's growth and the dispatch
/// epilogue takes it, so a host never has to call this. It exists so a
/// host can make everything durable and reclaim the log before exit; a
/// library has no `SIGTERM` handler to do it.
export fn mfdb_checkpoint(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    inst.engine.checkpoint() catch |err| {
        set_error(@errorName(err));
        return -1;
    };
    return 0;
}

/// Resize the cursor registry and set its idle timeout. Returns 0, or -1.
///
/// The server takes these from `--max-open-cursors` and `--cursor-timeout-ms`;
/// a C library host has no command line. The review left an options struct for
/// `mfdb_open` open because it is an ABI commitment. This call covers the one
/// pair of settings a host needs: the registry size bounds memory, and the
/// timeout is what `mfdb_sweep_cursors` acts on.
///
/// Legal only before the first cursor is opened. That is the engine's rule:
/// `reconfigure_cursors` drops every cursor and asserts none are open. This
/// checks first and answers `CursorsOpen`, so a bad call does not abort the
/// host's process.
export fn mfdb_configure_cursors(handle: i32, capacity: u32, idle_timeout_ms: i64) i32 {
    const inst = enter(handle) orelse return -1;
    if (inst.engine.cursors.live != 0) {
        set_error("CursorsOpen");
        return -1;
    }
    if (capacity == 0) {
        set_error("InvalidCapacity");
        return -1;
    }
    inst.engine.reconfigure_cursors(capacity, idle_timeout_ms) catch |err| {
        set_error(@errorName(err));
        return -1;
    };
    return 0;
}

/// What `ttl_monitor` does after its sweep, for the reason in `ttl_sweep`'s
/// comment: a TTL-only workload never reaches the threshold checks in `upsert`,
/// so without this the log grows without bound and the slab left by expired
/// documents is never reclaimed. `ttl_sweep` arms both flags when it deleted
/// anything; this takes them.
///
/// A failure is recorded, not returned: the sweep already happened, and
/// `remove` logs and syncs before it evicts, so -1 would report the wrong
/// event. A non-negative return with a non-empty `mfdb_error` means the sweep
/// worked and the maintenance after it failed.
fn maintain(inst: *Instance) void {
    if (inst.engine.take_checkpoint()) {
        inst.engine.checkpoint() catch |err| {
            set_error(@errorName(err));
            inst.engine.checkpoint_pending.store(true, .release);
        };
    }
    if (inst.engine.take_compact()) {
        inst.engine.compact() catch |err| {
            set_error(@errorName(err));
        };
    }
}

// ---------------------------------------------------------------------------
// Build metadata
// ---------------------------------------------------------------------------

/// The library's own version, so a host can refuse one it was not built against.
///
/// This is not the MongoDB version the server reports (4.4.0), which makes a
/// driver skip features this engine lacks. A host that wants that one asks
/// `buildInfo` like any other client.
export fn mfdb_version() [*:0]const u8 {
    return version;
}

/// Derived from `commands.multifora_version`. It used to be a separate
/// `"0.0.1"` literal that the release gate did not check, so a 0.0.2 library
/// would have reported 0.0.1.
const version: [*:0]const u8 = commands.multifora_version;

comptime {
    // The handle is an `int32` in the header and an index into `instances`
    // here; a capacity past `maxInt(i32)` would make `@intCast(slot)` overflow.
    assert(max_instances <= std.math.maxInt(i32));
    // `cursor.default_idle_timeout_ms` is what a host gets without calling
    // `mfdb_configure_cursors`, and the doc comment there says ten minutes.
    assert(cursor.default_idle_timeout_ms == 10 * 60 * 1000);
}
