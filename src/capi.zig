//! The C export surface: the engine as a library, on the seam PLAN D1 has kept
//! open since the first commit.
//!
//! The third front-end, and the last row in PLAN §3. `src/server.zig` reads
//! bytes off TCP, `src/wasm.zig` takes them from a browser tab, and this takes
//! them from a caller in the same process. All three call the same
//! `commands.execute`, because a divergence would mean an embedder's answer
//! differs from a driver's, and that is the one thing another front-end must
//! never introduce -- `wasm.zig`'s comment says so from experience, having been
//! two copies of the same thirty statements that had already drifted.
//!
//! The design is `docs/C_API_DESIGN_REVIEW.md`. Two decisions from it shape
//! everything here and are worth repeating where the code is:
//!
//! **A command is a BSON document, not a wire frame.** `wasm.zig` takes a whole
//! OP_MSG frame because its host was already building them for the byte-for-byte
//! diff against TCP. A C caller has no such reason, and making one hand-roll a
//! 21-byte header to say `{ping: 1}` is a worse API than the protocol it hides.
//! So `mfdb_command` takes the document and `wire.Message` is built directly --
//! it is a struct, not a parse result, so this costs one parse and no synthesized
//! header.
//!
//! **A handle is single-threaded and the caller serialises.** One `std.Io`, no
//! fibers, calls on one handle are not reentrant, and the reply is borrowed until
//! the next call on that handle. The contract is stronger than "do not call
//! concurrently": the caller owes *happens-before* between two calls, because
//! `Threaded.global_single_threaded` "does not support concurrency or
//! cancelation" and its primitives are therefore not fences. Any mutex or thread
//! join the caller already has supplies it.
//!
//! **What is genuinely different from the other two front-ends**, and therefore
//! what the gate has to be aimed at: the reply is rendered one step *earlier*
//! than `wire.finish` renders it. `finish` frames the reply; this writes the same
//! `reply.pairs` as a bare document. Same pairs, one fewer wrapper -- and a
//! second renderer is exactly the drift this file's first paragraph forbids, so
//! `tests/capi/diff.c` compares this reply body against a real TCP server's,
//! byte for byte, rather than checking that it says `ok: 1`.
//!
//! Not re-exported from `lib.zig`: it is a build *root*, like `wasm.zig`, and
//! keeping it one is what stops the exports being linked into the server binary
//! that has no use for them.

const std = @import("std");

const assert = @import("assert.zig").assert;
const bson = @import("bson.zig");
const commands = @import("commands.zig");
const cursor = @import("cursor.zig");
const db = @import("db.zig");
const wire = @import("wire.zig");

/// The host's allocator, reached through libc. An embedded library that brought
/// its own arena would be a second heap the host cannot see, account for, or
/// replace -- and the engine allocates per request and per collection, so what
/// it needs is a general-purpose allocator rather than a scheme.
const gpa = std.heap.c_allocator;

/// One `std.Io` for the whole library, and the reason is the threading contract
/// above rather than a limitation: a single-threaded instance makes every
/// concurrency primitive a no-op, which is correct for exactly one caller and
/// wrong for two. A host that wants two opens two handles.
fn engine_io() std.Io {
    return std.Io.Threaded.global_single_threaded.io();
}

/// How many databases one process may hold open at once.
///
/// A number rather than a growable table: the handle is an `int32` a C caller
/// keeps, the slots are the only thing an out-of-range handle can be checked
/// against, and an embedder opening more than sixteen databases in one process
/// is doing something this API should hear about before it supports it.
const max_instances = 16;

/// What `hello` reports as `hosts`, `me` and `primary` under `--repl-set`.
///
/// There is no address to derive: the server takes its own from the socket it
/// bound and there is no socket here. The same value `wasm.zig` advertises, and
/// named in both so the front-ends differ visibly rather than silently.
const advertised = "127.0.0.1:27017";

/// Everything `server.zig` keeps per connection, minus the connection.
const Instance = struct {
    engine: *db.Engine,
    oid_gen: bson.ObjectIdGen,
    server_start: std.Io.Timestamp,
    /// Owned. Empty means standalone, exactly as `--repl-set ""` does.
    repl_set: []u8,
    /// Wraps like the server's. Nothing over this API reads `responseTo`, but
    /// the counter is what `tests/capi/diff.c` compares the two front-ends'
    /// reply bookkeeping with, so it advances on the same rule.
    reply_request_id: u32,
    reply: wire.Reply,
    out: std.ArrayListUnmanaged(u8),
    /// The bytes of this handle's most recent reply, borrowed by the caller
    /// until its next call. Per instance rather than global, unlike `wasm.zig`:
    /// a C host may hold several handles, and one handle's call must not
    /// invalidate another handle's reply.
    reply_bytes: []const u8,
};

var instances: [max_instances]?*Instance = @splat(null);

/// The most recent failure, NUL-terminated for C.
///
/// A fixed buffer rather than a pointer to `@errorName`'s table: the caller gets
/// a `const char *` and the guarantee that it stays readable, and this way that
/// guarantee does not depend on how the compiler happens to lay error names out.
/// Truncation is silent and bounded -- an error name longer than this does not
/// exist in the engine, and a message the caller cannot read is still better
/// than a pointer it cannot trust.
var error_buf: [128]u8 = @splat(0);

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
/// allowed and resolved against the working directory -- `storage.Log.open_mode`
/// and `Pager.open` both do that on a native target, and the absolute-only rule
/// `wasm.zig` carries is WASI's (no cwd to resolve against, only preopened
/// descriptors) rather than the engine's.
///
/// `repl_set` may be null or empty for a standalone. Passing a name is what
/// makes `hello` advertise a set, which is what turns retryable writes and
/// transactions on in a driver -- and over this API, what makes `$clusterTime`
/// appear on every reply.
export fn mfdb_open(path: [*:0]const u8, repl_set: ?[*:0]const u8) i32 {
    clear_error();
    const slot = free_slot() orelse {
        set_error("TooManyInstances");
        return -1;
    };
    const repl: []const u8 = if (repl_set) |r| std.mem.span(r) else "";
    open_instance(slot, std.mem.span(path), repl) catch |err| {
        set_error(@errorName(err));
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
        .reply_bytes = &.{},
    };
    instances[slot] = inst;
}

/// Close cleanly: the engine's `deinit` runs, so the log is flushed and closed
/// and the pager unmaps. The handle is invalid afterwards and its slot is
/// reusable; a reply borrowed from it is not readable afterwards either.
export fn mfdb_close(handle: i32) void {
    const inst = lookup(handle) orelse return;
    inst.engine.deinit();
    gpa.destroy(inst.engine);
    inst.reply.deinit();
    inst.out.deinit(gpa);
    gpa.free(inst.repl_set);
    gpa.destroy(inst);
    instances[@intCast(handle)] = null;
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
/// read with `mfdb_reply` and is a BSON document too -- including when the
/// command failed, because a *MongoDB* failure is `ok: 0` with a code inside
/// that document and not an error of this API's. `mfdb_error` reports only what
/// has no reply at all: a bad handle, a document that will not parse, an engine
/// that could not answer.
///
/// Zero is not returned. `moreToCome` is the one thing that suppresses a reply
/// over the wire, and it is a flag on a frame this API does not accept -- so an
/// unacknowledged write is simply acknowledged here. Nothing is lost: there is
/// no socket to leave an unread reply in, which is the only reason the flag
/// exists.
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
/// valid until the next call on any handle.
export fn mfdb_error() [*:0]const u8 {
    return @ptrCast(&error_buf);
}

fn run_command(inst: *Instance, request: []const u8) ![]const u8 {
    var ctx = commands.Context{
        .gpa = gpa,
        .io = engine_io(),
        .oid_gen = &inst.oid_gen,
        .connection_id = 1,
        .client_desc = "in-process",
        .engine = inst.engine,
        .server_start = inst.server_start,
        .repl_set = if (inst.repl_set.len > 0) inst.repl_set else null,
        .me = advertised,
    };

    // A `Message` without a frame. Everything `parse_msg` would have filled in
    // is either fixed here (`op_code`, no flags, no kind-1 sections) or is the
    // document itself, so building it is the honest operation and synthesizing
    // a 21-byte header to take apart again is not.
    //
    // The arena is the message's own, as `parse` leaves it: `Message.deinit`
    // frees the body document and then the arena, and both must be shaped the
    // way it expects or this leaks one command's worth per call.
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

    // The envelope, shared with the other two front-ends so none of the three
    // can answer the same command differently. Its error is discarded for the
    // same reason `wasm.zig` discards it: there is no connection to name, and a
    // reply that could not be built at all is already reported through
    // `mfdb_error`.
    _ = commands.execute(&ctx, &msg, &inst.reply);

    // Where this front-end stops one step short of `wire.finish`: the same
    // pairs, written as a document rather than framed. `tests/capi/diff.c` is
    // what keeps the two renderings honest.
    inst.out.clearRetainingCapacity();
    try bson.write_doc(inst.reply.pairs.items, gpa, &inst.out);
    inst.reply_request_id +%= 1;
    return inst.out.items;
}

// ---------------------------------------------------------------------------
// What the server's fibers do, and an embedded library's host must
// ---------------------------------------------------------------------------

/// Expire documents under TTL indexes, then do what `ttl_monitor` does after its
/// own sweep. Returns how many documents were removed, or -1.
///
/// **The server's two monitors are fibers, not engine state** -- `ttl_monitor`
/// and `cursor_monitor` are spawned into the connection group (server.zig:70,
/// :76) and nothing under `dispatch` calls either sweep. A library that only
/// forwarded commands would therefore answer `ok: 1` to a `createIndexes` naming
/// `expireAfterSeconds` and then never expire anything. The host drives them
/// because the alternative is a library that starts a thread behind its host's
/// back.
///
/// The clock is read here rather than taken as an argument. A caller-supplied
/// `now_ms` is the more testable shape and it is the one thing on this surface
/// that could make an embedder delete documents a server would have kept.
export fn mfdb_sweep_ttl(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(engine_io(), .real).toMilliseconds();
    const deleted = inst.engine.ttl_sweep(now_ms) catch |err| {
        set_error(@errorName(err));
        return -1;
    };
    maintain(inst);
    return @intCast(@min(deleted, std.math.maxInt(i32)));
}

/// Reap cursors nobody has touched for the registry's idle timeout. Returns how
/// many were reclaimed, or -1. Zero is an answer: a database with no idle cursor
/// swept correctly.
export fn mfdb_sweep_cursors(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(engine_io(), .real).toMilliseconds();
    const reaped = inst.engine.cursors.sweep(engine_io(), now_ms);
    return @intCast(@min(reaped, std.math.maxInt(i32)));
}

/// Abort transactions left open past the lifetime limit and reap idle sessions.
/// Returns how many transactions were aborted, or -1. Zero is an answer.
///
/// **A host that never calls this grows a file.** An open transaction pins a
/// slab snapshot, and a pinned snapshot stops reclamation freeing anything a
/// version it might read lives in -- so a client that opens one and goes away
/// costs disk until something ends it. The server ends it on a timer fiber;
/// this handle has no fibers, so it is the host's to drive, exactly as
/// `mfdb_sweep_ttl` and `mfdb_sweep_cursors` are. Once a minute is ample: the
/// limit itself is sixty seconds.
export fn mfdb_sweep_sessions(handle: i32) i32 {
    const inst = enter(handle) orelse return -1;
    const now_ms = std.Io.Timestamp.now(engine_io(), .real).toMilliseconds();
    const aborted = inst.engine.sessions.abort_expired_transactions(engine_io(), now_ms);
    _ = inst.engine.sessions.sweep(engine_io(), now_ms);
    return @intCast(@min(aborted, std.math.maxInt(i32)));
}

/// Publish a checkpoint now. Returns 0, or -1.
///
/// The engine arms one of its own from the log's growth and the dispatch
/// epilogue takes it, so a host never has to call this; it is here because
/// "make everything durable and reclaim the log before I exit" is a thing an
/// embedder legitimately wants to say, and there is no `SIGTERM` handler in a
/// library to say it for them.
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
/// an embedder has no command line, and the review left "does `mfdb_open` grow
/// an options struct" open precisely because that is an ABI commitment. This is
/// the narrower answer: one call for the one pair of knobs a host actually needs
/// -- the registry is what bounds memory, and the timeout is what makes
/// `mfdb_sweep_cursors` observable at all.
///
/// **Legal only before the first cursor is opened**, which is the engine's own
/// rule rather than this API's: `reconfigure_cursors` drops every cursor, and it
/// asserts rather than trusting a comment. Called with cursors open, that assert
/// fires -- so this refuses first and answers `CursorsOpen`, because a library
/// aborting its host's process over an argument is not an acceptable answer.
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

/// What `ttl_monitor` does after its sweep, for the reason `ttl_sweep`'s own
/// comment gives: a TTL-only workload never reaches the threshold checks in
/// `upsert`, so without this the log grows without bound and nothing reclaims
/// the slab the expired documents left behind. `ttl_sweep` arms both flags when
/// it deleted anything; this takes them.
///
/// A failure is recorded and not returned: the sweep already happened and
/// `remove` logs and syncs before it evicts, so answering -1 would report the
/// wrong event. A non-negative return with a non-empty `mfdb_error` means
/// exactly that -- the sweep worked, the maintenance behind it did not.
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
/// Not the MongoDB version this server reports -- that is 4.4.0, it is what makes
/// a driver skip features this engine lacks, and a host that wants it asks
/// `buildInfo` like every other client. Two different questions, and answering
/// them with one string is how a host ends up comparing the wrong one.
export fn mfdb_version() [*:0]const u8 {
    return version;
}

/// Derived, not repeated. This was a second `"0.0.1"` literal, and the release
/// gate that checks the version sites knew nothing about it -- so `mfdb_version`
/// would have kept answering 0.0.1 out of a 0.0.2 library, which is exactly the
/// question a host asks it in order to refuse a mismatch.
const version: [*:0]const u8 = commands.multifora_version;

comptime {
    // The handle is an `int32` in the header and an index into `instances`
    // here; a capacity past `maxInt(i32)` would make `@intCast(slot)` a lie.
    assert(max_instances <= std.math.maxInt(i32));
    // `cursor.default_idle_timeout_ms` is what a host gets without calling
    // `mfdb_configure_cursors`, and the doc comment there says ten minutes.
    assert(cursor.default_idle_timeout_ms == 10 * 60 * 1000);
}
