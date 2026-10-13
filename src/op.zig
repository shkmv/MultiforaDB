//! In-flight operations, so `currentOp` can name one and `killOp` can end it.
//!
//! The shape is two existing registries taken apart and recombined, because
//! neither of them alone is right for this:
//!
//! - **From `cursor.Store`**: a fixed slot array, a leaf `std.Io.Mutex`, and an
//!   id whose low bits address the slot while the high bits are a random nonce.
//!   The whole id is compared on lookup, so a recycled slot rejects its
//!   predecessor's id -- which is what stops a `killOp` arriving late and
//!   killing whatever took the slot since.
//! - **From `session.Table`**: no eviction. A cursor may be evicted because its
//!   client gets `CursorNotFound` and every driver handles that; an *operation*
//!   may not, because evicting a row would leave `killOp` addressing the wrong
//!   operation, which is the silent-wrong-answer class amendment A6 exists for.
//!
//! And one thing from neither: **a full registry does not fail the command.**
//! `claim` answers null and the command runs untracked. This registry exists to
//! observe work, and an observability structure that can refuse to let work
//! happen has its priorities inverted -- a server that stops serving because it
//! ran out of room to describe what it is serving is worse than one you cannot
//! see into. The untracked case is counted so it is visible rather than silent.
//!
//! **Killing is cooperative and nothing is freed under a running request.**
//! `kill` sets a flag; the operation notices at its next deadline check and
//! unwinds normally, releasing its own slot. This is exactly what
//! `cursor.Store.kill` does with a pinned cursor, and for the same reason:
//! storage freed under the thread using it is a use-after-free, not a kill.
//!
//! Pure, like `cursor.zig` and `session.zig`: `std`, `assert`, and nothing of
//! `db.zig` or `commands.zig`, so an `Engine` can own one with no import cycle.

const std = @import("std");
const assert_mod = @import("assert.zig");
const assert = assert_mod.assert;
const assert_msg = assert_mod.assert_msg;

/// How many operations may be described at once. One connection runs one
/// command at a time, so this is a connection ceiling by another name; the
/// server's own default is the same number.
pub const default_capacity: u32 = 1024;

/// The slot index occupies the low bits of an id, the nonce the rest.
///
/// **The id is an `i32`, and that is a compatibility requirement rather than a
/// size preference.** mongod's `opid` is an int32 and tools handle it as one --
/// including every JavaScript tool, where an int64 opid above 2^53 stops being
/// representable and starts being silently rounded. A first cut of this used a
/// 51-bit nonce and produced `6594783825523425280`, which `mongosh` can print
/// and cannot round-trip.
///
/// Nineteen bits of nonce wrap after half a million operations, so a `killOp`
/// held that long could in principle reach a recycled slot. mongod's opid is a
/// bare incrementing counter with no nonce at all, so this is strictly the
/// safer of the two and the ceiling is the reference's.
const slot_bits: u5 = 12;
const slot_mask: i32 = (@as(i32, 1) << slot_bits) - 1;
const nonce_mask: i32 = std.math.maxInt(i32) >> slot_bits;

pub const max_capacity: u32 = @intCast(slot_mask);

/// The longest namespace an entry records. Past this the name is truncated,
/// which is a display concern and never a correctness one.
pub const max_ns = 120;
/// The longest client description an entry records.
pub const max_client = 64;

/// What kind of work this is, in mongod's vocabulary: `currentOp`'s `op` field
/// is one of these strings and tools filter on it.
pub const Kind = enum {
    command,
    query,
    insert,
    update,
    remove,
    getmore,

    pub fn name(self: Kind) []const u8 {
        return switch (self) {
            .command => "command",
            .query => "query",
            .insert => "insert",
            .update => "update",
            .remove => "remove",
            .getmore => "getmore",
        };
    }
};

/// One operation in flight.
pub const Op = struct {
    /// The id a client sees and `killOp` takes. Zero means the slot is free.
    id: i32 = 0,
    owner: [32]u8 = @splat(0),
    /// Which connection is running it, for `currentOp`'s `connectionId`.
    connection_id: u32 = 0,
    /// The command's name. A slice rather than a copy because every one of
    /// these comes from the comptime command table and outlives any process.
    command: []const u8 = "",
    kind: Kind = .command,
    /// `db.collection`, copied because the message it came from belongs to
    /// another connection's stack as far as a reader is concerned.
    ns_buf: [max_ns]u8 = undefined,
    ns_len: u8 = 0,
    /// The peer, same copy-not-alias reasoning.
    client_buf: [max_client]u8 = undefined,
    client_len: u8 = 0,
    started_ms: i64 = 0,
    /// Set by `kill`, read by the operation itself. Never acted on here.
    kill_requested: bool = false,

    pub fn ns(self: *const Op) []const u8 {
        return self.ns_buf[0..self.ns_len];
    }

    pub fn client(self: *const Op) []const u8 {
        return self.client_buf[0..self.client_len];
    }
};

/// What a `currentOp` reader is handed: a snapshot, copied out under the lock
/// so the reply can be built without holding it.
pub const Row = struct {
    id: i32,
    owner: [32]u8,
    connection_id: u32,
    command: []const u8,
    kind: Kind,
    ns_buf: [max_ns]u8,
    ns_len: u8,
    client_buf: [max_client]u8,
    client_len: u8,
    started_ms: i64,

    pub fn ns(self: *const Row) []const u8 {
        return self.ns_buf[0..self.ns_len];
    }

    pub fn client(self: *const Row) []const u8 {
        return self.client_buf[0..self.client_len];
    }
};

fn copy_into(dst: []u8, src: []const u8) u8 {
    const n = @min(dst.len, src.len);
    @memcpy(dst[0..n], src[0..n]);
    return @intCast(n);
}

pub const Registry = struct {
    /// Leaf: no catalog, collection or log lock is ever taken while it is held,
    /// and nothing here calls into the engine. `currentOp` copies rows out and
    /// releases it before rendering a reply.
    mutex: std.Io.Mutex = .init,
    slots: []Op,
    nonce: i32,
    live: u32 = 0,
    /// Operations that ran with no slot to describe them. A gauge rather than a
    /// failure, and reported by `serverStatus` so a full registry is visible.
    untracked: u64 = 0,
    gpa: std.mem.Allocator,

    pub fn init(gpa: std.mem.Allocator, io: std.Io, capacity: u32) !Registry {
        assert(capacity > 0 and capacity <= max_capacity);
        const slots = try gpa.alloc(Op, capacity);
        for (slots) |*s| s.* = .{};
        var seed: [4]u8 = undefined;
        io.random(&seed);
        // `| 1` so the nonce can never be zero: slot 0 would then mint id 0,
        // and zero is what "no operation" means.
        const nonce: i32 = @intCast((std.mem.readInt(u32, &seed, .little) >> 1) & @as(u32, @intCast(nonce_mask)) | 1);
        return .{ .slots = slots, .nonce = nonce, .gpa = gpa };
    }

    pub fn deinit(self: *Registry) void {
        self.gpa.free(self.slots);
        self.slots = &.{};
    }

    /// Take a slot for an operation about to run, or null if there is none.
    ///
    /// Null is not an error and the caller must not treat it as one: the
    /// command runs, it is simply not describable while it does.
    pub fn claim(
        self: *Registry,
        io: std.Io,
        connection_id: u32,
        command: []const u8,
        kind: Kind,
        ns: []const u8,
        client: []const u8,
        now_ms: i64,
    ) ?i32 {
        return self.claim_owned(io, connection_id, command, kind, ns, client, now_ms, @splat(0));
    }

    pub fn claim_owned(
        self: *Registry,
        io: std.Io,
        connection_id: u32,
        command: []const u8,
        kind: Kind,
        ns: []const u8,
        client: []const u8,
        now_ms: i64,
        owner: [32]u8,
    ) ?i32 {
        self.mutex.lock(io) catch return null;
        defer self.mutex.unlock(io);
        for (self.slots, 0..) |*s, i| {
            if (s.id != 0) continue;
            // Wraps back into the nonce field rather than into the sign bit.
            self.nonce = (self.nonce +% 1) & nonce_mask;
            if (self.nonce == 0) self.nonce = 1;
            const id = (self.nonce << slot_bits) | @as(i32, @intCast(i));
            assert_msg(id > 0, "an operation id must be positive");
            assert_msg(slot_of(id) == i, "an operation id must address its own slot");
            s.* = .{
                .id = id,
                .owner = owner,
                .connection_id = connection_id,
                .command = command,
                .kind = kind,
                .started_ms = now_ms,
            };
            s.ns_len = copy_into(&s.ns_buf, ns);
            s.client_len = copy_into(&s.client_buf, client);
            self.live += 1;
            return id;
        }
        self.untracked += 1;
        return null;
    }

    pub fn release(self: *Registry, io: std.Io, id: i32) void {
        if (id == 0) return;
        const slot = slot_of(id);
        // Releasing without the lock is not an option the way it is for a
        // cursor: the slot is about to be handed to another operation, so a
        // half-written free would be seen by `claim`. Losing the mutex here can
        // only happen under cancellation, and leaking one slot for the life of
        // the process is the lesser harm.
        self.mutex.lock(io) catch return;
        defer self.mutex.unlock(io);
        if (slot >= self.slots.len) return;
        if (self.slots[slot].id != id) return;
        self.slots[slot].id = 0;
        assert(self.live > 0);
        self.live -= 1;
    }

    /// Ask the operation with this id to stop. True if one was found.
    ///
    /// Nothing is torn down here -- see the module comment. The flag is read by
    /// the operation itself at its next check.
    pub fn kill(self: *Registry, io: std.Io, id: i32) bool {
        if (id <= 0) return false;
        const slot = slot_of(id);
        self.mutex.lock(io) catch return false;
        defer self.mutex.unlock(io);
        if (slot >= self.slots.len) return false;
        if (self.slots[slot].id != id) return false;
        self.slots[slot].kill_requested = true;
        return true;
    }

    /// Whether this operation has been asked to stop.
    pub fn killed(self: *Registry, io: std.Io, id: i32) bool {
        if (id == 0) return false;
        const slot = slot_of(id);
        self.mutex.lock(io) catch return false;
        defer self.mutex.unlock(io);
        if (slot >= self.slots.len) return false;
        if (self.slots[slot].id != id) return false;
        return self.slots[slot].kill_requested;
    }

    /// Copy every live operation into `out`. The copy is the point: a reply is
    /// rendered without the mutex, and a row that aliased a slot would be read
    /// while another connection reused it.
    pub fn snapshot(
        self: *Registry,
        io: std.Io,
        gpa: std.mem.Allocator,
        out: *std.ArrayListUnmanaged(Row),
    ) !void {
        self.mutex.lock(io) catch return;
        defer self.mutex.unlock(io);
        for (self.slots) |*s| {
            if (s.id == 0) continue;
            try out.append(gpa, .{
                .id = s.id,
                .owner = s.owner,
                .connection_id = s.connection_id,
                .command = s.command,
                .kind = s.kind,
                .ns_buf = s.ns_buf,
                .ns_len = s.ns_len,
                .client_buf = s.client_buf,
                .client_len = s.client_len,
                .started_ms = s.started_ms,
            });
        }
    }

    /// How many operations are running right now.
    pub fn live_count(self: *Registry, io: std.Io) u32 {
        self.mutex.lock(io) catch return 0;
        defer self.mutex.unlock(io);
        return self.live;
    }

    fn slot_of(id: i32) usize {
        return @intCast(id & slot_mask);
    }
};

const testing = std.testing;

test "an operation is claimed, described and released" {
    var t: std.Io.Threaded = .init_single_threaded;
    defer t.deinit();
    var r = try Registry.init(testing.allocator, t.io(), 4);
    defer r.deinit();

    const id = r.claim(t.io(), 7, "find", .query, "t.c", "1.2.3.4:5", 1000).?;
    try testing.expect(id > 0);
    try testing.expectEqual(@as(u32, 1), r.live);

    var rows: std.ArrayListUnmanaged(Row) = .empty;
    defer rows.deinit(testing.allocator);
    try r.snapshot(t.io(), testing.allocator, &rows);
    try testing.expectEqual(@as(usize, 1), rows.items.len);
    try testing.expectEqualStrings("find", rows.items[0].command);
    try testing.expectEqualStrings("t.c", rows.items[0].ns());
    try testing.expectEqualStrings("1.2.3.4:5", rows.items[0].client());
    try testing.expectEqual(@as(u32, 7), rows.items[0].connection_id);

    r.release(t.io(), id);
    try testing.expectEqual(@as(u32, 0), r.live);
}

test "a kill marks and does not free, and a stale id kills nothing" {
    var t: std.Io.Threaded = .init_single_threaded;
    defer t.deinit();
    var r = try Registry.init(testing.allocator, t.io(), 2);
    defer r.deinit();

    const id = r.claim(t.io(), 1, "aggregate", .command, "t.c", "c", 0).?;
    try testing.expect(!r.killed(t.io(), id));
    try testing.expect(r.kill(t.io(), id));
    try testing.expect(r.killed(t.io(), id));
    // Marked, not freed: the operation is still there to notice the flag.
    try testing.expectEqual(@as(u32, 1), r.live);

    r.release(t.io(), id);

    // **The reason the id carries a nonce.** The next operation takes the same
    // slot; a `killOp` still in flight for the old id must not reach it.
    const next = r.claim(t.io(), 2, "find", .query, "t.c", "c", 0).?;
    try testing.expect(next != id);
    try testing.expect(!r.kill(t.io(), id));
    try testing.expect(!r.killed(t.io(), next));
    try testing.expect(!r.kill(t.io(), 0));
    try testing.expect(!r.kill(t.io(), -5));
    r.release(t.io(), next);
}

test "a full registry lets the work happen anyway" {
    // The priority this encodes: a server that stops serving because it ran out
    // of room to *describe* what it is serving has them inverted.
    var t: std.Io.Threaded = .init_single_threaded;
    defer t.deinit();
    var r = try Registry.init(testing.allocator, t.io(), 2);
    defer r.deinit();

    const a = r.claim(t.io(), 1, "find", .query, "t.c", "c", 0).?;
    const b = r.claim(t.io(), 2, "find", .query, "t.c", "c", 0).?;
    try testing.expectEqual(@as(?i32, null), r.claim(t.io(), 3, "find", .query, "t.c", "c", 0));
    try testing.expectEqual(@as(u64, 1), r.untracked);
    // Releasing an id that was never claimed is a no-op, not an underflow.
    r.release(t.io(), 0);
    try testing.expectEqual(@as(u32, 2), r.live);
    r.release(t.io(), a);
    r.release(t.io(), b);
}

test "a long namespace is truncated rather than refused" {
    var t: std.Io.Threaded = .init_single_threaded;
    defer t.deinit();
    var r = try Registry.init(testing.allocator, t.io(), 2);
    defer r.deinit();

    const long = "d." ++ @as([400]u8, @splat('n'));
    const id = r.claim(t.io(), 1, "find", .query, long, "c", 0).?;
    var rows: std.ArrayListUnmanaged(Row) = .empty;
    defer rows.deinit(testing.allocator);
    try r.snapshot(t.io(), testing.allocator, &rows);
    try testing.expectEqual(@as(usize, max_ns), rows.items[0].ns().len);
    r.release(t.io(), id);
}
