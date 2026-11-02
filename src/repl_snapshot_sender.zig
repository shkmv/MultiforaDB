//! One peer worker's image transfer. It owns the immutable file and buffer;
//! the Node separately pins the required journal tail until catch-up or expiry.
const std = @import("std");
const bson = @import("bson.zig");
const archive = @import("repl_snapshot.zig");
const generation = @import("repl_snapshot_generation.zig");
const transfer = @import("repl_snapshot_transfer.zig");
const peer = @import("repl_peer.zig");
const codec = @import("repl_peer_codec.zig");
const journal = @import("repl_journal.zig");

pub const Lease = struct {
    id: [16]u8,
    term: u64,
    base: journal.Anchor,
    deadline_ms: i64,
};

pub const Reply = struct { term: u64, installed: bool = false, wait: bool = false };
pub const Phase = enum { begin, sending, finish, waiting, catchup };

pub const Captured = struct {
    file: std.Io.File,
    authority: transfer.Authority,
    base: journal.Anchor,
    bytes_max: u64,
    catchup_until: u64,
    id: [16]u8,
    now: i64,
    idle_ms: i64 = transfer.idle_ms_default,
    life_ms: i64 = transfer.life_ms_default,
};

pub const Sender = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    file: ?std.Io.File,
    buffer: ?[]u8,
    offer: transfer.Offer,
    catchup_until: u64,
    absolute_ms: i64,
    deadline_ms: i64,
    idle_ms: i64,
    phase: Phase = .begin,
    token: ?[16]u8 = null,
    offset: u64 = 0,

    /// Consumes the captured immutable handle on every path. The active base
    /// was fully validated by its owner; transport inspects only its header.
    pub fn create(
        gpa: std.mem.Allocator,
        io: std.Io,
        captured: Captured,
    ) !Sender {
        const file = captured.file;
        errdefer file.close(io);
        if (captured.idle_ms <= 0 or captured.life_ms < captured.idle_ms) {
            return error.InvalidSnapshotLease;
        }
        const absolute_ms = std.math.add(i64, captured.now, captured.life_ms) catch
            return error.InvalidSnapshotLease;
        const deadline_ms = std.math.add(i64, captured.now, captured.idle_ms) catch
            return error.InvalidSnapshotLease;
        const descriptor = try archive.inspect_file(
            io,
            file,
            captured.authority.cluster,
            captured.bytes_max,
        );
        try descriptor.require_base(captured.base);
        const offer: transfer.Offer = .{
            .id = captured.id,
            .image = descriptor.identity.snapshot,
            .authority = captured.authority,
            .base = captured.base,
            .bytes = archive.header_len + descriptor.body_bytes,
        };
        try offer.validate(captured.bytes_max);
        const buffer = try gpa.alloc(u8, generation.chunk_bytes_max);
        return .{
            .gpa = gpa,
            .io = io,
            .file = file,
            .buffer = buffer,
            .offer = offer,
            .catchup_until = @max(captured.catchup_until, captured.base.position.index),
            .absolute_ms = absolute_ms,
            .deadline_ms = deadline_ms,
            .idle_ms = captured.idle_ms,
        };
    }

    pub fn deinit(self: *Sender) void {
        self.close_input();
        self.* = undefined;
    }

    pub fn lease(self: *const Sender) Lease {
        return .{
            .id = self.offer.id,
            .term = self.offer.authority.term,
            .base = self.offer.base,
            .deadline_ms = self.deadline_ms,
        };
    }

    pub fn renew(self: *Sender, now: i64) void {
        self.deadline_ms = @min(self.absolute_ms, now + self.idle_ms);
    }

    pub fn step(
        self: *Sender,
        client: *peer.Client,
        set_name: []const u8,
        arena: std.mem.Allocator,
        timeout_ms: i64,
    ) !Reply {
        if (transfer.now_ms(self.io) > self.deadline_ms) return error.SnapshotTransferExpired;
        var pairs: [11]bson.Pair = undefined;
        var base: [3]bson.Pair = undefined;
        const body = try self.request(&pairs, &base, set_name);
        const response = try client.call(arena, body, timeout_ms);
        const raw_term = codec.int_pair(response.pairs, "term") orelse return error.PeerProtocol;
        if (raw_term < 0) return error.PeerProtocol;
        const term: u64 = @intCast(raw_term);
        if (term > self.offer.authority.term) return .{ .term = term };
        if (term != self.offer.authority.term) return error.PeerProtocol;
        peer.expect_ok(response) catch {
            return self.rejected(response);
        };
        return self.accept(response);
    }

    fn request(
        self: *Sender,
        out: *[11]bson.Pair,
        base: *[3]bson.Pair,
        set_name: []const u8,
    ) ![]const bson.Pair {
        const command = switch (self.phase) {
            .begin => "mfReplSnapshotBegin",
            .sending => "mfReplSnapshotChunk",
            .finish => "mfReplSnapshotFinish",
            .waiting => "mfReplSnapshotStatus",
            .catchup => return error.SnapshotAlreadyInstalled,
        };
        out[0..6].* = .{
            .{ .key = command, .value = .{ .int32 = 1 } },
            .{ .key = "setName", .value = .{ .string = set_name } },
            .{ .key = "term", .value = .{ .int64 = @intCast(self.offer.authority.term) } },
            .{ .key = "leader", .value = .{ .int32 = @intCast(self.offer.authority.leader) } },
            .{ .key = "cluster", .value = uuid(&self.offer.authority.cluster) },
            .{ .key = "$db", .value = .{ .string = "admin" } },
        };
        if (self.phase == .begin) {
            codec.put_anchor(base, self.offer.base);
            out[6..10].* = .{
                .{ .key = "id", .value = uuid(&self.offer.id) },
                .{ .key = "image", .value = uuid(&self.offer.image) },
                .{ .key = "total", .value = .{ .int64 = @intCast(self.offer.bytes) } },
                .{ .key = "base", .value = .{ .doc = base } },
            };
            return out[0..10];
        }
        out[6] = .{ .key = "token", .value = uuid(&self.token.?) };
        if (self.phase != .sending) return out[0..7];
        const len: usize = @intCast(@min(self.buffer.?.len, self.offer.bytes - self.offset));
        const bytes = self.buffer.?[0..len];
        if (try self.file.?.readPositionalAll(self.io, bytes, self.offset) != len) {
            return error.SnapshotPrefixMissing;
        }
        out[7] = .{ .key = "offset", .value = .{ .int64 = @intCast(self.offset) } };
        out[8] = .{ .key = "payload", .value = .{ .binary = .{ .subtype = 0, .data = bytes } } };
        return out[0..9];
    }

    fn rejected(self: *Sender, response: bson.Document) !Reply {
        const message = switch (response.get("errmsg") orelse return error.PeerProtocol) {
            .string => |value| value,
            else => return error.PeerProtocol,
        };
        if (std.mem.eql(u8, message, "SnapshotBusy")) {
            return .{ .term = self.offer.authority.term, .wait = true };
        }
        if (std.mem.eql(u8, message, "SnapshotTokenUnknown") or
            std.mem.eql(u8, message, "SnapshotLeaseExpired"))
        {
            self.phase = .begin;
            self.token = null;
            self.offset = 0;
            return .{ .term = self.offer.authority.term, .wait = true };
        }
        return error.SnapshotTransferRejected;
    }

    fn accept(self: *Sender, response: bson.Document) !Reply {
        const token = peer.binary_field(response, "token", 16) orelse return error.PeerProtocol;
        const raw_phase = switch (response.get("phase") orelse return error.PeerProtocol) {
            .string => |value| value,
            else => return error.PeerProtocol,
        };
        const phase = std.meta.stringToEnum(transfer.Phase, raw_phase) orelse
            return error.PeerProtocol;
        const total = codec.int_pair(response.pairs, "total") orelse return error.PeerProtocol;
        const offset = codec.int_pair(response.pairs, "offset") orelse return error.PeerProtocol;
        const base = codec.read_anchor(response.get("base") orelse return error.PeerProtocol) orelse
            return error.PeerProtocol;
        if (total < 0 or offset < 0 or @as(u64, @intCast(total)) != self.offer.bytes or
            offset > total or !std.meta.eql(base, self.offer.base)) return error.PeerProtocol;
        if (self.phase != .begin and !std.mem.eql(u8, &self.token.?, token)) {
            return error.PeerProtocol;
        }
        if (phase == .failed) return error.SnapshotTransferRejected;
        if (phase != .receiving and offset != total) return error.PeerProtocol;
        self.token = token[0..16].*;
        self.offset = @intCast(offset);
        self.phase = switch (phase) {
            .receiving => if (offset == total) .finish else .sending,
            .queued, .validating, .installing => .waiting,
            .installed => .catchup,
            .failed => unreachable,
        };
        if (phase == .installed) self.close_input();
        return .{
            .term = self.offer.authority.term,
            .installed = phase == .installed,
            .wait = self.phase == .waiting,
        };
    }

    fn close_input(self: *Sender) void {
        if (self.file) |file| file.close(self.io);
        self.file = null;
        if (self.buffer) |buffer| self.gpa.free(buffer);
        self.buffer = null;
    }
};

fn uuid(value: *const [16]u8) bson.Value {
    return .{ .binary = .{ .subtype = 4, .data = value } };
}

const testing = std.testing;

const TestSender = struct {
    tmp: testing.TmpDir,
    path: []u8,
    sender: Sender,

    fn init(io: std.Io) !TestSender {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/image", .{
            tmp.sub_path,
        });
        errdefer testing.allocator.free(path);
        const base: journal.Anchor = .{ .position = .{ .index = 5, .term = 2 }, .checksum = 123 };
        var writer = try archive.Writer.create(io, path, .{
            .identity = .{ .cluster = @splat(1), .snapshot = @splat(2) },
            .base = base,
            .engine_seq = 4,
            .cluster_time = 9,
            .applied_time = 9,
        }, 1024 * 1024);
        defer writer.close();
        try writer.append(.config, &.{ 5, 0, 0, 0, 0 });
        _ = try writer.finish();
        const file = try std.Io.Dir.cwd().openFile(io, path, .{});
        const sender = try Sender.create(testing.allocator, io, .{
            .file = file,
            .authority = .{ .cluster = @splat(1), .term = 7, .leader = 1 },
            .base = base,
            .bytes_max = 1024 * 1024,
            .catchup_until = 8,
            .id = @splat(3),
            .now = transfer.now_ms(io),
        });
        return .{ .tmp = tmp, .path = path, .sender = sender };
    }

    fn deinit(self: *TestSender) void {
        self.sender.deinit();
        self.tmp.cleanup();
        testing.allocator.free(self.path);
    }

    fn reply(self: *TestSender, phase: []const u8, offset: u64, token: [16]u8) !bson.Document {
        var base: [3]bson.Pair = undefined;
        codec.put_anchor(&base, self.sender.offer.base);
        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(testing.allocator);
        try bson.write_doc(&.{
            .{ .key = "token", .value = uuid(&token) },
            .{ .key = "phase", .value = .{ .string = phase } },
            .{ .key = "total", .value = .{ .int64 = @intCast(self.sender.offer.bytes) } },
            .{ .key = "offset", .value = .{ .int64 = @intCast(offset) } },
            .{ .key = "base", .value = .{ .doc = &base } },
        }, testing.allocator, &bytes);
        return bson.Document.parse(testing.allocator, bytes.items);
    }
};

test "snapshot sender never acknowledges validation or drops its image before installation" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try TestSender.init(threaded.io());
    defer env.deinit();
    const sender = &env.sender;
    const token: [16]u8 = @splat(4);
    var queued = try env.reply("queued", sender.offer.bytes, token);
    defer queued.deinit();
    const waiting = try sender.accept(queued);
    try testing.expect(!waiting.installed and waiting.wait);
    try testing.expectEqual(Phase.waiting, sender.phase);
    try testing.expect(sender.file != null and sender.buffer != null);
    var installing = try env.reply("installing", sender.offer.bytes, token);
    defer installing.deinit();
    try testing.expect(!(try sender.accept(installing)).installed);
    try testing.expect(sender.file != null);
    var ready = try env.reply("installed", sender.offer.bytes, token);
    defer ready.deinit();
    try testing.expect((try sender.accept(ready)).installed);
    try testing.expectEqual(Phase.catchup, sender.phase);
    try testing.expect(sender.file == null and sender.buffer == null);
    try testing.expectEqual(@as(u64, 8), sender.catchup_until);
}

test "snapshot sender refuses incomplete validation and crossed reply tokens" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try TestSender.init(threaded.io());
    defer env.deinit();
    const sender = &env.sender;
    var incomplete = try env.reply("installing", sender.offer.bytes - 1, @splat(4));
    defer incomplete.deinit();
    try testing.expectError(error.PeerProtocol, sender.accept(incomplete));
    var queued = try env.reply("queued", sender.offer.bytes, @splat(4));
    defer queued.deinit();
    _ = try sender.accept(queued);
    var crossed = try env.reply("installed", sender.offer.bytes, @splat(5));
    defer crossed.deinit();
    try testing.expectError(error.PeerProtocol, sender.accept(crossed));
    try testing.expectEqual(Phase.waiting, sender.phase);
    try testing.expect(sender.file != null and sender.buffer != null);
}
