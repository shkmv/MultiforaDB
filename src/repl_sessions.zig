//! Durable session lease/retirement metadata, in a version-two outcome envelope.
//! Legacy readers refuse the outcome version instead of ignoring a new journal
//! kind or truncating its valid framing. IDs are sorted, unique and bounded.
const std = @import("std");
const session = @import("session.zig");
const journal = @import("repl_journal.zig");
const assert = @import("assert.zig").assert;

pub const header_len = 64;
pub const version = 2;
pub const ids_max = session.default_capacity;
pub const bytes_max = header_len + ids_max * @sizeOf(session.Id);
const magic = "MFOUT001";
pub const Mode = enum(u32) { touch = 1, retire = 2 };
pub const Update = struct {
    mode: Mode,
    /// The preceding applied operation time, never a gossiped clock value.
    cluster_time: u64,
    wall_ms: i64,
    ids: []const session.Id,
};
const Error = error{
    InvalidOutcome,
    UnsupportedOutcomeVersion,
    BufferTooSmall,
    AliasedBuffers,
};

/// An existing journal can retain a smaller payload limit than the current
/// default. Retirement batches must fit that file's actual frame bound.
pub fn ids_per_frame(payload_bytes_max: usize) error{InvalidPayloadSize}!usize {
    if (payload_bytes_max < header_len + @sizeOf(session.Id)) return error.InvalidPayloadSize;
    const count = @min(ids_max, (payload_bytes_max - header_len) / @sizeOf(session.Id));
    assert(count > 0);
    assert(count <= ids_max);
    return count;
}

pub fn encode(output: []u8, update: Update) Error![]const u8 {
    try validate_ids(update.ids);
    const len = header_len + update.ids.len * @sizeOf(session.Id);
    if (output.len < len) return error.BufferTooSmall;
    const bytes = output[0..len];
    const source = std.mem.sliceAsBytes(update.ids);
    if (overlaps(bytes, source)) return error.AliasedBuffers;
    @memset(bytes[0..header_len], 0);
    @memcpy(bytes[0..8], magic);
    put(u16, bytes, 8, version);
    bytes[10] = @intCast(@backingInt(journal.Kind.outcome));
    put(u32, bytes, 12, @intCast(len));
    put(u64, bytes, 24, update.cluster_time);
    put(i64, bytes, 32, update.wall_ms);
    put(u32, bytes, 40, @backingInt(update.mode));
    put(u32, bytes, 44, @intCast(update.ids.len));
    @memcpy(bytes[header_len..], source);
    assert(bytes.len <= bytes_max);
    return bytes;
}

pub fn open(kind: journal.Kind, bytes: []const u8) Error!Update {
    if (bytes.len < header_len or bytes.len > bytes_max or
        !std.mem.eql(u8, bytes[0..8], magic)) return error.InvalidOutcome;
    if (get(u16, bytes, 8) != version) return error.UnsupportedOutcomeVersion;
    if (kind != .outcome or bytes[10] != @backingInt(kind) or bytes[11] != 0 or
        get(u32, bytes, 12) != bytes.len or !std.mem.allEqual(u8, bytes[16..24], 0) or
        !std.mem.allEqual(u8, bytes[48..64], 0)) return error.InvalidOutcome;
    const mode = std.enums.fromInt(Mode, get(u32, bytes, 40)) orelse
        return error.InvalidOutcome;
    const count = get(u32, bytes, 44);
    if (count == 0 or count > ids_max or
        bytes.len - header_len != @as(u64, count) * @sizeOf(session.Id))
    {
        return error.InvalidOutcome;
    }
    const ids = std.mem.bytesAsSlice(session.Id, bytes[header_len..]);
    try validate_ids(ids);
    assert(ids.len == count);
    return .{
        .mode = mode,
        .cluster_time = get(u64, bytes, 24),
        .wall_ms = get(i64, bytes, 32),
        .ids = ids,
    };
}

fn validate_ids(ids: []const session.Id) Error!void {
    if (ids.len == 0 or ids.len > ids_max) return error.InvalidOutcome;
    var previous: ?session.Id = null;
    for (ids) |id| {
        if (previous) |last| {
            if (std.mem.order(u8, &last, &id) != .lt) return error.InvalidOutcome;
        }
        previous = id;
    }
}

fn overlaps(first: []const u8, second: []const u8) bool {
    if (first.len == 0 or second.len == 0) return false;
    const a = @intFromPtr(first.ptr);
    const b = @intFromPtr(second.ptr);
    return a < b + second.len and b < a + first.len;
}

fn put(comptime T: type, bytes: []u8, offset: usize, value: T) void {
    std.mem.writeInt(T, bytes[offset..][0..@sizeOf(T)], value, .little);
}

fn get(comptime T: type, bytes: []const u8, offset: usize) T {
    return std.mem.readInt(T, bytes[offset..][0..@sizeOf(T)], .little);
}

const testing = std.testing;
const test_ids = [_]session.Id{ @splat(1), @splat(2) };

test "session live metadata batches honor an existing journal payload limit" {
    try testing.expectError(error.InvalidPayloadSize, ids_per_frame(0));
    try testing.expectError(error.InvalidPayloadSize, ids_per_frame(header_len));
    try testing.expectError(error.InvalidPayloadSize, ids_per_frame(header_len + 15));
    try testing.expectEqual(@as(usize, 1), try ids_per_frame(header_len + 16));
    try testing.expectEqual(@as(usize, 4092), try ids_per_frame(65536));
    try testing.expectEqual(@as(usize, 4096), try ids_per_frame(bytes_max));
    try testing.expectEqual(@as(usize, 4096), try ids_per_frame(journal.payload_bytes_limit));
}

test "session metadata round-trips bounded ordered leases and retirement" {
    var buffer: [bytes_max]u8 = undefined;
    for ([_]Mode{ .touch, .retire }) |mode| {
        const update: Update = .{
            .mode = mode,
            .cluster_time = 7,
            .wall_ms = 1234,
            .ids = &test_ids,
        };
        const bytes = try encode(&buffer, update);
        const decoded = try open(.outcome, bytes);
        try testing.expectEqualDeep(update, decoded);
        try testing.expectEqual(version, get(u16, bytes, 8));
        try testing.expectError(error.InvalidOutcome, open(.transaction, bytes));
        for (0..bytes.len) |len| {
            try testing.expectError(error.InvalidOutcome, open(.outcome, bytes[0..len]));
        }
    }
}

test "session metadata refuses ambiguous IDs aliasing and oversized batches" {
    var buffer: [bytes_max]u8 = undefined;
    var update: Update = .{ .mode = .retire, .cluster_time = 1, .wall_ms = 2, .ids = &.{} };
    try testing.expectError(error.InvalidOutcome, encode(&buffer, update));
    update.ids = &.{ @splat(1), @splat(1) };
    try testing.expectError(error.InvalidOutcome, encode(&buffer, update));
    update.ids = &.{ @splat(2), @splat(1) };
    try testing.expectError(error.InvalidOutcome, encode(&buffer, update));
    const many = try testing.allocator.alloc(session.Id, ids_max + 1);
    defer testing.allocator.free(many);
    update.ids = many;
    try testing.expectError(error.InvalidOutcome, encode(&buffer, update));
    update.ids = &test_ids;
    try testing.expectError(error.BufferTooSmall, encode(buffer[0..header_len], update));
    const bytes = try encode(&buffer, update);
    update.ids = std.mem.bytesAsSlice(session.Id, bytes[header_len..]);
    try testing.expectError(error.AliasedBuffers, encode(&buffer, update));
}

test "session metadata validates every reserved header byte and exact frame shape" {
    var buffer: [bytes_max]u8 = undefined;
    const bytes = try encode(&buffer, .{
        .mode = .touch,
        .cluster_time = 0,
        .wall_ms = 0,
        .ids = &test_ids,
    });
    for ([_]usize{ 11, 16, 17, 18, 19, 20, 21, 22, 23 } ++
        [_]usize{ 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63 }) |at|
    {
        buffer[at] = 1;
        try testing.expectError(error.InvalidOutcome, open(.outcome, bytes));
        buffer[at] = 0;
    }
    put(u32, &buffer, 44, 1);
    try testing.expectError(error.InvalidOutcome, open(.outcome, bytes));
    put(u32, &buffer, 44, 2);
    put(u32, &buffer, 40, 3);
    try testing.expectError(error.InvalidOutcome, open(.outcome, bytes));
    put(u32, &buffer, 40, @backingInt(Mode.touch));
    @memcpy(buffer[header_len + 16 ..][0..16], &test_ids[0]);
    try testing.expectError(error.InvalidOutcome, open(.outcome, bytes));
}

test "session metadata accepts the exact bounded ID count" {
    const many = try testing.allocator.alloc(session.Id, ids_max);
    defer testing.allocator.free(many);
    for (many, 0..) |*id, index| {
        id.* = @splat(1);
        std.mem.writeInt(u32, id[0..4], @intCast(index), .big);
    }
    var buffer: [bytes_max]u8 = undefined;
    const bytes = try encode(&buffer, .{
        .mode = .retire,
        .cluster_time = 1,
        .wall_ms = 2,
        .ids = many,
    });
    const view = try open(.outcome, bytes);
    try testing.expectEqual(@as(usize, ids_max), view.ids.len);
    try testing.expectEqual(@as(usize, bytes_max), bytes.len);
    try testing.expectEqualDeep(many[ids_max - 1], view.ids[ids_max - 1]);
}
