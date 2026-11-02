//! Shared exact anchor fields on authenticated internal peer commands.
const bson = @import("bson.zig");
const journal = @import("repl_journal.zig");

pub fn put_anchor(out: *[3]bson.Pair, anchor: journal.Anchor) void {
    out.* = .{
        .{ .key = "i", .value = .{ .int64 = @intCast(anchor.position.index) } },
        .{ .key = "t", .value = .{ .int64 = @intCast(anchor.position.term) } },
        .{ .key = "c", .value = .{ .int64 = @bitCast(anchor.checksum) } },
    };
}

pub fn int_pair(pairs: []const bson.Pair, name: []const u8) ?i64 {
    return switch (bson.get_pair(pairs, name) orelse return null) {
        .int32 => |value| value,
        .int64 => |value| value,
        else => null,
    };
}

pub fn read_anchor(value: bson.Value) ?journal.Anchor {
    const pairs = switch (value) {
        .doc => |fields| fields,
        else => return null,
    };
    const index = int_pair(pairs, "i") orelse return null;
    const term = int_pair(pairs, "t") orelse return null;
    const checksum = int_pair(pairs, "c") orelse return null;
    if (index < 0 or term < 0) return null;
    return .{
        .position = .{ .index = @intCast(index), .term = @intCast(term) },
        .checksum = @bitCast(checksum),
    };
}
