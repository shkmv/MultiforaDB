//! One Engine redo record contains one complete resolved journal outcome.
//! This envelope is never parsed as a BSON document. See the Engine recovery review.
const std = @import("std");
const journal = @import("repl_journal.zig");
const outcome = @import("repl_outcome.zig");
const materialization = @import("materialization.zig");

pub const header_len = 64;
const magic = "MFREDO01";
pub const View = struct {
    anchor: journal.Anchor,
    kind: journal.Kind,
    payload: []const u8,
};

pub fn encode(
    output: []u8,
    generation: [16]u8,
    anchor: journal.Anchor,
    kind: journal.Kind,
    payload: []const u8,
    scratch: []u8,
) ![]const u8 {
    if (payload.len > journal.payload_bytes_limit) return error.OutcomeTooLarge;
    if (output.len < header_len + payload.len) return error.RedoBufferTooSmall;
    const result = output[0 .. header_len + payload.len];
    if (overlaps(result, payload) or overlaps(result, scratch)) {
        return error.AliasedRedoBuffer;
    }
    if (kind.carries_outcome()) _ = try outcome.open(kind, payload, scratch);
    try validate_anchor(anchor);
    if (!materialization.uuid_valid(generation)) return error.InvalidMaterializationIdentity;
    @memset(result[0..header_len], 0);
    @memcpy(result[0..8], magic);
    std.mem.writeInt(u16, result[8..10], 1, .little);
    result[10] = @intCast(@backingInt(kind));
    @memcpy(result[16..32], &generation);
    write_anchor(result[32..56], anchor);
    std.mem.writeInt(u32, result[56..60], @intCast(payload.len), .little);
    @memcpy(result[header_len..], payload);
    return result;
}

pub fn open(bytes: []const u8, generation: [16]u8, scratch: []u8) !View {
    if (overlaps(bytes, scratch)) return error.AliasedRedoBuffer;
    if (bytes.len < header_len or !std.mem.eql(u8, bytes[0..8], magic)) return error.InvalidRedo;
    if (std.mem.readInt(u16, bytes[8..10], .little) != 1) return error.UnsupportedRedoVersion;
    if (!std.mem.allEqual(u8, bytes[11..16], 0) or
        !std.mem.allEqual(u8, bytes[60..64], 0)) return error.InvalidRedo;
    if (!std.mem.eql(u8, bytes[16..32], &generation)) return error.RedoGenerationMismatch;
    const kind = std.enums.fromInt(journal.Kind, bytes[10]) orelse return error.InvalidRedo;
    const anchor = read_anchor(bytes[32..56]);
    try validate_anchor(anchor);
    if (bytes.len - header_len != std.mem.readInt(u32, bytes[56..60], .little)) {
        return error.InvalidRedo;
    }
    if (kind.carries_outcome()) _ = try outcome.open(kind, bytes[header_len..], scratch);
    return .{ .anchor = anchor, .kind = kind, .payload = bytes[header_len..] };
}

pub fn write_anchor(bytes: *[24]u8, anchor: journal.Anchor) void {
    std.mem.writeInt(u64, bytes[0..8], anchor.position.index, .little);
    std.mem.writeInt(u64, bytes[8..16], anchor.position.term, .little);
    std.mem.writeInt(u64, bytes[16..24], anchor.checksum, .little);
}

pub fn read_anchor(bytes: *const [24]u8) journal.Anchor {
    return .{
        .position = .{
            .index = std.mem.readInt(u64, bytes[0..8], .little),
            .term = std.mem.readInt(u64, bytes[8..16], .little),
        },
        .checksum = std.mem.readInt(u64, bytes[16..24], .little),
    };
}

fn validate_anchor(anchor: journal.Anchor) !void {
    if (anchor.position.index == 0 or anchor.position.term == 0) return error.InvalidRedoAnchor;
}

fn overlaps(a: []const u8, b: []const u8) bool {
    if (a.len == 0 or b.len == 0) return false;
    const first = @intFromPtr(a.ptr);
    const second = @intFromPtr(b.ptr);
    return first < second + b.len and second < first + a.len;
}
