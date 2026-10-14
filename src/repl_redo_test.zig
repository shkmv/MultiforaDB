const std = @import("std");
const redo = @import("repl_redo.zig");
const outcome = @import("repl_outcome.zig");
const fixture = @import("repl_recovery_fixture.zig");
const testing = std.testing;

test "redo envelope: independent header layout, every short prefix, generation and framing" {
    var payload: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const input = try outcome.encode(&payload, &scratch, fixture.batch(1));
    var output: [4096]u8 = undefined;
    const generation: [16]u8 = @splat(3);
    const anchor = @import("repl_journal.zig").Anchor{
        .position = .{ .index = 7, .term = 3 },
        .checksum = 0x1234,
    };
    const bytes = try redo.encode(&output, generation, anchor, .outcome, input, &scratch);
    try testing.expectEqualSlices(u8, &.{
        'M', 'F', 'R', 'E', 'D', 'O', '0', '1', 1, 0, 1, 0, 0, 0, 0, 0,
    }, bytes[0..16]);
    try testing.expectEqualSlices(u8, &generation, bytes[16..32]);
    try testing.expectEqualSlices(u8, &.{
        7,    0,    0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0,
        0x34, 0x12, 0, 0, 0, 0, 0, 0,
    }, bytes[32..56]);
    for (0..bytes.len) |cut| {
        if (redo.open(bytes[0..cut], generation, &scratch)) |_| {
            return error.AcceptedShortRedo;
        } else |_| {}
    }
    const decoded = try redo.open(bytes, generation, &scratch);
    try testing.expectEqual(anchor, decoded.anchor);
    try testing.expectEqualSlices(u8, input, decoded.payload);
    try testing.expectError(error.RedoGenerationMismatch, redo.open(bytes, @splat(4), &scratch));
    output[11] = 1;
    try testing.expectError(error.InvalidRedo, redo.open(bytes, generation, &scratch));
}

test "redo envelope: failed preflight never changes output and all buffer aliases are refused" {
    var payload: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const input = try outcome.encode(&payload, &scratch, fixture.batch(1));
    var output: [4096]u8 = @splat(0xcc);
    const anchor = @import("repl_journal.zig").Anchor{
        .position = .{ .index = 1, .term = 1 },
        .checksum = 2,
    };
    try testing.expectError(
        error.InvalidRedoAnchor,
        redo.encode(&output, @splat(3), .{}, .outcome, input, &scratch),
    );
    try testing.expect(std.mem.allEqual(u8, &output, 0xcc));
    try testing.expectError(
        error.RedoBufferTooSmall,
        redo.encode(output[0..10], @splat(3), anchor, .outcome, input, &scratch),
    );
    try testing.expect(std.mem.allEqual(u8, &output, 0xcc));
    try testing.expectError(
        error.AliasedRedoBuffer,
        redo.encode(&payload, @splat(3), anchor, .outcome, input, &scratch),
    );
    try testing.expectError(
        error.AliasedRedoBuffer,
        redo.encode(&output, @splat(3), anchor, .outcome, input, output[0..100]),
    );
}
