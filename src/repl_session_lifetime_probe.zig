//! Real default-capacity lifetime gate, outside the ordinary unit suite.
//! Uses the production leader admission/capture paths with virtual wall times.
//! Forced local leadership is not quorum/election evidence; wire gates are separate.
const std = @import("std");
const db = @import("db.zig");
const session = @import("session.zig");
const member = @import("repl_node.zig");
const fixture = @import("repl_snapshot_generation_fixture.zig");
const history = @import("repl_recovery_fixture.zig");
const testing = std.testing;

fn record(node: *member.Node, id: session.Id, wall_ms: i64) !void {
    const claimed = try node.checkout_session(id, 0, wall_ms);
    defer node.engine.sessions.checkin(node.io, claimed.row, wall_ms);
    try node.begin_write();
    var gated = true;
    defer if (gated) {
        _ = node.end_write() catch null;
    };
    const result: session.Outcome = .{ .n = 1, .doc = history.post8 };
    try node.engine.sessions.reserve(node.io, claimed.row, 1, result.doc.len);
    node.engine.sessions.record(claimed.row, 0, result);
    try node.capture.record_retry(id, 0, wall_ms, &.{.{ .stmt_id = 0, .outcome = result }});
    gated = false;
    _ = try node.end_write();
}

fn seed(io: std.Io, directory: []const u8) !void {
    var ledger = try fixture.create_receiver(testing.allocator, io, directory);
    ledger.close();
}

fn check(engine: *db.Engine, last: session.Id, expected_index: u64) !void {
    try testing.expectEqual(session.default_capacity, engine.sessions.capacity);
    try testing.expectEqual(expected_index, engine.applied.position.index);
    try testing.expectEqual(@as(u32, 1), engine.sessions.live(engine.io));
    const row = engine.sessions.map.get(last) orelse return error.SessionHistoryMissing;
    try testing.expectEqual(@as(i64, 0), row.txn_number);
    try testing.expectEqual(@as(usize, 1), row.count());
    try testing.expectEqual(@as(u32, 1), row.at(0).outcome.n);
    try testing.expectEqualSlices(u8, history.post8, row.at(0).outcome.doc);
}

fn recover(node: *member.Node, path: []const u8, last: session.Id, index: u64) !void {
    const identity = @import("materialization.zig").Identity{
        .cluster = fixture.receiver.cluster,
        .member = fixture.receiver.member,
        .generation = @splat(9),
    };
    for (0..2) |round| {
        var restored = try db.Engine.open_recovery(
            testing.allocator,
            node.io,
            path,
            identity,
            &node.ledger,
        );
        defer restored.deinit();
        try check(&restored, last, index);
        if (round == 0) try restored.checkpoint();
    }
}

test "session lifetime: default capacity survives more identities than its limit" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/member.log", .{
        tmp.sub_path,
    });
    defer testing.allocator.free(path);
    const directory = try std.fmt.allocPrint(testing.allocator, "{s}.repl", .{path});
    defer testing.allocator.free(directory);
    try std.Io.Dir.cwd().createDirPath(io, directory);
    try seed(io, directory);
    var engine: db.Engine = undefined;
    const node = try member.Node.init(testing.allocator, io, .{
        .db_path = path,
        .set_name = "rs",
        .key = @splat(4),
        .me = "127.0.0.1:1",
        .journal_bytes_max = fixture.options.file_bytes_max,
    }, &engine);
    defer node.deinit();
    node.role = .leader;
    node.writable = true;
    try testing.expectEqual(session.default_capacity, engine.sessions.capacity);
    var id: session.Id = @splat(0xa5);
    var peak: u32 = 0;
    var time_ms: i64 = 0;
    for (1..session.default_capacity + 2) |number| {
        std.mem.writeInt(u64, id[0..8], number, .little);
        time_ms = @as(i64, @intCast(number)) * (session.default_idle_timeout_ms + 2);
        try record(node, id, time_ms);
        const live = engine.sessions.live(io);
        peak = @max(peak, live);
        try testing.expect(live > 0 and live <= session.default_capacity);
        if (number % 512 == 0) std.debug.print("accepted {d} lifetime IDs\n", .{number});
    }
    try testing.expectEqual(session.default_capacity, peak);
    // No monitor ran during admission. Its normal periodic path now retires
    // the remaining idle rows, keeping the most recent exact reply.
    _ = try node.reap_sessions(time_ms);
    try testing.expectEqual(@as(u32, 1), engine.sessions.live(io));
    const target = engine.applied.position.index;
    const private_path = try std.fmt.allocPrint(
        testing.allocator,
        ".zig-cache/tmp/{s}/private.log",
        .{tmp.sub_path},
    );
    defer testing.allocator.free(private_path);
    try recover(node, private_path, id, target);
    std.debug.print("DEFAULT_CAPACITY_OK: {d} lifetime IDs, capacity {d}, anchor {d}\n", .{
        session.default_capacity + 1, session.default_capacity, target,
    });
}
