//! Diagnostic regression probes for long-lived retained session history.
//! Not imported by lib.zig while the documented recovery failures remain open.
//! Run with --test-filter "session expiry probe"; current failures are intentional
//! reproductions, not accepted implementation behavior or a passing product gate.
const std = @import("std");
const db = @import("db.zig");
const fixture = @import("repl_recovery_fixture.zig");
const session = @import("session.zig");
const outcome = @import("repl_outcome.zig");
const ledger_mod = @import("repl_ledger.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity = @import("materialization.zig").Identity{
    .cluster = @splat(1),
    .member = @splat(2),
    .generation = @splat(3),
};

const Fixture = struct {
    tmp: testing.TmpDir,
    directory: []u8,
    path: []u8,
    io: std.Io,
    ledger: ledger_mod.Ledger,

    fn init(io: std.Io) !Fixture {
        return init_capacity(io, 4096);
    }

    fn init_capacity(io: std.Io, payload_bytes: u32) !Fixture {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const directory = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        errdefer gpa.free(directory);
        const path = try std.fmt.allocPrint(gpa, "{s}/engine.log", .{directory});
        errdefer gpa.free(path);
        const ledger = try ledger_mod.Ledger.create(gpa, io, directory, .{
            .cluster = identity.cluster,
            .member = identity.member,
        }, .{ .payload_bytes_max = payload_bytes, .file_bytes_max = 4 * 1024 * 1024 });
        return .{ .tmp = tmp, .directory = directory, .path = path, .io = io, .ledger = ledger };
    }

    fn deinit(self: *Fixture) void {
        self.ledger.close();
        self.tmp.cleanup();
        gpa.free(self.path);
        gpa.free(self.directory);
    }

    fn open(self: *Fixture) !db.Engine {
        var engine = try db.Engine.open_recovery(gpa, self.io, self.path, identity, &self.ledger);
        engine.single_fiber = true;
        return engine;
    }
};

fn expect_error(expected: anyerror, result: anyerror!db.Engine) !void {
    var engine = result catch |err| {
        try testing.expectEqual(expected, err);
        return;
    };
    defer engine.deinit();
    return error.TestExpectedError;
}

fn append_batch(env: *Fixture, index: u64, input: outcome.Batch) !void {
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    const bytes = try outcome.encode(&output, &scratch, input);
    try env.ledger.append(.{ .index = index, .term = 2 }, input.kind, bytes);
    try env.ledger.sync();
}

fn append_retry(env: *Fixture, index: u64, id: session.Id, txn: i64, time_ms: i64) !void {
    try append_batch(env, index, .{
        .cluster_time = index,
        .wall_ms = time_ms,
        .operations = &.{},
        .history = .{
            .mode = .retry,
            .session_id = id,
            .txn_number = txn,
            .last_use_ms = time_ms,
        },
        .statements = &.{.{ .stmt_id = 0, .outcome = .{ .n = 1, .doc = fixture.post8 } }},
    });
}

test "session expiry probe: expired session history does not exhaust private reconstruction" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    const timeout = session.default_idle_timeout_ms;
    try append_retry(&env, 1, @splat(10), 7, 1);
    try append_retry(&env, 2, @splat(11), 8, timeout - 1);
    try append_retry(&env, 3, @splat(12), 9, timeout + 1);
    for (0..2) |_| {
        var engine = try db.Engine.open_recovery_options(
            gpa,
            env.io,
            env.path,
            identity,
            &env.ledger,
            .{ .session_capacity = 2 },
        );
        defer engine.deinit();
        try testing.expect(!engine.sessions.map.contains(@splat(10)));
        try testing.expectEqual(@as(u32, 2), engine.sessions.live(env.io));
        for ([_]u8{ 11, 12 }) |id| {
            const row = engine.sessions.map.get(@splat(id)).?;
            try testing.expectEqualSlices(u8, fixture.post8, row.at(0).outcome.doc);
        }
        // The second open also exercises retained native redo records.
        try testing.expectEqual(@as(u64, 3), engine.applied.position.index);
    }
}

test "session expiry probe: default session capacity accepts lifetime reuse but cannot recover it" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Fixture.init(threaded.io());
    defer env.deinit();
    try env.ledger.save_term_vote(2, @splat(1));
    var live = session.Table.init(gpa, session.default_capacity, session.default_budget_bytes);
    defer live.deinit();
    const statement = session.Session.Recorded{
        .stmt_id = 0,
        .outcome = .{ .n = 1, .doc = fixture.post8 },
    };
    var index: u32 = 1;
    while (index <= session.default_capacity + 1) : (index += 1) {
        var id: session.Id = @splat(1);
        std.mem.writeInt(u32, id[0..4], index, .little);
        const time_ms = @as(i64, index) * session.default_idle_timeout_ms;
        // The production monitor uses this same periodic sweep. No more than
        // one session is live, while retained history contains 4,097 identities.
        _ = live.sweep(env.io, time_ms);
        const row = try live.checkout(env.io, id, 0, time_ms);
        try live.reserve(env.io, row, 1, statement.outcome.doc.len);
        live.record(row, statement.stmt_id, statement.outcome);
        live.checkin(env.io, row, time_ms);
        try testing.expectEqual(@as(u32, 1), live.live(env.io));
        try append_retry(&env, index, id, 0, time_ms);
    }
    var recovered = try env.open();
    defer recovered.deinit();
    try testing.expectEqual(
        @as(u64, session.default_capacity + 1),
        recovered.applied.position.index,
    );
}
