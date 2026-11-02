//! Test-only process fixture for the snapshot publication crash protocol.
const std = @import("std");
const store_mod = @import("repl_snapshot_store.zig");
const ledger_mod = @import("repl_ledger.zig");
const support = @import("repl_snapshot_test_fixture.zig");
const history = @import("repl_recovery_fixture.zig");
const db = @import("db.zig");
const bson = @import("bson.zig");

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const mode = args.next() orelse return error.MissingMode;
    const root = args.next() orelse return error.MissingDirectory;
    const boundary = args.next() orelse return error.MissingBoundary;
    if (args.next() != null) return error.UnexpectedArgument;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const directory = try std.fmt.allocPrint(init.gpa, "{s}/active", .{root});
    defer init.gpa.free(directory);
    if (std.mem.eql(u8, mode, "publish")) {
        try std.Io.Dir.cwd().createDirPath(io, directory);
    }
    var store = try store_mod.Store.init(init.gpa, io, directory, 4 * 1024 * 1024);
    defer store.deinit();
    if (std.mem.eql(u8, mode, "check")) {
        try check(init.gpa, io, &store, boundary);
    } else if (std.mem.eql(u8, mode, "publish")) {
        try publish(init.gpa, io, root, &store, boundary);
    } else return error.InvalidMode;
}

fn publish(
    gpa: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    store: *store_mod.Store,
    boundary: []const u8,
) !void {
    var ledger = try ledger_mod.Ledger.create(
        gpa,
        io,
        store.directory_path,
        support.identity,
        support.options,
    );
    defer ledger.close();
    try history.seed(&ledger, 4);
    try ledger.nominate_commit(3);
    _ = try support.stage(gpa, io, root, store, 2, 7);
    var pause: Pause = .{ .io = io, .boundary = boundary };
    store.observer = .{ .context = &pause, .observe = Pause.observe };
    var prepared = try store.prepare(support.identity.cluster);
    defer prepared.close();
    try store.publish(&ledger, &prepared);
    try std.Io.File.writeStreamingAll(.stdout(), io, "published\n");
}

const Pause = struct {
    io: std.Io,
    boundary: []const u8,

    fn observe(context: *anyopaque, phase: store_mod.Phase) !void {
        const self: *Pause = @ptrCast(@alignCast(context));
        if (!std.mem.eql(u8, self.boundary, @tagName(phase))) return;
        try std.Io.File.writeStreamingAll(.stdout(), self.io, "snapshot-boundary\n");
        while (true) try std.Io.sleep(self.io, .fromMilliseconds(50), .awake);
    }
};

fn check(gpa: std.mem.Allocator, io: std.Io, store: *store_mod.Store, expected: []const u8) !void {
    var ledger = try store.open_ledger(support.identity, support.options);
    defer ledger.close();
    const saved = (try ledger.snapshot()).state;
    if (saved.current_term != 2 or saved.committed.position.index != 3 or
        !std.mem.eql(u8, &saved.voted_for, &(@as([16]u8, @splat(1)))))
    {
        return error.VoterChanged;
    }
    const base = ledger.journal.base.position.index;
    if (std.mem.eql(u8, expected, "either")) {
        if (base != 0 and base != 2) return error.WrongBase;
    } else if (base != try std.fmt.parseInt(u64, expected, 10)) return error.WrongBase;
    const path = try std.fmt.allocPrint(gpa, "{s}/check-engine.log", .{store.directory_path});
    defer gpa.free(path);
    try check_engine(gpa, io, store, &ledger, path);
    try std.Io.File.writeStreamingAll(.stdout(), io, "recovered 4 100 7 8 committed voter-kept\n");
}

fn check_engine(
    gpa: std.mem.Allocator,
    io: std.Io,
    store: *store_mod.Store,
    ledger: *ledger_mod.Ledger,
    path: []const u8,
) !void {
    var buffer: [65536]u8 = undefined;
    var reader = if (ledger.journal.base.position.index > 0)
        try store.open_archive(ledger.journal.base, support.identity.cluster, &buffer)
    else
        null;
    defer if (reader) |*opened| opened.close();
    var engine = try db.Engine.open_recovery_options(
        gpa,
        io,
        path,
        support.engine_identity,
        ledger,
        .{ .snapshot_reader = if (reader) |*opened| opened else null },
    );
    defer engine.deinit();
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(gpa);
    try bson.encode_key(.{ .int32 = 1 }, gpa, &key);
    const bytes = engine.get_doc("d", "a", key.items) orelse return error.DocumentMissing;
    if (engine.applied.position.index != 4 or !std.mem.eql(u8, bytes, history.post100)) {
        return error.DocumentMismatch;
    }
    const retry = engine.sessions.map.get(history.retry_id) orelse return error.HistoryMissing;
    if (!std.mem.eql(u8, retry.at(0).outcome.doc, history.post8)) return error.HistoryMismatch;
    const transaction = engine.sessions.map.get(history.tx_id) orelse return error.HistoryMissing;
    if (!std.mem.eql(u8, transaction.commit_reply(), history.reply)) return error.HistoryMismatch;
}
