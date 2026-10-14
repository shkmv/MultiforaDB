//! Test-only process fixture. It is not installed by the ordinary build/release.
const std = @import("std");
const core = @import("mongo");
const repl = core.repl_journal;
const outcome = core.repl_outcome;
const election = core.repl_state;
const ledger_mod = core.repl_ledger;

const identity: repl.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const options: repl.Options = .{ .payload_bytes_max = 4096, .file_bytes_max = 65536 };
const key = "\x0e\x00\x00\x00\x10_id\x00\x01\x00\x00\x00\x00";
const post = "\x15\x00\x00\x00\x10_id\x00\x01\x00\x00\x00" ++
    "\x10v\x00\x07\x00\x00\x00\x00";

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const mode = args.next() orelse return error.MissingMode;
    const path = args.next() orelse return error.MissingPath;
    if (args.next() != null) return error.UnexpectedArgument;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    if (std.mem.startsWith(u8, mode, "engine-")) {
        try engine_probe(init.gpa, io, mode[7..], path);
        return;
    }
    if (std.mem.startsWith(u8, mode, "ledger-")) {
        try ledger_probe(init.gpa, io, mode[7..], path);
        return;
    }
    if (std.mem.startsWith(u8, mode, "state-")) {
        try state_probe(init.gpa, io, mode[6..], path);
        return;
    }
    var journal = try repl.Journal.open(init.gpa, io, path, identity, options);
    defer journal.close();
    if (std.mem.eql(u8, mode, "check-codec")) {
        try check_codec(init.gpa, &journal);
        return;
    }
    if (std.mem.eql(u8, mode, "check")) {
        var check: Check = .{};
        try journal.replay(&check, Check.apply);
        if (check.count != journal.durable.index) return error.DurabilityMismatch;
        const message = try std.fmt.allocPrint(init.gpa, "checked {d}\n", .{check.count});
        defer init.gpa.free(message);
        try std.Io.File.writeStreamingAll(.stdout(), io, message);
        return;
    }
    const codec = std.mem.startsWith(u8, mode, "codec-");
    const action = if (codec) mode[6..] else mode;
    if (!std.mem.eql(u8, action, "complete") and !std.mem.eql(u8, action, "partial")) {
        return error.InvalidMode;
    }
    const partial = std.mem.eql(u8, action, "partial");
    if (codec) {
        try write_codec(&journal, partial);
    } else try write_opaque(&journal, partial);
    try std.Io.File.writeStreamingAll(.stdout(), io, "durable\n");
    try wait_for_kill(io);
}

fn write_opaque(journal: *repl.Journal, partial: bool) !void {
    const io = journal.io;
    defer journal.io = io;
    try journal.append(.{ .index = 1, .term = 2 }, .outcome, "first");
    try journal.sync();
    var vtable = io.vtable.*;
    if (partial) {
        vtable.fileWritePositional = pause_footer;
        journal.io = .{ .userdata = io.userdata, .vtable = &vtable };
    }
    try journal.append(.{ .index = 2, .term = 3 }, .transaction, "whole-txn");
    try journal.sync();
}

fn engine_probe(gpa: std.mem.Allocator, io: std.Io, mode: []const u8, path: []const u8) !void {
    var engine = try core.db.Engine.open_materialized(gpa, io, path, .{
        .cluster = identity.cluster,
        .member = identity.member,
        .generation = @splat(3),
    });
    defer engine.deinit();
    engine.single_fiber = true;
    if (std.mem.eql(u8, mode, "check")) {
        const coll = engine.get_collection("d", "moved") orelse return error.CollectionMissing;
        if (engine.get_collection("d", "c") != null or coll.doc_count != 1) {
            return error.NamespaceMismatch;
        }
        const uuid = coll.uuid orelse return error.CollectionIdentityMissing;
        try print_engine_identity(gpa, io, uuid);
        return;
    }
    if (!std.mem.eql(u8, mode, "wal") and !std.mem.eql(u8, mode, "checkpoint") and
        !std.mem.eql(u8, mode, "before-truncate")) return error.InvalidMode;
    var doc = try core.bson.Document.parse(gpa, post);
    defer doc.deinit();
    var gen = core.bson.ObjectIdGen.init(io);
    try engine.insert("d", "c", &doc, &gen);
    try engine.rename_collection("d", "c", "d", "moved", false);
    const uuid = engine.get_collection("d", "moved").?.uuid.?;
    try engine.commit();
    try print_engine_identity(gpa, io, uuid);
    var vtable = io.vtable.*;
    if (std.mem.eql(u8, mode, "before-truncate")) {
        vtable.fileSetLength = pause_suffix_truncate;
        engine.log.io = .{ .userdata = io.userdata, .vtable = &vtable };
    }
    if (!std.mem.eql(u8, mode, "wal")) try engine.checkpoint();
    try std.Io.File.writeStreamingAll(.stdout(), io, "durable\n");
    try wait_for_kill(io);
}

fn print_engine_identity(gpa: std.mem.Allocator, io: std.Io, uuid: [16]u8) !void {
    const message = try std.fmt.allocPrint(gpa, "engine {x}\n", .{&uuid});
    defer gpa.free(message);
    try std.Io.File.writeStreamingAll(.stdout(), io, message);
}

fn write_codec(journal: *repl.Journal, partial: bool) !void {
    const io = journal.io;
    defer journal.io = io;
    var output: [4096]u8 = undefined;
    var scratch: [4096]u8 = undefined;
    var operation: outcome.Operation = .{
        .action = .insert,
        .ns = .{ .db = "d", .coll = "c" },
        .cluster_time = 2,
        .wall_ms = 1233,
        .collection_id = @splat(2),
        .key = key,
        .post_image = post,
    };
    try outcome.append(journal, .{ .index = 1, .term = 2 }, &output, &scratch, .{
        .cluster_time = 2,
        .wall_ms = 1233,
        .operations = &.{operation},
    });
    try journal.sync();
    operation.action = .replace;
    operation.cluster_time = 3;
    operation.wall_ms = 1234;
    var vtable = io.vtable.*;
    if (partial) {
        vtable.fileWritePositional = pause_footer;
        journal.io = .{ .userdata = io.userdata, .vtable = &vtable };
    }
    try outcome.append(journal, .{ .index = 2, .term = 3 }, &output, &scratch, .{
        .cluster_time = 3,
        .wall_ms = 1234,
        .operations = &.{operation},
        .history = .{
            .mode = .retry,
            .session_id = @splat(3),
            .txn_number = 7,
            .last_use_ms = 1234,
        },
        .statements = &.{.{ .stmt_id = 9, .outcome = .{ .n = 1, .n_modified = 1, .doc = post } }},
    });
    try journal.sync();
}

fn check_codec(gpa: std.mem.Allocator, journal: *repl.Journal) !void {
    var check: CodecCheck = .{};
    try journal.replay(&check, CodecCheck.apply);
    if (check.count != journal.durable.index) return error.DurabilityMismatch;
    const message = try std.fmt.allocPrint(gpa, "codec {d} {d}\n", .{ check.count, check.history });
    defer gpa.free(message);
    try std.Io.File.writeStreamingAll(.stdout(), journal.io, message);
}

fn ledger_probe(gpa: std.mem.Allocator, io: std.Io, mode: []const u8, path: []const u8) !void {
    if (std.mem.eql(u8, mode, "check")) {
        var ledger = try ledger_mod.Ledger.open(gpa, io, path, identity, options);
        defer ledger.close();
        const saved = try ledger.snapshot();
        if (saved.state.committed.position.index != 1 or
            !std.mem.eql(u8, (try ledger.journal.read(1)).payload, "kept"))
        {
            return error.CommitMismatch;
        }
        if (ledger.truncate_after(0)) |_| {
            return error.RemovedCommit;
        } else |err| {
            if (err != error.CommittedPrefixProtected) return err;
        }
        const message = try std.fmt.allocPrint(gpa, "ledger {d} 1\n", .{
            ledger.journal.durable.index,
        });
        defer gpa.free(message);
        try std.Io.File.writeStreamingAll(.stdout(), io, message);
        return;
    }
    if (!std.mem.eql(u8, mode, "before") and !std.mem.eql(u8, mode, "after") and
        !std.mem.eql(u8, mode, "complete"))
    {
        return error.InvalidMode;
    }
    var ledger = try ledger_mod.Ledger.create(gpa, io, path, identity, options);
    defer ledger.close();
    defer ledger.journal.io = io;
    try ledger.save_term_vote(2, @splat(3));
    try ledger.append(.{ .index = 1, .term = 1 }, .outcome, "kept");
    try ledger.sync();
    try ledger.nominate_commit(1);
    try ledger.append(.{ .index = 2, .term = 2 }, .transaction, "losing");
    try ledger.sync();
    var vtable = io.vtable.*;
    if (std.mem.eql(u8, mode, "before")) vtable.fileSetLength = pause_suffix_truncate;
    if (std.mem.eql(u8, mode, "after")) vtable.fileSync = pause_suffix_sync;
    ledger.journal.io = .{ .userdata = io.userdata, .vtable = &vtable };
    try ledger.truncate_after(1);
    try std.Io.File.writeStreamingAll(.stdout(), io, "durable\n");
    try wait_for_kill(io);
}

fn pause_suffix_truncate(
    userdata: ?*anyopaque,
    _: std.Io.File,
    _: u64,
) std.Io.File.SetLengthError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    std.Io.File.writeStreamingAll(.stdout(), io, "before-truncate\n") catch
        return error.InputOutput;
    wait_for_kill(io) catch return error.Canceled;
    unreachable;
}

fn pause_suffix_sync(userdata: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    std.Io.File.writeStreamingAll(.stdout(), io, "after-truncate\n") catch
        return error.InputOutput;
    wait_for_kill(io) catch return error.Canceled;
    unreachable;
}

fn state_probe(gpa: std.mem.Allocator, io: std.Io, mode: []const u8, path: []const u8) !void {
    if (std.mem.eql(u8, mode, "check")) {
        var store = try election.Store.open(gpa, io, path, identity);
        defer store.close();
        const snapshot = try store.snapshot();
        var conflicting = snapshot.state;
        conflicting.voted_for = @splat(5);
        if (store.save(conflicting)) |_| {
            return error.DoubleVote;
        } else |err| {
            if (err != error.AlreadyVoted) return err;
        }
        const message = try std.fmt.allocPrint(gpa, "state {d} {d} {d} {d} {d}\n", .{
            snapshot.generation,
            snapshot.state.current_term,
            snapshot.state.voted_for[0],
            snapshot.state.committed.position.index,
            snapshot.state.committed.checksum,
        });
        defer gpa.free(message);
        try std.Io.File.writeStreamingAll(.stdout(), io, message);
        return;
    }
    if (!std.mem.eql(u8, mode, "complete") and !std.mem.eql(u8, mode, "before") and
        !std.mem.eql(u8, mode, "after"))
    {
        return error.InvalidMode;
    }
    var store = try election.Store.create(gpa, io, path, identity);
    defer store.close();
    defer store.io = io;
    try store.save(.{ .current_term = 1, .voted_for = @splat(3) });
    var vtable = io.vtable.*;
    if (std.mem.eql(u8, mode, "before")) vtable.dirRename = pause_state_rename;
    if (std.mem.eql(u8, mode, "after")) vtable.fileSync = pause_state_directory_sync;
    store.io = .{ .userdata = io.userdata, .vtable = &vtable };
    try store.save(.{
        .current_term = 2,
        .voted_for = @splat(4),
        .committed = .{ .position = .{ .index = 10, .term = 1 }, .checksum = 123 },
    });
    try std.Io.File.writeStreamingAll(.stdout(), io, "durable\n");
    try wait_for_kill(io);
}

fn pause_state_rename(
    userdata: ?*anyopaque,
    _: std.Io.Dir,
    _: []const u8,
    _: std.Io.Dir,
    _: []const u8,
) std.Io.Dir.RenameError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    const marker = "before-rename\n";
    std.Io.File.writeStreamingAll(.stdout(), io, marker) catch return error.Unexpected;
    wait_for_kill(io) catch return error.Canceled;
    unreachable;
}

fn pause_state_directory_sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    const stat = file.stat(io) catch return error.InputOutput;
    if (stat.kind == .directory) {
        const marker = "after-rename\n";
        std.Io.File.writeStreamingAll(.stdout(), io, marker) catch return error.InputOutput;
        wait_for_kill(io) catch return error.Canceled;
        unreachable;
    }
    return file.sync(io);
}

fn wait_for_kill(io: std.Io) !void {
    var byte: [1]u8 = undefined;
    _ = try std.Io.File.stdin().readStreaming(io, &.{&byte});
    // A lost parent closes stdin; never proceed to publish a partial transaction.
    return error.Canceled;
}

fn pause_footer(
    userdata: ?*anyopaque,
    file: std.Io.File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    offset: u64,
) std.Io.File.WritePositionalError!usize {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    if (data.len == 1 and data[0].len == repl.entry_footer_len and
        std.mem.eql(u8, data[0][8..16], "MFDONE01"))
    {
        std.Io.File.writeStreamingAll(.stdout(), io, "partial\n") catch return error.InputOutput;
        wait_for_kill(io) catch return error.Canceled;
        unreachable;
    }
    return io.vtable.fileWritePositional(userdata, file, header, data, splat, offset);
}

const Check = struct {
    count: u64 = 0,

    fn apply(context: *anyopaque, entry: repl.Entry) !void {
        const self: *@This() = @ptrCast(@alignCast(context));
        self.count += 1;
        if (entry.position.index != self.count) return error.IndexMismatch;
        const expected = switch (self.count) {
            1 => "first",
            2 => "whole-txn",
            else => return error.UnexpectedEntry,
        };
        if (!std.mem.eql(u8, entry.payload, expected)) return error.PayloadMismatch;
        if (self.count == 2 and entry.kind != .transaction) return error.KindMismatch;
    }
};

const CodecCheck = struct {
    count: u64 = 0,
    history: u32 = 0,

    fn apply(context: *anyopaque, entry: repl.Entry) !void {
        var scratch: [4096]u8 = undefined;
        const self: *@This() = @ptrCast(@alignCast(context));
        self.count += 1;
        if (entry.position.index != self.count) return error.IndexMismatch;
        try outcome.visit(entry, &scratch, self, CodecCheck.check);
    }

    fn check(context: *anyopaque, view: outcome.View) !void {
        const self: *@This() = @ptrCast(@alignCast(context));
        if (view.operation_count != 1 or view.cluster_time != self.count + 1) {
            return error.OutcomeMismatch;
        }
        var operations = view.operations();
        const op = (try operations.next()).?;
        const action: outcome.Action = if (self.count == 1) .insert else .replace;
        if (op.action != action or !std.mem.eql(u8, op.key, key) or
            !std.mem.eql(u8, op.post_image, post) or op.cluster_time != self.count + 1 or
            op.wall_ms != 1232 + @as(i64, @intCast(self.count)))
        {
            return error.OutcomeMismatch;
        }
        if (self.count == 1) {
            if (view.history != null or view.statement_count != 0) return error.HistoryMismatch;
            return;
        }
        if (self.count != 2 or view.statement_count != 1) return error.HistoryMismatch;
        const history = view.history orelse return error.HistoryMismatch;
        if (history.mode != .retry or history.txn_number != 7 or history.last_use_ms != 1234 or
            !std.mem.eql(u8, &history.session_id, &@as([16]u8, @splat(3))))
        {
            return error.HistoryMismatch;
        }
        var statements = view.statements();
        const statement = (try statements.next()).?;
        if (statement.stmt_id != 9 or statement.outcome.n != 1 or
            statement.outcome.n_modified != 1 or !std.mem.eql(u8, statement.outcome.doc, post))
        {
            return error.HistoryMismatch;
        }
        self.history += 1;
    }
};
