//! Test-only live apply crash boundaries. No sockets, topology or deployment mode.
const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const apply = @import("repl_apply.zig");
const outcome = @import("repl_outcome.zig");
const ledger_mod = @import("repl_ledger.zig");
const journal = @import("repl_journal.zig");
const fixture = @import("repl_recovery_fixture.zig");
const identity: @import("materialization.zig").Identity = .{
    .cluster = @splat(1),
    .member = @splat(2),
    .generation = @splat(3),
};
const options: journal.Options = .{ .payload_bytes_max = 4096, .file_bytes_max = 16 * 1024 * 1024 };
var active_mode: []const u8 = "";
var journal_syncs: usize = 0;
var wal_syncs: usize = 0;

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const mode = args.next() orelse return error.MissingMode;
    const directory = args.next() orelse return error.MissingDirectory;
    const checking = std.mem.eql(u8, mode, "check");
    const expected = if (checking or std.mem.eql(u8, mode, "bench"))
        try std.fmt.parseInt(u64, args.next() orelse return error.MissingExpected, 10)
    else
        @as(u64, 0);
    if (args.next() != null) return error.UnexpectedArgument;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var ledger = if (checking)
        try ledger_mod.Ledger.open(init.gpa, io, directory, .{
            .cluster = identity.cluster,
            .member = identity.member,
        }, options)
    else
        try ledger_mod.Ledger.create(init.gpa, io, directory, .{
            .cluster = identity.cluster,
            .member = identity.member,
        }, options);
    defer ledger.close();
    if (!checking) try fixture.seed(&ledger, 1);
    const path = try std.fmt.allocPrint(init.gpa, "{s}/engine.log", .{directory});
    defer init.gpa.free(path);
    var engine = try db.Engine.open_recovery(init.gpa, io, path, identity, &ledger);
    defer engine.deinit();
    if (checking) {
        try check(&engine, expected);
        try std.Io.File.writeStreamingAll(.stdout(), io, "live-ok\n");
        return;
    }
    try engine.checkpoint();
    var gate = try apply.Gate.init(init.gpa, &engine, &ledger);
    defer gate.deinit();
    var vtable = io.vtable.*;
    vtable.fileSync = pause_sync;
    vtable.fileWritePositional = pause_write;
    const hooked: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
    engine.io = hooked;
    engine.log.io = hooked;
    engine.pager.io = hooked;
    ledger.journal.io = hooked;
    active_mode = mode;
    if (std.mem.eql(u8, mode, "bench")) return benchmark(&gate, expected);
    for (2..5) |number| {
        var output: [4096]u8 = undefined;
        var scratch: [4096]u8 = undefined;
        const batch = fixture.batch(number);
        const bytes = try outcome.encode(&output, &scratch, batch);
        _ = try gate.append_apply(.{ .index = number, .term = 2 }, batch.kind, bytes);
    }
    if (!std.mem.eql(u8, mode, "published")) return error.InvalidMode;
    try check(&engine, 4);
    try pause(io, "live-published\n");
}

fn check(engine: *db.Engine, expected: u64) !void {
    if (engine.applied.position.index != expected) return error.AppliedMismatch;
    const a = engine.get_collection("d", "a") orelse return error.CollectionMissing;
    const b = engine.get_collection("d", "b") orelse return error.CollectionMissing;
    if (expected == 1) {
        if (a.doc_count != 0 or b.doc_count != 0 or engine.sessions.map.count() != 0) {
            return error.PartialTransaction;
        }
        return;
    }
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(engine.gpa);
    try bson.encode_key(.{ .int32 = 1 }, engine.gpa, &key);
    const post_a = engine.get_doc("d", "a", key.items) orelse return error.DocumentMissing;
    const post_b = engine.get_doc("d", "b", key.items) orelse return error.DocumentMissing;
    const want = if (expected == 4) fixture.post100 else fixture.post7;
    if (!std.mem.eql(u8, want, post_a) or !std.mem.eql(u8, fixture.post7, post_b)) {
        return error.DocumentMismatch;
    }
    const tx = engine.sessions.map.get(fixture.tx_id) orelse return error.CommitMissing;
    if (!std.mem.eql(u8, fixture.reply, tx.commit_reply())) return error.CommitMismatch;
    if (expected == 4) {
        const saved = engine.sessions.map.get(fixture.retry_id) orelse return error.RetryMissing;
        if (!std.mem.eql(u8, fixture.post8, saved.at(0).outcome.doc)) return error.RetryMismatch;
    }
}

const FileKind = enum { other, journal, wal };
fn file_kind(io: std.Io, file: std.Io.File) FileKind {
    var header: [16]u8 = undefined;
    if ((file.readPositionalAll(io, &header, 0) catch return .other) != header.len) return .other;
    if (std.mem.eql(u8, header[0..8], "MFREPL01")) return .journal;
    if (std.mem.readInt(u32, header[0..4], .little) == 0x4D4C4F47 and header[4] == 3) return .wal;
    return .other;
}

fn pause_sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    try file.sync(io);
    const kind = file_kind(io, file);
    if (kind == .journal) journal_syncs += 1;
    if (kind == .wal) wal_syncs += 1;
    if ((kind == .journal and std.mem.eql(u8, active_mode, "journal")) or
        (kind == .wal and std.mem.eql(u8, active_mode, "redo")))
    {
        pause(io, "live-durable\n") catch return error.Canceled;
    }
}

fn pause_write(
    userdata: ?*anyopaque,
    file: std.Io.File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    offset: u64,
) std.Io.File.WritePositionalError!usize {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    const kind = file_kind(io, file);
    const journal_mode = kind == .journal and std.mem.eql(u8, active_mode, "partial-journal");
    const redo_mode = kind == .wal and std.mem.eql(u8, active_mode, "partial-redo");
    const partial_journal = journal_mode and data.len == 1 and
        data[0].len == journal.entry_footer_len;
    const partial_redo = redo_mode and offset >= 80 and data.len == 1 and data[0].len > 16;
    if (partial_journal or partial_redo) {
        file.writePositionalAll(io, data[0][0 .. data[0].len / 2], offset) catch
            return error.InputOutput;
        pause(io, "live-partial\n") catch return error.Canceled;
    }
    return io.vtable.fileWritePositional(userdata, file, header, data, splat, offset);
}

fn pause(io: std.Io, marker: []const u8) !void {
    try std.Io.File.writeStreamingAll(.stdout(), io, marker);
    var byte: [1]u8 = undefined;
    _ = try std.Io.File.stdin().readStreaming(io, &.{&byte});
    return error.Canceled;
}

fn benchmark(gate: *apply.Gate, checkpoint_each: u64) !void {
    const engine = gate.engine;
    const io = engine.io;
    const start = std.Io.Timestamp.now(io, .awake);
    var post = fixture.post7[0..21].*;
    for (2..1002) |number| {
        std.mem.writeInt(u32, post[16..20], @intCast(number), .little);
        const action: outcome.Action = if (number == 2) .insert else .replace;
        const operations = [_]outcome.Operation{
            .{
                .action = action,
                .ns = .{ .db = "d", .coll = "a" },
                .collection_id = fixture.coll_a,
                .cluster_time = number,
                .key = fixture.key,
                .post_image = &post,
            },
            .{
                .action = action,
                .ns = .{ .db = "d", .coll = "b" },
                .collection_id = fixture.coll_b,
                .cluster_time = number,
                .key = fixture.key,
                .post_image = &post,
            },
        };
        var output: [4096]u8 = undefined;
        var scratch: [4096]u8 = undefined;
        const bytes = try outcome.encode(&output, &scratch, .{
            .kind = .transaction,
            .cluster_time = number,
            .wall_ms = @intCast(number),
            .operations = &operations,
            .history = .{
                .mode = .transaction,
                .session_id = fixture.tx_id,
                .txn_number = @intCast(number),
                .last_use_ms = @intCast(number),
                .commit_reply = fixture.reply,
            },
        });
        _ = try gate.append_apply(.{ .index = number, .term = 2 }, .transaction, bytes);
        if (checkpoint_each != 0 and (number - 1) % checkpoint_each == 0) {
            try engine.checkpoint();
        }
    }
    const elapsed = start.durationTo(std.Io.Timestamp.now(io, .awake)).toNanoseconds();
    try check_benchmark(engine, &post);
    const data_bytes = try engine.pager.file.length(io);
    const format = "{{\"outcomes\":1000,\"documents\":2000,\"elapsed_ns\":{d}," ++
        "\"checkpoint_each\":{d},\"journal_syncs\":{d},\"wal_syncs\":{d}," ++
        "\"data_bytes\":{d},\"session_bytes\":{d},\"applied\":1001}}\n";
    const report = try std.fmt.allocPrint(gate.gpa, format, .{
        elapsed,    checkpoint_each,            journal_syncs, wal_syncs,
        data_bytes, engine.sessions.used_bytes,
    });
    defer gate.gpa.free(report);
    try std.Io.File.writeStreamingAll(.stdout(), io, report);
}

fn check_benchmark(engine: *db.Engine, post: []const u8) !void {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(engine.gpa);
    try bson.encode_key(.{ .int32 = 1 }, engine.gpa, &key);
    for ([_][]const u8{ "a", "b" }) |name| {
        const actual = engine.get_doc("d", name, key.items) orelse return error.DocumentMissing;
        if (!std.mem.eql(u8, actual, post)) return error.DocumentMismatch;
    }
    const tx = engine.sessions.map.get(fixture.tx_id).?;
    if (tx.txn_number != 1001 or engine.applied.position.index != 1001 or
        !std.mem.eql(u8, fixture.reply, tx.commit_reply())) return error.CommitMismatch;
}
