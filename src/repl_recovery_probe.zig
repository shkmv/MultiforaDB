//! Test-only startup crash fixture; no sockets and no serving handle during redo.
const std = @import("std");
const db = @import("db.zig");
const bson = @import("bson.zig");
const ledger_mod = @import("repl_ledger.zig");
const fixture = @import("repl_recovery_fixture.zig");
const materialization = @import("materialization.zig");
const identity: materialization.Identity = .{
    .cluster = @splat(1),
    .member = @splat(2),
    .generation = @splat(3),
};
const options = @import("repl_journal.zig").Options{
    .payload_bytes_max = 4096,
    .file_bytes_max = 65536,
};
var sync_count: u32 = 0;
var block_count: u32 = 0;

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const mode = args.next() orelse return error.MissingMode;
    const directory = args.next() orelse return error.MissingDirectory;
    if (args.next() != null) return error.UnexpectedArgument;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    const path = try std.fmt.allocPrint(init.gpa, "{s}/engine.log", .{directory});
    defer init.gpa.free(path);
    const checking = std.mem.eql(u8, mode, "check");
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
    if (!checking) try fixture.seed(&ledger, 4);
    var vtable = io.vtable.*;
    if (std.mem.eql(u8, mode, "after-redo")) vtable.fileSync = pause_redo_sync;
    if (std.mem.eql(u8, mode, "partial-redo")) vtable.fileWritePositional = pause_redo_write;
    var engine = try db.Engine.open_recovery(init.gpa, .{
        .userdata = io.userdata,
        .vtable = &vtable,
    }, path, identity, &ledger);
    defer engine.deinit();
    engine.single_fiber = true;
    try check_engine(&engine);
    if (checking) {
        try std.Io.File.writeStreamingAll(.stdout(), io, "recovered 4 100 7 8 committed\n");
        return;
    }
    if (!std.mem.eql(u8, mode, "checkpoint")) return error.InvalidMode;
    try engine.checkpoint();
    try std.Io.File.writeStreamingAll(.stdout(), io, "checkpoint-durable\n");
    try wait_for_kill(io);
}

fn check_engine(engine: *db.Engine) !void {
    if (engine.applied.position.index != 4 or engine.clock.read(engine.io) != 4) {
        return error.AppliedMismatch;
    }
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(engine.gpa);
    try bson.encode_key(.{ .int32 = 1 }, engine.gpa, &key);
    const a = engine.get_doc("d", "a", key.items) orelse return error.DocumentMissing;
    const b = engine.get_doc("d", "b", key.items) orelse return error.DocumentMissing;
    if (!std.mem.eql(u8, a, fixture.post100) or !std.mem.eql(u8, b, fixture.post7)) {
        return error.DocumentMismatch;
    }
    const retry = engine.sessions.map.get(fixture.retry_id) orelse return error.RetryMissing;
    const saved = retry.at(0);
    if (saved.stmt_id != 9 or saved.outcome.n != 1 or saved.outcome.n_modified != 1 or
        !std.mem.eql(u8, saved.outcome.doc, fixture.post8)) return error.RetryMismatch;
    const tx = engine.sessions.map.get(fixture.tx_id) orelse return error.CommitMissing;
    if (tx.txn_state != .committed or !std.mem.eql(u8, tx.commit_reply(), fixture.reply)) {
        return error.CommitMismatch;
    }
}

fn is_recovery_wal(io: std.Io, file: std.Io.File) bool {
    var header: [16]u8 = undefined;
    if ((file.readPositionalAll(io, &header, 0) catch return false) != header.len) return false;
    return std.mem.readInt(u32, header[0..4], .little) == 0x4D4C4F47 and header[4] == 3;
}

fn pause_redo_sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    try file.sync(io);
    if (is_recovery_wal(io, file) and (file.length(io) catch return error.InputOutput) > 80) {
        sync_count += 1;
        if (sync_count == 2) {
            std.Io.File.writeStreamingAll(.stdout(), io, "redo-durable\n") catch
                return error.InputOutput;
            wait_for_kill(io) catch return error.Canceled;
        }
    }
}

fn pause_redo_write(
    userdata: ?*anyopaque,
    file: std.Io.File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    offset: u64,
) std.Io.File.WritePositionalError!usize {
    const threaded: *std.Io.Threaded = @ptrCast(@alignCast(userdata.?));
    const io = threaded.io();
    const wal = offset >= 80 and is_recovery_wal(io, file);
    if (wal and data.len == 1 and data[0].len == 16) block_count += 1;
    if (wal and block_count == 2 and data.len == 1 and data[0].len > 16) {
        const bytes = data[0][0 .. data[0].len / 2];
        file.writePositionalAll(io, bytes, offset) catch return error.InputOutput;
        std.Io.File.writeStreamingAll(.stdout(), io, "redo-partial\n") catch
            return error.InputOutput;
        wait_for_kill(io) catch return error.Canceled;
    }
    return io.vtable.fileWritePositional(userdata, file, header, data, splat, offset);
}

fn wait_for_kill(io: std.Io) !void {
    var byte: [1]u8 = undefined;
    _ = try std.Io.File.stdin().readStreaming(io, &.{&byte});
    return error.Canceled;
}
