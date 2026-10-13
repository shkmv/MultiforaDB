//! Test-only process fixture. It is not installed by the ordinary build/release.
const std = @import("std");
const repl = @import("journal");

const identity: repl.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const options: repl.Options = .{ .payload_bytes_max = 64, .file_bytes_max = 4096 };

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const mode = args.next() orelse return error.MissingMode;
    const path = args.next() orelse return error.MissingPath;
    if (args.next() != null) return error.UnexpectedArgument;
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const io = threaded.io();
    var journal = try repl.Journal.open(init.gpa, io, path, identity, options);
    defer journal.close();
    if (std.mem.eql(u8, mode, "check")) {
        var check: Check = .{};
        try journal.replay(&check, Check.apply);
        if (check.count != journal.durable.index) return error.DurabilityMismatch;
        const message = try std.fmt.allocPrint(init.gpa, "checked {d}\n", .{check.count});
        defer init.gpa.free(message);
        try std.Io.File.writeStreamingAll(.stdout(), io, message);
        return;
    }
    if (!std.mem.eql(u8, mode, "complete") and !std.mem.eql(u8, mode, "partial")) {
        return error.InvalidMode;
    }
    try journal.append(.{ .index = 1, .term = 2 }, .outcome, "first");
    try journal.sync();
    var vtable = io.vtable.*;
    if (std.mem.eql(u8, mode, "partial")) {
        vtable.fileWritePositional = pause_footer;
        journal.io = .{ .userdata = io.userdata, .vtable = &vtable };
    }
    try journal.append(.{ .index = 2, .term = 3 }, .transaction, "whole-txn");
    try journal.sync();
    try std.Io.File.writeStreamingAll(.stdout(), io, "durable\n");
    try wait_for_kill(io);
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
    const first_len = repl.entry_header_len + "first".len + repl.entry_footer_len;
    const footer_offset = repl.file_header_len + first_len +
        repl.entry_header_len + "whole-txn".len;
    if (offset == footer_offset) {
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
