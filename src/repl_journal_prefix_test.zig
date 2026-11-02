//! A captured view borrows a protected inode and never repairs or extends it.
const std = @import("std");
const journal = @import("repl_journal.zig");
const testing = std.testing;
const gpa = testing.allocator;
const identity: journal.Identity = .{ .cluster = @splat(1), .member = @splat(2) };
const options: journal.Options = .{ .payload_bytes_max = 64, .file_bytes_max = 4096 };

const Environment = struct {
    tmp: testing.TmpDir,
    path: []u8,
    io: std.Io,
    log: journal.Journal,
    captured: journal.CapturedPrefix,

    fn init(io: std.Io, base: journal.Anchor) !Environment {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const path = try std.fmt.allocPrint(gpa, ".zig-cache/tmp/{s}/journal", .{tmp.sub_path});
        errdefer gpa.free(path);
        var log = try journal.Journal.create_after(gpa, io, path, identity, options, base);
        errdefer log.close();
        const position: journal.Position = .{ .index = base.position.index + 1, .term = 2 };
        try log.append(position, .noop, "kept");
        try log.sync();
        const committed = try log.anchor(position.index);
        try log.protect(committed);
        const end_offset = try log.protected_prefix_end(committed);
        return .{
            .tmp = tmp,
            .path = path,
            .io = io,
            .log = log,
            .captured = .{ .end_offset = end_offset, .committed = committed, .term_limit = 2 },
        };
    }

    fn deinit(self: *Environment) void {
        self.log.close();
        self.tmp.cleanup();
        gpa.free(self.path);
    }

    fn view(self: *Environment, io: std.Io, captured: journal.CapturedPrefix) !journal.Journal {
        return journal.Journal.open_prefix(gpa, io, self.log.file, identity, options, captured);
    }
};

const Witness = struct {
    io: std.Io,
    read_end: u64 = 0,
    mutations: u32 = 0,
    closes: usize = 0,

    fn read(
        userdata: ?*anyopaque,
        file: std.Io.File,
        data: []const []u8,
        offset: u64,
    ) std.Io.File.ReadPositionalError!usize {
        const self: *Witness = @ptrCast(@alignCast(userdata.?));
        var len: u64 = 0;
        for (data) |bytes| len += bytes.len;
        self.read_end = @max(self.read_end, offset + len);
        return self.io.vtable.fileReadPositional(self.io.userdata, file, data, offset);
    }

    fn sync(userdata: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
        const self: *Witness = @ptrCast(@alignCast(userdata.?));
        self.mutations += 1;
        return error.InputOutput;
    }

    fn truncate(userdata: ?*anyopaque, _: std.Io.File, _: u64) std.Io.File.SetLengthError!void {
        const self: *Witness = @ptrCast(@alignCast(userdata.?));
        self.mutations += 1;
        return error.InputOutput;
    }

    fn write(
        userdata: ?*anyopaque,
        _: std.Io.File,
        _: []const u8,
        _: []const []const u8,
        _: usize,
        _: u64,
    ) std.Io.File.WritePositionalError!usize {
        const self: *Witness = @ptrCast(@alignCast(userdata.?));
        self.mutations += 1;
        return error.InputOutput;
    }

    fn close(userdata: ?*anyopaque, files: []const std.Io.File) void {
        const self: *Witness = @ptrCast(@alignCast(userdata.?));
        self.closes += files.len;
    }

    fn table(io: std.Io) std.Io.VTable {
        var result = io.vtable.*;
        result.fileReadPositional = read;
        result.fileWritePositional = write;
        result.fileSync = sync;
        result.fileSetLength = truncate;
        result.fileClose = close;
        return result;
    }
};

const Seen = struct {
    count: u32 = 0,

    fn collect(context: *anyopaque, entry: journal.Entry) !void {
        const self: *Seen = @ptrCast(@alignCast(context));
        try testing.expectEqualStrings("kept", entry.payload);
        self.count += 1;
    }
};

test "journal prefix ignores the later suffix and refuses every mutation without IO" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io(), .{});
    defer env.deinit();
    try env.log.append(.{ .index = 2, .term = 3 }, .noop, "later");
    try env.log.sync();
    try env.log.file.writePositionalAll(env.io, "broken-suffix", env.captured.end_offset);
    var witness: Witness = .{ .io = env.io };
    const vtable = Witness.table(env.io);
    const io: std.Io = .{ .userdata = &witness, .vtable = &vtable };
    var view = try env.view(io, env.captured);
    defer view.close();
    try testing.expectEqualDeep(env.captured.committed.position, view.durable);
    var seen: Seen = .{};
    try view.replay(&seen, Seen.collect);
    try testing.expectEqual(@as(u32, 1), seen.count);
    try testing.expectError(error.JournalPositionMissing, view.read(2));
    try testing.expectError(error.ReadOnlyJournal, view.preview_append(
        .{ .index = 2, .term = 2 },
        .noop,
        "x",
    ));
    try testing.expectError(error.ReadOnlyJournal, view.append(
        .{ .index = 2, .term = 2 },
        .noop,
        "x",
    ));
    try testing.expectError(error.ReadOnlyJournal, view.sync());
    try testing.expectError(error.ReadOnlyJournal, view.truncate_after(1));
    try testing.expectError(error.ReadOnlyJournal, view.protect(env.captured.committed));
    try testing.expect(!view.poisoned);
    try testing.expectEqual(@as(u32, 0), witness.mutations);
    try testing.expectEqual(env.captured.end_offset, witness.read_end);
}

test "journal prefix every interior cut refuses without reading beyond its limit or repairing" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io(), .{});
    defer env.deinit();
    const length = try env.log.file.length(env.io);
    var cut: u64 = 0;
    while (cut < env.captured.end_offset) : (cut += 1) {
        var captured = env.captured;
        captured.end_offset = cut;
        var witness: Witness = .{ .io = env.io };
        const vtable = Witness.table(env.io);
        const result = env.view(.{ .userdata = &witness, .vtable = &vtable }, captured);
        if (result) |value| {
            var view = value;
            view.close();
            return error.TestExpectedError;
        } else |_| {}
        try testing.expect(witness.read_end <= cut);
        try testing.expectEqual(@as(u32, 0), witness.mutations);
        try testing.expectEqual(@as(usize, 0), witness.closes);
        try testing.expectEqual(length, try env.log.file.length(env.io));
    }
    var view = try env.view(env.io, env.captured);
    view.close();
    try testing.expectEqual(length, try env.log.file.length(env.io));
}

test "journal prefix validates the captured anchor term and current bytes" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    var env = try Environment.init(threaded.io(), .{});
    defer env.deinit();
    var captured = env.captured;
    captured.committed.checksum ^= 1;
    try testing.expectError(error.CommittedAnchorMismatch, env.view(env.io, captured));
    captured = env.captured;
    captured.term_limit = 1;
    try testing.expectError(error.JournalTermAheadOfState, env.view(env.io, captured));
    try env.log.file.writePositionalAll(env.io, "bad!", journal.file_header_len + 64);
    try testing.expectError(error.CorruptJournal, env.view(env.io, env.captured));
    try testing.expectEqual(env.captured.end_offset, try env.log.file.length(env.io));
}

test "journal prefix validates a snapshot base and retains borrowed file ownership" {
    var threaded: std.Io.Threaded = .init_single_threaded;
    defer threaded.deinit();
    const base: journal.Anchor = .{
        .position = .{ .index = 10, .term = 1 },
        .checksum = 123,
    };
    var env = try Environment.init(threaded.io(), base);
    defer env.deinit();
    var witness: Witness = .{ .io = env.io };
    const vtable = Witness.table(env.io);
    for (journal.file_header_len..journal.based_header_len) |cut| {
        witness.read_end = 0;
        var partial = env.captured;
        partial.end_offset = cut;
        try testing.expectError(error.InvalidJournalPrefix, env.view(
            .{ .userdata = &witness, .vtable = &vtable },
            partial,
        ));
        try testing.expect(witness.read_end <= cut);
    }
    var view = try env.view(.{ .userdata = &witness, .vtable = &vtable }, env.captured);
    try testing.expectEqualDeep(base, view.base);
    try testing.expectEqualDeep(env.captured.committed, try view.anchor(11));
    view.close();
    try testing.expectEqual(@as(usize, 0), witness.closes);
    var captured = env.captured;
    captured.end_offset = journal.based_header_len;
    captured.committed = base;
    view = try env.view(env.io, captured);
    view.close();
    try env.log.append(.{ .index = 12, .term = 2 }, .noop, "still-owned");
    try env.log.sync();
}
