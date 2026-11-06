//! `configureFailPoint`, behind `--enable-test-commands` as in mongod. The
//! driver specifications' retryable-write, transaction and SDAM suites are built
//! on `failCommand`; the replication gates use `stopReplProducer` to hold a
//! secondary's journal still while its leader stays reachable, which is what a
//! partition looks like without one (a stopped process still buffers TCP).
//! `mfPreparedApplyNoSpace` is this server's own: a member's prepared apply
//! fails as a full disk would, before it persists anything.
//!
//! Process-wide, like mongod's: a fail point configured on one connection
//! applies to every connection. One mutex, a leaf; nothing is held while a
//! triggered fail point blocks or the command runs.
const std = @import("std");
const bson = @import("bson.zig");

pub const Name = enum {
    failCommand,
    stopReplProducer,
    onPrimaryTransactionalWrite,
    failGetMoreAfterCursorCheckout,
    mfPreparedApplyNoSpace,
    mfReplPauseJournal,
    mfReplPauseFlush,
    mfRetryCaptureFail,
    mfReplPauseNomination,
    mfSnapshotNow,
    mfSnapshotPauseArchive,
    mfSnapshotPauseJournalRename,
    mfSnapshotPauseJournalDurable,
    mfSnapshotPauseSend,
    mfSnapshotPauseReceive,
    mfSnapshotPauseReceiveRebuild,
};
const name_count = @typeInfo(Name).@"enum".field_names.len;

pub const Mode = union(enum) {
    off,
    always,
    times: u32,
    skip: u32,
};

/// What `failCommand` was told to do, copied out of the request so the
/// configuring connection's message can go away.
pub const FailCommand = struct {
    commands: [16][]const u8 = undefined,
    command_count: usize = 0,
    app_name: ?[]const u8 = null,
    close_connection: bool = false,
    error_code: ?i32 = null,
    error_labels: ?[]const bson.Value = null,
    write_concern_error: ?[]const bson.Pair = null,
    block_ms: i64 = 0,
    fail_internal: bool = false,

    pub fn names(self: *const FailCommand, name: []const u8) bool {
        for (self.commands[0..self.command_count]) |c| if (std.mem.eql(u8, c, name)) return true;
        return false;
    }
};

pub const Registry = struct {
    mutex: std.Io.Mutex = .init,
    arena: std.heap.ArenaAllocator,
    modes: [name_count]Mode = @splat(.off),
    fail_command: FailCommand = .{},
    /// `onPrimaryTransactionalWrite`, mongod's: close the connection instead
    /// of replying (the default), and with `failBeforeCommitExceptionCode`
    /// refuse the write with that code before anything is applied.
    after_write_close: bool = true,
    fail_before_code: ?i32 = null,
    /// `failGetMoreAfterCursorCheckout`: the code a `getMore` fails with.
    get_more_code: i32 = 8,
    hits: [name_count]u64 = @splat(0),

    pub fn init(gpa: std.mem.Allocator) Registry {
        return .{ .arena = std.heap.ArenaAllocator.init(gpa) };
    }

    pub fn deinit(self: *Registry) void {
        self.arena.deinit();
    }

    pub fn configure(self: *Registry, io: std.Io, name: Name, mode: Mode, data: []const bson.Pair) !u64 {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const before = self.hits[@backingInt(name)];
        self.modes[@backingInt(name)] = mode;
        self.hits[@backingInt(name)] = 0;
        if (name == .failCommand) {
            if (mode == .off) {
                self.fail_command = .{};
                return before;
            }
            const a = self.arena.allocator();
            var fc: FailCommand = .{};
            for (data) |pair| {
                if (std.mem.eql(u8, pair.key, "failCommands")) {
                    if (pair.value != .array) return error.BadFailPointData;
                    for (pair.value.array) |v| {
                        if (v != .string or fc.command_count == fc.commands.len) return error.BadFailPointData;
                        fc.commands[fc.command_count] = try a.dupe(u8, v.string);
                        fc.command_count += 1;
                    }
                } else if (std.mem.eql(u8, pair.key, "appName")) {
                    if (pair.value != .string) return error.BadFailPointData;
                    fc.app_name = try a.dupe(u8, pair.value.string);
                } else if (std.mem.eql(u8, pair.key, "closeConnection")) {
                    fc.close_connection = pair.value == .bool and pair.value.bool;
                } else if (std.mem.eql(u8, pair.key, "errorCode")) {
                    fc.error_code = std.math.cast(i32, int(pair.value) orelse return error.BadFailPointData);
                } else if (std.mem.eql(u8, pair.key, "errorLabels")) {
                    if (pair.value != .array) return error.BadFailPointData;
                    fc.error_labels = try bson.copy_values(a, pair.value.array);
                } else if (std.mem.eql(u8, pair.key, "writeConcernError")) {
                    if (pair.value != .doc) return error.BadFailPointData;
                    fc.write_concern_error = try bson.copy_pairs(a, pair.value.doc);
                } else if (std.mem.eql(u8, pair.key, "blockConnection")) {
                    if (!(pair.value == .bool and pair.value.bool)) continue;
                    if (fc.block_ms == 0) fc.block_ms = 1;
                } else if (std.mem.eql(u8, pair.key, "blockTimeMS")) {
                    fc.block_ms = int(pair.value) orelse return error.BadFailPointData;
                } else if (std.mem.eql(u8, pair.key, "failInternalCommands")) {
                    fc.fail_internal = pair.value == .bool and pair.value.bool;
                }
            }
            self.fail_command = fc;
        } else if (name == .failGetMoreAfterCursorCheckout) {
            self.get_more_code = 8;
            for (data) |pair| {
                if (std.mem.eql(u8, pair.key, "errorCode")) {
                    self.get_more_code = std.math.cast(i32, int(pair.value) orelse return error.BadFailPointData) orelse
                        return error.BadFailPointData;
                }
            }
        } else if (name == .onPrimaryTransactionalWrite) {
            self.after_write_close = true;
            self.fail_before_code = null;
            for (data) |pair| {
                if (std.mem.eql(u8, pair.key, "closeConnection")) {
                    self.after_write_close = pair.value == .bool and pair.value.bool;
                } else if (std.mem.eql(u8, pair.key, "failBeforeCommitExceptionCode")) {
                    self.fail_before_code = std.math.cast(i32, int(pair.value) orelse return error.BadFailPointData);
                }
            }
        }
        return before;
    }

    /// Whether `name` fires now, consuming one of its activations.
    pub fn fire(self: *Registry, io: std.Io, name: Name) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.fire_locked(name);
    }

    fn fire_locked(self: *Registry, name: Name) bool {
        const mode = &self.modes[@backingInt(name)];
        switch (mode.*) {
            .off => return false,
            .always => {},
            .times => |n| {
                if (n == 0) return false;
                mode.* = if (n == 1) .off else .{ .times = n - 1 };
            },
            .skip => |n| {
                if (n > 0) {
                    mode.* = .{ .skip = n - 1 };
                    return false;
                }
                mode.* = .always;
            },
        }
        self.hits[@backingInt(name)] += 1;
        return true;
    }

    pub const TransactionalWrite = struct { close: bool, fail_code: ?i32 };

    /// `onPrimaryTransactionalWrite` for one retryable write: what to do, or
    /// null when it does not fire.
    /// `before` is asked before the write runs and fires only for the
    /// failing form; `after` is asked once a write has executed a statement
    /// (a pure replay of recorded ones executes none) and fires for the other.
    pub fn transactional_write(self: *Registry, io: std.Io, before: bool) ?TransactionalWrite {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.modes[@backingInt(Name.onPrimaryTransactionalWrite)] == .off) return null;
        if ((self.fail_before_code != null) != before) return null;
        if (!self.fire_locked(.onPrimaryTransactionalWrite)) return null;
        return .{ .close = self.after_write_close, .fail_code = self.fail_before_code };
    }

    /// `failGetMoreAfterCursorCheckout` for one `getMore`: its error code.
    pub fn get_more_failure(self: *Registry, io: std.Io) ?i32 {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (!self.fire_locked(.failGetMoreAfterCursorCheckout)) return null;
        return self.get_more_code;
    }

    pub fn active(self: *Registry, io: std.Io, name: Name) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.modes[@backingInt(name)] != .off;
    }

    /// `failCommand` for one command: a copy of what to do, or null. Fires
    /// only when the command is named (and the client's appName matches).
    pub fn match_command(self: *Registry, io: std.Io, name: []const u8, app_name: []const u8) ?FailCommand {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.modes[@backingInt(Name.failCommand)] == .off) return null;
        const fc = self.fail_command;
        if (!fc.names(name)) return null;
        if (fc.app_name) |want| if (!std.mem.eql(u8, want, app_name)) return null;
        if (!self.fire_locked(.failCommand)) return null;
        return fc;
    }
};

fn int(value: bson.Value) ?i64 {
    return switch (value) {
        .int32 => |v| v,
        .int64 => |v| v,
        .double => |v| if (@floor(v) == v and @abs(v) < 1e15) @intFromFloat(v) else null,
        else => null,
    };
}

/// Parse `mode`: "alwaysOn", "off", `{times: n}`, `{skip: n}`.
pub fn parse_mode(value: bson.Value) ?Mode {
    switch (value) {
        .string => |s| {
            if (std.mem.eql(u8, s, "alwaysOn")) return .always;
            if (std.mem.eql(u8, s, "off")) return .off;
            return null;
        },
        .doc => |pairs| {
            if (pairs.len != 1) return null;
            const n = int(pairs[0].value) orelse return null;
            if (n < 0 or n > std.math.maxInt(u32)) return null;
            if (std.mem.eql(u8, pairs[0].key, "times")) return if (n == 0) .off else .{ .times = @intCast(n) };
            if (std.mem.eql(u8, pairs[0].key, "skip")) return .{ .skip = @intCast(n) };
            return null;
        },
        else => return null,
    }
}

const testing = std.testing;

test "fail point modes: times and skip count activations, off never fires" {
    var threaded: std.Io.Threaded = .init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var r = Registry.init(testing.allocator);
    defer r.deinit();
    _ = try r.configure(io, .stopReplProducer, parse_mode(.{ .doc = &.{.{ .key = "times", .value = .{ .int32 = 2 } }} }).?, &.{});
    try testing.expect(r.fire(io, .stopReplProducer));
    try testing.expect(r.fire(io, .stopReplProducer));
    try testing.expect(!r.fire(io, .stopReplProducer));
    _ = try r.configure(io, .stopReplProducer, parse_mode(.{ .doc = &.{.{ .key = "skip", .value = .{ .int32 = 1 } }} }).?, &.{});
    try testing.expect(!r.fire(io, .stopReplProducer));
    try testing.expect(r.fire(io, .stopReplProducer));
    try testing.expect(r.fire(io, .stopReplProducer));
    try testing.expectEqual(@as(u64, 2), try r.configure(io, .stopReplProducer, .off, &.{}));
    try testing.expect(!r.fire(io, .stopReplProducer));
    try testing.expectEqual(@as(?Mode, null), parse_mode(.{ .string = "sometimes" }));
}

test "failCommand fires only for the commands and appName it names" {
    var threaded: std.Io.Threaded = .init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var r = Registry.init(testing.allocator);
    defer r.deinit();
    const names = [_]bson.Value{.{ .string = "insert" }};
    _ = try r.configure(io, .failCommand, .always, &.{
        .{ .key = "failCommands", .value = .{ .array = &names } },
        .{ .key = "errorCode", .value = .{ .int32 = 91 } },
        .{ .key = "appName", .value = .{ .string = "app" } },
    });
    try testing.expectEqual(@as(?FailCommand, null), r.match_command(io, "find", "app"));
    try testing.expectEqual(@as(?FailCommand, null), r.match_command(io, "insert", "other"));
    const fc = r.match_command(io, "insert", "app").?;
    try testing.expectEqual(@as(?i32, 91), fc.error_code);
}
