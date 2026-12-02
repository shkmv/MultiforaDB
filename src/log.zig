//! Server logging: levels, timestamps, and somewhere to send them.
//!
//! Before this module, all 117 of the server's messages went to stderr through
//! `std.debug.print`. There were no levels, so a routine checkpoint note and a
//! corruption warning looked the same; no timestamps, so nothing could be
//! correlated; no way to quiet it and no way to send it to a file. The only
//! option was a supervisor capturing the stream.
//!
//! It is built on `std.log`, because that is where a Zig library is expected to
//! write and where a program that links it already knows how to intercept it:
//! `capi.zig`'s host can install its own `logFn` and route these lines to its
//! own logs.
//!
//! The level is a runtime value even though `std.Options` is comptime.
//! `--log-level` must work on an installed binary, so the compile-time
//! `log_level` stays at `.debug` (everything reaches the function) and
//! `min_level` filters. The cost is that a suppressed message still formats its
//! arguments. The alternative, a build flag, cannot be changed by an operator
//! without a rebuild.
//!
//! The clock is a global because of `std.log`'s interface: `logFn` takes a
//! level, a scope and a format, and no `std.Io`. Zig 0.16 has no ambient wall
//! clock either: `std.time` holds only constants, and the real clock is
//! `std.Io.Timestamp.now(io, .real)`. So `main` passes one in at startup, and a
//! line logged before that has no timestamp instead of a wrong one.

const std = @import("std");

/// Everything below this is dropped. Read on every line, written once at
/// startup, hence atomic.
var min_level: std.atomic.Value(u8) = .init(@backingInt(std.log.Level.info));

/// The clock, set by `main`. Null until then. A line logged with no clock has
/// no timestamp; a line stamped `1970-01-01` would be misleading.
var clock_io: ?std.Io = null;

/// Where lines go, as a raw descriptor. Null means stderr.
///
/// Opened with `O_APPEND` through `std.posix`, not `std.Io`, because of the
/// flag: `std.Io.Dir.CreateFileOptions` has no append mode and `std.Io.File`
/// has no seek, so an `std.Io` log file would write from offset zero and
/// overwrite itself. `O_APPEND` also makes each write land at the current end
/// atomically, which keeps a line intact when `logrotate --copytruncate`
/// truncates the file under the process. This is one of the project's few raw
/// syscalls, with the three in `server.zig` and the one in `pager.zig`.
var sink: ?std.posix.fd_t = null;

pub const Level = std.log.Level;

pub fn set_level(to: Level) void {
    min_level.store(@backingInt(to), .monotonic);
}

pub fn level() Level {
    return @fromBackingInt(@intCast(min_level.load(.monotonic)));
}

pub fn set_clock(io: std.Io) void {
    clock_io = io;
}

/// Send lines to `path` instead of stderr, appending. The file stays open for
/// the life of the process. There is no built-in rotation: use `logrotate`
/// with `copytruncate`, or a supervisor capturing stderr.
pub fn set_file(io: std.Io, path: []const u8) !void {
    _ = io;
    // `openat` relative to the cwd: 0.16's posix layer has no bare `open`.
    var buf: [4096]u8 = undefined;
    if (path.len >= buf.len) return error.NameTooLong;
    @memcpy(buf[0..path.len], path);
    buf[path.len] = 0;
    const fd = try std.posix.openatZ(std.posix.AT.FDCWD, buf[0..path.len :0], .{
        .ACCMODE = .WRONLY,
        .CREAT = true,
        .APPEND = true,
    }, 0o644);
    sink = fd;
}

pub fn close_file(io: std.Io) void {
    _ = io;
    if (sink) |fd| _ = std.posix.system.close(fd);
    sink = null;
}

/// Parse `--log-level`'s argument. Null for a name that is not one.
pub fn parse_level(name: []const u8) ?Level {
    if (std.mem.eql(u8, name, "debug")) return .debug;
    if (std.mem.eql(u8, name, "info")) return .info;
    if (std.mem.eql(u8, name, "warn")) return .warn;
    if (std.mem.eql(u8, name, "error")) return .err;
    return null;
}

fn level_tag(l: Level) []const u8 {
    return switch (l) {
        .debug => "DEBUG",
        .info => "INFO ",
        .warn => "WARN ",
        .err => "ERROR",
    };
}

/// The `std.Options.logFn` every front-end installs.
pub fn log_fn(
    comptime message_level: Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    if (@backingInt(message_level) > min_level.load(.monotonic)) return;

    var buf: [4096]u8 = undefined;
    var w: usize = 0;
    w += stamp(buf[w..]);
    w += (std.fmt.bufPrint(buf[w..], "{s} ", .{level_tag(message_level)}) catch return).len;
    if (scope != .default) {
        w += (std.fmt.bufPrint(buf[w..], "[{s}] ", .{@tagName(scope)}) catch return).len;
    }
    // A message longer than the buffer is truncated, not dropped: part of a
    // warning is still useful.
    const rest = std.fmt.bufPrint(buf[w..], format, args) catch blk: {
        const tail = " ...[truncated]\n";
        if (buf.len - w > tail.len) {
            @memcpy(buf[buf.len - tail.len ..], tail);
            break :blk buf[w .. buf.len - w];
        }
        break :blk buf[w..w];
    };
    w += rest.len;
    if (w == 0 or buf[w - 1] != '\n') {
        if (w < buf.len) {
            buf[w] = '\n';
            w += 1;
        }
    }
    write_out(buf[0..w]);
}

/// `2026-08-18T19:05:12.345Z `, or nothing before the clock is handed over.
fn stamp(out: []u8) usize {
    const io = clock_io orelse return 0;
    const ms = std.Io.Timestamp.now(io, .real).toMilliseconds();
    if (ms <= 0) return 0;
    const secs: u64 = @intCast(@divTrunc(ms, 1000));
    const frac: u64 = @intCast(@mod(ms, 1000));
    const es: std.time.epoch.EpochSeconds = .{ .secs = secs };
    const day = es.getEpochDay();
    const ymd = day.calculateYearDay();
    const md = ymd.calculateMonthDay();
    const ds = es.getDaySeconds();
    const s = std.fmt.bufPrint(out, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>3}Z ", .{
        ymd.year,
        md.month.numeric(),
        md.day_index + 1,
        ds.getHoursIntoDay(),
        ds.getMinutesIntoHour(),
        ds.getSecondsIntoMinute(),
        frac,
    }) catch return 0;
    return s.len;
}

/// Best effort. A server must not die because it could not write a log line,
/// and there is nowhere to report that failure.
fn write_out(bytes: []const u8) void {
    if (sink) |fd| {
        var off: usize = 0;
        while (off < bytes.len) {
            const n = std.posix.system.write(fd, bytes[off..].ptr, bytes.len - off);
            if (std.posix.errno(n) != .SUCCESS or n == 0) return;
            off += @intCast(n);
        }
        return;
    }
    // The same lock `std.log.defaultLog` takes, so lines from this logger and
    // any that still go through the default one cannot interleave mid-line.
    var buffer: [64]u8 = undefined;
    const stderr = std.debug.lockStderr(&buffer);
    defer std.debug.unlockStderr();
    stderr.file_writer.interface.writeAll(bytes) catch {};
    stderr.file_writer.interface.flush() catch {};
}

const testing = std.testing;

test "levels filter, and the filter is runtime" {
    const saved = level();
    defer set_level(saved);

    set_level(.warn);
    try testing.expectEqual(Level.warn, level());
    // The output cannot be checked without capturing stderr. This checks that
    // the level is a runtime value, which `--log-level` on an installed binary
    // depends on.
    set_level(.debug);
    try testing.expectEqual(Level.debug, level());
}

test "parse_level accepts exactly the four names" {
    try testing.expectEqual(Level.debug, parse_level("debug").?);
    try testing.expectEqual(Level.info, parse_level("info").?);
    try testing.expectEqual(Level.warn, parse_level("warn").?);
    try testing.expectEqual(Level.err, parse_level("error").?);
    // `err` is the Zig name and `error` is the one an operator types. Only the
    // second is accepted, and anything else is refused, not ignored.
    try testing.expectEqual(@as(?Level, null), parse_level("err"));
    try testing.expectEqual(@as(?Level, null), parse_level("WARN"));
    try testing.expectEqual(@as(?Level, null), parse_level(""));
}
